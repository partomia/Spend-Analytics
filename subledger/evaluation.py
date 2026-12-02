"""Evaluation of the rules reconciliation against the answer key subl_ref.break_truth (Phase 3).
The only sub-ledger module besides the generators allowed to read it (Decision 20,
tests/subledger/test_truth_isolation.py); nothing it computes feeds a job.

A break is one unit: a truth row, or a one-to-many group of them. It is due at as_of when the
file that would resolve it has arrived and its ledger item is past its expected settlement.
Linkable breaks (timing, amount mismatch, one-to-many, reference
noise, two-sided reversal, chargeback) are closed when the rules matched every one of their true
(ledger item, settlement line) pairs; the exceptions (missing in settlement or ledger, duplicate,
deemed and timeout reversals) have no counterpart, so the rules can only leave them open. A rule
match is correct when it is a true pair, or both sides are clean: the line has no truth row and
carries the item's exact reference (a clean item settles as an exact copy).

Report (R1 pairs come from recon_match_exact, the rest from the as_of snapshot, R22):
  1  rules-only close rate, by count and amount, overall and per break type, file and both; and
     the close rate with the reconciliation team's actions (tier OPS, R19)
  2  precision per tier R1-R4 and OPS (false matches vs the truth; OPS shows the team's errors)
  3  recall per break type (true pairs matched by the rules; for an exception, the share the rules
     left alone, and where it ended: queue, suspense or written off) and the truth items still in
     break_queue by ageing
  4  coverage of the candidate set: open true pairs whose counterpart is in the top-k
plus the close-rate guard (R12-R17 review) on the rules-only rate.
"""

from __future__ import annotations

import json
from datetime import date
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from subledger import config, recon

TRUTH = "break_truth"
RULE_TIERS = recon.TIERS
EXCEPTIONS = ("MISSING_IN_SETTLEMENT", "MISSING_IN_LEDGER", "DUPLICATE")
GUARD = (0.50, 0.95)


def _rate(a, b) -> float | None:
    return round(a / b, 4) if b else None


def frames(spark: SparkSession, as_of: date) -> dict[str, DataFrame]:
    t = config.table
    snap = lambda name: spark.table(t(name)).where(F.col("as_of") == F.lit(as_of))  # noqa: E731
    return {"truth": spark.table(t(TRUTH)).where(F.col("known_on") <= F.lit(as_of)),
            "journal_line": spark.table(t("journal_line")), "settlement_line": spark.table(t("settlement_line")),
            "recon_match": snap("recon_match"), "break_queue": snap("break_queue"),
            "recon_match_exact": spark.table(t("recon_match_exact")).where(F.col("matched_on") <= F.lit(as_of)),
            "match_candidate": snap("match_candidate")}


def evaluate(f: dict[str, DataFrame], as_of: date) -> dict:
    led = recon.ledger_items(f["journal_line"], as_of).select("item_id", "journal_id", F.col("ext_ref").alias("l_ref"))
    stl = f["settlement_line"].where(F.col("settle_date") <= F.lit(as_of)).select(
        "stl_line_id", F.col("ext_ref").alias("s_ref"))
    bq = f["break_queue"].select("item_id", "status", "ageing_bucket")
    both = f["recon_match"].drop("as_of").unionByName(f["recon_match_exact"])
    rm = both.select(F.concat_ws("#", "journal_id", F.col("line_no").cast("string")).alias("item_id"),
                     "stl_line_id", "rule_tier").cache()
    rules = rm.where(F.col("rule_tier").isin(*RULE_TIERS))
    pending = bq.where(F.col("status") == "PENDING").select(F.col("item_id").alias("_p"))

    # one break per unit: a one-to-many group has a truth row per (item, line) pair
    truth = (f["truth"].join(led.select("journal_id", F.col("item_id").alias("l_item")), "journal_id", "left")
             .withColumn("unit", F.coalesce("group_id", "break_id"))
             .withColumn("exception", F.col("break_type").isin(*EXCEPTIONS)
                         | ((F.col("break_type") == "REVERSAL") & ~F.col("detail").startswith("two_sided")))
             .withColumn("amount", F.abs(F.coalesce("ledger_amount", "settled_amount")).cast("double")))
    truth = (truth.join(pending, F.col("l_item") == F.col("_p"), "left")
             .withColumn("due", (F.coalesce("settle_date", "known_on") <= F.lit(as_of)) & F.col("_p").isNull())
             .drop("_p").cache())

    # true pairs (a duplicate's extra copy is a true pair too: either copy may match the item)
    links = truth.where(F.col("l_item").isNotNull() & F.col("stl_line_id").isNotNull()).select(
        "unit", "break_type", "stl_file", "exception", "due", "amount", "l_item", "stl_line_id")
    hit = (links.join(rules.select(F.col("item_id").alias("l_item"), "stl_line_id", F.lit(1).alias("_m")),
                      ["l_item", "stl_line_id"], "left")
           .join(rm.where(F.col("rule_tier") == "OPS").select(F.col("item_id").alias("l_item"), "stl_line_id",
                                                              F.lit(1).alias("_o")), ["l_item", "stl_line_id"], "left")
           .withColumn("matched", F.col("_m").isNotNull())
           .withColumn("matched_any", F.col("_m").isNotNull() | F.col("_o").isNotNull()).cache())
    closed = (hit.where(~F.col("exception")).groupBy("unit")
              .agg(F.min(F.col("matched").cast("int")).alias("closed"),
                   F.min(F.col("matched_any").cast("int")).alias("closed_ops")))
    # the amount of a unit: its ledger items (or its line, for a settlement-only break)
    unit_amount = (truth.groupBy("unit", "l_item").agg(F.max(F.abs("ledger_amount")).alias("_la"),
                                                      F.max(F.abs("settled_amount")).alias("_sa"))
                   .groupBy("unit").agg(F.sum(F.when(F.col("l_item").isNotNull(), F.col("_la"))).alias("_la"),
                                        F.max("_sa").alias("_sa"))
                   .select("unit", F.coalesce("_la", "_sa").cast("double").alias("amount")))
    per_break = (truth.groupBy("unit", "break_type", "stl_file", "exception")
                 .agg(F.min(F.col("due").cast("int")).cast("boolean").alias("due"))
                 .join(unit_amount, "unit").join(closed, "unit", "left")
                 .withColumn("closed", F.coalesce("closed", F.lit(0)) * (~F.col("exception")).cast("int"))
                 .withColumn("closed_ops", F.coalesce("closed_ops", F.lit(0)) * (~F.col("exception")).cast("int"))
                 .cache())
    due = per_break.where("due")

    def close_rates(df: DataFrame, by: list[str], col: str = "closed") -> dict:
        rows = df.groupBy(*by).agg(F.count("*").alias("n"), F.sum(col).alias("c"), F.sum("amount").alias("a"),
                                   F.sum(F.col("amount") * F.col(col)).alias("ca")).collect()
        out = {}
        for r in rows:
            key = "|".join(str(r[b]) for b in by) if by else "all"
            out[key] = {"breaks": r["n"], "closed": r["c"], "close_rate_count": _rate(r["c"], r["n"]),
                        "close_rate_amount": _rate(r["ca"] or 0, r["a"] or 0)}
        return dict(sorted(out.items()))

    overall = close_rates(due, [])["all"] if due.limit(1).count() else {}
    linkable = close_rates(due.where(~F.col("exception")), []).get("all", {})
    with_ops = close_rates(due, [], "closed_ops").get("all", {})
    section1 = {"overall": overall, "linkable_only": linkable, "by_break_type": close_rates(due, ["break_type"]),
                "by_file": close_rates(due, ["stl_file"]),
                "by_file_and_break_type": close_rates(due, ["stl_file", "break_type"]),
                "with_ops": {"overall": with_ops,
                             "linkable_only": close_rates(due.where(~F.col("exception")), [], "closed_ops").get(
                                 "all", {}),
                             "by_break_type": close_rates(due, ["break_type"], "closed_ops")},
                "not_yet_due": per_break.where(~F.col("due")).count()}

    # 2 precision per tier
    truth_stl = truth.where(F.col("stl_line_id").isNotNull()).select(F.col("stl_line_id").alias("_ts")).distinct()
    true_pairs = links.select(F.col("l_item").alias("_ti"), F.col("stl_line_id").alias("_tl"),
                              F.lit(1).alias("_t")).distinct()
    # a pairing is an item with a settlement line; the team's own journal lines and write-offs are not
    pairing = F.col("stl_line_id").isNotNull() & ~F.col("item_id").startswith("P|OPS|")
    lab = (rm.where(pairing).join(true_pairs, (F.col("item_id") == F.col("_ti")) & (F.col("stl_line_id") == F.col("_tl")), "left")
           .join(truth_stl, F.col("stl_line_id") == F.col("_ts"), "left")
           .join(led.select("item_id", "l_ref"), "item_id", "left").join(stl, "stl_line_id", "left")
           .withColumn("correct", F.col("_t").isNotNull()
                       | (F.col("_ts").isNull() & (F.col("l_ref") == F.col("s_ref")))))
    prec = {r["rule_tier"]: {"pairs": r["n"], "false": r["n"] - r["ok"], "precision": _rate(r["ok"], r["n"])}
            for r in lab.groupBy("rule_tier").agg(F.count("*").alias("n"),
                                                  F.sum(F.col("correct").cast("int")).alias("ok")).collect()}
    tot = lab.agg(F.count("*").alias("n"), F.sum(F.col("correct").cast("int")).alias("ok")).first()
    ok = tot["ok"] or 0
    section2 = {"by_tier": dict(sorted(prec.items())),
                "all": {"pairs": tot["n"], "false": tot["n"] - ok, "precision": _rate(ok, tot["n"])}}

    # 3 recall per break type: true pairs matched; for an exception, its unmatched side left open
    # (a duplicate: its extra copy open, or matched to the item while the other copy is open)
    rec = {r["break_type"]: {"true_pairs": r["n"], "matched": r["m"], "recall": _rate(r["m"], r["n"])}
           for r in hit.where(F.col("due") & ~F.col("exception")).groupBy("break_type").agg(
               F.count("*").alias("n"), F.sum(F.col("matched").cast("int")).alias("m")).collect()}
    # an exception has no counterpart: the rules should leave it alone (a duplicate's copy may pair
    # with the item while the other copy stays); the team then writes it off or moves it to suspense
    ledger_side = F.col("break_type").isin("MISSING_IN_SETTLEMENT") | (
        (F.col("break_type") == "REVERSAL") & F.col("detail").startswith("timeout"))
    by_item = rules.select(F.col("item_id").alias("_ev"), F.col("stl_line_id").alias("_pair"))
    by_line = rules.select(F.col("stl_line_id").alias("_ev"), F.col("item_id").alias("_pair"))
    status = bq.select(F.col("item_id").alias("_ev"), F.col("status").alias("_status"))
    ops_ids = (rm.where(F.col("rule_tier") == "OPS").select(F.col("item_id").alias("_ev"))
               .unionByName(rm.where(F.col("rule_tier") == "OPS").select(F.col("stl_line_id").alias("_ev")))
               .where(F.col("_ev").isNotNull()).distinct().withColumn("_ops", F.lit(1)))
    exc = truth.where(F.col("due") & F.col("exception")).withColumn(
        "_ev", F.when(ledger_side, F.col("l_item")).otherwise(F.col("stl_line_id")))
    exc = (exc.join(by_item.unionByName(by_line), "_ev", "left").join(status, "_ev", "left")
           .join(ops_ids, "_ev", "left")
           .withColumn("left_open", F.col("_pair").isNull()
                       | ((F.col("break_type") == "DUPLICATE") & (F.col("_pair") == F.col("l_item"))))
           .withColumn("outcome", F.when(F.col("_status").isNotNull(), F.col("_status"))
                       .when(F.col("_ops").isNotNull(), F.lit("WRITTEN_OFF"))
                       .when(F.col("_pair").isNotNull(), F.lit("MATCHED_BY_RULES")).otherwise(F.lit("OTHER"))))
    outcomes = {}
    for r in exc.groupBy("break_type", "outcome").count().collect():
        outcomes.setdefault(r["break_type"], {})[r["outcome"]] = r["count"]
    for r in exc.groupBy("break_type").agg(F.count("*").alias("n"),
                                           F.sum(F.col("left_open").cast("int")).alias("o")).collect():
        key = "REVERSAL (deemed, timeout)" if r["break_type"] == "REVERSAL" else r["break_type"]
        rec[key] = {"exceptions": r["n"], "left_open": r["o"], "left_open_share": _rate(r["o"], r["n"]),
                    "outcome": dict(sorted(outcomes.get(r["break_type"], {}).items()))}
    items = (truth.where("due").select("break_type", F.col("l_item").alias("item_id"))
             .unionByName(truth.where("due").select("break_type", F.col("stl_line_id").alias("item_id")))
             .where(F.col("item_id").isNotNull()).distinct())
    queued = items.join(bq.where(F.col("status") == "BREAK"), "item_id")
    ageing = {}
    for r in queued.groupBy("break_type", "ageing_bucket").count().collect():
        ageing.setdefault(r["break_type"], {})[r["ageing_bucket"]] = r["count"]
    queue = {f"{r[0]}|{r[1]}": r[2] for r in bq.groupBy("status", "ageing_bucket").count().collect()}
    section3 = {"recall_by_break_type": dict(sorted(rec.items())),
                "truth_items_in_break_queue_by_ageing": {k: dict(sorted(v.items())) for k, v in sorted(ageing.items())},
                "queue_by_status_and_ageing": dict(sorted(queue.items()))}

    # 4 candidate coverage: due linkable pairs with both sides still open
    open_ids = bq.where(F.col("status") != "SUSPENSE").select("item_id")
    open_pairs = (hit.where(F.col("due") & ~F.col("exception") & ~F.col("matched"))
                  .join(open_ids.withColumnRenamed("item_id", "l_item"), "l_item")
                  .join(open_ids.withColumnRenamed("item_id", "stl_line_id"), "stl_line_id")
                  .select("break_type", "l_item", "stl_line_id").distinct())
    mc = f["match_candidate"].select(F.concat_ws("#", "journal_id", F.col("line_no").cast("string")).alias("l_item"),
                                     "stl_line_id", "item_side")
    from_l = mc.where(F.col("item_side") == "LEDGER").select("l_item", "stl_line_id", F.lit(1).alias("_cl"))
    from_s = mc.where(F.col("item_side") == "SETTLEMENT").select("l_item", "stl_line_id", F.lit(1).alias("_cs"))
    cov = (open_pairs.join(from_l, ["l_item", "stl_line_id"], "left").join(from_s, ["l_item", "stl_line_id"], "left")
           .groupBy("break_type").agg(F.count("*").alias("n"), F.sum(F.coalesce("_cl", F.lit(0))).alias("l"),
                                      F.sum(F.coalesce("_cs", F.lit(0))).alias("s"),
                                      F.sum(F.greatest(F.coalesce("_cl", F.lit(0)),
                                                       F.coalesce("_cs", F.lit(0)))).alias("e")).collect())
    n_all = sum(r["n"] for r in cov)
    section4 = {"k": int(config.settings()["recon"]["top_k"]), "open_true_pairs": n_all,
                "coverage_from_ledger_item": _rate(sum(r["l"] for r in cov), n_all),
                "coverage_from_settlement_line": _rate(sum(r["s"] for r in cov), n_all),
                "coverage_either_side": _rate(sum(r["e"] for r in cov), n_all),
                "by_break_type": {r["break_type"]: {"pairs": r["n"], "either_side": _rate(r["e"], r["n"])}
                                  for r in sorted(cov, key=lambda r: r["break_type"])}}

    rate = overall.get("close_rate_count")
    guard = {"close_rate": rate, "range": list(GUARD),
             "triggered": rate is None or not (GUARD[0] <= rate <= GUARD[1])}
    return {"as_of": str(as_of), "1_close_rate": section1, "2_precision": section2, "3_recall": section3,
            "4_candidate_coverage": section4, "close_rate_guard": guard}


def run(spark: SparkSession, as_of: date) -> dict:
    report = evaluate(frames(spark, as_of), as_of)
    out = config.ROOT / config.settings()["storage"]["artifacts_dir"] / f"recon_evaluation_{as_of}.json"
    Path(out).parent.mkdir(parents=True, exist_ok=True)
    Path(out).write_text(json.dumps(report, indent=2, default=str))
    report["path"] = str(out)
    return report
