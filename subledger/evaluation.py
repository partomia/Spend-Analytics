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

operating_point chooses the match model's two bands on the validation window (R30, evaluate_models;
choosing reads the answer key, so it lives here and training never does), pr_curve_svg plots its
curves, and model_kpis scores the test window for the gate per band (R24, R31): precision with
the Wilson lower bound, rules + model precision, the automation value against the team's
confirmations, candidate coverage, recall per break type and file, and triage macro F1 (R26).
"""

from __future__ import annotations

import json
import math
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from subledger import config, recon
from subledger.triage import ACTIONS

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
            "match_candidate": snap("match_candidate"), "ops_resolution": spark.table(t("ops_resolution"))}


def suspense_profile(f: dict[str, DataFrame]) -> dict:
    """The SUSPENSE items of break_queue by break type (from the answer key) and suspense age
    bucket, escalated or not (R28). A team adjustment line maps through its action to the item;
    a duplicate's other copy through its identical twin."""
    bq = f["break_queue"].where(F.col("status") == "SUSPENSE")
    esc = F.col("escalated_on").isNotNull() if "escalated_on" in bq.columns else F.lit(False)
    sus = bq.select("item_id", "ageing_bucket", esc.alias("escalated"), "suspense_amount")
    truth = f["truth"]
    kind = F.when(F.col("break_type") == "REVERSAL", F.concat_ws("/", "break_type", F.split("detail", " ")[0])
                  ).when(F.col("break_type") == "AMOUNT_MISMATCH", F.concat_ws("/", "break_type", "detail")
                         ).otherwise(F.col("break_type"))
    by_id = (truth.where(F.col("item_id").isNotNull()).select(F.col("item_id").alias("_id"), kind.alias("kind"))
             .unionByName(truth.where(F.col("stl_line_id").isNotNull()).select(F.col("stl_line_id").alias("_id"),
                                                                                kind.alias("kind"))))
    ops = f.get("ops_resolution")
    if ops is not None:
        adj = ops.where(F.col("leg_id").isNotNull() & F.col("journal_id").isNotNull()).select(
            F.concat(F.lit("P|"), "leg_id", F.lit("#1")).alias("_id"),
            F.concat_ws("#", "journal_id", F.col("line_no").cast("string")).alias("_item"))
        by_id = by_id.unionByName(adj.join(by_id.withColumnRenamed("_id", "_item"), "_item").drop("_item"))
    key = ["gl_code", "ext_ref", "amount", "txn_date"]
    sl = f["settlement_line"].select("stl_line_id", *key)
    dup = (truth.where(F.col("break_type") == "DUPLICATE").select(F.col("stl_line_id").alias("_d"))
           .join(sl.withColumnRenamed("stl_line_id", "_d"), "_d").join(sl, key)
           .select(F.col("stl_line_id").alias("_id"), F.lit("DUPLICATE").alias("kind")))
    by_id = by_id.unionByName(dup).groupBy("_id").agg(F.min("kind").alias("kind"))
    x = sus.join(by_id, F.col("item_id") == F.col("_id"), "left").withColumn("kind", F.coalesce("kind", F.lit("?")))
    out: dict = {}
    for r in x.groupBy("kind", "ageing_bucket", "escalated").agg(
            F.count("*").alias("n"), F.sum("suspense_amount").alias("a")).collect():
        cell = out.setdefault(r["kind"], {}).setdefault(r["ageing_bucket"], {"items": 0, "escalated": 0})
        cell["items"] += r["n"]
        cell["escalated"] += r["n"] if r["escalated"] else 0
    tot = {}
    for r in x.groupBy("ageing_bucket", "escalated").count().collect():
        cell = tot.setdefault(r["ageing_bucket"], {"items": 0, "escalated": 0})
        cell["items"] += r["count"]
        cell["escalated"] += r["count"] if r["escalated"] else 0
    return {"by_bucket": dict(sorted(tot.items())),
            "by_break_type": {k: dict(sorted(v.items())) for k, v in sorted(out.items())}}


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
    section3["suspense_by_break_type_and_age"] = suspense_profile(f)
    return {"as_of": str(as_of), "1_close_rate": section1, "2_precision": section2, "3_recall": section3,
            "4_candidate_coverage": section4, "close_rate_guard": guard}


def wilson_lower(ok: int, n: int, z: float = 1.959964) -> float | None:
    """The Wilson score interval's lower bound of ok / n (95% by default)."""
    if not n:
        return None
    p = ok / n
    centre = p + z * z / (2 * n)
    margin = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))
    return round((centre - margin) / (1 + z * z / n), 6)


def triage_truth(break_type, detail, amount: float) -> str:
    """The R26 / R28 / R33 resolution a break truly calls for (None: a clean item, it settles: MATCH)."""
    exception = break_type in EXCEPTIONS or (break_type == "REVERSAL" and not str(detail).startswith("two_sided"))
    if break_type is None or not exception:
        return "MATCH"
    if abs(amount) <= float(config.settings()["ops"]["writeoff_threshold"]):
        return "WRITE_OFF"
    if break_type in ("MISSING_IN_SETTLEMENT", "DUPLICATE") or (
            break_type == "REVERSAL" and str(detail).startswith("timeout")):
        return "CLAIM"
    if break_type in ("REVERSAL", "MISSING_IN_LEDGER"):
        return "CUSTOMER_CREDIT"
    return "ESCALATE"


class TruthLabels:
    """The answer key as of as_of in the shape the model's pairs need: label(df) adds `correct` to
    a frame of (l_id, stl_line_id): a true pair, or both sides clean (the line has no truth row and
    carries the item's exact reference)."""

    def __init__(self, spark: SparkSession, as_of: date, f: dict[str, DataFrame] | None = None):
        self.spark, self.f = spark, f or frames(spark, as_of)
        f = self.f
        self.led = recon.ledger_items(f["journal_line"], as_of).select(
            "item_id", "journal_id", F.col("ext_ref").alias("l_ref"))
        self.stl = f["settlement_line"].where(F.col("settle_date") <= F.lit(as_of)).select(
            "stl_line_id", F.col("ext_ref").alias("s_ref"))
        self.truth = (f["truth"].join(self.led.select("journal_id", F.col("item_id").alias("l_item")), "journal_id",
                                      "left")
                      .withColumn("amount", F.abs(F.coalesce("ledger_amount", "settled_amount")).cast("double"))
                      .cache())
        self.links = self.truth.where(F.col("l_item").isNotNull() & F.col("stl_line_id").isNotNull()).select(
            F.col("l_item").alias("l_id"), "stl_line_id", "break_type", "stl_file").distinct().cache()
        self.truth_stl = self.truth.where(F.col("stl_line_id").isNotNull()).select(
            F.col("stl_line_id").alias("_ts")).distinct()

    def label(self, df: DataFrame) -> DataFrame:
        tp = self.links.select("l_id", "stl_line_id", F.lit(1).alias("_t")).distinct()
        return (df.join(tp, ["l_id", "stl_line_id"], "left")
                .join(self.truth_stl, F.col("stl_line_id") == F.col("_ts"), "left")
                .join(self.led.select(F.col("item_id").alias("l_id"), "l_ref"), "l_id", "left")
                .join(self.stl, "stl_line_id", "left")
                .withColumn("correct", F.col("_t").isNotNull()
                            | (F.col("_ts").isNull() & (F.col("l_ref") == F.col("s_ref"))))
                .drop("_t", "_ts", "l_ref", "s_ref"))

    def label_pandas(self, pairs: pd.DataFrame) -> pd.Series:
        """`correct` of each (l_id, stl_line_id) row of pairs, aligned to its index."""
        keys = pairs[["l_id", "stl_line_id"]].drop_duplicates()
        if not len(keys):
            return pd.Series(False, index=pairs.index)
        got = self.label(self.spark.createDataFrame(keys.astype(str))).select(
            "l_id", "stl_line_id", "correct").toPandas()
        m = pairs[["l_id", "stl_line_id"]].merge(got, on=["l_id", "stl_line_id"], how="left")
        return pd.Series(m["correct"].fillna(False).astype(bool).to_numpy(), index=pairs.index)


def _curve_point(dec: pd.DataFrame, n_true: int, n_ops_pos: int) -> dict:
    n, ok = len(dec), int(dec["truth"].sum())
    lab = dec[dec["label"].notna()]
    on, ook = len(lab), int((lab["label"] == 1).sum())
    ltok = int(lab["truth"].sum())
    return {"matches": n, "truth_correct": ok, "truth_precision": round(ok / n, 6) if n else None,
            "truth_wilson_lb": wilson_lower(ok, n), "truth_recall": round(ok / n_true, 6) if n_true else None,
            "ops_labelled": on, "ops_precision": round(ook / on, 6) if on else None,
            "ops_recall": round(ook / n_ops_pos, 6) if n_ops_pos else None,
            "labelled_truth_precision": round(ltok / on, 6) if on else None}


def operating_point(val: pd.DataFrame, truth: pd.Series, ops5_precision: float = 0.997) -> dict:
    """R30 (Decision 50): the two bands on the validation window from its scored candidate pairs
    (val: score, label from ops_resolution, the pair columns decide needs) and their truth labels.

    The curve is decide's one-to-one matches at a grid of thresholds (model.operating_point.grid
    ranks of the matches at the lowest score, geometric towards the top), with precision and recall
    against the team's labels (on the labelled matches) and against the answer key. The noise gap is
    the answer key's precision minus the labels' precision on the same labelled matches, at the
    lowest threshold whose matches are >= suggest_truth_precision correct (the SUGGEST floor: the
    widest set of matches the bands use, enough labelled ones to measure it). AUTO_MATCH is the lowest threshold whose ops-label precision is at least
    auto_precision - gap, while its truth precision and Wilson 95% lower bound are both at least
    auto_precision; SUGGEST is the lowest threshold below it whose matches are at least
    suggest_truth_precision correct (the curve's precision; the band's own precision, the pairs
    decide_bands puts between the two, is reported as suggest_band). Also the Phase 5 rule (ops-label precision >= ops5_precision
    by match_model.threshold) on the same model, for the side by side."""
    from subledger import match_model
    op = config.settings()["model"]["operating_point"]
    target, s_floor, k = float(op["auto_precision"]), float(op["suggest_truth_precision"]), int(op["grid"])
    v = val.assign(truth=truth.to_numpy())
    scores = v["score"].to_numpy()
    n_true = int(v.loc[v["truth"], ["l_id", "stl_line_id"]].drop_duplicates().shape[0])
    n_ops_pos = int((v["label"] == 1).sum())
    base = match_model.decide(v, scores, float(scores.min()) if len(v) else 0.0)
    desc = np.sort(base["score"].to_numpy())[::-1]
    if not len(desc):
        return {"auto_threshold": None, "suggest_threshold": None, "noise_gap": None, "curve": [],
                "reason": "no validation candidates"}
    ranks = np.unique(np.r_[np.linspace(1, len(desc), k), np.geomspace(1, len(desc), k)].round().astype(int))
    grid = np.unique(desc[ranks - 1])[::-1]
    curve = []
    for t in grid:
        dec = match_model.decide(v, scores, float(t))
        curve.append({"threshold": float(t), **_curve_point(dec, n_true, n_ops_pos)})
    ok_floor = [c for c in curve if c["truth_precision"] is not None and c["truth_precision"] >= s_floor]
    gap_at = ok_floor[-1] if ok_floor else curve[0]
    gap = (round(gap_at["labelled_truth_precision"] - gap_at["ops_precision"], 6)
           if gap_at["ops_precision"] is not None else None)
    ops_target = target - (gap or 0.0)
    auto = [c for c in curve if c["ops_precision"] is not None and c["ops_precision"] >= ops_target
            and (c["truth_precision"] or 0) >= target and (c["truth_wilson_lb"] or 0) >= target]
    auto_pt = auto[-1] if auto else None
    # the most validation matches any threshold reaches with truth precision >= target: the LB's ceiling
    best = max((c for c in curve if (c["truth_precision"] or 0) >= target), key=lambda c: c["matches"],
               default=None)
    out = {"grid_points": len(curve), "validation_candidates": len(v), "validation_true_pairs": n_true,
           "noise_gap": gap, "noise_gap_at": gap_at, "ops_target": round(ops_target, 6),
           "auto_threshold": auto_pt["threshold"] if auto_pt else None, "auto_point": auto_pt,
           "widest_truth_precise_point": best, "curve": curve}
    if auto_pt is None:
        out["reason"] = (f"no threshold has ops precision >= {ops_target:.4f} with truth precision and Wilson LB "
                         f">= {target}: at most {best['matches'] if best else 0} matches reach truth precision "
                         f"{target} (zero false matches need >= {_lb_n(target)} for the LB)")
    sug_pt = None
    if auto_pt is not None and ok_floor and ok_floor[-1]["threshold"] < auto_pt["threshold"]:
        sug_pt = ok_floor[-1]
        band = match_model.decide_bands(v, scores, auto_pt["threshold"], sug_pt["threshold"])
        out["suggest_band"] = _curve_point(band[band["band"] == "SUGGEST"], n_true, n_ops_pos)
    out["suggest_threshold"] = sug_pt["threshold"] if sug_pt else None
    out["suggest_point"] = sug_pt
    lab = v[v["label"].notna()]
    t5 = match_model.threshold(lab["score"].to_numpy(), lab["label"].to_numpy(), ops5_precision)
    out["phase5"] = {"rule": f"ops-label precision >= {ops5_precision}", "threshold": t5,
                     **_curve_point(match_model.decide(v, scores, t5), n_true, n_ops_pos)}
    return out


def _lb_n(target: float) -> int:
    """The fewest matches, all correct, whose Wilson 95% lower bound reaches target."""
    n = 1
    while (wilson_lower(n, n) or 0) < target:
        n += 1
    return n


def pr_curve_svg(op: dict, path: Path) -> None:
    """The validation precision-recall curves, ops labels and answer key, as an SVG (no plotting
    library in the environment)."""
    w, h, m = 640, 420, 50
    pts = [c for c in op["curve"] if c["truth_precision"] is not None]
    y0 = 0.9                                       # the bands live near 1; lower points sit on the axis
    x = lambda r: m + (w - 2 * m) * (r or 0)  # noqa: E731
    y = lambda p: h - m - (h - 2 * m) * ((max(p, y0) - y0) / (1 - y0))  # noqa: E731

    def line(xk, yk, colour):
        xy = " ".join(f"{x(c[xk]):.1f},{y(c[yk]):.1f}" for c in pts if c[yk] is not None and c[xk] is not None)
        return f'<polyline fill="none" stroke="{colour}" stroke-width="2" points="{xy}"/>'

    marks = []
    for key, colour in (("auto_point", "#2a7"), ("suggest_point", "#d80"), ("phase5", "#888")):
        c = op.get(key)
        if c and c.get("truth_recall") is not None:
            marks.append(f'<circle cx="{x(c["truth_recall"]):.1f}" cy="{y(c["truth_precision"]):.1f}" r="5" '
                         f'fill="{colour}"/><text x="{x(c["truth_recall"]) + 8:.1f}" '
                         f'y="{y(c["truth_precision"]) - 6:.1f}" font-size="11">{key} {c["threshold"]:.5f}</text>')
    ticks = "".join(f'<text x="{m - 8}" y="{y(p) + 4:.1f}" font-size="10" text-anchor="end">{p:.3f}</text>'
                    for p in np.linspace(y0, 1, 6))
    xt = "".join(f'<text x="{x(r):.1f}" y="{h - m + 16}" font-size="10" text-anchor="middle">{r:.1f}</text>'
                 for r in np.linspace(0, 1, 6))
    target = float(config.settings()["model"]["operating_point"]["auto_precision"])
    svg = (f'<svg xmlns="http://www.w3.org/2000/svg" width="{w}" height="{h}" font-family="sans-serif">'
           f'<rect width="{w}" height="{h}" fill="white"/>'
           f'<line x1="{m}" y1="{h - m}" x2="{w - m}" y2="{h - m}" stroke="black"/>'
           f'<line x1="{m}" y1="{m}" x2="{m}" y2="{h - m}" stroke="black"/>{ticks}{xt}'
           f'<line x1="{m}" y1="{y(target):.1f}" x2="{w - m}" y2="{y(target):.1f}" stroke="#c33" '
           f'stroke-dasharray="4"/>'
           + line("truth_recall", "truth_precision", "#1f5fbf") + line("ops_recall", "ops_precision", "#bf1f5f")
           + "".join(marks)
           + f'<text x="{w / 2}" y="20" font-size="13" text-anchor="middle">Validation precision-recall: answer key '
             f'(blue) vs ops labels (red); noise gap {op.get("noise_gap")}</text>'
           f'<text x="{w / 2}" y="{h - 10}" font-size="11" text-anchor="middle">recall</text></svg>')
    path.write_text(svg)


def model_kpis(spark: SparkSession, as_of: date, window: tuple[date, date], decisions: pd.DataFrame,
               pairs: pd.DataFrame, breaks: pd.DataFrame, triage: pd.DataFrame,
               labels: TruthLabels | None = None) -> dict:
    """The match model's test-window KPIs against the answer key (R24, R31) per band of decisions
    (band AUTO_MATCH, SUGGEST, and any other band reported apart, e.g. PHASE5): precision with the
    Wilson lower bound and false count, the automation value against the team's confirmations (the
    share the band matched, or proposed for one click, before the team; median days saved); rules +
    AUTO_MATCH precision; candidate coverage; recall per band, break type and file; triage macro F1
    (R26). The top-level model_* keys are the AUTO_MATCH band's. window: (first, last) break date of
    the test window; decisions, pairs, breaks and triage are that window's rows."""
    from sklearn.metrics import f1_score

    tl_ = labels or TruthLabels(spark, as_of)
    f, truth, links = tl_.f, tl_.truth, tl_.links
    lo, hi = window
    if "band" not in decisions.columns:
        decisions = decisions.assign(band="AUTO_MATCH")
    dec_cols = ["break_side", "item_id", "l_id", "stl_line_id", "score_date", "score", "band"]
    dec = spark.createDataFrame(decisions[dec_cols]) if len(decisions) else spark.createDataFrame(
        [], "break_side string, item_id string, l_id string, stl_line_id string, score_date date, score double, "
            "band string")
    lab = tl_.label(dec).cache()
    by_band = {r["band"]: (r["n"], r["ok"]) for r in lab.groupBy("band").agg(
        F.count("*").alias("n"), F.sum(F.col("correct").cast("int")).alias("ok")).collect()}

    # rules matches made in the window (R1-R4 match dates)
    both = f["recon_match"].drop("as_of").unionByName(f["recon_match_exact"])
    rules = (both.where(F.col("rule_tier").isin(*RULE_TIERS) & F.col("stl_line_id").isNotNull()
                        & (F.col("matched_on") >= F.lit(lo)) & (F.col("matched_on") <= F.lit(hi)))
             .select(F.concat_ws("#", "journal_id", F.col("line_no").cast("string")).alias("l_id"), "stl_line_id"))
    rl = tl_.label(rules)
    rn, rok = rl.count(), rl.where("correct").count()

    # automation value: the team's confirmations in the window a band matched or proposed first
    item = F.concat_ws("#", "journal_id", F.col("line_no").cast("string"))
    manual = (f["ops_resolution"].where((F.col("action_type") == "CONFIRM_MATCH") & F.col("journal_id").isNotNull()
                                        & F.col("stl_line_id").isNotNull()
                                        & (F.col("action_date") >= F.lit(lo)) & (F.col("action_date") <= F.lit(hi))
                                        & (F.col("action_date") <= F.lit(as_of)))
              .groupBy(item.alias("l_id"), "stl_line_id").agg(F.min("action_date").alias("action_date")))
    n_manual = manual.count()
    first = (manual.join(dec.select("l_id", "stl_line_id", "score_date", "band"), ["l_id", "stl_line_id"])
             .where(F.col("score_date") < F.col("action_date"))
             .select("band", F.datediff("action_date", "score_date").alias("saved")).toPandas())

    # coverage and recall: the true pairs of the window's breaks
    brk = spark.createDataFrame(breaks[["break_side", "item_id"]])
    tl = (links.join(brk.where(F.col("break_side") == "LEDGER").select(F.col("item_id").alias("l_id")), "l_id")
          .unionByName(links.join(brk.where(F.col("break_side") == "SETTLEMENT")
                                  .select(F.col("item_id").alias("stl_line_id")), "stl_line_id"))
          .distinct())
    cand = spark.createDataFrame(pairs[["l_id", "stl_line_id"]].drop_duplicates()).withColumn("_c", F.lit(1))
    flags = (dec.groupBy("l_id", "stl_line_id").agg(
        F.max((F.col("band") == "AUTO_MATCH").cast("int")).alias("_m"),
        F.max((F.col("band") == "SUGGEST").cast("int")).alias("_s")))
    tl = (tl.join(cand, ["l_id", "stl_line_id"], "left").join(flags, ["l_id", "stl_line_id"], "left")
          .fillna(0, ["_c", "_m", "_s"]).cache())
    agg = [F.count("*").alias("n"), F.sum("_c").alias("c"), F.sum("_m").alias("m"), F.sum("_s").alias("s")]
    cov = tl.agg(*agg).first()

    def recall(by: str) -> dict:
        return {r[by]: {"true_pairs": r["n"], "in_candidates": r["c"], "auto_matched": r["m"], "suggested": r["s"],
                        "recall": _rate(r["m"], r["n"]), "recall_with_suggest": _rate(r["m"] + r["s"], r["n"]),
                        "coverage": _rate(r["c"], r["n"])}
                for r in sorted(tl.groupBy(by).agg(*agg).collect(), key=lambda r: str(r[by]))}

    bt = truth.select(F.col("l_item").alias("l_id"), F.col("break_type").alias("_bt")).where(
        F.col("l_id").isNotNull()).dropDuplicates(["l_id"])
    false_by = {}
    for r in lab.where(~F.col("correct")).join(bt, "l_id", "left").groupBy("band", "_bt").count().collect():
        false_by.setdefault(r["band"], {})[str(r["_bt"] or "clean item")] = r["count"]

    def band(name: str) -> dict:
        n, ok = by_band.get(name, (0, 0))
        ok = ok or 0
        saved = first.loc[first["band"] == name, "saved"]
        return {"matches": n, "false_matches": n - ok, "precision": round(ok / n, 6) if n else None,
                "wilson_lb": wilson_lower(ok, n), "false_by_break_type": false_by.get(name, {}),
                "confirmations_first": len(saved), "share_of_manual": round(len(saved) / n_manual, 6)
                if n_manual else None, "median_days_saved": float(saved.median()) if len(saved) else None}

    bands = {b: band(b) for b in sorted(set(decisions["band"]) | {"AUTO_MATCH", "SUGGEST"})}
    auto = bands["AUTO_MATCH"]
    n_a, ok_a = auto["matches"], auto["matches"] - auto["false_matches"]

    # triage against the truth (R26)
    f1, f1_detail = None, {}
    if len(triage):
        tri = spark.createDataFrame(triage[["break_side", "item_id", "triage_action", "amount"]])
        tr_l = truth.where(F.col("l_item").isNotNull()).select(F.col("l_item").alias("item_id"), "break_type",
                                                                 "detail", F.lit("LEDGER").alias("break_side"),
                                                                 F.col("stl_line_id").isNull().alias("_single"))
        tr_s = truth.where(F.col("stl_line_id").isNotNull()).select(F.col("stl_line_id").alias("item_id"), "break_type",
                                                                      "detail", F.lit("SETTLEMENT").alias("break_side"),
                                                                      F.lit(True).alias("_single"))
        # a ledger item with a true counterpart (a duplicate's item, a one-to-many part) pairs: linkable first
        tr = (tr_l.unionByName(tr_s)
              .withColumn("_rank", F.row_number().over(
                  Window.partitionBy("break_side", "item_id").orderBy(F.col("_single").asc(), "break_type"))))
        tr = tr.where("_rank = 1").drop("_rank")
        rows = tri.join(tr, ["break_side", "item_id"], "left").toPandas()
        dup_item = (rows["break_type"] == "DUPLICATE") & (rows["break_side"] == "LEDGER")
        rows["truth_action"] = [
            "MATCH" if d else triage_truth(b if isinstance(b, str) else None, dt, a)
            for b, dt, a, d in zip(rows["break_type"], rows["detail"], rows["amount"], dup_item)]
        labels_ = [a for a in ACTIONS if a in set(rows["truth_action"]) | set(rows["triage_action"])]
        f1 = round(float(f1_score(rows["truth_action"], rows["triage_action"], labels=labels_, average="macro")), 4)
        per = f1_score(rows["truth_action"], rows["triage_action"], labels=labels_, average=None)
        f1_detail = {"breaks": len(rows), "per_label_f1": {lb: round(float(v), 4) for lb, v in zip(labels_, per)},
                     "truth": rows["truth_action"].value_counts().to_dict(),
                     "predicted": rows["triage_action"].value_counts().to_dict(),
                     "confusion": rows.groupby(["truth_action", "triage_action"]).size().rename("n").reset_index()
                     .to_dict("records")}

    return {
        "test_window": [str(lo), str(hi)], "bands": bands,
        "model_matches": n_a, "model_false_matches": n_a - ok_a, "model_precision": auto["precision"],
        "model_precision_wilson_lb": auto["wilson_lb"], "model_false_by_break_type": auto["false_by_break_type"],
        "rules_matches": rn, "rules_false_matches": rn - rok,
        "combined_precision": round((ok_a + rok) / (n_a + rn), 6) if n_a + rn else None,
        "manual_confirmations": n_manual, "automated_confirmations": auto["confirmations_first"],
        "automation_share": auto["share_of_manual"], "median_days_saved": auto["median_days_saved"],
        "one_click_confirmations": bands["SUGGEST"]["confirmations_first"],
        "one_click_share": bands["SUGGEST"]["share_of_manual"],
        "one_click_median_days_saved": bands["SUGGEST"]["median_days_saved"],
        "candidate_coverage": _rate(cov["c"] or 0, cov["n"]), "test_true_pairs": cov["n"],
        "model_recall": _rate(cov["m"] or 0, cov["n"]),
        "recall_with_suggest": _rate((cov["m"] or 0) + (cov["s"] or 0), cov["n"]),
        "recall_by_break_type": recall("break_type"), "recall_by_file": recall("stl_file"),
        "triage_macro_f1": f1, "triage": f1_detail,
    }


def run(spark: SparkSession, as_of: date) -> dict:
    report = evaluate(frames(spark, as_of), as_of)
    out = config.ROOT / config.settings()["storage"]["artifacts_dir"] / f"recon_evaluation_{as_of}.json"
    Path(out).parent.mkdir(parents=True, exist_ok=True)
    Path(out).write_text(json.dumps(report, indent=2, default=str))
    report["path"] = str(out)
    return report
