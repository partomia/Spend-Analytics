"""
Sub-ledger stage 2 - settlement files and their breaks (docs/SUBLEDGER_PLAN.md, Phase 3)

Every clearing posting up to --as-of (UPI outward, card, off-us ATM, bill pay, and the UPI and
NEFT inward legs) settles in its file at its expected time (subledger/recon.py, R14): NPCI UPI per
cycle, card networks T+1 per network, the ATM switch and BBPS T+1, NEFT per half-hourly batch.
Each item draws one break from a keyed hash over the fixed rate ranges of config breaks
(Decision 37): timing (T+2 / T+3), missing in settlement, duplicate, amount mismatch, one-to-many,
and for UPI outward a reversal (two-sided, deemed or timeout), for cards a chargeback (R15);
independently a noisy reference and a settlement-only clone (missing in ledger). The reversal and
chargeback legs go to generated_leg with orig_event_id; every break gets a row in
subl_ref.break_truth, the answer key only the evaluation reads (Decision 20).

A line depends only on its item and the keyed draws, and a file's lines all come from items dated
on or before its settle_date, so adding days changes no earlier line (R17). stl_line_id is an
opaque hash, so a truth row can name a line that has not settled yet.

Incremental (Phase 4c, subledger/incremental.py): --mode auto (default) or incremental recomputes
only the items dated within settlement_window_days() before the tables' high-water mark and
replaces the rows dated after it (WINDOW names each table's date); --mode full rebuilds it all.

Reads:   the pinned Spend sources, <prefix>_subl_ref.{card_account, onus_vpa_account},
         <prefix>_subl_bronze.generated_leg (generate_legs' leg types)
Writes:  <prefix>_subl_bronze.{stl_npci_upi, stl_card_network, stl_atm_switch, stl_bbps,
         stl_neft_inward, generated_leg (UPI_REVERSAL, CHARGEBACK_*)},
         <prefix>_subl_silver.settlement_line, <prefix>_subl_ref.break_truth

Usage:
  spark-submit generate_settlement.py [--as-of YYYY-MM-DD] [--run-id ID] [--mode auto|full|incremental]
                                      [--run-date YYYY-MM-DD]
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date
from functools import reduce
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pyspark.sql import DataFrame, SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from subledger import config, incremental, keyed, posting, recon, sources, spark_io  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

DEC = "decimal(18,2)"
FILES = {"npci_upi": "stl_npci_upi", "card_network": "stl_card_network", "atm_switch": "stl_atm_switch",
         "bbps": "stl_bbps", "neft_inward": "stl_neft_inward"}
# what run_subl_local.py verify compares by date (the truth table is named only here and in evaluation)
VERIFY_TABLES = {**{t: "settle_date" for t in FILES.values()}, "settlement_line": "settle_date",
                 "break_truth": "known_on"}
# every table the job writes -> the date an incremental run replaces it after
WINDOW = {**VERIFY_TABLES, "generated_leg": "value_date"}
# the primary break of an item: fixed ranges of one keyed uniform, in this order (Decision 37)
BREAKS = [("REVERSAL", "reversal_rate"), ("CHARGEBACK", "chargeback_rate"), ("TIMING", "timing_rate"),
          ("MISSING_IN_SETTLEMENT", "missing_in_settlement_rate"), ("DUPLICATE", "duplicate_rate"),
          ("AMOUNT_MISMATCH", "amount_mismatch_rate"), ("ONE_TO_MANY", "one_to_many_rate")]
NOISE = ("zero_pad", "truncate", "lowercase", "separator")


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=None, help="default: the as_of of --run-id, else the last txn_date")
    p.add_argument("--run-id", default=None)
    p.add_argument("--db-prefix", default=None, help="Spend's database prefix (default: config/subledger.yaml)")
    p.add_argument("--mode", default="auto", choices=incremental.MODES,
                   help="auto: incremental unless config incremental says full (default)")
    p.add_argument("--run-date", default=None,
                   help="the DAG run's date, whose weekday picks the weekly full rebuild (default: today, UTC)")
    args, _ = p.parse_known_args(argv)
    return args


def item_rules() -> list[tuple[str, str, int]]:
    """(event_type, clearing GL, line_no) of each rule that settles: its posting line on the GL."""
    rules = config.posting_rules()["rules"]
    return [(r["event_type"], r["gl"], r["line_no"]) for r in posting.rule_lines("posting")
            if r["gl"] in recon.CLEARING and rules[r["event_type"]].get("settlement")]


def _u(seed: int, stream: str, *cols) -> F.Column:
    return keyed.u_col(seed, F.lit(stream), *cols)


def _line_id(seed: int, *parts) -> F.Column:
    return F.concat(F.lit("L"), F.sha2(F.concat_ws("|", F.lit(str(seed)), F.lit("stl"), *parts), 256).substr(1, 23))


def _fresh_ref(seed: int, *parts) -> F.Column:
    """A reference of the file's format for a line the ledger never booked."""
    gl = F.col("gl_code")
    key = [F.lit("fresh"), *parts]
    return (F.when(gl.isin("2300", "2310", "2330"), keyed.digits_col(seed, 12, *key))
            .when(gl == "2320", F.concat(F.lit("7" + keyed.ACQUIRER_BIN), keyed.digits_col(seed, 16, *key)))
            .otherwise(F.concat(F.lit(keyed.BANK_CODE + "N"), keyed.digits_col(seed, 11, *key))))


def items(spark: SparkSession, src: dict[str, DataFrame], as_of: date, card_account: DataFrame,
          onus_vpa_account: DataFrame, legs: DataFrame) -> DataFrame:
    """The clearing postings up to as_of with their expected settlement and keyed draws."""
    g = config.settings()["generator"]
    seed = int(g["seed"])
    raw = sources.posting_events(src, as_of, card_account, onus_vpa_account).unionByName(
        sources.leg_events(legs.where((F.col("value_date") <= F.lit(as_of))
                                      & ~F.col("leg_type").isin(*recon.SETTLEMENT_LEG_TYPES)
                                      & ~F.col("leg_type").startswith(recon.OPS_PREFIX))))
    rules = spark.createDataFrame(item_rules(), "event_type string, gl_code string, line_no int")
    mcc = src["spend_event"].select(F.col("event_id").alias("source_id"), "mcc")
    rate = F.when(F.col("card_type") == "CREDIT", F.lit(g["interchange_rate_credit"])).otherwise(
        F.lit(g["interchange_rate_debit"])).cast("double")
    x = (posting.classify(raw).join(F.broadcast(rules), "event_type")
         .join(mcc, "source_id", "left")
         .withColumn("txn_date", F.col("posting_date")))
    exp_d, exp_c, exp_b = recon.expected_settlement("gl_code", "txn_ts", "network")
    return x.select(
        "source_id", "event_type", "gl_code", "line_no", F.concat(F.lit("P|"), "source_id").alias("journal_id"),
        "amount", "interchange", F.when(F.col("gl_code") == "2320", rate).otherwise(F.lit(0.0)).alias("fee_rate"),
        "ext_ref", "txn_ts", "txn_date", "network", "counterparty", F.coalesce("channel", "leg_type").alias("channel"),
        "card_type", "mcc",
        F.col("customer_account_id").alias("account_id"), "card_account_id", "cif",
        exp_d.alias("expected_date"), exp_c.alias("expected_cycle"), exp_b.alias("expected_batch"),
        *[_u(seed, f"stl_{s}", "source_id").alias(f"u_{s}") for s in ("break", "sub", "amt", "time", "noise",
                                                                      "noise_kind", "mil")])


def assign_breaks(it: DataFrame) -> DataFrame:
    b = config.settings()["breaks"]
    eligible = {"REVERSAL": F.col("gl_code") == "2300", "CHARGEBACK": F.col("gl_code") == "2320",
                "ONE_TO_MANY": F.col("amount") >= F.lit(1)}
    expr, lo = None, 0.0
    for name, key in BREAKS:
        hi = lo + float(b[key])
        cond = (F.col("u_break") >= lo) & (F.col("u_break") < hi) & eligible.get(name, F.lit(True))
        expr = F.when(cond, F.lit(name)) if expr is None else expr.when(cond, F.lit(name))
        lo = hi
    return it.withColumn("break_type", expr)


def _fee(amount: F.Column) -> F.Column:
    return F.round(amount * F.col("fee_rate"), 2).cast(DEC)


def _line(df: DataFrame, seed: int, kind, **cols) -> DataFrame:
    """A settlement line of the internal shape; cols override the item's own values."""
    gl = F.col("gl_code")
    record = (F.when(gl == "2300", F.lit("PAY")).when(gl.isin("2310", "2350"), F.lit("CREDIT"))
              .when(gl == "2320", F.lit("SALE")).when(gl == "2330", F.lit("WDL")).otherwise(F.lit("BILL")))
    kind_c = kind if isinstance(kind, F.Column) else F.lit(kind)
    base = {
        "stl_line_id": _line_id(seed, F.col("source_id"), kind_c), "kind": kind_c,
        "settle_date": F.col("expected_date"), "cycle": F.col("expected_cycle"), "batch_id": F.col("expected_batch"),
        "ext_ref": F.col("ext_ref"), "amount": F.col("amount").cast(DEC), "txn_date": F.col("txn_date"),
        "txn_ts": F.col("txn_ts"), "record_type": record,
    }
    base.update(cols)
    if "fee_amount" not in cols:
        base["fee_amount"] = _fee(base["amount"])
    keep = ["source_id", "journal_id", "gl_code", "network", "counterparty", "channel", "account_id", "mcc",
            "break_type", "u_noise", "u_noise_kind"]
    return df.select(*keep, *[c.alias(k) for k, c in base.items()])


def build(spark: SparkSession, src: dict[str, DataFrame], as_of: date, run_id: str, card_account: DataFrame,
          onus_vpa_account: DataFrame, legs: DataFrame, since: date | None = None) -> dict[str, DataFrame]:
    """since (incremental): only the rows dated after it, from the items of the lookback window."""
    s = config.settings()
    st, seed = s["settlement"], int(s["generator"]["seed"])
    if since is not None:
        start = F.lit(incremental.window_start(since, incremental.settlement_window_days()))
        src = {**src, "spend_event": src["spend_event"].where(F.col("txn_date") >= start)}
        legs = legs.where(F.col("value_date") >= start)
    it = assign_breaks(items(spark, src, as_of, card_account, onus_vpa_account, legs)).cache()
    bt = F.col("break_type")

    # timing and amount mismatch alter the item's own line
    lag = int(st["timing_lag_days_min"]) + F.floor(
        F.col("u_time") * (int(st["timing_lag_days_max"]) - int(st["timing_lag_days_min"]) + 1)).cast("int")
    t_date = F.date_add("txn_date", lag)
    sub = F.floor(F.col("u_sub") * 3).cast("int")
    offset = ((F.lit(1) + F.floor(F.col("u_amt") * 100)) / 100).cast(DEC)
    up = (F.floor(F.col("u_amt") * 1000) % 2 == 0) | (F.col("amount") <= offset)
    pmin, pmax = float(st["mismatch_partial_min"]), float(st["mismatch_partial_max"])
    fee = F.greatest(F.round(F.col("amount") * float(st["mismatch_fee_pct"]), 2), F.lit(0.01))
    mismatched = (F.when(sub == 0, F.when(up, F.col("amount") + offset).otherwise(F.col("amount") - offset))
                  .when(sub == 1, F.col("amount") - fee)
                  .otherwise(F.round(F.col("amount") * (pmin + F.col("u_amt") * (pmax - pmin)), 2))).cast(DEC)
    timing = bt == "TIMING"
    main_src = it.where(bt.isNull() | ~bt.isin("MISSING_IN_SETTLEMENT", "ONE_TO_MANY"))
    main = _line(main_src, seed, "main",
                 settle_date=F.when(timing, t_date).otherwise(F.col("expected_date")),
                 batch_id=F.when(timing, recon.batch_id("gl_code", t_date, F.col("expected_cycle"), "network"))
                 .otherwise(F.col("expected_batch")),
                 amount=F.when(bt == "AMOUNT_MISMATCH", mismatched).otherwise(F.col("amount").cast(DEC)))
    dup = _line(it.where(bt == "DUPLICATE"), seed, "dup")

    # one-to-many: drawn items sharing an expected batch and counterparty settle as one line,
    # a lone item (or a card, whose file has no counterparty) splits into 2 .. split_lines_max lines
    o2m = it.where(bt == "ONE_TO_MANY")
    gkey = ["gl_code", "expected_batch", "counterparty"]
    o2m = o2m.withColumn("_g", F.when(F.col("counterparty").isNotNull() & (F.col("gl_code") != "2320"),
                                      F.count("*").over(Window.partitionBy(*gkey))).otherwise(F.lit(1)))
    combined_items = o2m.where("_g >= 2").withColumn(
        "group_line", _line_id(seed, F.lit("grp"), *[F.col(c) for c in gkey]))
    first = Window.partitionBy("group_line").orderBy("txn_ts", "source_id")
    combined = (combined_items.withColumn("_rn", F.row_number().over(first))
                .withColumn("_sum", F.sum("amount").over(Window.partitionBy("group_line")))
                .withColumn("_fee", F.sum(_fee(F.col("amount"))).over(Window.partitionBy("group_line")))
                .where("_rn = 1"))
    combined = _line(combined, seed, "grp", stl_line_id=F.col("group_line"),
                     ext_ref=_fresh_ref(seed, F.col("group_line")), amount=F.col("_sum").cast(DEC),
                     fee_amount=F.col("_fee").cast(DEC))
    n_split = F.lit(2) + F.floor(F.col("u_sub") * (int(st["split_lines_max"]) - 1)).cast("int")
    paise = sources.to_paise("amount")
    p1 = F.floor(paise * (0.2 + 0.6 * F.col("u_amt"))).cast("long")
    p2 = F.floor((paise - p1) * (0.2 + 0.6 * F.col("u_time"))).cast("long")
    part = (F.when(F.col("_k") == 1, p1)
            .when((F.col("_k") == 2) & (F.col("_n") == 3), p2)
            .when(F.col("_k") == 2, paise - p1)
            .otherwise(paise - p1 - p2))
    split_items = o2m.where("_g < 2").withColumn("_n", n_split)
    split = _line(split_items.withColumn("_k", F.explode(F.sequence(F.lit(1), F.col("_n")))), seed,
                  F.concat(F.lit("s"), F.col("_k").cast("string")), amount=sources.from_paise(part))

    # UPI reversals (R15): two-sided, deemed (NPCI only) or timeout (ledger only)
    two, deemed = float(st["reversal_two_sided_share"]), float(st["reversal_deemed_share"])
    rev = it.where(bt == "REVERSAL").withColumn(
        "rev_kind", F.when(F.col("u_sub") < two, F.lit("two_sided"))
        .when(F.col("u_sub") < two + deemed, F.lit("deemed")).otherwise(F.lit("timeout")))
    rev = rev.withColumn("rev_ts", F.col("txn_ts") + F.make_dt_interval(
        F.lit(0), F.lit(0), (F.lit(30) + F.floor(F.col("u_time") * (int(st["reversal_lag_minutes_max"]) - 30)))
        .cast("int"), F.lit(0))).withColumn("rev_date", F.to_date("rev_ts"))
    rd, rc, rb = recon.expected_settlement("gl_code", "rev_ts", "network")
    rev_line = _line(rev.where(F.col("rev_kind") != "timeout"), seed, "rev", settle_date=rd, cycle=rc, batch_id=rb,
                     amount=-F.col("amount").cast(DEC), txn_date=F.col("rev_date"), txn_ts=F.col("rev_ts"),
                     record_type=F.lit("REVERSAL"))

    # chargebacks (card only): customer credited on the chargeback date, recovery 1 .. n days later
    cmin, cmax = int(st["chargeback_days_min"]), int(st["chargeback_days_max"])
    cb_days = (cmin + F.floor(F.col("u_time") * (cmax - cmin + 1))).cast("int")
    cb = (it.where(bt == "CHARGEBACK")
          .withColumn("cb_date", F.date_add("txn_date", cb_days))
          .withColumn("cb_ts", F.col("cb_date").cast("timestamp") + F.make_dt_interval(
              F.lit(0), (F.lit(10) + F.floor(F.col("u_sub") * 8)).cast("int"), F.floor(F.col("u_amt") * 60).cast("int"),
              F.lit(0)))
          .withColumn("rec_date", F.date_add("cb_date", (F.lit(1) + F.floor(
              F.col("u_amt") * int(st["chargeback_recovery_days_max"]))).cast("int"))))
    cb_line = _line(cb, seed, "cb", settle_date=F.col("rec_date"), cycle=F.lit(None).cast("int"),
                    batch_id=recon.batch_id("gl_code", F.col("rec_date"), F.lit(None).cast("int"), "network"),
                    amount=-F.col("amount").cast(DEC), txn_date=F.col("cb_date"), txn_ts=F.col("cb_ts"),
                    record_type=F.lit("CHARGEBACK"))

    # missing in ledger: a settlement-only clone with a fresh reference
    mil = _line(it.where(F.col("u_mil") < float(s["breaks"]["missing_in_ledger_rate"])), seed, "mil",
                ext_ref=_fresh_ref(seed, F.col("source_id")))

    lines = reduce(DataFrame.unionByName, [main, dup, combined, split, rev_line, cb_line, mil])
    # reference noise on the item's own reference (main, duplicate and split lines)
    noisy = (F.col("u_noise") < float(s["breaks"]["reference_noise_rate"])) & (
        F.col("kind").isin("main", "dup") | F.col("kind").startswith("s"))
    nk = F.floor(F.col("u_noise_kind") * len(NOISE)).cast("int")
    ref = F.col("ext_ref")
    noised = (F.when(nk == 0, F.concat(F.lit("000"), ref)).when(nk == 1, F.substring(ref, 1, 10))
              .when(nk == 2, F.lower(ref))
              .otherwise(F.concat(F.substring(ref, 1, 4), F.lit("-"), F.substring(ref, 5, 64))))
    lines = (lines.withColumn("noise", F.when(noisy, F.element_at(F.array(*[F.lit(n) for n in NOISE]), nk + 1)))
             .withColumn("ext_ref", F.when(noisy, noised).otherwise(ref))).cache()

    settlement_line = _settlement_line(lines, as_of, run_id)
    frames = {"settlement_line": settlement_line, **_files(settlement_line, lines, as_of)}
    frames["generated_leg"] = _legs(rev, cb, as_of, run_id)
    frames["break_truth"] = _truth(it, lines, rev, cb, combined_items, split_items, as_of, run_id)
    if since is not None:
        frames = {k: df.where(F.col(WINDOW[k]) > F.lit(since)) for k, df in frames.items()}
    return frames


def _settlement_line(lines: DataFrame, as_of: date, run_id: str) -> DataFrame:
    vis = lines.where(F.col("settle_date") <= F.lit(as_of))
    w = Window.partitionBy("batch_id").orderBy("stl_line_id")
    return vis.select(
        "stl_line_id", recon.file_of().alias("stl_file"), F.col("batch_id").alias("file_id"),
        F.row_number().over(w).alias("line_no"), "settle_date", "txn_date", "ext_ref",
        recon.ref_norm("ext_ref").alias("ext_ref_norm"), "record_type", "amount", "fee_amount",
        (F.col("amount") - F.col("fee_amount")).cast(DEC).alias("net_amount"), "gl_code", "channel", "network",
        "cycle", "batch_id", "counterparty", F.lit(run_id).alias("run_id"))


def _files(sl: DataFrame, lines: DataFrame, as_of: date) -> dict[str, DataFrame]:
    """The five raw files: unsigned amounts, the direction in record_type."""
    x = sl.join(lines.select("stl_line_id", "txn_ts", "account_id", "mcc"), "stl_line_id")
    ingested = F.col("settle_date").cast("timestamp") + F.expr("INTERVAL 23 HOURS 55 MINUTES")
    amt = F.abs("amount").cast(DEC)
    handle = F.concat(F.lower(F.coalesce("account_id", F.lit("unknown"))), F.lit(config.settings()["generator"]
                                                                               ["onus_handle"]))
    out = (F.col("gl_code") == "2300")
    common = [F.col("file_id"), "line_no", "settle_date"]
    return {
        "stl_npci_upi": x.where(F.col("stl_file") == "npci_upi").select(
            *common, "cycle", F.col("ext_ref").alias("rrn"), "txn_ts",
            F.when(out, F.lit("OUT")).otherwise(F.lit("IN")).alias("direction"), F.col("record_type").alias("txn_type"),
            amt.alias("amount"), F.lit("00").alias("response_code"),
            F.when(out, handle).otherwise(F.col("counterparty")).alias("payer_handle"),
            F.when(out, F.col("counterparty")).otherwise(handle).alias("payee_handle"), ingested.alias("ingested_at")),
        "stl_card_network": x.where(F.col("stl_file") == "card_network").select(
            *common[:2], "network", "settle_date", "batch_id", F.col("ext_ref").alias("arn"), "record_type", "txn_date",
            amt.alias("amount"), F.abs("fee_amount").cast(DEC).alias("interchange"),
            F.abs("net_amount").cast(DEC).alias("net_amount"), "mcc", ingested.alias("ingested_at")),
        "stl_atm_switch": x.where(F.col("stl_file") == "atm_switch").select(
            *common, "cycle", F.col("ext_ref").alias("rrn"), F.col("counterparty").alias("atm_id"), "txn_ts",
            "record_type", amt.alias("amount"), ingested.alias("ingested_at")),
        "stl_bbps": x.where(F.col("stl_file") == "bbps").select(
            *common, "batch_id", F.col("ext_ref").alias("utr"), F.col("counterparty").alias("biller_name"), "txn_date",
            amt.alias("amount"), ingested.alias("ingested_at")),
        "stl_neft_inward": x.where(F.col("stl_file") == "neft_inward").select(
            *common, "batch_id", F.col("ext_ref").alias("utr"), F.col("account_id").alias("beneficiary_account"),
            F.col("counterparty").alias("remitter_name"), F.col("txn_date").alias("value_date"), amt.alias("amount"),
            ingested.alias("ingested_at")),
    }


def _legs(rev: DataFrame, cb: DataFrame, as_of: date, run_id: str) -> DataFrame:
    null_s = F.lit(None).cast("string")

    def shape(df, prefix, leg_type, value_date, ts, account, card):
        return df.select(
            F.concat(F.lit(prefix + "|"), "source_id").alias("leg_id"), leg_type.alias("leg_type"),
            account.alias("account_id"), card.alias("card_account_id"), "cif", value_date.alias("value_date"),
            ts.alias("txn_ts"), F.col("amount").cast(DEC).alias("amount"), F.lit(None).cast(DEC).alias("gst"),
            "ext_ref", "counterparty", null_s.alias("atm_id"), "network", null_s.alias("source_event_id"),
            null_s.alias("branch_code"), F.col("source_id").alias("orig_event_id"), null_s.alias("clearing_gl"),
            F.lit(None).cast("date").alias("effective_date"),
            F.lit(run_id).alias("run_id"))

    credit = F.coalesce(F.col("card_type") == "CREDIT", F.lit(False))     # the rule that posted the original
    out = shape(rev.where(F.col("rev_kind") != "deemed"), "RVL", F.lit("UPI_REVERSAL"), F.col("rev_date"),
                F.col("rev_ts"), F.col("account_id"), null_s).unionByName(
        shape(cb, "CBK", F.when(credit, F.lit("CHARGEBACK_CREDIT_CARD")).otherwise(F.lit("CHARGEBACK_DEBIT_CARD")),
              F.col("cb_date"), F.col("cb_ts"), F.when(credit, null_s).otherwise(F.col("account_id")),
              F.when(credit, F.col("card_account_id")).otherwise(null_s)))
    return out.where(F.col("value_date") <= F.lit(as_of))


def _truth(it: DataFrame, lines: DataFrame, rev: DataFrame, cb: DataFrame, combined_items: DataFrame,
           split_items: DataFrame, as_of: date, run_id: str) -> DataFrame:
    """A row per break; signed amounts in the settlement direction (subledger/recon.py)."""
    null_s, null_d = F.lit(None).cast("string"), F.lit(None).cast("date")
    ln = lines.select("source_id", "kind", "stl_line_id", F.col("ext_ref").alias("stl_ref"),
                      F.col("amount").alias("settled"), "settle_date", "noise")

    # the clearing line of a reversal / chargeback leg's journal (its rule's line on the item's GL)
    leg_line = {r["event_type"]: r["line_no"] for r in posting.rule_lines("posting")
                if r["event_type"] in recon.SETTLEMENT_LEG_TYPES and r["gl"] in recon.CLEARING}

    def row(df, btype, break_key, journal, stl, group, ledger_amt, settled, txn_date, settle_date, detail, known):
        line = (F.when(journal.startswith("P|RVL|"), F.lit(leg_line["UPI_REVERSAL"]))
                .when(journal.startswith("P|CBK|"), F.lit(leg_line["CHARGEBACK_DEBIT_CARD"]))
                .otherwise(F.col("line_no")))
        return df.select(F.concat_ws("|", F.lit(btype), *break_key).alias("break_id"), F.lit(btype).alias("break_type"),
                         recon.file_of().alias("stl_file"), journal.alias("journal_id"), stl.alias("stl_line_id"),
                         group.alias("group_id"), F.col("ext_ref"), ledger_amt.cast(DEC).alias("ledger_amount"),
                         settled.cast(DEC).alias("settled_amount"), txn_date.alias("txn_date"),
                         settle_date.alias("settle_date"), detail.alias("detail"), known.alias("known_on"),
                         F.col("gl_code"),
                         F.when(journal.isNotNull(), F.concat_ws("#", journal, line.cast("string"))).alias("item_id"))

    sid, jid, amt, td = F.col("source_id"), F.col("journal_id"), F.col("amount"), F.col("txn_date")
    main = it.join(ln.where(F.col("kind") == "main"), "source_id", "left")
    sub = F.floor(F.col("u_sub") * 3).cast("int")
    parts = [
        row(main.where(F.col("break_type") == "TIMING"), "TIMING", [sid], jid, F.col("stl_line_id"), null_s, amt,
            F.col("settled"), td, F.col("settle_date"),
            F.concat(F.lit("T+"), F.datediff("settle_date", "txn_date").cast("string")), td),
        row(it.where(F.col("break_type") == "MISSING_IN_SETTLEMENT"), "MISSING_IN_SETTLEMENT", [sid], jid, null_s,
            null_s, amt, F.lit(None), td, F.col("expected_date"), null_s, td),
        row(it.where(F.col("break_type") == "DUPLICATE").join(ln.where(F.col("kind") == "dup"), "source_id"),
            "DUPLICATE", [sid], jid, F.col("stl_line_id"), null_s, amt, F.col("settled"), td, F.col("settle_date"),
            null_s, F.col("settle_date")),
        row(main.where(F.col("break_type") == "AMOUNT_MISMATCH"), "AMOUNT_MISMATCH", [sid], jid, F.col("stl_line_id"),
            null_s, amt, F.col("settled"), td, F.col("settle_date"),
            F.element_at(F.array(F.lit("rounding"), F.lit("fee_netted"), F.lit("partial")), sub + 1), td),
        row(combined_items.join(ln.where(F.col("kind") == "grp").drop("source_id"),
                                F.col("group_line") == F.col("stl_line_id")),
            "ONE_TO_MANY", [sid], jid, F.col("stl_line_id"), F.col("group_line"), amt, F.col("settled"), td,
            F.col("settle_date"), F.concat(F.lit("many_to_one n="), F.col("_g").cast("string")), td),
        row(split_items.join(ln.where(F.col("kind").startswith("s")), "source_id"), "ONE_TO_MANY",
            [sid, F.col("kind")], jid, F.col("stl_line_id"), F.concat(F.lit("SPLIT|"), sid), amt, F.col("settled"), td,
            F.col("settle_date"), F.concat(F.lit("one_to_many n="), F.col("_n").cast("string")), td),
        row(it.join(ln.where(F.col("noise").isNotNull() & F.col("kind").isin("main", "s1")), "source_id"),
            "REFERENCE_NOISE", [sid], jid, F.col("stl_line_id"), null_s, amt, F.col("settled"), td,
            F.col("settle_date"), F.col("noise"), td),
        row(it.join(ln.where(F.col("kind") == "mil"), "source_id").withColumn("ext_ref", F.col("stl_ref")),
            "MISSING_IN_LEDGER", [sid], null_s, F.col("stl_line_id"), null_s, F.lit(None), F.col("settled"), td,
            F.col("settle_date"), F.concat(F.lit("clone of "), sid), F.col("settle_date")),
    ]
    rv = rev.join(ln.where(F.col("kind") == "rev").select("source_id", "stl_line_id", "settled", "settle_date"),
                  "source_id", "left")
    ledger_side = F.col("rev_kind") != "deemed"
    parts.append(row(rv, "REVERSAL", [sid], F.when(ledger_side, F.concat(F.lit("P|RVL|"), sid)),
                     F.col("stl_line_id"), null_s, F.when(ledger_side, -amt), F.col("settled"), F.col("rev_date"),
                     F.col("settle_date"), F.concat(F.col("rev_kind"), F.lit(" of "), sid),
                     F.when(ledger_side, F.col("rev_date")).otherwise(F.col("settle_date"))))
    cbl = cb.join(ln.where(F.col("kind") == "cb").select("source_id", "stl_line_id", "settled", "settle_date"),
                  "source_id")
    parts.append(row(cbl, "CHARGEBACK", [sid], F.concat(F.lit("P|CBK|"), sid), F.col("stl_line_id"), null_s, -amt,
                     F.col("settled"), F.col("cb_date"), F.col("settle_date"), F.concat(F.lit("of "), sid),
                     F.col("cb_date")))
    return (reduce(DataFrame.unionByName, parts).where(F.col("known_on") <= F.lit(as_of))
            .withColumn("run_id", F.lit(run_id)))


def high_water_marks(spark: SparkSession) -> dict:
    own = F.col("leg_type").isin(*recon.SETTLEMENT_LEG_TYPES)
    return {k: incremental.high_water(spark, k, col, own if k == "generated_leg" else None)
            for k, col in WINDOW.items()}


def run(spark: SparkSession, as_of: date | None, run_id: str | None, mode: str = "auto",
        run_date: date | None = None) -> dict:
    as_of, run_id = spark_io.resolve_run(spark, as_of, run_id)
    mode, since, reason = incremental.resolve(spark, mode, as_of, high_water_marks(spark), run_date)
    src = spark_io.read_sources(spark, spark_io.read_pins(spark, run_id))
    t = config.table
    frames = build(spark, src, as_of, run_id, spark.table(t("card_account")), spark.table(t("onus_vpa_account")),
                   spark.table(t("generated_leg")), since=since)
    if since is None:
        spark_io.write_table(spark, frames.pop("generated_leg"), "generated_leg",
                             delete_scope=recon.owned_legs("settlement"))
        for name, df in frames.items():
            spark_io.write_table(spark, df, name)
    else:
        for name, df in frames.items():
            incremental.write_window(spark, df, name, WINDOW[name], since,
                                     recon.owned_legs("settlement") if name == "generated_leg" else None)
    sl = spark.table(t("settlement_line"))
    sl.groupBy("stl_file", "record_type").agg(F.count("*").alias("lines"), F.sum("amount").alias("amount")).orderBy(
        "stl_file", "record_type").show(40, truncate=False)
    truth = spark.table(t("break_truth"))
    by_type = {r[0]: r[1] for r in truth.groupBy("break_type").count().collect()}
    legs = {r[0]: r[1] for r in spark.table(t("generated_leg")).where(
        F.col("leg_type").isin(*recon.SETTLEMENT_LEG_TYPES)).groupBy("leg_type").count().collect()}
    logger.info("run %s as of %s (%s, %s): %d settlement lines, breaks %s, legs %s", run_id, as_of, mode, reason,
                sl.count(), dict(sorted(by_type.items())), legs)
    return {"run_id": run_id, "as_of": as_of, "mode": mode, "since": since, "breaks": by_type, "legs": legs}


def main(argv=None, spark: SparkSession | None = None) -> dict:
    args = parse_args(argv)
    config.use_db_prefix(args.db_prefix)
    own = spark is None
    spark = spark or SparkSession.builder.appName("subl-generate-settlement").getOrCreate()
    try:
        return run(spark, date.fromisoformat(args.as_of) if args.as_of else None, args.run_id, args.mode,
                   date.fromisoformat(args.run_date) if args.run_date else None)
    finally:
        if own:
            spark.stop()


if __name__ == "__main__":
    main()
