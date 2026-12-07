"""Point-in-time candidates and features of the match model (R23, Decision 44).

A break is a clearing item whose break date passes without a rule match dated on or before it:
a ledger item on its expected settlement date, a settlement line on its settle date. It is scored
as of that date, against the other side's items open that day: arrived by then (a ledger item's
posting date, a line's settle date), not rule-matched by then (matched_on > the day) and not taken
by a team action dated before it. Every input is dated, and nothing dated after the scoring date
enters a break's candidates or features (tests/subledger/test_jobs.py::test_point_in_time).

Blocking, ranking and features are match_candidates' (same GL and sign, amounts within one
log-bucket and txn dates within the window, or the same normalised reference, or the same
expected batch and counterparty), plus the candidate's rank, the break's candidate count, how long
the candidate has been open, the amount's size and R3's suggestion as a flag (key equal and unique
both ways among the day's break candidates), never an override.
"""

from __future__ import annotations

import functools
import math
from datetime import date, timedelta

import pandas as pd
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from subledger import config, recon
from subledger.feature_names import FEATURE_VERSION, FEATURES, feature_hash  # noqa: F401  (re-exported)

FAR = date(9999, 12, 31)
# a team action that takes an item off the open book (R19); claims and requests leave it open
TAKING = (*recon.OPS_MATCH_ACTIONS, recon.OPS_TRANSFER)


@functools.cache
def _jw_udf():
    @F.pandas_udf("double")
    def jw(a: pd.Series, b: pd.Series) -> pd.Series:
        return pd.Series([recon.jaro_winkler(x, y) for x, y in zip(a, b)], dtype="float64")
    return jw


def jaro_winkler_udf(a, b) -> F.Column:
    """Created on first use: a pandas UDF needs a live session (the pandas-only jobs import FEATURES)."""
    return _jw_udf()(a, b)


def bucket(amount: F.Column) -> F.Column:
    base = math.log(float(config.settings()["recon"]["candidate_amount_base"]))
    return F.floor(F.log(F.greatest(F.abs(amount), F.lit(0.01))) / base).cast("int")


def _item_id(df: DataFrame) -> F.Column:
    return F.concat_ws("#", "journal_id", F.col("line_no").cast("string"))


def first_dates(rule_matches: DataFrame, ops: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(id, closed_on, taken_on) per ledger item and per line: the first rule match (R1-R4) and
    the first team action taking it."""
    rm = rule_matches.where(F.col("rule_tier").isin(*recon.TIERS))
    tk = ops.where(F.col("action_type").isin(*TAKING))
    led = (rm.where(F.col("journal_id").isNotNull()).select(_item_id(rm).alias("id"), F.col("matched_on").alias("d"),
                                                            F.lit("c").alias("k"))
           .unionByName(tk.where(F.col("journal_id").isNotNull()).select(
               _item_id(tk).alias("id"), F.col("action_date").alias("d"), F.lit("t").alias("k"))))
    stl = (rm.where(F.col("stl_line_id").isNotNull()).select(F.col("stl_line_id").alias("id"),
                                                             F.col("matched_on").alias("d"), F.lit("c").alias("k"))
           .unionByName(tk.where(F.col("stl_line_id").isNotNull()).select(
               F.col("stl_line_id").alias("id"), F.col("action_date").alias("d"), F.lit("t").alias("k"))))

    def agg(df):
        return df.groupBy("id").agg(F.min(F.when(F.col("k") == "c", F.col("d"))).alias("closed_on"),
                                    F.min(F.when(F.col("k") == "t", F.col("d"))).alias("taken_on"))
    return agg(led), agg(stl)


def items(jl: DataFrame, sl: DataFrame, rule_matches: DataFrame, ops: DataFrame, as_of: date
          ) -> tuple[DataFrame, DataFrame]:
    """Both sides in one shape: id, gl_code, sign, bucket, refs, amount, txn_date, avail (arrived),
    break_on, network, counterparty, channel, cycle, batch, batch_size, record_type, closed_on, taken_on."""
    led_d, stl_d = first_dates(rule_matches, ops)
    li = recon.ledger_items(jl, as_of).where(~F.col("is_ops"))
    led = li.select(
        F.col("item_id").alias("id"), "gl_code", F.signum("amount").alias("sign"), bucket(F.col("amount")).alias("bkt"),
        "ref_norm", recon.clean_ref("ext_ref").alias("ref"), "amount", "txn_date", F.col("txn_date").alias("avail"),
        F.col("expected_date").alias("break_on"), "network", "counterparty", "channel",
        F.col("expected_cycle").alias("cycle"), F.col("expected_batch").alias("batch"),
        F.lit(None).cast("int").alias("batch_size"), F.lit(None).cast("string").alias("record_type")
    ).join(led_d, "id", "left")
    si = recon.settlement_items(sl, as_of)
    stl = si.select(
        F.col("stl_line_id").alias("id"), "gl_code", F.signum("amount").alias("sign"),
        bucket(F.col("amount")).alias("bkt"), F.col("ext_ref_norm").alias("ref_norm"),
        recon.clean_ref("ext_ref").alias("ref"), "amount", "txn_date", F.col("settle_date").alias("avail"),
        F.col("settle_date").alias("break_on"), "network", "counterparty", "channel", "cycle",
        F.col("batch_id").alias("batch"),
        F.count("*").over(Window.partitionBy("batch_id")).cast("int").alias("batch_size"), "record_type"
    ).join(stl_d, "id", "left")
    return led, stl


def breaks(x: DataFrame, as_of: date) -> DataFrame:
    """The items of one side that become breaks, with their scoring date."""
    return x.where((F.col("break_on") <= F.lit(as_of))
                   & (F.col("closed_on").isNull() | (F.col("closed_on") > F.col("break_on")))
                   & (F.col("taken_on").isNull() | (F.col("taken_on") >= F.col("break_on")))
                   ).withColumn("score_date", F.col("break_on"))


def pool(x: DataFrame, as_of: date) -> DataFrame:
    """The items with the days they are open, avail to open_end: arrived, not rule-matched yet, not
    taken before the day, and within pool_horizon_days of its txn date. One row per item: the
    blocking joins test the break's day against the span (one row per item and open day was ~727M
    rows on the cluster book, CDE run 1547)."""
    h = int(config.settings()["model"]["pool_horizon_days"])
    end = F.least(F.coalesce(F.date_sub("closed_on", 1), F.lit(FAR)), F.coalesce("taken_on", F.lit(FAR)),
                  F.date_add("txn_date", h), F.lit(as_of))
    return x.withColumn("open_end", end).where(F.col("open_end") >= F.col("avail"))


COLS = ["id", "gl_code", "sign", "bkt", "ref_norm", "ref", "amount", "txn_date", "avail", "network",
        "counterparty", "channel", "cycle", "batch", "batch_size"]


def _blocked(brk: DataFrame, pl: DataFrame) -> DataFrame:
    """Break x other-side items open on the break's day: b_* the break, o_* the candidate. The amount
    block joins on the exact txn date, the break side spread over its +-window days and buckets."""
    window = int(config.settings()["recon"]["candidate_window_days"])
    b = brk.select("score_date", *[F.col(c).alias(f"b_{c}") for c in COLS])
    o = pl.select(F.col("open_end").alias("_o_end"), *[F.col(c).alias(f"o_{c}") for c in COLS])
    day = ((F.col("b_gl_code") == F.col("o_gl_code")) & (F.col("o_avail") <= F.col("score_date"))
           & (F.col("score_date") <= F.col("_o_end")))
    by_amount = (b.withColumn("_jb", F.explode(F.sequence(F.col("b_bkt") - 1, F.col("b_bkt") + 1)))
                 .withColumn("_jt", F.explode(F.sequence(F.date_sub("b_txn_date", window),
                                                         F.date_add("b_txn_date", window))))
                 .join(o, day & (F.col("b_sign") == F.col("o_sign")) & (F.col("_jb") == F.col("o_bkt"))
                       & (F.col("_jt") == F.col("o_txn_date")))
                 .drop("_jb", "_jt"))
    by_ref = b.join(o, day & (F.col("b_ref_norm") == F.col("o_ref_norm")) & (F.col("b_ref_norm") != ""))
    by_batch = b.join(o, day & (F.col("b_sign") == F.col("o_sign")) & (F.col("b_batch") == F.col("o_batch"))
                      & (F.col("b_counterparty") == F.col("o_counterparty")))
    cols = by_ref.columns
    return (by_amount.select(*cols).unionByName(by_ref.select(*cols)).unionByName(by_batch.select(*cols))
            .dropDuplicates(["b_id", "o_id", "score_date"]).drop("_o_end"))


def candidates(led: DataFrame, stl: DataFrame, as_of: date, brk_led: DataFrame | None = None,
               brk_stl: DataFrame | None = None) -> DataFrame:
    """Top-k candidates of every break (or of the breaks given, with their score_date) and their
    features. One row per (break, candidate): pair_id, break_side, item_id, l_id, stl_line_id,
    score_date, gl_code, l_amount, s_amount, the FEATURES."""
    k = int(config.settings()["recon"]["top_k"])
    brk_led = breaks(led, as_of) if brk_led is None else brk_led
    brk_stl = breaks(stl, as_of) if brk_stl is None else brk_stl
    pool_s, pool_l = pool(stl, as_of), pool(led, as_of)

    def side(df, ledger_break):
        lpre, spre = ("b_", "o_") if ledger_break else ("o_", "b_")
        return df.select(F.lit("LEDGER" if ledger_break else "SETTLEMENT").alias("break_side"),
                         F.col("b_id").alias("item_id"), "score_date",
                         *[F.col(f"{lpre}{c}").alias(f"l_{c}") for c in COLS],
                         *[F.col(f"{spre}{c}").alias(f"s_{c}") for c in COLS])
    pairs = side(_blocked(brk_led, pool_s), True).unionByName(side(_blocked(brk_stl, pool_l), False))

    # R3's suggestion, unique both ways among the day's break candidates (a flag, R23)
    key = F.lit(True)
    for c in recon.R3_KEY:
        lc, sc = ("l_batch", "s_batch") if c == "batch" else (f"l_{c}", f"s_{c}")
        key = key & F.coalesce(F.col(lc).cast("string") == F.col(sc).cast("string"),
                               F.col(lc).isNull() & F.col(sc).isNull())
    brk_w = Window.partitionBy("break_side", "item_id")
    other = F.when(F.col("break_side") == "LEDGER", F.col("s_id")).otherwise(F.col("l_id"))
    cand_w = Window.partitionBy("break_side", "score_date", "_other")
    pairs = (pairs.withColumn("_k", key.cast("int")).withColumn("_other", other)
             .withColumn("r3_suggested", ((F.col("_k") == 1) & (F.sum("_k").over(brk_w) == 1)
                                          & (F.sum("_k").over(cand_w) == 1)).cast("int")))
    same_ref = F.coalesce((F.col("l_ref_norm") == F.col("s_ref_norm")) & (F.col("l_ref_norm") != ""), F.lit(False))
    same_batch = F.coalesce((F.col("l_batch") == F.col("s_batch")) & (F.col("l_counterparty") == F.col("s_counterparty")),
                            F.lit(False))
    cost = (F.when(F.col("r3_suggested") == 1, F.lit(0.0)).otherwise(F.lit(2e6))
            + F.when(same_ref, F.lit(0.0)).otherwise(F.lit(1e6))
            + F.when(same_batch, F.lit(0.0)).otherwise(F.lit(5e5))
            + F.abs(F.col("l_amount") - F.col("s_amount")).cast("double")
            / F.greatest(F.abs(F.col("l_amount")).cast("double"), F.lit(1.0)) * 1e3
            + F.abs(F.datediff("s_txn_date", "l_txn_date")))
    rank_w = brk_w.orderBy("_cost", "_other")
    top = (pairs.withColumn("_cost", cost).withColumn("candidate_rank", F.row_number().over(rank_w))
           .where(F.col("candidate_rank") <= k).withColumn("n_candidates", F.count("*").over(brk_w)))

    eq = lambda a, b: F.coalesce((F.col(a) == F.col(b)).cast("int"), F.lit(0))  # noqa: E731
    diff = (F.col("l_amount") - F.col("s_amount")).cast("double")
    pct = diff / F.greatest(F.abs(F.col("l_amount")).cast("double"), F.lit(0.01))
    other_avail = F.when(F.col("break_side") == "LEDGER", F.col("s_avail")).otherwise(F.col("l_avail"))
    return top.select(
        F.sha2(F.concat_ws("|", "break_side", "l_id", "s_id", F.col("score_date").cast("string")), 256)
        .substr(1, 24).alias("pair_id"),
        "break_side", "item_id", F.col("l_id"), F.col("s_id").alias("stl_line_id"), "score_date",
        F.col("l_gl_code").alias("gl_code"), F.col("l_amount").cast("double").alias("l_amount"),
        F.col("s_amount").cast("double").alias("s_amount"),
        diff.alias("amount_diff"), pct.alias("amount_diff_pct"), F.abs(pct).alias("abs_amount_diff_pct"),
        F.datediff("s_txn_date", "l_txn_date").alias("day_diff"),
        jaro_winkler_udf("l_ref", "s_ref").alias("ref_jaro_winkler"),
        F.levenshtein("l_ref", "s_ref").alias("ref_edit_distance"), same_ref.cast("int").alias("same_ref_norm"),
        eq("l_channel", "s_channel").alias("same_channel"), eq("l_network", "s_network").alias("same_network"),
        eq("l_cycle", "s_cycle").alias("same_cycle"), eq("l_counterparty", "s_counterparty").alias("counterparty_match"),
        eq("l_batch", "s_batch").alias("in_same_batch"), F.coalesce("s_batch_size", F.lit(0)).alias("batch_size"),
        "r3_suggested", "candidate_rank", F.col("n_candidates").cast("int"),
        F.datediff("score_date", other_avail).alias("days_open"),
        F.log10(F.greatest(F.abs(F.col("l_amount")).cast("double"), F.lit(1.0))).alias("log_amount"),
        (F.col("break_side") == "LEDGER").cast("int").alias("break_is_ledger"))


def inputs(spark, as_of: date) -> dict[str, DataFrame]:
    """The dated inputs as of as_of: journal and settlement lines, the rule matches (R1 from
    recon_match_exact, R2-R4 from the as_of snapshot, R22) and the team's actions."""
    t = config.table
    exact = spark.table(t("recon_match_exact")).where(F.col("matched_on") <= F.lit(as_of))
    snap = spark.table(t("recon_match")).where(F.col("as_of") == F.lit(as_of)).drop("as_of")
    return {"journal_line": spark.table(t("journal_line")), "settlement_line": spark.table(t("settlement_line")),
            "rule_matches": exact.unionByName(snap),
            "ops_resolution": spark.table(t("ops_resolution")).where(F.col("action_date") <= F.lit(as_of))}


TWIN_KEY = ["gl_code", "ref", "amount", "txn_date"]


def with_twin(b: DataFrame, stl: DataFrame, day: F.Column) -> DataFrame:
    """b (settlement items: id and TWIN_KEY) with has_twin: another line of the same GL, cleaned
    reference, amount and txn date arrived by day (a duplicate copy, R33)."""
    tw = stl.select(*TWIN_KEY, F.col("id").alias("_tid"), F.col("avail").alias("_tav"))
    hit = (b.select("id", *TWIN_KEY, day.alias("_day")).join(tw, TWIN_KEY)
           .where((F.col("_tid") != F.col("id")) & (F.col("_tav") <= F.col("_day")))
           .select("id").distinct().withColumn("has_twin", F.lit(True)))
    return b.join(hit, "id", "left").withColumn("has_twin", F.coalesce("has_twin", F.lit(False)))


def break_frame(led: DataFrame, stl: DataFrame, as_of: date) -> DataFrame:
    """One row per break, candidates or not, for triage (R26): its side, amount, record type,
    whether a settlement line has a twin by the triage date, and whether it is still open, untouched
    by the team, triage.after_days after its break date (known on that day; NULL while that day is
    after as_of)."""
    after = int(config.settings()["triage"]["after_days"])

    def side(x, name):
        tri = F.date_add("score_date", after)
        b = breaks(x, as_of)
        b = with_twin(b, x, tri) if name == "SETTLEMENT" else b.withColumn("has_twin", F.lit(False))
        still = (F.col("closed_on").isNull() | (F.col("closed_on") > tri)) & (
            F.col("taken_on").isNull() | (F.col("taken_on") > tri))
        return b.select(F.lit(name).alias("break_side"), F.col("id").alias("item_id"), "score_date", "gl_code",
                        F.col("amount").cast("double").alias("amount"), "record_type", "has_twin",
                        F.when(tri <= F.lit(as_of), still).alias("open_at_triage"))
    return side(led, "LEDGER").unionByName(side(stl, "SETTLEMENT"))


def cached(df: DataFrame, name: str) -> DataFrame:
    """The default stage: Spark's cache, which a lost executor's blocks recompute from the lineage."""
    return df.cache()


def in_days(df: DataFrame, start: date | None, end: date) -> DataFrame:
    """The rows whose score_date is in [start, end] (start None: from the first)."""
    keep = F.col("score_date") <= F.lit(end)
    return df.where(keep if start is None else keep & (F.col("score_date") >= F.lit(start)))


def chunk_candidates(led: DataFrame, stl: DataFrame, as_of: date, start: date | None, end: date) -> DataFrame:
    """candidates() of the breaks scored in [start, end] only. The pool keeps the items open on some
    day of the span, so a break's candidates are those of the one-shot build (R45)."""
    h = timedelta(days=int(config.settings()["model"]["pool_horizon_days"]))

    def near(x):   # an item leaves the pool pool_horizon_days after its txn date
        return x if start is None else x.where(F.col("txn_date") >= F.lit(start - h))

    return candidates(near(led), near(stl), as_of, in_days(breaks(led, as_of), start, end),
                      in_days(breaks(stl, as_of), start, end))


def build(jl: DataFrame, sl: DataFrame, rule_matches: DataFrame, ops: DataFrame, as_of: date,
          start: date | None = None, end: date | None = None, stage=cached) -> tuple[DataFrame, DataFrame]:
    """(the breaks scored in [start, end] (default: every break up to as_of) with their point-in-time
    candidates and features, the breaks). stage(df, name) keeps the items for both: the cache by
    default, a gold scratch table in the CDE job (R45; never localCheckpoint)."""
    led, stl = items(jl, sl, rule_matches, ops, as_of)
    led, stl = stage(led, "led"), stage(stl, "stl")
    end = as_of if end is None else min(end, as_of)
    return chunk_candidates(led, stl, as_of, start, end), in_days(break_frame(led, stl, as_of), start, end)
