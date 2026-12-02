"""
Sub-ledger stage 6 - match candidates (docs/SUBLEDGER_PLAN.md, Phase 3)

For every open BREAK in break_queue as of --as-of (SUSPENSE items aside), the top-k open items of
the other side it could match (recon.top_k): same clearing GL and sign, and txn dates within
recon.candidate_window_days and amounts within one log-bucket (base recon.candidate_amount_base),
or the same normalised reference, or the same expected batch and counterparty (where a summed line
sits). Ranked by R3's suggestion, then an equal normalised reference, then the same batch and
counterparty, then the relative amount difference, then the day difference. The pairs and their
features (amount and day differences, reference Jaro-Winkler and edit distance, channel /
network / cycle / counterparty / batch agreement, and whether R3 suggested the pair: R18,
Decision 38) feed the Phase 5 model; the evaluation measures
how often the true counterpart is among them (the model's ceiling). Snapshots per as_of, like
reconcile_rules (R17).

Reads:   <prefix>_subl_silver.{journal_line, settlement_line}, <prefix>_subl_gold.break_queue
Writes:  <prefix>_subl_gold.{match_candidate, match_features}

Usage:
  spark-submit match_candidates.py [--as-of YYYY-MM-DD] [--run-id ID]
"""

from __future__ import annotations

import argparse
import logging
import math
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pandas as pd  # noqa: E402
from pyspark.sql import DataFrame, SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from subledger import config, recon, spark_io  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

SNAPSHOTS = ("match_candidate", "match_features")


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=None, help="default: the as_of of --run-id, else the last txn_date")
    p.add_argument("--run-id", default=None)
    args, _ = p.parse_known_args(argv)
    return args


@F.pandas_udf("double")
def _jaro_winkler(a: pd.Series, b: pd.Series) -> pd.Series:
    from subledger.recon import jaro_winkler
    return pd.Series([jaro_winkler(x, y) for x, y in zip(a, b)], dtype="float64")


def _bucket(amount: F.Column) -> F.Column:
    base = math.log(float(config.settings()["recon"]["candidate_amount_base"]))
    return F.floor(F.log(F.greatest(F.abs(amount), F.lit(0.01))) / base).cast("int")


def _clean_ref(col: str) -> F.Column:
    return F.regexp_replace(F.upper(F.col(col)), "[^A-Z0-9]", "")


def build(jl: DataFrame, sl: DataFrame, bq: DataFrame, as_of: date, run_id: str) -> dict[str, DataFrame]:
    r = config.settings()["recon"]
    k, window = int(r["top_k"]), int(r["candidate_window_days"])
    bq = bq.where(F.col("as_of") == F.lit(as_of))
    bq = bq.where(F.col("status") != "SUSPENSE")
    open_led = bq.where(F.col("item_side") == "LEDGER").select("item_id", F.col("status").alias("l_status"))
    open_stl = bq.where(F.col("item_side") == "SETTLEMENT").select(F.col("item_id").alias("stl_line_id"))
    led_items = recon.ledger_items(jl, as_of).join(open_led, "item_id").cache()
    stl_items = recon.settlement_items(sl, as_of).join(open_stl, "stl_line_id").cache()
    r3 = recon.r3_pairs(led_items, stl_items).select(F.col("item_id").alias("l_id"), "stl_line_id",
                                                     F.lit(1).alias("r3_suggested"))
    led = led_items.select(
        F.col("item_id").alias("l_id"), "journal_id", "line_no", "gl_code", F.col("ref_norm").alias("l_ref_norm"),
        _clean_ref("ext_ref").alias("l_ref"), F.col("amount").alias("l_amount"), F.col("txn_date").alias("l_date"),
        F.col("network").alias("l_network"), F.col("counterparty").alias("l_cp"), F.col("channel").alias("l_channel"),
        F.col("expected_cycle").alias("l_cycle"), F.col("expected_batch").alias("l_batch"), "l_status",
        F.signum("amount").alias("_sign"), _bucket(F.col("amount")).alias("_b"))
    batch_size = F.count("*").over(Window.partitionBy("batch_id"))
    stl = (recon.settlement_items(sl, as_of).withColumn("s_batch_size", batch_size)
           .join(stl_items.select("stl_line_id"), "stl_line_id").select(
               "stl_line_id", F.col("gl_code").alias("_g"), F.col("ext_ref_norm").alias("s_ref_norm"),
               _clean_ref("ext_ref").alias("s_ref"), F.col("amount").alias("s_amount"),
               F.col("txn_date").alias("s_date"),
               F.col("network").alias("s_network"), F.col("counterparty").alias("s_cp"),
               F.col("channel").alias("s_channel"), F.col("cycle").alias("s_cycle"), F.col("batch_id").alias("s_batch"),
               "s_batch_size", F.signum("amount").alias("_s_sign"), _bucket(F.col("amount")).alias("_s_b")))

    # blocking: the ledger side exploded over neighbouring buckets and dates, joined on equality
    blk = (led.withColumn("_jb", F.explode(F.sequence(F.col("_b") - 1, F.col("_b") + 1)))
           .withColumn("_jd", F.explode(F.sequence(F.date_sub("l_date", window), F.date_add("l_date", window)))))
    by_amount = blk.join(stl, (F.col("gl_code") == F.col("_g")) & (F.col("_sign") == F.col("_s_sign"))
                         & (F.col("_jb") == F.col("_s_b")) & (F.col("_jd") == F.col("s_date")))
    by_ref = led.join(stl, (F.col("gl_code") == F.col("_g")) & (F.col("l_ref_norm") == F.col("s_ref_norm"))
                      & (F.col("l_ref_norm") != ""))
    # a line summing several items of a batch and counterparty is far from each in amount
    same_batch = (F.col("l_batch") == F.col("s_batch")) & (F.col("l_cp") == F.col("s_cp"))
    by_batch = led.join(stl, (F.col("gl_code") == F.col("_g")) & (F.col("_sign") == F.col("_s_sign")) & same_batch)
    cols = [c for c in led.columns] + [c for c in stl.columns]
    pairs = (by_amount.select(*cols).unionByName(by_ref.select(*cols)).unionByName(by_batch.select(*cols))
             .dropDuplicates(["l_id", "stl_line_id"])
             .join(r3, ["l_id", "stl_line_id"], "left").withColumn("r3_suggested", F.coalesce("r3_suggested",
                                                                                              F.lit(0))))
    cost = (F.when(F.col("r3_suggested") == 1, F.lit(0.0)).otherwise(F.lit(2e6))
            + F.when(F.col("l_ref_norm") == F.col("s_ref_norm"), F.lit(0.0)).otherwise(F.lit(1e6))
            + F.when(F.coalesce(same_batch, F.lit(False)), F.lit(0.0)).otherwise(F.lit(5e5))
            + F.abs(F.col("l_amount") - F.col("s_amount")).cast("double")
            / F.greatest(F.abs(F.col("l_amount")).cast("double"), F.lit(1.0)) * 1e3
            + F.abs(F.datediff("s_date", "l_date")))
    pairs = pairs.withColumn("_cost", cost).cache()

    # top-k per open break, from each side
    lw = Window.partitionBy("l_id").orderBy("_cost", "stl_line_id")
    sw = Window.partitionBy("stl_line_id").orderBy("_cost", "l_id")
    from_led = (pairs.where(F.col("l_status") == "BREAK").withColumn("candidate_rank", F.row_number().over(lw))
                .where(F.col("candidate_rank") <= k).withColumn("item_side", F.lit("LEDGER"))
                .withColumn("item_id", F.col("l_id")))
    from_stl = (pairs.withColumn("candidate_rank", F.row_number().over(sw)).where(F.col("candidate_rank") <= k)
                .withColumn("item_side", F.lit("SETTLEMENT")).withColumn("item_id", F.col("stl_line_id")))
    top = from_led.unionByName(from_stl).withColumn(
        "candidate_id", F.sha2(F.concat_ws("|", "item_side", "l_id", "stl_line_id"), 256).substr(1, 24)).cache()

    cand = top.select("candidate_id", "item_id", "item_side", "journal_id", "line_no", "stl_line_id", "candidate_rank",
                      F.lit(as_of).alias("as_of"), F.lit(run_id).alias("run_id"))
    eq = lambda a, b: F.coalesce((F.col(a) == F.col(b)).cast("int"), F.lit(0))  # noqa: E731
    diff = (F.col("l_amount") - F.col("s_amount")).cast("double")
    feats = top.select(
        "candidate_id", F.lit(as_of).alias("as_of"), diff.alias("amount_diff"),
        (diff / F.greatest(F.abs(F.col("l_amount")).cast("double"), F.lit(0.01))).alias("amount_diff_pct"),
        F.datediff("s_date", "l_date").alias("day_diff"), _jaro_winkler("l_ref", "s_ref").alias("ref_jaro_winkler"),
        F.levenshtein("l_ref", "s_ref").alias("ref_edit_distance"), eq("l_channel", "s_channel").alias("same_channel"),
        eq("l_network", "s_network").alias("same_network"), eq("l_cycle", "s_cycle").alias("same_cycle"),
        eq("l_cp", "s_cp").alias("counterparty_match"), eq("l_batch", "s_batch").alias("in_same_batch"),
        F.col("s_batch_size").cast("int").alias("batch_size"), F.col("r3_suggested").cast("int"),
        F.lit(run_id).alias("run_id"))
    return {"match_candidate": cand, "match_features": feats}


def run(spark: SparkSession, as_of: date | None, run_id: str | None) -> dict:
    as_of, run_id = spark_io.resolve_run(spark, as_of, run_id)
    spark_io.ship_package(spark)
    t = config.table
    frames = build(spark.table(t("journal_line")), spark.table(t("settlement_line")), spark.table(t("break_queue")),
                   as_of, run_id)
    for name in SNAPSHOTS:
        spark_io.write_snapshot(spark, frames[name], name, as_of)
    mc = spark.table(t("match_candidate")).where(F.col("as_of") == F.lit(as_of))
    out = {"candidates": mc.count(), "items": mc.select("item_side", "item_id").distinct().count(),
           "partition_sizes": {tb: spark_io.partition_sizes(spark, tb) for tb in SNAPSHOTS}}
    logger.info("run %s as of %s: %s", run_id, as_of, out)
    return {"run_id": run_id, "as_of": as_of, **out}


def main(argv=None, spark: SparkSession | None = None) -> dict:
    args = parse_args(argv)
    own = spark is None
    spark = spark or SparkSession.builder.appName("subl-match-candidates").getOrCreate()
    try:
        return run(spark, date.fromisoformat(args.as_of) if args.as_of else None, args.run_id)
    finally:
        if own:
            spark.stop()


if __name__ == "__main__":
    main()
