"""
Sub-ledger stage 7 - the match model's training and scoring sets (R44, Decision 64; R45, Decision 65)

The point-in-time candidates and features of the match model, built here in Spark so the CAI jobs
stay pandas-only and no candidate pair is collected to a driver (subledger/training_set.py):
  - match_training_set: every candidate of every break with its features and both sides' raw
    references, no label, partitioned by break_month. A row depends only on data dated on or
    before its score date, so it is written once:
      --break-month YYYY-MM  (backfill) the breaks scored in that month (up to --as-of), one month
                             per run; overwrites the month's rows and writes nothing else.
      no --break-month       (nightly) the score dates after the table's latest, up to --as-of;
                             refuses a gap longer than a month (backfill by month instead), then
                             writes the two snapshots below.
  - match_training_labelled: the lookback's rows (training.lookback_months) with the team's labels as
    of --as-of, the train / validate / test windows (the train window keeps its labelled pairs
    only), and BREAK rows for the test window's breaks. What train_models and evaluate_models read.
  - match_scoring_set: the candidates of reconcile_rules' as_of BREAKs (score date --as-of) and
    BREAK rows for the breaks at least triage.after_days old.
No answer key. Intermediates go to gold scratch tables (spark_io.Scratch), dropped at the end, never
to localCheckpoint: a lost executor costs a task retry, not the run.

Reads:   <prefix>_subl_silver.{journal_line, settlement_line},
         <prefix>_subl_gold.{recon_match, recon_match_exact, ops_resolution, break_queue, match_training_set}
Writes:  <prefix>_subl_gold.{match_training_set, match_training_labelled, match_scoring_set}

Usage:
  spark-submit build_training_set.py --as-of YYYY-MM-DD --break-month YYYY-MM    # backfill one month
  spark-submit build_training_set.py [--as-of YYYY-MM-DD] [--run-id ID]          # nightly
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from subledger import config, features, spark_io, training_set  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

PIT = "match_training_set"
SNAPSHOTS = ("match_training_labelled", "match_scoring_set")
MAX_GAP_DAYS = 31


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=None, help="default: the as_of of --run-id, else the last txn_date")
    p.add_argument("--run-id", default=None)
    p.add_argument("--break-month", default=None, help="backfill: the yyyy-MM month of score dates to build")
    p.add_argument("--db-prefix", default=None, help="Spend's database prefix (default: config/subledger.yaml)")
    args, _ = p.parse_known_args(argv)
    return args


def inputs(spark, as_of: date) -> tuple:
    f = features.inputs(spark, as_of)
    return f["journal_line"], f["settlement_line"], f["rule_matches"], f["ops_resolution"]


def write_pit(spark, rows, as_of: date, run_id: str, scope: str) -> None:
    """MERGE the rows; the rows in scope the run no longer produces are deleted (idempotent)."""
    spark_io.write_table(spark, training_set.conformed(spark, rows, PIT, as_of, run_id), PIT, delete_scope=scope)


def latest_score_date(spark, as_of: date) -> date | None:
    t = config.table(PIT)
    if not spark.catalog.tableExists(t):
        return None
    return spark.table(t).where(F.col("score_date") <= F.lit(as_of)).agg(F.max("score_date")).first()[0]


def backfill(spark, as_of: date, run_id: str, month: str, stage) -> dict:
    start, end = training_set.month_span(month, as_of)
    if start > as_of:
        raise SystemExit(f"--break-month {month} starts after --as-of {as_of}")
    jl, sl, rm, ops = inputs(spark, as_of)
    write_pit(spark, training_set.pit(jl, sl, rm, ops, as_of, start, end, stage), as_of, run_id,
              f"t.break_month = '{month}'")
    n = spark.table(config.table(PIT)).where(F.col("break_month") == month)
    return {"break_month": month, "score_dates": [str(start), str(end)], "rows": n.count(),
            "breaks": n.select("break_side", "item_id").distinct().count()}


def nightly(spark, as_of: date, run_id: str, stage) -> dict:
    first = training_set.lookback_start(as_of)
    last = latest_score_date(spark, as_of)
    if last is None or (as_of - last).days > MAX_GAP_DAYS:
        raise SystemExit(f"{config.table(PIT)} ends {last}: backfill by --break-month "
                         f"({', '.join(training_set.months(max(first, last or first), as_of))}) first")
    jl, sl, rm, ops = inputs(spark, as_of)
    out = {"appended": None}
    if last < as_of:
        start = last + timedelta(days=1)
        write_pit(spark, training_set.pit(jl, sl, rm, ops, as_of, start, as_of, stage), as_of, run_id,
                  f"t.score_date >= DATE'{start}'")
        out["appended"] = [str(start), str(as_of)]
    t = spark.table(config.table(PIT))
    have = {r[0] for r in t.where(F.col("score_date") >= F.lit(first)).select("break_month").distinct().collect()}
    missing = [m for m in training_set.months(first, as_of) if m not in have]
    if missing:
        raise SystemExit(f"{config.table(PIT)} has no rows for {missing}: backfill them by --break-month first")
    rows, s = training_set.labelled(t, jl, sl, rm, ops, as_of, stage)
    sc = training_set.scoring(jl, sl, rm, ops, spark.table(config.table("break_queue"))
                              .where(F.col("as_of") == F.lit(as_of)), as_of, stage)
    for name, df in (("match_training_labelled", rows), ("match_scoring_set", sc)):
        spark_io.write_snapshot(spark, training_set.conformed(spark, df, name, as_of, run_id), name, as_of)
    counts = {}
    for name in SNAPSHOTS:
        g = (["row_kind", "split_window"] if name == "match_training_labelled" else ["row_kind"])
        rs = spark.table(config.table(name)).where(F.col("as_of") == F.lit(as_of)).groupBy(*g).count().collect()
        counts[name] = {"/".join(str(v) for v in r[:-1]): r["count"] for r in rs}
    return {**out, "lookback": [str(first), str(as_of)],
            "split": {k: str(v) if isinstance(v, date) else v for k, v in s.items()}, "rows": counts,
            "partition_sizes": {tb: spark_io.partition_sizes(spark, tb) for tb in SNAPSHOTS}}


def run(spark: SparkSession, as_of: date | None, run_id: str | None, month: str | None = None,
        stage=None) -> dict:
    as_of, run_id = spark_io.resolve_run(spark, as_of, run_id)
    spark_io.ship_package(spark)
    scratch = spark_io.Scratch(spark, "trainset", run_id) if stage is None else None
    try:
        out = (backfill(spark, as_of, run_id, month, stage or scratch) if month
               else nightly(spark, as_of, run_id, stage or scratch))
        out["pit_partitions"] = spark_io.partition_sizes(spark, PIT)
    finally:
        if scratch:
            scratch.drop()
    logger.info("run %s as of %s: %s", run_id, as_of, out)
    return {"run_id": run_id, "as_of": as_of, **out}


def main(argv=None, spark: SparkSession | None = None) -> dict:
    args = parse_args(argv)
    config.use_db_prefix(args.db_prefix)
    own = spark is None
    spark = spark or SparkSession.builder.appName("subl-build-training-set").getOrCreate()
    try:
        return run(spark, date.fromisoformat(args.as_of) if args.as_of else None, args.run_id, args.break_month)
    finally:
        if own:
            spark.stop()


if __name__ == "__main__":
    main()
