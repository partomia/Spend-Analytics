"""
Sub-ledger stage 7 - the match model's training and scoring sets (R44, Decision 64)

The point-in-time candidates and features of the match model, built here in Spark so the CAI jobs
stay pandas-only and no candidate pair is collected to a driver (subledger/training_set.py):
  - match_training_set: every break up to --as-of with its candidates and features (features.build),
    the team's labels (labels.attach) and its window (match_model.split_counts on the labelled and
    positive pairs per day). The train window keeps its labelled pairs only, validate and test every
    candidate; BREAK rows carry the test window's breaks for triage.
  - match_scoring_set: the candidates of reconcile_rules' as_of BREAKs (score date --as-of) and
    BREAK rows for the breaks at least triage.after_days old.
Both carry the two sides' raw external references (evaluation's clean-pair rule). No answer key.
Snapshots per as_of (R17).

Reads:   <prefix>_subl_silver.{journal_line, settlement_line},
         <prefix>_subl_gold.{recon_match, recon_match_exact, ops_resolution, break_queue}
Writes:  <prefix>_subl_gold.{match_training_set, match_scoring_set}

Usage:
  spark-submit build_training_set.py [--as-of YYYY-MM-DD] [--run-id ID]
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from subledger import config, features, spark_io, training_set  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

SNAPSHOTS = ("match_training_set", "match_scoring_set")


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=None, help="default: the as_of of --run-id, else the last txn_date")
    p.add_argument("--run-id", default=None)
    p.add_argument("--db-prefix", default=None, help="Spend's database prefix (default: config/subledger.yaml)")
    args, _ = p.parse_known_args(argv)
    return args


def build(spark, f: dict, bq, as_of: date, run_id: str) -> tuple[dict, dict]:
    """({table: rows}, the split) from features.inputs' frames f and reconcile_rules' queue bq."""
    jl, sl, rm, ops = f["journal_line"], f["settlement_line"], f["rule_matches"], f["ops_resolution"]
    tr, s = training_set.training(jl, sl, rm, ops, as_of)
    sc = training_set.scoring(jl, sl, rm, ops, bq.where(F.col("as_of") == F.lit(as_of)), as_of)
    return {"match_training_set": training_set.conformed(spark, tr, "match_training_set", as_of, run_id),
            "match_scoring_set": training_set.conformed(spark, sc, "match_scoring_set", as_of, run_id)}, s


def run(spark: SparkSession, as_of: date | None, run_id: str | None) -> dict:
    as_of, run_id = spark_io.resolve_run(spark, as_of, run_id)
    spark_io.ship_package(spark)
    frames, s = build(spark, features.inputs(spark, as_of), spark.table(config.table("break_queue")), as_of, run_id)
    for name in SNAPSHOTS:
        spark_io.write_snapshot(spark, frames[name], name, as_of)
    t = config.table
    counts = {}
    for name in SNAPSHOTS:
        rows = (spark.table(t(name)).where(F.col("as_of") == F.lit(as_of))
                .groupBy(*(["row_kind", "split_window"] if name == "match_training_set" else ["row_kind"])).count()
                .collect())
        counts[name] = {"/".join(str(v) for v in r[:-1]): r["count"] for r in rows}
    out = {"split": {k: str(v) if isinstance(v, date) else v for k, v in s.items()}, "rows": counts,
           "partition_sizes": {tb: spark_io.partition_sizes(spark, tb) for tb in SNAPSHOTS}}
    logger.info("run %s as of %s: %s", run_id, as_of, out)
    return {"run_id": run_id, "as_of": as_of, **out}


def main(argv=None, spark: SparkSession | None = None) -> dict:
    args = parse_args(argv)
    config.use_db_prefix(args.db_prefix)
    own = spark is None
    spark = spark or SparkSession.builder.appName("subl-build-training-set").getOrCreate()
    try:
        return run(spark, date.fromisoformat(args.as_of) if args.as_of else None, args.run_id)
    finally:
        if own:
            spark.stop()


if __name__ == "__main__":
    main()
