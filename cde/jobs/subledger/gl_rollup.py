"""
Sub-ledger stage 4 - trial balance (docs/SUBLEDGER_PLAN.md, Phase 2)

Rolls journal_line up to trial_balance_daily: opening, debits, credits and closing per GL, sub key
(ATM, card network), branch and product for every day from the combination's first movement to
--as-of, DR positive (Decision 8). Every line carries a branch (Decision 29), so each branch's
trial balance nets to zero as the bank's does.

Reads:   <prefix>_subl_silver.journal_line, <prefix>_subl_ref.source_snapshot
Writes:  <prefix>_subl_gold.trial_balance_daily

Usage:
  spark-submit gl_rollup.py [--as-of YYYY-MM-DD] [--run-id ID]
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

from subledger import balances, config, spark_io  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=None, help="default: the as_of of --run-id, else the last txn_date")
    p.add_argument("--run-id", default=None)
    p.add_argument("--db-prefix", default=None, help="Spend's database prefix (default: config/subledger.yaml)")
    args, _ = p.parse_known_args(argv)
    return args


def run(spark: SparkSession, as_of: date | None, run_id: str | None) -> dict:
    as_of, run_id = spark_io.resolve_run(spark, as_of, run_id)
    t = config.table
    spark_io.write_table(spark, balances.trial_balance(spark.table(t("journal_line")), as_of, run_id),
                         "trial_balance_daily")
    tb = spark.table(t("trial_balance_daily")).where(F.col("balance_date") <= F.lit(as_of))
    n = tb.count()
    tb.where(F.col("balance_date") == F.lit(as_of)).groupBy("gl_code").agg(
        F.countDistinct("branch_code").alias("branches"), F.sum("closing_balance").alias("closing")
    ).orderBy("gl_code").show(40, truncate=False)
    logger.info("trial_balance_daily: %d rows as of %s (run %s)", n, as_of, run_id)
    return {"run_id": run_id, "as_of": as_of, "trial_balance_daily": n}


def main(argv=None, spark: SparkSession | None = None) -> dict:
    args = parse_args(argv)
    config.use_db_prefix(args.db_prefix)
    own = spark is None
    spark = spark or SparkSession.builder.appName("subl-gl-rollup").getOrCreate()
    try:
        return run(spark, date.fromisoformat(args.as_of) if args.as_of else None, args.run_id)
    finally:
        if own:
            spark.stop()


if __name__ == "__main__":
    main()
