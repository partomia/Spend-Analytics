"""
Sub-ledger stage 3 - daily balances (docs/SUBLEDGER_PLAN.md, Phase 2)

Turns journal_line into dense daily balances (Decision 28): one row per deposit account per day
from max(opened_on, opening_date), one per credit-card account per day from max(issued_on,
opening_date), up to --as-of. Deposit balances are CR - DR (the customer's balance) with
insufficient_funds_flag (SA, SALARY, NRE) or overdrawn_flag (CA) on a negative close (R11);
card balances are DR - CR with the latest statement, minimum due and due date.

Reads:   <prefix>_subl_silver.journal_line, <prefix>_subl_ref.{source_snapshot, card_account},
         the pinned silver.account of --run-id
Writes:  <prefix>_subl_silver.{account_balance_daily, card_account_balance_daily}

Usage:
  spark-submit build_balances.py [--as-of YYYY-MM-DD] [--run-id ID]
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

from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from subledger import balances, config, sources, spark_io  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=None, help="default: the as_of of --run-id, else the last txn_date")
    p.add_argument("--run-id", default=None)
    p.add_argument("--db-prefix", default=None, help="Spend's database prefix (default: config/subledger.yaml)")
    args, _ = p.parse_known_args(argv)
    return args


def build(jl: DataFrame, account: DataFrame, card_account: DataFrame, as_of: date,
          run_id: str) -> dict[str, DataFrame]:
    return {"account_balance_daily": balances.account_daily(jl, sources.deposit_accounts(account, as_of), as_of,
                                                            run_id),
            "card_account_balance_daily": balances.card_daily(jl, card_account, as_of, run_id)}


def run(spark: SparkSession, as_of: date | None, run_id: str | None) -> dict:
    as_of, run_id = spark_io.resolve_run(spark, as_of, run_id)
    src = spark_io.read_sources(spark, spark_io.read_pins(spark, run_id))
    t = config.table
    frames = build(spark.table(t("journal_line")), src["account"], spark.table(t("card_account")), as_of, run_id)
    out = {"run_id": run_id, "as_of": as_of}
    for name, df in frames.items():
        spark_io.write_table(spark, df, name)
        tbl = spark.table(t(name)).where(F.col("balance_date") <= F.lit(as_of))
        out[name] = tbl.count()
        logger.info("%s: %d rows as of %s", name, out[name], as_of)
    abd = spark.table(t("account_balance_daily")).where(F.col("balance_date") <= F.lit(as_of))
    abd.groupBy("product").agg(F.count("*").alias("rows"), F.countDistinct("account_id").alias("accounts"),
                               F.sum(F.col("insufficient_funds_flag").cast("int")).alias("insufficient_funds_days"),
                               F.sum(F.col("overdrawn_flag").cast("int")).alias("overdrawn_days")
                               ).orderBy("product").show(truncate=False)
    return out


def main(argv=None, spark: SparkSession | None = None) -> dict:
    args = parse_args(argv)
    config.use_db_prefix(args.db_prefix)
    own = spark is None
    spark = spark or SparkSession.builder.appName("subl-build-balances").getOrCreate()
    try:
        return run(spark, date.fromisoformat(args.as_of) if args.as_of else None, args.run_id)
    finally:
        if own:
            spark.stop()


if __name__ == "__main__":
    main()
