"""
Sub-ledger pre-flight (R36, Decision 56): the DAG's first task, before any stage reads Spend.

For --run-id, or else the latest run of --as-of, fails fast when Spend no longer has a snapshot
that run pinned, naming each table@snapshot and the 7-day rule (spark_io.check_pins). An as_of
with no run yet has nothing pinned: then every Spend source must have a current snapshot, which
generate_legs pins next. Writes nothing.

Reads:   <prefix>_subl_ref.source_snapshot, the Spend sources' Iceberg metadata

Usage:
  spark-submit check_pins.py [--as-of YYYY-MM-DD] [--run-id ID] [--db-prefix P]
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

from subledger import config, spark_io  # noqa: E402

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
    if run_id is None:
        if as_of is None:
            as_of = spark.table(config.table("src_spend_event")).agg(F.max("txn_date")).first()[0]
        pinned = config.table("source_snapshot")
        if spark.catalog.tableExists(pinned) and spark.table(pinned).where(F.col("as_of") == F.lit(as_of)).limit(1).count():
            run_id = spark_io.latest_run_id(spark, as_of)
    if run_id is None:
        for key in spark_io.SOURCES:
            sid, ts = spark_io.current_snapshot(spark, config.table(key))
            logger.info("%s: current snapshot %d (%s)", config.table(key), sid, ts)
        logger.info("as of %s: no run pinned yet; %d sources have a current snapshot", as_of, len(spark_io.SOURCES))
        return {"as_of": as_of, "run_id": None, "checked": 0}
    pins = spark_io.read_pins(spark, run_id)
    spark_io.check_pins(spark, pins)
    logger.info("run %s: all %d pinned snapshots exist", run_id, len(pins))
    return {"as_of": as_of, "run_id": run_id, "checked": len(pins)}


def main(argv=None, spark: SparkSession | None = None) -> dict:
    args = parse_args(argv)
    config.use_db_prefix(args.db_prefix)
    own = spark is None
    spark = spark or SparkSession.builder.appName("subl-check-pins").getOrCreate()
    try:
        return run(spark, date.fromisoformat(args.as_of) if args.as_of else None, args.run_id)
    finally:
        if own:
            spark.stop()


if __name__ == "__main__":
    main()
