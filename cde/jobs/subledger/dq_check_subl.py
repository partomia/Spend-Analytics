"""
Sub-ledger stage 7 - hard DQ checks (docs/SUBLEDGER_PLAN.md "Hard DQ checks", Phases 2-3)

Validates the journal, balances, trial balance and recon of --run-id with Great Expectations, the way
Spend's dq_check.py does (its Check and run_checks are imported): each check of
subledger/checks.py is a small derived frame and an expectation on one of its columns.

  1  every journal balances; the trial balance nets to zero each day
  -  each branch's trial balance nets to zero each day (R10)
  2  customer balances = control GL, per product per day
  3  every spend_event posted exactly once (count and amount by txn_date, no duplicates); original
     postings only (R15)
  -  every reversal / chargeback leg undoes exactly one posted original, none twice (R15)
  4  GL 2390 zero at every end of day, bank-wide
  5  clearing GL at as_of = open ledger - open settlement + matched differences, from the recon
     snapshot (R13), items transferred to suspense aside (R21)
  -  GL 2900 = the open items transferred to suspense, per suspense age bucket and in total (R21)
  6  balances = opening + cumulative journal (every row, dense days, a sample, the aggregate)
  7  overdraft incidence within dq.overdraft_min .. overdraft_max (R11)
  -  every ATM event resolves to exactly one atm_id (R7)
  -  suspense lines (warning, expected 0)

Reports (HO lines by event_type, inter-branch 2390 positions, overdraft by product before and
after reversals, pending items by file, the check 5 form) are recorded with severity info. Every
result is appended to subl_ref.dq_results; a failed critical or critical-provisional check exits
1, so the DAG stops.

Reads:   <prefix>_subl_silver.{journal_line, account_balance_daily, card_account_balance_daily},
         <prefix>_subl_gold.{trial_balance_daily, recon_match, break_queue},
         <prefix>_subl_bronze.generated_leg,
         <prefix>_subl_ref.{source_snapshot, card_account}, the pinned Spend sources of --run-id
Writes:  <prefix>_subl_ref.dq_results (append)

Usage:
  spark-submit dq_check_subl.py [--as-of YYYY-MM-DD] [--run-id ID] [--pipeline-run ID]
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date, datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
for p in (ROOT, ROOT / "cde" / "jobs"):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

import great_expectations as gx  # noqa: E402
import great_expectations.expectations as gxe  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from dq_check import Check, _snapshot_id, run_checks  # noqa: E402
from subledger import checks, config, schema, spark_io  # noqa: E402

logger = logging.getLogger("dq_check_subl")


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=None, help="default: the as_of of --run-id, else the last txn_date")
    p.add_argument("--run-id", default=None)
    p.add_argument("--db-prefix", default=None, help="Spend's database prefix (default: config/subledger.yaml)")
    p.add_argument("--pipeline-run", default=None, help="groups the stages of one DAG run (Airflow run_id)")
    args, _ = p.parse_known_args(argv)
    return args


def to_gx(specs: list[checks.Spec]) -> list[Check]:
    return [Check(s.table, s.frame, s.name,
                  gxe.ExpectColumnValuesToBeBetween(column=s.column, min_value=s.lo, max_value=s.hi), s.severity)
            for s in specs]


def inputs(spark: SparkSession, run_id: str) -> dict:
    t = config.table
    src = spark_io.read_sources(spark, spark_io.read_pins(spark, run_id))
    out = {name: spark.table(t(name)) for name in ("journal_line", "trial_balance_daily", "account_balance_daily",
                                                   "card_account_balance_daily", "generated_leg", "card_account",
                                                   "recon_match", "break_queue")}
    out.update(spend_event=src["spend_event"], atm_txn=src["atm_txn"], account=src["account"])
    return out


def write_results(spark: SparkSession, rows: list[dict]) -> None:
    table = config.table("dq_results")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {table.split('.')[0]}")
    df = spark_io.conform(spark.createDataFrame(rows, schema.spark_ddl("dq_results")), "dq_results")
    if spark.catalog.tableExists(table):
        df.writeTo(table).append()
    else:
        df.writeTo(table).using("iceberg").tableProperty("format-version", "2").create()


def run(spark: SparkSession, as_of: date | None, run_id: str | None, pipeline_run: str | None = None) -> list[dict]:
    as_of, run_id = spark_io.resolve_run(spark, as_of, run_id)
    t = inputs(spark, run_id)
    frames, specs = checks.hard_checks(t, as_of)
    frames = {k: v.cache() for k, v in frames.items()}
    logger.info("run %s as of %s: %d checks on %d frames", run_id, as_of, len(specs), len(frames))
    results = run_checks(frames, to_gx(specs))
    results += [{"expectation_type": "report", "column_name": None, "severity": checks.INFO, "success": True,
                 "unexpected_count": None, "unexpected_pct": None, "kwargs": None, **r}
                for r in checks.reports(t, as_of)]
    run_ts = datetime.now(timezone.utc).replace(tzinfo=None)
    snapshot = {name: _snapshot_id(spark, config.table(name)) for name in {r["table_name"] for r in results}}
    for r in results:
        r.update(pipeline_run=pipeline_run or f"manual-{run_ts:%Y%m%dT%H%M%S}", run_id=run_id, run_ts=run_ts,
                 as_of=as_of, layer=schema.LAYER[r["table_name"]], table_snapshot_id=snapshot.get(r["table_name"]),
                 gx_version=gx.__version__)
    write_results(spark, [{c: r.get(c) for c, _ in schema.TABLES["dq_results"]} for r in results])
    for f in frames.values():
        f.unpersist()

    for r in results:
        seen = r["observed_value"] if r["observed_value"] is not None else (
            f"{r['unexpected_count']} unexpected of {r['element_count']}")
        logger.info("%-4s %-20s %-27s %s: %s", "PASS" if r["success"] else "FAIL", r["severity"], r["table_name"],
                    r["check_name"], seen)
    failed = [r for r in results if not r["success"]]
    logger.info("dq: %d checks, %d failed (%d blocking); results in %s", len(results), len(failed),
                sum(r["severity"] in checks.BLOCKING for r in failed), config.table("dq_results"))
    return results


def blocking_failures(results: list[dict]) -> list[dict]:
    return [r for r in results if not r["success"] and r["severity"] in checks.BLOCKING]


def main(argv=None, spark: SparkSession | None = None) -> list[dict]:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    args = parse_args(argv)
    config.use_db_prefix(args.db_prefix)
    own = spark is None
    spark = spark or SparkSession.builder.appName("subl-dq-check").getOrCreate()
    try:
        results = run(spark, date.fromisoformat(args.as_of) if args.as_of else None, args.run_id, args.pipeline_run)
    finally:
        if own:
            spark.stop()
    bad = blocking_failures(results)
    if bad and own:
        for r in bad:
            logger.error("DATA QUALITY GATE FAILED: %s.%s: %s", r["table_name"], r["check_name"], r["observed_value"])
        sys.exit(1)
    return results


if __name__ == "__main__":
    main()
