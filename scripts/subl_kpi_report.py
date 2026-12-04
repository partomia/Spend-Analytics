#!/usr/bin/env python3
"""
The sub-ledger's headline KPIs for one as_of, the same way on the laptop and on the cluster, to
compare a cluster run with the local book (Phase 4b). Reads only; writes nothing (evaluation.run
would write an artifact file, which the CDE repository mount does not allow).

  rules close rate      evaluation.evaluate: breaks due by as_of that the rules closed (count, amount)
  rules precision       evaluation.evaluate: rule pairs the answer key confirms, per tier and in all
  suspense ageing       break_queue SUSPENSE items at as_of per bucket (days since the transfer)
  overdraft, insufficient funds   account_balance_daily: share of account-days, and of account-months
                        with at least one such day

Prints one line "KPI_REPORT {json}".

  python scripts/subl_kpi_report.py --local --as-of 2026-09-25
  spark-submit scripts/subl_kpi_report.py --db-prefix rsingh_spend_anl --as-of 2026-12-02   # CDE
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "scripts")]


def kpis(spark, as_of: date) -> dict:
    from pyspark.sql import functions as F

    from subledger import config, evaluation

    report = evaluation.evaluate(evaluation.frames(spark, as_of), as_of)
    t = config.table
    bq = spark.table(t("break_queue")).where(F.col("as_of") == F.lit(as_of))
    suspense = {r["ageing_bucket"]: {"items": r["n"], "amount": float(r["a"] or 0)} for r in
                bq.where(F.col("status") == "SUSPENSE").groupBy("ageing_bucket")
                .agg(F.count("*").alias("n"), F.sum("suspense_amount").alias("a")).collect()}
    n_susp = sum(v["items"] for v in suspense.values())
    bal = spark.table(t("account_balance_daily")).where(F.col("balance_date") <= F.lit(as_of))
    days = bal.agg(F.count("*").alias("n"), F.sum(F.col("overdrawn_flag").cast("int")).alias("od"),
                   F.sum(F.col("insufficient_funds_flag").cast("int")).alias("nsf")).first()
    months = (bal.groupBy("account_id", F.trunc("balance_date", "month").alias("m"))
              .agg(F.max(F.col("overdrawn_flag").cast("int")).alias("od"),
                   F.max(F.col("insufficient_funds_flag").cast("int")).alias("nsf"))
              .agg(F.count("*").alias("n"), F.sum("od").alias("od"), F.sum("nsf").alias("nsf")).first())
    queue = {f"{r[0]}": r[1] for r in bq.groupBy("status").count().collect()}
    return {
        "as_of": str(as_of),
        "close_rate": report["1_close_rate"]["overall"],
        "close_rate_linkable": report["1_close_rate"]["linkable_only"],
        "precision": report["2_precision"]["all"],
        "precision_by_tier": report["2_precision"]["by_tier"],
        "close_rate_guard": report["close_rate_guard"],
        "break_queue_status": queue,
        "suspense_by_bucket": suspense,
        "suspense_91_plus_share": round(suspense.get("91+", {}).get("items", 0) / n_susp, 4) if n_susp else None,
        "account_days": days["n"], "overdrawn_day_rate": round(days["od"] / days["n"], 5),
        "insufficient_day_rate": round(days["nsf"] / days["n"], 5),
        "account_months": months["n"], "overdrawn_month_rate": round(months["od"] / months["n"], 5),
        "insufficient_month_rate": round(months["nsf"] / months["n"], 5),
    }


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", required=True)
    p.add_argument("--db-prefix", default=None)
    p.add_argument("--local", action="store_true", help="the laptop's Iceberg warehouse (data/warehouse)")
    args, _ = p.parse_known_args(argv)
    from subledger import config
    config.use_db_prefix(args.db_prefix)
    if args.local:
        from run_cde_local import local_spark
        spark = local_spark(ROOT / "data" / "warehouse", "8g")
    else:
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.appName("subl-kpi-report").getOrCreate()
    out = kpis(spark, date.fromisoformat(args.as_of))
    print("KPI_REPORT " + json.dumps(out, default=str), flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
