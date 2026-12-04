"""
Sub-ledger stage 6 - reconciliation (docs/SUBLEDGER_PLAN.md, Phases 3 and 3.1)

Matches the clearing lines of journal_line against settlement_line as of --as-of with the rule
tiers of subledger/recon.py (R1 exact, R2 normalised or truncated reference, R3 unique attributes
as suggestions unless recon.r3_mode = auto, R4 sums), then applies the reconciliation team's
actions dated <= as_of from ops_resolution (tier OPS: confirmations, adjustments, write-offs and
aged-item transfers to suspense) on what the rules left open. Writes R1 pairs once to the
prefix-stable recon_match_exact and the as_of snapshot (R17, R22): recon_match (R2-R4 and OPS
groups) and break_queue (PENDING before its expected settlement, BREAK after, SUSPENSE once moved
to 2900). Rerunning an as_of replaces only that partition with the same rows; the snapshots keep
the last recon.retain_daily_as_of as_of dates and the month-ends.

Logs the groups per tier, breaks closed by a later file, pending items by file, the ageing and
suspense profiles, skipped team actions and the size of each as_of partition.

Reads:   <prefix>_subl_silver.{journal_line, settlement_line}, <prefix>_subl_gold.ops_resolution
Writes:  <prefix>_subl_gold.{recon_match_exact, recon_match, break_queue}

Usage:
  spark-submit reconcile_rules.py [--as-of YYYY-MM-DD] [--run-id ID]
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

from subledger import config, recon, spark_io  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

SNAPSHOTS = ("recon_match", "break_queue")


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=None, help="default: the as_of of --run-id, else the last txn_date")
    p.add_argument("--run-id", default=None)
    p.add_argument("--db-prefix", default=None, help="Spend's database prefix (default: config/subledger.yaml)")
    args, _ = p.parse_known_args(argv)
    return args


def build(jl: DataFrame, sl: DataFrame, as_of: date, run_id: str, ops: DataFrame | None = None) -> dict:
    """recon_match_exact, recon_match, break_queue, and 'skipped' (team actions not applied)."""
    led = recon.ledger_items(jl, as_of).cache()
    stl = recon.settlement_items(sl, as_of).cache()
    res = recon.match(led, stl, ops, as_of)
    exact, rest = recon.split_matches(recon.match_rows(res["pairs"], led, stl, as_of, run_id))
    return {"recon_match_exact": exact, "recon_match": rest,
            "break_queue": recon.break_queue(led, stl, res, as_of, run_id), "skipped": res["skipped"]}


def summary(spark: SparkSession, as_of: date) -> dict:
    t = config.table
    rm = spark.table(t("recon_match")).where(F.col("as_of") == F.lit(as_of))
    ex = spark.table(t("recon_match_exact")).where(F.col("matched_on") <= F.lit(as_of))
    bq = spark.table(t("break_queue")).where(F.col("as_of") == F.lit(as_of))
    both = rm.drop("as_of").unionByName(ex)
    tiers = {r[0]: r[1] for r in both.groupBy("rule_tier").agg(F.countDistinct("match_group_id")).collect()}
    late = both.where(F.col("late_days") > 0).select("match_group_id").distinct().count()
    status = {f"{r[0]}|{r[1]}": r[2] for r in bq.groupBy("status", "item_side").count().collect()}
    file_ = recon.file_of()
    pending = {r[0]: {"items": r[1], "amount": str(r[2])} for r in bq.where(F.col("status") == "PENDING")
               .groupBy(file_.alias("f")).agg(F.count("*"), F.sum("amount")).orderBy("f").collect()}
    ageing = {f"{r[0]}|{r[1]}": r[2] for r in bq.where(F.col("status") == "BREAK")
              .groupBy("item_side", "ageing_bucket").count().orderBy("item_side", "ageing_bucket").collect()}
    suspense = {r[0]: {"items": r[1], "amount": str(r[2])} for r in bq.where(F.col("status") == "SUSPENSE")
                .groupBy("ageing_bucket").agg(F.count("*"), F.sum("suspense_amount")).orderBy("ageing_bucket")
                .collect()}
    return {"groups_by_tier": dict(sorted(tiers.items())), "closed_by_later_file": late, "queue": status,
            "pending_by_file": pending, "breaks_by_ageing": ageing, "suspense_by_ageing": suspense,
            "partition_sizes": {tb: spark_io.partition_sizes(spark, tb) for tb in SNAPSHOTS}}


def run(spark: SparkSession, as_of: date | None, run_id: str | None) -> dict:
    as_of, run_id = spark_io.resolve_run(spark, as_of, run_id)
    t = config.table
    ops = spark.table(t("ops_resolution")) if spark.catalog.tableExists(t("ops_resolution")) else None
    frames = build(spark.table(t("journal_line")), spark.table(t("settlement_line")), as_of, run_id, ops)
    skipped = frames.pop("skipped").count()
    spark_io.write_table(spark, frames.pop("recon_match_exact"), "recon_match_exact",
                         delete_scope=f"t.matched_on <= DATE'{as_of}'")
    for name in SNAPSHOTS:
        spark_io.write_snapshot(spark, frames[name], name, as_of)
    out = summary(spark, as_of)
    out["ops_actions_skipped"] = skipped
    out["exact_rows"] = spark.table(t("recon_match_exact")).where(F.col("matched_on") <= F.lit(as_of)).count()
    logger.info("run %s as of %s: %s", run_id, as_of, out)
    return {"run_id": run_id, "as_of": as_of, **out}


def main(argv=None, spark: SparkSession | None = None) -> dict:
    args = parse_args(argv)
    config.use_db_prefix(args.db_prefix)
    own = spark is None
    spark = spark or SparkSession.builder.appName("subl-reconcile-rules").getOrCreate()
    try:
        return run(spark, date.fromisoformat(args.as_of) if args.as_of else None, args.run_id)
    finally:
        if own:
            spark.stop()


if __name__ == "__main__":
    main()
