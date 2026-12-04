"""
Sub-ledger stage 2 - journal (docs/SUBLEDGER_PLAN.md, Phase 1)

Posts every Spend event and every generated leg up to --as-of through config/posting_rules.yaml:
each source row gets the first rule that matches it (Decision 13) and becomes one balanced
posting journal ('P|' + event or leg id) with a line per rule line. Customer-side lines carry the
account (or card account) with its cif, product and branch; a party that does not resolve posts
to suspense 2900 (Decision 12). Every line carries rules_version, the content hash of the chart
and the rules. Each settlement batch and clearing GL of settlement_line is one settlement journal
('S|' + batch_id|gl, R12) booked with its rule's settlement lines in head office.

Reads the Spend sources at the snapshots generate_legs pinned for --run-id (default: the latest
run for --as-of), so both stages see the same data.

Reads:   <prefix>_subl_ref.{source_snapshot, card_account, onus_vpa_account},
         <prefix>_subl_bronze.generated_leg, <prefix>_subl_silver.settlement_line, the pinned Spend sources
Writes:  <prefix>_subl_ref.{gl_chart, posting_rules}, <prefix>_subl_silver.journal_line

Usage:
  spark-submit build_journal.py [--as-of YYYY-MM-DD] [--run-id ID]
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

from subledger import config, posting, recon, sources, spark_io  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=None, help="default: the as_of of --run-id, else the last txn_date")
    p.add_argument("--run-id", default=None)
    p.add_argument("--db-prefix", default=None, help="Spend's database prefix (default: config/subledger.yaml)")
    args, _ = p.parse_known_args(argv)
    return args


def build(spark: SparkSession, src: dict[str, DataFrame], as_of: date, run_id: str, card_account: DataFrame,
          onus_vpa_account: DataFrame, legs: DataFrame, settlement_line: DataFrame | None = None) -> DataFrame:
    accounts = sources.deposit_accounts(src["account"], as_of)
    parties = sources.party_dim(accounts, card_account)
    events = sources.posting_events(src, as_of, card_account, onus_vpa_account).unionByName(
        sources.leg_events(legs.where(F.col("value_date") <= F.lit(as_of))))
    lines = posting.journal_lines(spark, posting.classify(events), parties)
    if settlement_line is not None:
        lines = lines.unionByName(posting.journal_lines(spark, recon.settlement_events(settlement_line, as_of),
                                                        parties, leg="settlement"))
    return lines.withColumn("rules_version", F.lit(config.rules_version())).withColumn("run_id", F.lit(run_id))


def run(spark: SparkSession, as_of: date | None, run_id: str | None) -> dict:
    as_of, run_id = spark_io.resolve_run(spark, as_of, run_id)
    src = spark_io.read_sources(spark, spark_io.read_pins(spark, run_id))
    t = config.table
    sl = spark.table(t("settlement_line")) if spark.catalog.tableExists(t("settlement_line")) else None
    lines = build(spark, src, as_of, run_id, spark.table(t("card_account")), spark.table(t("onus_vpa_account")),
                  spark.table(t("generated_leg")), sl)
    for name, df in posting.ref_frames(spark).items():
        spark_io.write_table(spark, df, name)
    spark_io.write_table(spark, lines, "journal_line")

    jl = spark.table(t("journal_line"))
    summary = jl.agg(F.count("*").alias("lines"), F.countDistinct("journal_id").alias("journals"),
                     F.sum((F.col("gl_code") == config.posting_rules()["unresolved_gl"]).cast("int")).alias("suspense"),
                     F.sum("dr_amount").alias("dr"), F.sum("cr_amount").alias("cr")).first().asDict()
    jl.groupBy("event_type").agg(F.countDistinct("journal_id").alias("journals"), F.count("*").alias("lines"),
                                 F.sum("dr_amount").alias("dr")).orderBy("event_type").show(40, truncate=False)
    logger.info("run %s as of %s: %s", run_id, as_of, summary)
    return {"run_id": run_id, "as_of": as_of, **summary}


def main(argv=None, spark: SparkSession | None = None) -> dict:
    args = parse_args(argv)
    config.use_db_prefix(args.db_prefix)
    own = spark is None
    spark = spark or SparkSession.builder.appName("subl-build-journal").getOrCreate()
    try:
        return run(spark, date.fromisoformat(args.as_of) if args.as_of else None, args.run_id)
    finally:
        if own:
            spark.stop()


if __name__ == "__main__":
    main()
