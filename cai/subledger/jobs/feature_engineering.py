#!/usr/bin/env python3
"""
Sub-ledger CAI job 1 of 4 (Phase 5, R23): point-in-time candidates, features and labels.

Every break up to --as-of (a ledger item past its expected settlement date, a line past its
settle date, neither rule-matched by then) is scored as of its break date against the other
side's items open that day (subledger/features.py); the team's record labels the pairs
(subledger/labels.py). Nothing here reads the answer key.

Reads:   <prefix>_subl_silver.{journal_line, settlement_line},
         <prefix>_subl_gold.{recon_match_exact, recon_match, ops_resolution}
Writes:  artifacts/subledger/model/<as_of>/{pairs, breaks}.parquet, features.json

CAI job subl-feature-engineering (ci/cai_profiles.py, Spark add-on), or locally:
scripts/run_subl_local.py features.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from datetime import date
from pathlib import Path


def _repo_root() -> Path:
    try:
        return Path(__file__).resolve().parents[3]
    except NameError:
        return Path(os.getcwd())


ROOT = _repo_root()
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession  # noqa: E402

from subledger import cai_spark, features, labels, match_model, spark_io  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=os.environ.get("SUBL_AS_OF") or None)
    p.add_argument("--run-id", default=os.environ.get("SUBL_RUN_ID") or None)
    args, _ = p.parse_known_args(argv)
    return args


def run(spark: SparkSession, as_of: date | None, run_id: str | None) -> dict:
    as_of, run_id = spark_io.resolve_run(spark, as_of, run_id)
    spark_io.ship_package(spark)
    f = features.inputs(spark, as_of)
    cands, brk = features.build(f["journal_line"], f["settlement_line"], f["rule_matches"], f["ops_resolution"], as_of)
    pdf = labels.attach(cands, f["ops_resolution"]).toPandas()
    out = match_model.model_dir(as_of)
    out.mkdir(parents=True, exist_ok=True)
    pdf.to_parquet(out / "pairs.parquet", index=False)
    brk.toPandas().to_parquet(out / "breaks.parquet", index=False)
    meta = {"as_of": str(as_of), "run_id": run_id, "feature_hash": features.feature_hash(),
            "pairs": len(pdf), "breaks": int(pdf[["break_side", "item_id"]].drop_duplicates().shape[0]),
            "labelled": int(pdf["label"].notna().sum()), "positives": int((pdf["label"] == 1).sum())}
    (out / "features.json").write_text(json.dumps(meta, indent=2))
    logger.info("features as of %s: %s", as_of, meta)
    return meta


def main(argv=None, spark: SparkSession | None = None) -> dict:
    args = parse_args(argv)
    own = spark is None
    spark = spark or cai_spark.session("subl-feature-engineering")
    try:
        return run(spark, date.fromisoformat(args.as_of) if args.as_of else None, args.run_id)
    finally:
        if own:
            spark.stop()


if __name__ == "__main__":
    main()
