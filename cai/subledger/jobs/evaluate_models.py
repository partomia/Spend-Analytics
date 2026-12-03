#!/usr/bin/env python3
"""
Sub-ledger CAI job 3 of 4 (Phase 5, R24, R27): the match model's gate against the answer key.

The only CAI job allowed to read subl_ref.break_truth (through subledger/evaluation.py,
tests/subledger/test_truth_isolation.py). On the test window of train_models:
  - model precision vs the truth with its Wilson 95% lower bound and false-match count, rules +
    model precision, the automation value (the team's confirmations the model made first, median
    days saved), candidate coverage, recall per break type and file, triage macro F1;
  - the gate (subledger/gate.py, spend.gate's form); a PASS registers the run's model in the local
    MLflow registry (the new champion), a FAIL keeps the previous one;
  - one row in subl_gold.subl_model_run with the PASS / FAIL detail.

Reads:   artifacts/subledger/model/<as_of>/ (train_models), subl_ref.break_truth and the recon tables
Writes:  <prefix>_subl_gold.subl_model_run, artifacts/subledger/model/<as_of>/gate.json

Local only for now (scripts/run_subl_local.py gate); not deployed to CAI.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from datetime import date, datetime, timezone
from pathlib import Path


def _repo_root() -> Path:
    try:
        return Path(__file__).resolve().parents[3]
    except NameError:
        return Path(os.getcwd())


ROOT = _repo_root()
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pandas as pd  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from subledger import config, evaluation, features, gate, match_model, schema, spark_io, tracking  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=None)
    p.add_argument("--run-id", default=None)
    args, _ = p.parse_known_args(argv)
    return args


def _dates(df: pd.DataFrame) -> pd.DataFrame:
    df["score_date"] = pd.to_datetime(df["score_date"]).dt.date
    return df


def run(spark: SparkSession, as_of: date | None, run_id: str | None) -> dict:
    started = time.time()
    as_of, run_id = spark_io.resolve_run(spark, as_of, run_id)
    folder = match_model.model_dir(as_of)
    tr = json.loads((folder / "train.json").read_text())
    val_end = date.fromisoformat(tr["val_end"])
    test = lambda df: df[df["score_date"] > val_end]  # noqa: E731
    decisions = _dates(pd.read_parquet(folder / "decisions.parquet"))
    decisions = decisions[decisions["window"] == "test"]
    pairs = test(_dates(pd.read_parquet(folder / "scored.parquet")))
    breaks = test(_dates(pd.read_parquet(folder / "breaks.parquet")))
    tri = _dates(pd.read_parquet(folder / "triage.parquet"))
    window = (val_end + pd.Timedelta(days=1).to_pytimedelta(), as_of)

    kpis = evaluation.model_kpis(spark, as_of, window, decisions, pairs, breaks, tri)
    kpis.update({k: tr[k] for k in ("threshold", "test_positives", "window_widened", "feature_hash",
                                    "ops_precision_validate", "ops_precision_test")})
    champ = tracking.champion() if tracking.enabled() else None
    passed, lines = gate.evaluate(kpis, config.settings()["gate"], features.feature_hash())
    version = None
    if tracking.enabled() and tr.get("mlflow_run_id"):
        tracking.log_gate(tr["mlflow_run_id"], kpis, passed, lines)
        if passed:
            version = tracking.register(tr["mlflow_run_id"])
    out = {"as_of": str(as_of), "run_id": run_id, "gate_passed": passed, "gate": lines, "kpis": kpis,
           "registered_version": version, "previous_champion": champ,
           "champion": version if passed else (champ or {}).get("version")}
    (folder / "gate.json").write_text(json.dumps(out, indent=2, default=str))

    n_breaks = len(breaks)
    row = {
        "run_date": as_of, "run_id": run_id, "run_ts": datetime.now(timezone.utc).replace(tzinfo=None),
        "triggered_by": "local", "source_snapshot_json": (folder / "features.json").read_text(),
        "rules_version": None, "feature_hash": tr["feature_hash"], "n_journal_lines": None,
        "n_open_items": n_breaks, "rules_close_rate": None,
        "model_close_rate": round(kpis["model_matches"] / n_breaks, 6) if n_breaks else None,
        "match_threshold": float(tr["threshold"]), "auto_match_precision": kpis["model_precision"],
        "triage_macro_f1": kpis["triage_macro_f1"], "anomaly_precision_at_k": None, "wape_model": None,
        "wape_naive": None, "wape_ratio": None, "gate_passed": passed, "gate_detail": "\n".join(lines),
        "outputs_published": passed, "mlflow_run_id": tr.get("mlflow_run_id"),
        "duration_s": round(time.time() - started, 1),
        "model_version": version, "champion_version": out["champion"],
        "model_precision_wilson_lb": kpis["model_precision_wilson_lb"],
        "model_false_matches": kpis["model_false_matches"], "model_matches": kpis["model_matches"],
        "combined_precision": kpis["combined_precision"], "automation_share": kpis["automation_share"],
        "median_days_saved": kpis["median_days_saved"], "candidate_coverage": kpis["candidate_coverage"],
        "ops_precision_validate": tr["ops_precision_validate"], "ops_precision_test": tr["ops_precision_test"],
        "test_positives": tr["test_positives"], "test_window_from": window[0], "test_window_to": window[1],
        "kpis_json": json.dumps(kpis, default=str),
    }
    spark_io.write_table(spark, spark.createDataFrame([row], schema=schema.spark_ddl("subl_model_run")),
                         "subl_model_run", delete_missing=False)
    for line in lines:
        print(line, flush=True)
    logger.info("gate as of %s: %s", as_of, "PASS" if passed else "FAIL")
    return {**out, "ok": True}


def main(argv=None, spark: SparkSession | None = None) -> dict:
    args = parse_args(argv)
    own = spark is None
    spark = spark or SparkSession.builder.appName("subl-evaluate-models").getOrCreate()
    try:
        return run(spark, date.fromisoformat(args.as_of) if args.as_of else None, args.run_id)
    finally:
        if own:
            spark.stop()


if __name__ == "__main__":
    main()
