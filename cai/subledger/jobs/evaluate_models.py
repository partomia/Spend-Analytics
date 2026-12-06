#!/usr/bin/env python3
"""
Sub-ledger CAI job 3 of 4 (Phase 5, R24, R27): the match model's gate against the answer key.

The only CAI job allowed to read subl_ref.break_truth (through subledger/evaluation.py,
tests/subledger/test_truth_isolation.py).
  - R30: the operating point on train_models' validation window (evaluation.operating_point): the
    precision-recall curves against the ops labels and the answer key (pr_curve.json, pr_curve.svg),
    the noise gap between them, the AUTO_MATCH and SUGGEST thresholds; written to the model's
    metadata (model.pkl, the MLflow run's params, the registered version's tags, subl_model_run);
  - R31, on the test window, per band: precision vs the truth with its Wilson 95% lower bound and
    false-match count, rules + AUTO_MATCH precision, the automation value (the team's confirmations
    matched or proposed first, median days saved), candidate coverage, recall per break type and
    file, triage macro F1; the Phase 5 rule (ops precision >= 0.997) on the same model beside it;
  - the gate (subledger/gate.py, spend.gate's form); a PASS registers the run's model in the local
    MLflow registry (the new champion), a FAIL keeps the previous one;
  - one row in subl_gold.subl_model_run with the PASS / FAIL detail.

Reads:   artifacts/subledger/model/<as_of>/ (train_models), subl_ref.break_truth and the recon tables
Writes:  <prefix>_subl_gold.subl_model_run, artifacts/subledger/model/<as_of>/{gate.json, pr_curve.json,
         pr_curve.svg, decisions.parquet, model.pkl (the thresholds)}

CAI job subl-model-evaluation (ci/cai_profiles.py, Spark add-on), or locally:
scripts/run_subl_local.py gate.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import pickle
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

from subledger import cai_spark, config, evaluation, features, gate, match_model, schema, spark_io, tracking  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=os.environ.get("SUBL_AS_OF") or None)
    p.add_argument("--run-id", default=os.environ.get("SUBL_RUN_ID") or None)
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
    scored = _dates(pd.read_parquet(folder / "scored.parquet"))
    pairs = scored[scored["window"] == "test"]
    val = scored[scored["window"] == "validate"]
    breaks = _dates(pd.read_parquet(folder / "breaks.parquet"))
    breaks = breaks[breaks["score_date"] > val_end]
    tri = _dates(pd.read_parquet(folder / "triage.parquet"))
    window = (val_end + pd.Timedelta(days=1).to_pytimedelta(), as_of)

    # R30: the operating point on the validation window, against the answer key
    labels = evaluation.TruthLabels(spark, as_of)
    op = evaluation.operating_point(val, labels.label_pandas(val))
    (folder / "pr_curve.json").write_text(json.dumps(op, indent=2, default=str))
    evaluation.pr_curve_svg(op, folder / "pr_curve.svg")
    auto, sug = op["auto_threshold"], op["suggest_threshold"]

    # R31: the bands on the test window, and the Phase 5 rule on the same model
    sc = pairs["score"].to_numpy()
    parts = [match_model.decide_bands(pairs, sc, auto, sug)] if auto is not None else []
    parts.append(match_model.decide(pairs, sc, op["phase5"]["threshold"]).assign(band="PHASE5"))
    decisions = pd.concat(parts, ignore_index=True)
    decisions.to_parquet(folder / "decisions.parquet", index=False)
    kpis = evaluation.model_kpis(spark, as_of, window, decisions, pairs, breaks, tri, labels)
    lab = decisions[(decisions["band"] == "AUTO_MATCH") & decisions["label"].notna()]
    kpis.update({k: tr[k] for k in ("test_positives", "window_widened", "feature_hash")})
    kpis.update({
        "auto_threshold": auto, "suggest_threshold": sug, "noise_gap": op["noise_gap"],
        "operating_point_reason": op.get("reason"), "ops_target": op["ops_target"],
        "validate_auto": op["auto_point"], "validate_suggest": op["suggest_point"],
        "validate_suggest_band": op.get("suggest_band"), "validate_phase5": op["phase5"],
        "ops_precision_validate": (op["auto_point"] or {}).get("ops_precision"),
        "ops_precision_test": round(float((lab["label"] == 1).mean()), 6) if len(lab) else None,
        "phase5_threshold": op["phase5"]["threshold"], "phase5_test": kpis["bands"].get("PHASE5"),
        "min_auto_matches_for_lb": evaluation._lb_n(float(config.settings()["gate"]["auto_match_wilson_lb_min"])),
        "suggest_released": bool(config.settings()["model"]["operating_point"]["suggest_released"]),
    })
    champ = tracking.champion() if tracking.enabled() else None
    passed, lines = gate.evaluate(kpis, config.settings()["gate"], features.feature_hash())

    # the operating point is the model's metadata: the bundle, the run's params, the version's tags
    point = {"auto_threshold": auto, "suggest_threshold": sug, "noise_gap": op["noise_gap"]}
    with open(folder / "model.pkl", "rb") as fh:
        bundle = pickle.load(fh)
    with open(folder / "model.pkl", "wb") as fh:
        pickle.dump({**bundle, **point}, fh)
    version = None
    if tracking.enabled() and tr.get("mlflow_run_id"):
        tracking.log_operating_point(tr["mlflow_run_id"], point, [folder / "pr_curve.json", folder / "pr_curve.svg"])
        tracking.log_gate(tr["mlflow_run_id"], kpis, passed, lines)
        if passed and config.sample_fraction() < 1:
            logger.info("smoke run (sample %s): gate passed, nothing registered (R35)", config.sample_fraction())
        elif passed:
            version = tracking.register(tr["mlflow_run_id"], point)
    out = {"as_of": str(as_of), "run_id": run_id, "gate_passed": passed, "gate": lines, "kpis": kpis,
           "registered_version": version, "previous_champion": champ,
           "champion": version if version is not None else (champ or {}).get("version")}
    (folder / "gate.json").write_text(json.dumps(out, indent=2, default=str))

    n_breaks = len(breaks)
    s_band = kpis["bands"]["SUGGEST"]
    row = {
        "run_date": as_of, "run_id": run_id, "run_ts": datetime.now(timezone.utc).replace(tzinfo=None),
        "triggered_by": "local", "source_snapshot_json": (folder / "features.json").read_text(),
        "rules_version": None, "feature_hash": tr["feature_hash"], "n_journal_lines": None,
        "n_open_items": n_breaks, "rules_close_rate": None,
        "model_close_rate": round(kpis["model_matches"] / n_breaks, 6) if n_breaks else None,
        "match_threshold": auto, "auto_match_precision": kpis["model_precision"],
        "triage_macro_f1": kpis["triage_macro_f1"], "anomaly_precision_at_k": None, "wape_model": None,
        "wape_naive": None, "wape_ratio": None, "gate_passed": passed, "gate_detail": "\n".join(lines),
        "outputs_published": passed and config.sample_fraction() >= 1, "mlflow_run_id": tr.get("mlflow_run_id"),
        "duration_s": round(time.time() - started, 1),
        "model_version": version, "champion_version": out["champion"],
        "model_precision_wilson_lb": kpis["model_precision_wilson_lb"],
        "model_false_matches": kpis["model_false_matches"], "model_matches": kpis["model_matches"],
        "combined_precision": kpis["combined_precision"], "automation_share": kpis["automation_share"],
        "median_days_saved": kpis["median_days_saved"], "candidate_coverage": kpis["candidate_coverage"],
        "ops_precision_validate": kpis["ops_precision_validate"], "ops_precision_test": kpis["ops_precision_test"],
        "test_positives": tr["test_positives"], "test_window_from": window[0], "test_window_to": window[1],
        "suggest_threshold": sug, "noise_gap": op["noise_gap"], "suggest_matches": s_band["matches"],
        "suggest_precision": s_band["precision"], "suggest_share": s_band["share_of_manual"],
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
    spark = spark or cai_spark.session("subl-evaluate-models")
    try:
        return run(spark, date.fromisoformat(args.as_of) if args.as_of else None, args.run_id)
    finally:
        if own:
            spark.stop()


if __name__ == "__main__":
    main()
