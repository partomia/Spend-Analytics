#!/usr/bin/env python3
"""
Sub-ledger CAI job subl-register-champion (Phase 5b, after subl-model-evaluation): the gated
champion into the Cloudera AI Registry, the mechanism spend/registry.py uses for
spend-persona-registry.

The gate and the champion live in the in-project MLflow file store (subledger/tracking.py,
mlruns/subledger): evaluate_models registers a version there only on a PASS. The CAI Registry
registers a run of CAI's own experiment tracking, so this job copies the champion's params,
metrics and model into a run of the CAI experiment tracking.experiment (subledger) and
registers that run as registry.model_name. Idempotent: a champion already in the CAI Registry
(tag local_run_id) registers nothing. Nothing to register (no champion) is not an error.

Runs only on CAI (cmlapi.default_client and CAI's MLflow).
"""
from __future__ import annotations

import json
import logging
import os
import sys
from pathlib import Path


def _repo_root() -> Path:
    try:
        return Path(__file__).resolve().parents[3]
    except NameError:
        return Path(os.getcwd())


ROOT = _repo_root()
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import mlflow  # noqa: E402

from spend.registry import MODEL_PATH, _get, all_versions, find_model  # noqa: E402
from subledger import config, job_log, tracking  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

CAI_TRACKING_URI = mlflow.get_tracking_uri()   # CAI's experiment tracking, before tracking points at the file store


def registered_for(client, name: str, local_run_id: str):
    model = find_model(client, name)
    if model is None:
        return None
    for v in all_versions(client, _get(model, "model_id")):
        tags = _get(_get(v, "model_version_metadata") or {}, "tags") or _get(v, "tags") or []
        if any(_get(t, "key") == "local_run_id" and _get(t, "value") == local_run_id for t in tags):
            return v
    return None


def main() -> dict:
    import cmlapi

    model, champ = tracking.load_champion()
    if champ is None:
        logger.info("no gated champion in the project's file store: nothing to register")
        return {}
    local = mlflow.MlflowClient().get_run(champ["run_id"]).data
    name = config.settings()["registry"]["model_name"]
    client = cmlapi.default_client()
    have = registered_for(client, name, champ["run_id"])
    if have is not None:
        out = {"model_name": name, "number": _get(have, "number"), "already": True}
        logger.info("champion %s", json.dumps(out))
        return out

    mlflow.set_tracking_uri(CAI_TRACKING_URI)
    mlflow.set_registry_uri(CAI_TRACKING_URI)
    mlflow.set_experiment(config.settings()["tracking"]["experiment"])
    with mlflow.start_run(run_name=f"champion-{champ['as_of']}-v{champ['version']}") as run:
        mlflow.log_params({**local.params, "local_run_id": champ["run_id"], "local_version": champ["version"]})
        mlflow.log_metrics({k: float(v) for k, v in local.metrics.items()})
        mlflow.set_tags({k: v for k, v in local.tags.items() if k.startswith("gate_")})
        import mlflow.sklearn
        mlflow.sklearn.log_model(model, MODEL_PATH, serialization_format="cloudpickle")
        cai_run, experiment_id = run.info.run_id, run.info.experiment_id

    tags = {"local_run_id": champ["run_id"], "local_version": str(champ["version"]), "as_of": str(champ["as_of"]),
            "feature_hash": str(champ["feature_hash"]), "auto_threshold": str(champ["threshold"]),
            "suggest_threshold": str(champ["suggest_threshold"]), "noise_gap": str(champ["noise_gap"]),
            "gate_passed": local.tags.get("gate_passed", "")}
    created = client.create_registered_model({
        "project_id": os.environ.get("CDSW_PROJECT_ID", ""), "experiment_id": experiment_id, "run_id": cai_run,
        "model_path": MODEL_PATH, "model_name": name, "tags": [{"key": k, "value": v} for k, v in tags.items()],
        "description": "Sub-ledger match model (R23-R31): AUTO_MATCH / SUGGEST over candidate pairs",
        "notes": f"as_of {champ['as_of']}, local version {champ['version']}, gate passed", "visibility": "PRIVATE"})
    versions = all_versions(client, _get(created, "model_id"))
    new = max(versions, key=lambda v: _get(v, "number") or 0)
    out = {"model_name": name, "model_id": _get(created, "model_id"), "version_id": _get(new, "model_version_id"),
           "number": _get(new, "number"), "cai_run_id": cai_run, "experiment_id": experiment_id,
           "local_version": champ["version"], "as_of": str(champ["as_of"])}
    logger.info("registered %s", json.dumps(out))
    return out


if __name__ == "__main__":
    job_log.start("subl-register-champion")
    main()
