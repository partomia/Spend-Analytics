"""The gated champion into the Cloudera AI Registry (Phase 5b), shared by the CAI job
subl-register-champion and subl-model-evaluation --register.

The gate and the champion live in the in-project MLflow file store (subledger/tracking.py): evaluation
registers a version there only on a PASS. The CAI Registry registers a run of CAI's own experiment
tracking, so the champion's params, metrics and model are copied into a run of the CAI experiment
tracking.experiment and that run is registered as registry.model_name, tagged local_run_id (the file
store's run). Idempotent: a champion already registered (same local_run_id) registers nothing.

CAI_TRACKING_URI is read at import, before tracking points MLflow at the file store: import this
module before any tracking call in the same process.
"""
from __future__ import annotations

import json
import logging
import os

import mlflow

from subledger import config, tracking

logger = logging.getLogger(__name__)

CAI_TRACKING_URI = os.environ.get("MLFLOW_TRACKING_URI") or mlflow.get_tracking_uri()


def say(msg: str) -> None:
    print(f"register: {msg}", flush=True)
    logger.info(msg)


def preflight() -> list[str]:
    """What would stop a registration, before any work: empty when ready."""
    problems = []
    if not os.environ.get("CDSW_PROJECT_ID"):
        problems.append("not on CAI: CDSW_PROJECT_ID is not set")
    try:
        import cmlapi  # noqa: F401
    except ImportError as e:
        problems.append(f"cmlapi not importable ({e}): the CAI runtime provides it")
    if str(CAI_TRACKING_URI).startswith("file:"):
        problems.append(f"CAI experiment tracking URI is the file store ({CAI_TRACKING_URI}): "
                        "import subledger.cai_registry before any tracking call")
    s = config.settings()
    if not (s.get("registry") or {}).get("model_name"):
        problems.append("config registry.model_name is not set")
    if not (s.get("tracking") or {}).get("experiment"):
        problems.append("config tracking.experiment is not set")
    return problems


def registered_for(client, name: str, local_run_id: str):
    from spend.registry import _get, all_versions, find_model
    model = find_model(client, name)
    if model is None:
        return None
    for v in all_versions(client, _get(model, "model_id")):
        meta = _get(v, "model_version_metadata") or {}
        # CAI 2.1 stores no tags on a registered version: the run's params carry local_run_id
        params = _get(_get(meta, "mlflow_metadata") or {}, "params") or []
        tags = _get(meta, "tags") or _get(v, "tags") or []
        if any(_get(t, "key") == "local_run_id" and _get(t, "value") == local_run_id for t in [*params, *tags]):
            return v
    return None


def register_champion() -> dict:
    """The champion's registry entry ({} when there is no gated champion). Fails fast with the
    pre-flight's problems."""
    problems = preflight()
    if problems:
        raise SystemExit("register: pre-flight failed: " + "; ".join(problems))
    import cmlapi

    from spend.registry import MODEL_PATH, _get, all_versions

    say("loading the champion from the project's file store")
    model, champ = tracking.load_champion()
    if champ is None:
        say("no gated champion in the project's file store: nothing to register")
        return {}
    local = mlflow.MlflowClient().get_run(champ["run_id"]).data
    name = config.settings()["registry"]["model_name"]
    say(f"champion: file-store version {champ['version']}, run {champ['run_id']}, as_of {champ['as_of']}")
    client = cmlapi.default_client()
    have = registered_for(client, name, champ["run_id"])
    if have is not None:
        out = {"model_name": name, "number": _get(have, "number"), "local_run_id": champ["run_id"], "already": True}
        say(f"already registered: {json.dumps(out)}")
        return out

    say(f"copying the champion into CAI experiment tracking ({CAI_TRACKING_URI})")
    mlflow.set_tracking_uri(CAI_TRACKING_URI)
    mlflow.set_registry_uri(CAI_TRACKING_URI)
    mlflow.set_experiment(config.settings()["tracking"]["experiment"])
    with mlflow.start_run(run_name=f"champion-{champ['as_of']}-v{champ['version']}") as run:
        mlflow.log_params({**local.params, "local_run_id": champ["run_id"], "local_version": champ["version"]})
        mlflow.log_metrics({k: float(v) for k, v in local.metrics.items()})
        mlflow.set_tags({k: v for k, v in local.tags.items() if k.startswith("gate_")})
        # not "import mlflow.sklearn": that would make mlflow a local name for the whole function
        from mlflow import sklearn as mlflow_sklearn
        mlflow_sklearn.log_model(model, MODEL_PATH, serialization_format="cloudpickle")
        cai_run, experiment_id = run.info.run_id, run.info.experiment_id
    say(f"CAI run {cai_run} in experiment {experiment_id}; registering {name}")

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
           "local_run_id": champ["run_id"], "local_version": champ["version"], "as_of": str(champ["as_of"])}
    say(f"registered {json.dumps(out)}")
    return out
