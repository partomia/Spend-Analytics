"""MLflow tracking and the model registry of the match model on a local file store (R27,
Decision 48): experiment tracking.experiment, store tracking.uri (mlruns/subledger, gitignored),
registered model registry.model_name. A run that passes the gate registers a version; the
highest version is the champion (a FAIL registers nothing, so the previous champion stays).

The file store is in maintenance mode in MLflow 3 (MLFLOW_ALLOW_FILE_STORE); models are logged
with cloudpickle (skops is not installed).
"""

from __future__ import annotations

import os
from pathlib import Path

from subledger import config


def _env() -> None:
    os.environ.setdefault("MLFLOW_ALLOW_FILE_STORE", "true")
    os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")


def _mlflow():
    _env()
    import mlflow
    uri = Path(config.settings()["tracking"]["uri"])
    uri = uri if uri.is_absolute() else config.ROOT / uri
    uri.mkdir(parents=True, exist_ok=True)
    mlflow.set_tracking_uri(uri.as_uri())
    mlflow.set_registry_uri(uri.as_uri())
    return mlflow


def enabled() -> bool:
    if not config.settings()["tracking"].get("enabled", True):
        return False
    _env()
    try:
        import mlflow  # noqa: F401
    except ImportError:
        return False
    return True


def log_training(params: dict, metrics: dict, model, files: list[Path]) -> str:
    """A run under the experiment with the params, metrics, the model and the given files; its id."""
    mlflow = _mlflow()
    mlflow.set_experiment(config.settings()["tracking"]["experiment"])
    with mlflow.start_run(run_name=f"match-{params.get('as_of')}") as run:
        mlflow.log_params({k: str(v) for k, v in params.items()})
        mlflow.log_metrics({k: float(v) for k, v in metrics.items() if v is not None})
        import mlflow.sklearn
        mlflow.sklearn.log_model(model, name="model", serialization_format="cloudpickle")
        for f in files:
            mlflow.log_artifact(str(f))
        return run.info.run_id


def log_gate(run_id: str, kpis: dict, passed: bool, lines: list[str]) -> None:
    mlflow = _mlflow()
    with mlflow.start_run(run_id=run_id):
        mlflow.log_metrics({f"gate_{k}": float(v) for k, v in kpis.items()
                            if isinstance(v, (int, float)) and not isinstance(v, bool) and v is not None})
        mlflow.set_tags({"gate_passed": str(passed), "gate_detail": "\n".join(lines)[:4000]})


def register(run_id: str) -> int:
    mlflow = _mlflow()
    mv = mlflow.register_model(f"runs:/{run_id}/model", config.settings()["registry"]["model_name"])
    return int(mv.version)


def champion() -> dict | None:
    """{version, run_id, threshold, as_of} of the highest registered version, else None."""
    mlflow = _mlflow()
    client = mlflow.MlflowClient()
    name = config.settings()["registry"]["model_name"]
    try:
        versions = client.search_model_versions(f"name='{name}'")
    except Exception:  # noqa: BLE001 - no registered model yet
        return None
    if not versions:
        return None
    mv = max(versions, key=lambda v: int(v.version))
    params = client.get_run(mv.run_id).data.params
    return {"version": int(mv.version), "run_id": mv.run_id, "threshold": float(params["threshold"]),
            "as_of": params.get("as_of"), "feature_hash": params.get("feature_hash")}


def load_champion():
    """(model, champion dict) or (None, None)."""
    champ = champion()
    if champ is None:
        return None, None
    mlflow = _mlflow()
    import mlflow.sklearn
    name = config.settings()["registry"]["model_name"]
    return mlflow.sklearn.load_model(f"models:/{name}/{champ['version']}"), champ
