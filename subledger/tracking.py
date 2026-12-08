"""MLflow tracking and the model registry of the match model on a local file store (R27,
Decision 48): experiment tracking.experiment, store tracking.uri (mlruns/subledger, gitignored),
registered model registry.model_name. A run that passes the gate registers a version; the
highest version is the champion (a FAIL registers nothing, so the previous champion stays).

The file store is in maintenance mode in MLflow 3 (MLFLOW_ALLOW_FILE_STORE); models are logged
with cloudpickle (skops is not installed).
"""

from __future__ import annotations

import json
import os
from pathlib import Path

from subledger import config

OPERATING_POINT = ("auto_threshold", "suggest_threshold", "noise_gap")
LIBRARIES = ("numpy", "pandas", "scikit-learn", "scipy", "cloudpickle", "python")


def training_packages() -> dict[str, str]:
    """The training engine's versions of what the model is pickled and served with (R46): the param
    "packages" of every training run, carried into the champion bundle and checked by the scorer."""
    from ci.runtime_constraints import installed
    return installed()


def _env() -> None:
    os.environ.setdefault("MLFLOW_ALLOW_FILE_STORE", "true")
    os.environ.setdefault("MLFLOW_DISABLE_AGENT_HINT", "1")


def store() -> Path:
    uri = Path(config.settings()["tracking"]["uri"])
    return uri if uri.is_absolute() else config.ROOT / uri


def _mlflow():
    _env()
    import mlflow
    uri = store()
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
        mlflow.log_param("packages", json.dumps(training_packages(), sort_keys=True))
        mlflow.log_metrics({k: float(v) for k, v in metrics.items() if v is not None})
        import mlflow.sklearn
        mlflow.sklearn.log_model(model, "model", serialization_format="cloudpickle")   # positional: MLflow 2 and 3
        for f in files:
            mlflow.log_artifact(str(f))
        return run.info.run_id


def recorded_libraries(run_id: str) -> dict[str, str | None]:
    """LIBRARIES as the training run recorded them (R46): the packages from its param "packages", python from
    its logged model's MLmodel. None for what the run did not record."""
    mlflow = _mlflow()
    params = mlflow.MlflowClient().get_run(run_id).data.params
    out = dict.fromkeys(LIBRARIES)
    out.update({k: v for k, v in json.loads(params.get("packages") or "{}").items() if k in out})
    try:
        from mlflow.models import Model
        local = mlflow.artifacts.download_artifacts(run_id=run_id, artifact_path="model/MLmodel")
        out["python"] = Model.load(local).flavors.get("python_function", {}).get("python_version")
    except Exception:  # noqa: BLE001 - a run without a logged model records no python
        pass
    return out


def log_gate(run_id: str, kpis: dict, passed: bool, lines: list[str]) -> None:
    mlflow = _mlflow()
    with mlflow.start_run(run_id=run_id):
        mlflow.log_metrics({f"gate_{k}": float(v) for k, v in kpis.items()
                            if isinstance(v, (int, float)) and not isinstance(v, bool) and v is not None})
        mlflow.set_tags({"gate_passed": str(passed), "gate_detail": "\n".join(lines)[:4000]})


def log_operating_point(run_id: str, point: dict, files: list) -> None:
    """The operating point evaluate_models chose (R30): params auto_threshold, suggest_threshold and
    noise_gap on the training run, with the curve files."""
    mlflow = _mlflow()
    with mlflow.start_run(run_id=run_id):
        mlflow.log_params({k: str(point[k]) for k in OPERATING_POINT})
        for f in files:
            mlflow.log_artifact(str(f))


def register(run_id: str, tags: dict | None = None) -> int:
    """A new version of the run's model, tagged with the operating point."""
    mlflow = _mlflow()
    mv = mlflow.register_model(f"runs:/{run_id}/model", config.settings()["registry"]["model_name"],
                               tags={k: str(v) for k, v in (tags or {}).items()})
    return int(mv.version)


def _num(v) -> float | None:
    return None if v in (None, "", "None") else float(v)


def champion() -> dict | None:
    """{version, run_id, threshold (the AUTO_MATCH threshold), suggest_threshold, noise_gap, as_of,
    feature_hash} of the highest registered version, else None. The thresholds come from the
    version's tags, else the run's params (a Phase 5 version has only its param threshold)."""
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
    meta = {**params, **(mv.tags or {})}
    auto = _num(meta.get("auto_threshold", meta.get("threshold")))
    return {"version": int(mv.version), "run_id": mv.run_id, "threshold": auto,
            "suggest_threshold": _num(meta.get("suggest_threshold")), "noise_gap": _num(meta.get("noise_gap")),
            "as_of": params.get("as_of"), "feature_hash": params.get("feature_hash"),
            "packages": json.loads(params["packages"]) if params.get("packages") else None}


def diagnose() -> str:
    """Why champion() found nothing: what the store holds, and the registry error champion() hides."""
    root = store()
    models = root / "models" / config.settings()["registry"]["model_name"]
    held = sorted(p.name for p in root.iterdir()) if root.is_dir() else "absent"
    versions = sorted(p.name for p in models.iterdir()) if models.is_dir() else "absent"
    try:
        import mlflow
        n = len(_mlflow().MlflowClient().search_model_versions(
            f"name='{config.settings()['registry']['model_name']}'"))
        err = f"{n} versions found, mlflow {mlflow.__version__}"
    except Exception as e:  # noqa: BLE001 - reported, not raised
        err = f"{type(e).__name__}: {str(e)[:300]}"
    return f"store holds {held}; {models.name}: {versions}; registry: {err}"


def load_champion():
    """(model, champion dict) or (None, None). RuntimeError, before unpickling, when the champion was trained
    on another numpy major version than this engine's (R46)."""
    champ = champion()
    if champ is None:
        return None, None
    from ci.runtime_constraints import check_numpy_major
    check_numpy_major(champ.get("packages"))
    mlflow = _mlflow()
    import mlflow.sklearn
    name = config.settings()["registry"]["model_name"]
    return mlflow.sklearn.load_model(f"models:/{name}/{champ['version']}"), champ
