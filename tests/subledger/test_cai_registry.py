"""Registration fails fast with a clear message (the 2026-12-07 failure had no readable log), and
subl-model-evaluation --register uses the same code."""

import pytest

from subledger import cai_registry


def test_preflight_names_every_problem_off_cai(monkeypatch):
    monkeypatch.delenv("CDSW_PROJECT_ID", raising=False)
    monkeypatch.setattr(cai_registry, "CAI_TRACKING_URI", "file:///home/cdsw/mlruns/subledger")
    problems = cai_registry.preflight()
    assert any("CDSW_PROJECT_ID" in p for p in problems)
    assert any("file store" in p for p in problems)


def test_preflight_is_empty_when_ready(monkeypatch):
    import sys
    import types
    monkeypatch.setenv("CDSW_PROJECT_ID", "p")
    monkeypatch.setitem(sys.modules, "cmlapi", types.ModuleType("cmlapi"))
    monkeypatch.setattr(cai_registry, "CAI_TRACKING_URI", "cml://experiments")
    assert cai_registry.preflight() == []


def test_register_stops_before_any_work_when_the_preflight_fails(monkeypatch):
    monkeypatch.setattr(cai_registry, "preflight", lambda: ["cmlapi not importable"])
    monkeypatch.setattr(cai_registry.tracking, "load_champion",
                        lambda: (_ for _ in ()).throw(AssertionError("loaded the champion")))
    with pytest.raises(SystemExit, match="pre-flight failed: cmlapi not importable"):
        cai_registry.register_champion()


class _FakeCaiClient:
    """Like CAI 2.1: a registered version keeps no tags, only its MLflow run's params."""

    def __init__(self, cai_uri):
        self.created, self.cai_uri = [], cai_uri

    def list_registered_models(self, page_size=100):
        return {"models": [{"name": "subledger-match", "model_id": "m1"}] if self.created else []}

    def create_registered_model(self, body):
        self.created.append(body)
        return {"model_id": "m1"}

    def get_registered_model(self, model_id, page_size=100, page_token=None):
        import mlflow
        out = []
        for n, body in enumerate(self.created, 1):
            params = mlflow.MlflowClient(self.cai_uri).get_run(body["run_id"]).data.params
            out.append({"number": n, "model_version_id": f"v{n}", "model_version_metadata": {
                "tags": [], "mlflow_metadata": {"params": [{"key": k, "value": v} for k, v in params.items()]}}})
        return {"model_versions": out}


def test_register_champion_end_to_end_with_file_stores(monkeypatch, tmp_path):
    """The whole path past the pre-flight (2026-12-08: an UnboundLocalError on mlflow at the first
    MLflow call), with file stores standing in for the project's and CAI's tracking."""
    import sys
    import types

    import mlflow
    import numpy as np
    from sklearn.linear_model import LogisticRegression

    monkeypatch.setenv("MLFLOW_ALLOW_FILE_STORE", "true")
    before = mlflow.get_tracking_uri()
    local_uri, cai_uri = (tmp_path / "local").as_uri(), (tmp_path / "cai").as_uri()
    try:
        mlflow.set_tracking_uri(local_uri)
        mlflow.set_experiment("subledger-local")
        with mlflow.start_run() as r:
            mlflow.log_params({"C": "1.0"})
            mlflow.log_metrics({"auto_precision": 0.9994})
            mlflow.set_tags({"gate_passed": "true"})
        model = LogisticRegression().fit(np.array([[0.0], [1.0], [0.1], [0.9]]), [0, 1, 0, 1])
        champ = {"run_id": r.info.run_id, "version": 1, "as_of": "2026-12-05", "feature_hash": "h",
                 "threshold": 0.917, "suggest_threshold": 0.608, "noise_gap": 0.01}
        client = _FakeCaiClient(cai_uri)
        monkeypatch.setitem(sys.modules, "cmlapi", types.SimpleNamespace(default_client=lambda: client))
        monkeypatch.setattr(cai_registry, "preflight", lambda: [])
        monkeypatch.setattr(cai_registry, "CAI_TRACKING_URI", cai_uri)
        monkeypatch.setattr(cai_registry.tracking, "load_champion", lambda: (model, champ))
        monkeypatch.setenv("CDSW_PROJECT_ID", "p")

        out = cai_registry.register_champion()
        assert out["number"] == 1 and out["local_run_id"] == r.info.run_id and "already" not in out
        tags = {t["key"]: t["value"] for t in client.created[0]["tags"]}
        assert tags["local_run_id"] == r.info.run_id and tags["gate_passed"] == "true"
        cai_run = mlflow.MlflowClient(cai_uri).get_run(out["cai_run_id"]).data
        assert cai_run.params["local_run_id"] == r.info.run_id and cai_run.metrics["auto_precision"] == 0.9994

        mlflow.set_tracking_uri(local_uri)
        again = cai_registry.register_champion()                      # idempotent: same local run
        assert again["already"] is True and len(client.created) == 1
    finally:
        mlflow.set_tracking_uri(before)
        mlflow.set_registry_uri(before)


def test_register_champion_job_runs_under_the_crash_wrapper():
    from tests.conftest import ROOT
    src = (ROOT / "cai" / "subledger" / "jobs" / "register_champion.py").read_text()
    assert 'job_log.run("subl-register-champion", main)' in src
    # the registry module is imported inside main, so an import error is traced too
    top = src.split("def main")[0]
    assert "cai_registry" not in top.replace("subledger/cai_registry.py", "")


def test_evaluation_register_flag(monkeypatch):
    import importlib.util

    from tests.conftest import ROOT
    spec = importlib.util.spec_from_file_location("evaluate_models_t",
                                                  ROOT / "cai" / "subledger" / "jobs" / "evaluate_models.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    monkeypatch.delenv("SUBL_EVAL_REGISTER", raising=False)
    assert mod.parse_args([]).register is False
    assert mod.parse_args(["--register"]).register is True
    monkeypatch.setenv("SUBL_EVAL_REGISTER", "1")
    assert mod.parse_args([]).register is True
    assert 'job_log.run("subl-model-evaluation", main)' in (ROOT / "cai" / "subledger" / "jobs" /
                                                            "evaluate_models.py").read_text()
