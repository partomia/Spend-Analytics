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
