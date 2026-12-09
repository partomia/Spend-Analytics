"""ci/model_deploy.py: a new build that fails to build, fails to deploy or never comes up leaves the last
good build serving (Phase 5b step 3); ci/deploy_subl_scorer.py deploys the registered version once."""

import json
from pathlib import Path

import pytest

from ci import model_deploy

BASE = "/projects/p1/models"


class FakeModels:
    """CAI's model API for one model m1: a new build ends as outcome says (ok, build_fail, deploy_fail,
    hang); a deployment that comes up stops the model's other deployments."""

    def __init__(self, outcome="ok"):
        self.outcome, self.calls, self.n = outcome, [], 0
        self.models = [{"id": "m1", "name": "subledger-scorer", "access_key": "ak"}]
        self.builds: dict[str, dict] = {}
        self.deps: dict[str, list[dict]] = {}

    def _id(self, p):
        self.n += 1
        return f"{p}{self.n}"

    def add_good(self, env=None, as_json=False):
        b = {"id": self._id("b"), "status": "built", "created_at": f"2026-12-0{self.n}"}
        self.builds[b["id"]] = b
        d = {"id": self._id("d"), "status": "deployed", "cpu": 2, "memory": 8, "replicas": 1,
             "environment": json.dumps(env or {}) if as_json else dict(env or {}), "created_at": b["created_at"]}
        self._up(d)
        self.deps[b["id"]] = [d]
        return b, d

    def _up(self, d):
        for ds in self.deps.values():
            for x in ds:
                if x["status"] == "deployed":
                    x["status"] = "stopped"
        d["status"] = "deployed"

    def __call__(self, method, path, body=None, params=None):
        self.calls.append((method, path, body))
        if path == BASE and method == "GET":
            return {"models": self.models}
        if path == BASE and method == "POST":
            self.models.append({"id": "m1", "name": body["name"], "access_key": "ak"})
            return self.models[-1]
        if path == f"{BASE}/m1/builds" and method == "GET":
            return {"model_builds": list(self.builds.values())}
        if path == f"{BASE}/m1/builds" and method == "POST":
            b = {"id": self._id("b"), "status": "build failed" if self.outcome == "build_fail" else "built",
                 "created_at": "2026-12-09", "body": body}
            self.builds[b["id"]] = b
            if self.outcome != "build_fail":
                d = {"id": self._id("d"), "created_at": "2026-12-09",
                     **{k: body["auto_deployment_config"][k] for k in body["auto_deployment_config"]},
                     "status": {"ok": "pending", "deploy_fail": "failed", "hang": "deploying"}[self.outcome]}
                if self.outcome == "ok":
                    self._up(d)
                self.deps[b["id"]] = [d]
            return b
        parts = path.removeprefix(f"{BASE}/m1/builds/").split("/")
        if len(parts) == 1 and method == "GET":
            return self.builds[parts[0]]
        if len(parts) == 2 and parts[1] == "deployments" and method == "GET":
            return {"model_deployments": self.deps.get(parts[0], [])}
        if len(parts) == 2 and parts[1] == "deployments" and method == "POST":
            d = {"id": self._id("d"), "created_at": "2026-12-10", **{k: v for k, v in body.items()
                                                                     if k not in ("project_id", "model_id")}}
            self._up(d)
            self.deps.setdefault(parts[0], []).insert(0, d)
            return d
        if len(parts) == 3 and parts[2].endswith(":restart") and method == "POST":
            d = next(x for x in self.deps[parts[0]] if x["id"] == parts[2].removesuffix(":restart"))
            d["status"] = "failed" if self.outcome == "restart_fail" else "deployed"
            return {}
        if len(parts) == 3 and parts[2].endswith(":stop") and method == "POST":
            next(x for x in self.deps[parts[0]] if x["id"] == parts[2].removesuffix(":stop"))["status"] = "stopped"
            return {}
        raise AssertionError((method, path))


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t

    def sleep(self, s):
        self.t += s


def _deploy(api, logs):
    c = Clock()
    return model_deploy.deploy(api, "p1", "m1", {"file_path": "predict.py"},
                               {"cpu": 2, "memory": 8, "replicas": 1, "environment": {"V": "2"}},
                               deadline_s=300, poll_s=20, sleep=c.sleep, clock=c, log=logs.append)


def test_a_good_build_serves_and_needs_no_fallback():
    api, logs = FakeModels("ok"), []
    old, _ = api.add_good({"V": "1"})
    out = _deploy(api, logs)
    assert out["ok"] and out["fallback"] is None and out["status"] == "deployed"
    assert model_deploy.serving(api, BASE, "m1")[0]["id"] == out["build_id"] != old["id"]


@pytest.mark.parametrize("outcome", ["build_fail", "deploy_fail", "hang"])
def test_a_failed_build_redeploys_the_last_good_one(outcome):
    api, logs = FakeModels(outcome), []
    old, old_dep = api.add_good({"V": "1"}, as_json=True)      # a stored environment may read back as JSON
    out = _deploy(api, logs)
    assert not out["ok"] and out["fallback"]["build_id"] == old["id"] and out["fallback"]["status"] == "deployed"
    redeploy = [c for c in api.calls if c[0] == "POST" and c[1] == f"{BASE}/m1/builds/{old['id']}/deployments"]
    assert len(redeploy) == 1
    assert {k: redeploy[0][2][k] for k in ("cpu", "memory", "replicas", "environment")} == \
        {"cpu": 2, "memory": 8, "replicas": 1, "environment": {"V": "1"}}
    up_build, up_dep = model_deploy.serving(api, BASE, "m1")
    assert up_build["id"] == old["id"] and model_deploy.environment(up_dep) == {"V": "1"}
    stops = [c for c in api.calls if c[1].endswith(":stop")]
    assert len(stops) == (1 if outcome == "hang" else 0)
    assert any("fallback: redeploying last good build" in x for x in logs)


def test_deploying_with_no_healthy_replica_falls_back_at_the_stall_limit():
    """A replica that keeps restarting leaves the deployment "deploying": after stall_s it is stopped and the
    last good build redeployed, long before the deadline."""
    api, logs, c = FakeModels("hang"), [], Clock()
    old, _ = api.add_good({"V": "1"})
    out = model_deploy.deploy(api, "p1", "m1", {"file_path": "predict.py"},
                              {"cpu": 2, "memory": 8, "replicas": 1, "environment": {"V": "2"}},
                              deadline_s=25 * 60, stall_s=8 * 60, poll_s=20, sleep=c.sleep, clock=c, log=logs.append)
    assert out["status"] == "stalled" and out["fallback"]["build_id"] == old["id"]
    assert out["fallback"]["status"] == "deployed"
    assert 8 * 60 <= c.t < 9 * 60                      # fell back at ~8 min, not at the 25-min deadline
    assert len([x for x in api.calls if x[1].endswith(":stop")]) == 1
    assert any("no healthy replica for 8 min" in x for x in logs)


def test_the_stall_clock_starts_when_the_deployment_starts_deploying():
    c, seen = Clock(), iter(["build building"] * 30 + ["deploying"] * 23 + ["deployed"])
    status, _ = model_deploy.wait(lambda: {"status": next(seen)}, deadline_s=3600, poll_s=20, stall_s=8 * 60,
                                  sleep=c.sleep, clock=c, log=lambda m: None)
    assert status == "deployed"                         # 10 min building, 7.7 min deploying: no stall
    c, seen = Clock(), iter(["deploying", "pending", "deploying"] + ["deploying"] * 30)
    status, _ = model_deploy.wait(lambda: {"status": next(seen)}, deadline_s=3600, poll_s=20, stall_s=8 * 60,
                                  sleep=c.sleep, clock=c, log=lambda m: None)
    assert status == "stalled" and c.t == 8 * 60 + 40   # any other status resets the clock


def test_the_stall_limit_is_8_minutes_by_default_and_configurable(monkeypatch):
    from ci import deploy_subl_scorer as dss
    monkeypatch.delenv("SUBL_DEPLOY_STALL_MIN", raising=False)
    assert dss.stall_s() == 8 * 60
    monkeypatch.setenv("SUBL_DEPLOY_STALL_MIN", "5")
    assert dss.stall_s() == 5 * 60
    assert dss.stall_s(3) == 3 * 60                     # --stall-min wins
    assert dss.stall_s() < dss.NEW_DEADLINE_S


def test_no_good_build_means_no_fallback():
    api, logs = FakeModels("deploy_fail"), []
    out = _deploy(api, logs)
    assert not out["ok"] and out["fallback"]["status"].startswith("none")
    assert not [c for c in api.calls if c[0] == "POST" and c[1].endswith("/deployments")]


def test_the_last_good_build_is_the_one_serving_never_a_stopped_one():
    api = FakeModels()
    b1, _ = api.add_good()
    b2, d2 = api.add_good()
    assert model_deploy.last_good(api, BASE, "m1")[0]["id"] == b2["id"]
    # 8 Dec: a deployment stopped while it never came up also reads "stopped"
    d2["status"] = "stopped"
    assert model_deploy.last_good(api, BASE, "m1") is None


class FakeWorkbench(FakeModels):
    """FakeModels plus the project lookup and the registry."""

    def __init__(self, outcome="ok", versions=()):
        super().__init__(outcome)
        self.models, self.versions = [], list(versions)

    def __call__(self, method, path, body=None, params=None):
        if path == "/projects" and method == "GET":
            return {"projects": [{"id": "p1", "name": "rsingh-subledger"}]}
        if path == "/registry/models":
            return {"models": [{"name": "subledger-match", "model_id": "rm1"}] if self.versions else []}
        if path == "/registry/models/rm1":
            return {"model_versions": self.versions}
        return super().__call__(method, path, body, params)


def _version(n, run):
    return {"number": n, "model_version_id": f"v{n}", "model_version_metadata": {
        "tags": [], "mlflow_metadata": {"run_id": f"cai{n}", "params": [{"key": "local_run_id", "value": run}]}}}


def test_deploy_subl_scorer_deploys_the_registered_version_once(monkeypatch, capsys):
    from ci import deploy_subl_scorer as dss
    wb = FakeWorkbench("ok", [_version(1, "run-a"), _version(2, "run-b")])
    monkeypatch.setattr(dss, "Workbench", lambda url, key: wb)
    monkeypatch.setattr(dss, "host", lambda profile: "https://ml-x.example")
    monkeypatch.setenv("SUBL_CAI_API_KEY", "k")
    monkeypatch.setattr(dss, "export_champion", lambda v: {"run_id": v["local_run_id"]})
    monkeypatch.setattr(model_deploy, "deploy", lambda *a, **k: _real(*a, **k))
    assert dss.registered(wb)["local_run_id"] == "run-b" and dss.registered(wb, 1)["local_run_id"] == "run-a"

    assert dss.main(["--dry-run"]) == 0
    assert "would create subledger-scorer and build" in capsys.readouterr().out
    assert not [c for c in wb.calls if c[0] == "POST"]

    assert dss.main([]) == 0
    build = next(c[2] for c in wb.calls if c[0] == "POST" and c[1].endswith("/builds"))
    assert build["file_path"] == "cai/subledger/model/predict.py" and build["build_script_path"] == dss.BUILD_SCRIPT
    assert build["auto_deployment_config"]["environment"] == {
        "SUBL_SCORER_LOCAL_RUN_ID": "run-b", "SUBL_SCORER_REGISTRY_VERSION": "2"}
    assert next(c[2] for c in wb.calls if c[1] == BASE and c[0] == "POST")["disable_authentication"] is False

    n = len(wb.calls)
    assert dss.main([]) == 0                                       # already serving version 2
    assert "already serving version 2" in capsys.readouterr().out
    assert not [c for c in wb.calls[n:] if c[0] == "POST"]

    wb.versions.append(_version(3, "run-c"))
    wb.outcome = "deploy_fail"
    assert dss.main([]) == 1                                       # version 3 fails: version 2 serves again
    up = model_deploy.serving(wb, BASE, "m1")
    assert model_deploy.environment(up[1])["SUBL_SCORER_REGISTRY_VERSION"] == "2"


_real_deploy = model_deploy.deploy


def _real(*a, **k):
    c = Clock()
    return _real_deploy(*a, **{**k, "sleep": c.sleep, "clock": c, "deadline_s": 300, "log": lambda *_: None})


def _restart(api, logs):
    c = Clock()
    return model_deploy.restart(api, "p1", "m1", deadline_s=300, poll_s=20, sleep=c.sleep, clock=c, log=logs.append)


def test_a_restart_reloads_the_serving_build_and_a_failed_one_redeploys_it():
    api, logs = FakeModels(), []
    b, d = api.add_good({"V": "1"})
    out = _restart(api, logs)
    assert out["ok"] and out["build_id"] == b["id"] and out["fallback"] is None
    assert [c[1] for c in api.calls if c[0] == "POST"] == [f"{BASE}/m1/builds/{b['id']}/deployments/{d['id']}:restart"]
    api.outcome = "restart_fail"
    out = _restart(api, logs)
    assert not out["ok"] and out["fallback"]["build_id"] == b["id"] and out["fallback"]["status"] == "deployed"
    redeploy = [c for c in api.calls if c[0] == "POST" and c[1] == f"{BASE}/m1/builds/{b['id']}/deployments"]
    assert len(redeploy) == 1 and redeploy[0][2]["environment"] == {"V": "1"}


def test_a_restart_with_nothing_serving_does_nothing():
    api, logs = FakeModels(), []
    out = _restart(api, logs)
    assert not out["ok"] and out["status"] == "not serving" and not [c for c in api.calls if c[0] == "POST"]


def test_refresh_restarts_the_version_already_serving(monkeypatch, capsys):
    from ci import deploy_subl_scorer as dss
    wb = FakeWorkbench("ok", [_version(1, "run-a")])
    monkeypatch.setattr(dss, "Workbench", lambda url, key: wb)
    monkeypatch.setattr(dss, "host", lambda profile: "https://ml-x.example")
    monkeypatch.setenv("SUBL_CAI_API_KEY", "k")
    monkeypatch.setattr(dss, "export_champion", lambda v: {"run_id": v["local_run_id"]})
    monkeypatch.setattr(model_deploy, "deploy", lambda *a, **k: _real(*a, **k))
    monkeypatch.setattr(model_deploy, "restart", lambda *a, **k: _real_restart(*a, **k))
    assert dss.main(["--refresh"]) == 0                             # nothing serving yet: a build
    n = len(wb.calls)
    assert dss.main(["--refresh"]) == 0
    posts = [c[1] for c in wb.calls[n:] if c[0] == "POST"]
    assert len(posts) == 1 and posts[0].endswith(":restart")
    assert '"restart": true' in capsys.readouterr().out
    wb.outcome = "restart_fail"
    assert dss.main(["--refresh"]) == 1
    assert model_deploy.environment(model_deploy.serving(wb, BASE, "m1")[1])["SUBL_SCORER_REGISTRY_VERSION"] == "1"


_orig_restart = model_deploy.restart


def _real_restart(*a, **k):
    c = Clock()
    return _orig_restart(*a, **{**k, "sleep": c.sleep, "clock": c, "deadline_s": 300, "log": lambda *_: None})


def test_rebuild_builds_the_version_already_serving_and_falls_back_to_it(monkeypatch):
    """A scorer code change: --rebuild builds and deploys version 1 again; a failed build leaves the
    previous build serving (the last-good fallback)."""
    from ci import deploy_subl_scorer as dss
    wb = FakeWorkbench("ok", [_version(1, "run-a")])
    monkeypatch.setattr(dss, "Workbench", lambda url, key: wb)
    monkeypatch.setattr(dss, "host", lambda profile: "https://ml-x.example")
    monkeypatch.setenv("SUBL_CAI_API_KEY", "k")
    monkeypatch.setattr(dss, "export_champion", lambda v: {"run_id": v["local_run_id"]})
    monkeypatch.setattr(model_deploy, "deploy", lambda *a, **k: _real(*a, **k))
    monkeypatch.setattr(model_deploy, "restart", lambda *a, **k: _real_restart(*a, **k))
    assert dss.main([]) == 0
    first = model_deploy.serving(wb, BASE, "m1")[0]["id"]
    n = len(wb.calls)
    assert dss.main(["--refresh", "--rebuild"]) == 0
    posts = [c[1] for c in wb.calls[n:] if c[0] == "POST"]
    assert any(p.endswith("/builds") for p in posts) and not any(p.endswith(":restart") for p in posts)
    second = model_deploy.serving(wb, BASE, "m1")[0]["id"]
    assert second != first
    wb.outcome = "deploy_fail"
    assert dss.main(["--refresh", "--rebuild"]) == 1
    assert model_deploy.serving(wb, BASE, "m1")[0]["id"] == second


def test_the_nightly_deploy_builds_only_a_new_champion(monkeypatch, capsys):
    """The champion the deployment serves (its environment) unchanged: no build, no restart, exit 0;
    a newer registered version: built and deployed."""
    from ci import deploy_subl_scorer as dss
    from tests.conftest import _load
    job = _load(Path(__file__).resolve().parents[1] / "cai" / "subledger" / "jobs" / "deploy_scorer.py")
    wb = FakeWorkbench("ok", [_version(1, "run-a"), _version(2, "run-b")])
    monkeypatch.setattr(dss, "Workbench", lambda url, key: wb)
    monkeypatch.setattr(dss, "host", lambda profile: "https://ml-x.example")
    monkeypatch.setenv("SUBL_CAI_API_KEY", "k")
    monkeypatch.delenv("SUBL_DEPLOY_REBUILD", raising=False)
    monkeypatch.delenv("SUBL_DEPLOY_RESTART", raising=False)
    monkeypatch.setattr(dss, "export_champion", lambda v: {"run_id": v["local_run_id"]})
    monkeypatch.setattr(model_deploy, "deploy", lambda *a, **k: _real(*a, **k))
    assert job.main()["ok"]
    serving = model_deploy.serving(wb, BASE, "m1")
    capsys.readouterr()

    n = len(wb.calls)
    assert job.main()["ok"]
    assert "champion unchanged, no deploy" in capsys.readouterr().out
    assert not [c for c in wb.calls[n:] if c[0] != "GET"]
    assert model_deploy.serving(wb, BASE, "m1")[1]["id"] == serving[1]["id"]

    wb.versions.append(_version(3, "run-c"))
    n = len(wb.calls)
    assert job.main()["ok"]
    out = capsys.readouterr().out
    assert "champion unchanged" not in out
    assert sum(1 for c in wb.calls[n:] if c[0] == "POST" and c[1].endswith("/builds")) == 1
    now = model_deploy.environment(model_deploy.serving(wb, BASE, "m1")[1])
    assert now == {"SUBL_SCORER_LOCAL_RUN_ID": "run-c", "SUBL_SCORER_REGISTRY_VERSION": "3"}


def test_the_deploy_job_waits_inside_its_timeout_and_the_dags_limit():
    import re

    from ci import deploy_subl_scorer as dss
    from ci.cai_profiles import SUBLEDGER
    job = next(j for j in SUBLEDGER.jobs if j["name"] == "subl-deploy-scorer")
    dag = (Path(__file__).resolve().parents[1] / "cde" / "dags" / "subledger_dag.py").read_text()
    dag_min = int(re.search(r'"deploy": \("SUBL_CAI_DEPLOY_JOB_ID", (\d+)\)', dag).group(1))
    assert (dss.NEW_DEADLINE_S + dss.FALLBACK_DEADLINE_S) / 60 < job["timeout"] < dag_min


def test_the_deploy_job_rebuilds_on_request(monkeypatch):
    from ci import deploy_subl_scorer as dss
    from tests.conftest import _load
    job = _load(Path(__file__).resolve().parents[1] / "cai" / "subledger" / "jobs" / "deploy_scorer.py")
    seen = []
    monkeypatch.setattr(dss, "main", lambda argv: seen.append(argv) or 0)
    monkeypatch.delenv("SUBL_DEPLOY_REBUILD", raising=False)
    monkeypatch.delenv("SUBL_DEPLOY_RESTART", raising=False)
    assert job.main()["ok"] and seen[-1] == []                     # the nightly run: deploy only a new champion
    monkeypatch.setenv("SUBL_DEPLOY_REBUILD", "1")
    assert job.main()["ok"] and seen[-1] == ["--rebuild"]
    monkeypatch.delenv("SUBL_DEPLOY_REBUILD")
    monkeypatch.setenv("SUBL_DEPLOY_RESTART", "yes")
    assert job.main()["ok"] and seen[-1] == ["--refresh"]
    monkeypatch.setattr(dss, "main", lambda argv: 1)
    with pytest.raises(RuntimeError, match="build or restart failed"):
        job.main()


def test_in_a_cai_engine_the_engines_key_is_used(monkeypatch):
    from ci import deploy_subl_scorer as dss
    monkeypatch.delenv("SUBL_CAI_API_KEY", raising=False)
    monkeypatch.setenv("CDSW_APIV2_KEY", "engine-key")
    monkeypatch.setenv("CDSW_DOMAIN", "ml-x.example")
    wb = dss.workbench()
    assert wb.base == "https://ml-x.example/api/v2"
    monkeypatch.delenv("CDSW_APIV2_KEY")
    with pytest.raises(SystemExit):
        dss.workbench()


def test_a_build_from_a_laptop_stops_before_building(monkeypatch):
    from ci import deploy_subl_scorer as dss
    wb = FakeWorkbench("ok", [_version(1, "run-a")])
    monkeypatch.setattr(dss, "Workbench", lambda url, key: wb)
    monkeypatch.setattr(dss, "host", lambda profile: "https://ml-x.example")
    monkeypatch.setenv("SUBL_CAI_API_KEY", "k")
    monkeypatch.delenv("CDSW_PROJECT_ID", raising=False)
    with pytest.raises(SystemExit, match="subl-deploy-scorer"):
        dss.main([])
    assert not [c for c in wb.calls if c[0] == "POST"]
    assert dss.main(["--dry-run"]) == 0


def test_nothing_registered_exits_2(monkeypatch):
    from ci import deploy_subl_scorer as dss
    wb = FakeWorkbench()
    monkeypatch.setattr(dss, "Workbench", lambda url, key: wb)
    monkeypatch.setattr(dss, "host", lambda profile: "https://ml-x.example")
    monkeypatch.setenv("SUBL_CAI_API_KEY", "k")
    assert dss.main([]) == 2
