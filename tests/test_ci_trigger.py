"""GitHub -> CAI: the job definitions, the trigger against a fake CAI API v2, the
sync-code job on a throwaway git repo, and the cai-pipeline workflow job."""

import subprocess

import pytest

from ci import cai_jobs, trigger_cai_pipeline as trig
from tests.conftest import ROOT, _load

SHA = "0123456789abcdef0123"


class FakeApi:
    """Job list plus runs that go running -> the final status given per job name."""

    def __init__(self, final: dict | None = None, names=cai_jobs.GITHUB_CHAIN):
        self.jobs = {n: f"id-{i}" for i, n in enumerate(names)}
        self.final = final or {}
        self.started, self.polls = [], {}

    def __call__(self, method, path, body=None, params=None):
        if method == "GET" and path == "/jobs":
            return {"jobs": [{"name": n, "id": i} for n, i in self.jobs.items()]}
        name = next(n for n, i in self.jobs.items() if f"/jobs/{i}/" in path)
        if method == "POST":
            self.started.append((name, body["environment"]))
            return {"id": f"run-{name}"}
        self.polls[name] = self.polls.get(name, 0) + 1
        done = self.polls[name] > 1
        return {"status": self.final.get(name, "ENGINE_SUCCEEDED") if done else "ENGINE_RUNNING"}


def test_chain_runs_in_order_with_each_jobs_environment(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(tmp_path / "summary.md"))
    api = FakeApi()
    assert trig.run_chain(api, SHA, poll_s=0) == 0
    assert [n for n, _ in api.started] == cai_jobs.GITHUB_CHAIN
    env = dict(api.started)
    assert env["spend-sync-code"] == {"EXPECTED_GIT_SHA": SHA[:12]}
    for name in cai_jobs.GITHUB_CHAIN[1:]:
        assert env[name]["SPEND_TRIGGERED_BY"] == "github"
        assert env[name]["SPEND_STORAGE_ARTIFACTS_DIR"] == cai_jobs.GITHUB_ARTIFACTS_DIR
    assert env["spend-model-evaluation"]["SPEND_DRY_RUN"] == "1"
    assert all("SPEND_DRY_RUN" not in env[n] for n in cai_jobs.GITHUB_CHAIN[:-1])
    assert "KPI gate passed" in capsys.readouterr().out
    assert (tmp_path / "summary.md").read_text().count("succeeded") == 4


def test_a_rejecting_gate_fails_the_check_by_name(capsys):
    api = FakeApi({"spend-model-evaluation": "ENGINE_FAILED"})
    assert trig.run_chain(api, SHA, poll_s=0) == 1
    assert "::error::KPI GATE REJECTED the candidate" in capsys.readouterr().out


def test_a_failed_job_stops_the_chain(capsys):
    api = FakeApi({"spend-sync-code": "ENGINE_FAILED"})
    assert trig.run_chain(api, SHA, poll_s=0) == 1
    assert [n for n, _ in api.started] == ["spend-sync-code"]
    out = capsys.readouterr().out
    assert "::error::spend-sync-code failed" in out and "KPI GATE" not in out


def test_a_run_that_never_ends_times_out():
    api = FakeApi({"spend-sync-code": "ENGINE_RUNNING"})
    assert trig.run_job(api, "spend-sync-code", "id-0", {}, poll_s=0, deadline_s=0.05) == "timedout"


def test_missing_jobs_are_named():
    with pytest.raises(SystemExit, match="spend-model-evaluation"):
        trig.job_ids(FakeApi(names=cai_jobs.GITHUB_CHAIN[:-1]))


def test_no_cai_url_is_a_notice_not_a_failure(monkeypatch, capsys):
    monkeypatch.delenv("CAI_URL", raising=False)
    assert trig.main() == 0 and "::notice::" in capsys.readouterr().out


def test_every_job_is_in_the_runbook_and_its_script_exists():
    runbook = (ROOT / "docs" / "DEMO_RUNBOOK.md").read_text()
    for job in cai_jobs.JOBS:
        assert (ROOT / job["script"]).exists(), job["script"]
        row = f"| `{job['name']}` | `{job['script']}` | {job['cpu']} vCPU / {job['memory']} GB |"
        assert row in runbook, row
    assert "spend-categorise" not in cai_jobs.GITHUB_CHAIN          # writes merchant_category_map


def _git(cwd, *args):
    return subprocess.check_output(["git", "-c", "user.name=t", "-c", "user.email=t@t", *args], cwd=cwd,
                                   text=True).strip()


def test_sync_code_resets_to_the_pushed_commit(tmp_path, monkeypatch, capsys):
    origin, project = tmp_path / "origin", tmp_path / "project"
    origin.mkdir()
    _git(origin, "init", "-q", "-b", "main")
    (origin / "a.txt").write_text("v1")
    _git(origin, "add", "a.txt")
    _git(origin, "commit", "-qm", "v1")
    _git(tmp_path, "clone", "-q", str(origin), str(project))
    (origin / "a.txt").write_text("v2")
    _git(origin, "commit", "-qam", "v2")
    pushed = _git(origin, "rev-parse", "HEAD")
    (project / "a.txt").write_text("edited in the project")
    (project / "artifacts").mkdir()
    (project / "artifacts" / "keep.txt").write_text("untracked")

    job = _load(ROOT / "cai" / "jobs" / "sync_code.py")
    installs = []
    monkeypatch.setattr(job, "_repo_root", lambda: project)
    monkeypatch.setattr(job, "install_requirements", lambda root: installs.append(root))
    monkeypatch.setenv("EXPECTED_GIT_SHA", pushed[:12])
    assert job.main() == 0 and installs == [project]
    assert (project / "a.txt").read_text() == "v2" and (project / "artifacts" / "keep.txt").exists()

    monkeypatch.setenv("EXPECTED_GIT_SHA", "deadbeef")                  # a newer push moved main on
    assert job.main() == 1 and "stopping the chain" in capsys.readouterr().out
    assert installs == [project]                                        # a stopped chain installs nothing


def test_sync_code_installs_requirements_only_when_they_change(tmp_path):
    job = _load(ROOT / "cai" / "jobs" / "sync_code.py")
    (tmp_path / "requirements.txt").write_text("pyyaml\n")
    calls = []
    assert job.install_requirements(tmp_path, pip=lambda: calls.append(1)) and calls == [1]
    assert not job.install_requirements(tmp_path, pip=lambda: calls.append(1)) and calls == [1]
    (tmp_path / "requirements.txt").write_text("pyyaml\nimpyla\n")
    assert job.install_requirements(tmp_path, pip=lambda: calls.append(1)) and calls == [1, 1]


def test_workflow_runs_the_cai_chain_after_train_validate():
    ci = (ROOT / ".github" / "workflows" / "ci.yml").read_text()
    job = ci.split("\n  cai-pipeline:")[1]
    assert "needs: train-validate" in job and "github.event_name != 'pull_request'" in job
    assert "group: spend-analytics-cai" in job and "cancel-in-progress: false" in job
    assert "python ci/trigger_cai_pipeline.py" in job
    for secret in ("CAI_URL", "CAI_API_KEY", "CAI_PROJECT_ID"):
        assert f"{secret}: ${{{{ secrets.{secret} }}}}" in job


class FakeWorkbench:
    def __init__(self, env="{}"):
        self.calls, self.env, self.jobs, self.project = [], env, [], None
        self.models, self.apps, self.base = [], [], "https://ml-x.example/api/v2"

    def __call__(self, method, path, body=None, params=None):
        self.calls.append((method, path, body))
        for kind, items in (("models", self.models), ("applications", self.apps)):
            if path == f"/projects/p1/{kind}" and method == "GET":
                return {kind: items}
            if path == f"/projects/p1/{kind}" and method == "POST":
                items.append({"id": f"{kind[0]}{len(items)}", "access_key": "mk-123", **body})
                return items[-1]
            if path.startswith(f"/projects/p1/{kind}/") and method == "GET":
                return next(i for i in items if i["id"] == path.rsplit("/", 1)[1])
        if path.startswith("/projects/p1/models/") and path.endswith("/builds") and method == "POST":
            return {"id": "b0", **body}
        if path == "/projects" and method == "GET":
            return {"projects": [self.project] if self.project else []}
        if path == "/projects" and method == "POST":
            self.project = {"id": "p1", "name": body["name"]}
            return self.project
        if path == "/projects/p1" and method == "GET":
            return {"creation_status": "success", "environment": self.env}
        if path == "/projects/p1" and method == "PATCH":
            self.env = body["environment"]
            return {}
        if path == "/projects/p1/jobs" and method == "GET":
            return {"jobs": self.jobs}
        if path == "/projects/p1/jobs" and method == "POST":
            # CAI reports a job's parent as parent_id ("" when manual)
            self.jobs.append({"name": body["name"], "id": f"j{len(self.jobs)}", **body,
                              "parent_id": body.get("parent_job_id", "")})
            return self.jobs[-1]
        if path.startswith("/projects/p1/jobs/") and method == "PATCH":
            # CAI 2.1 ignores parent_job_id in a PATCH
            next(j for j in self.jobs if j["id"] == path.rsplit("/", 1)[1]).update(
                {k: v for k, v in body.items() if k != "parent_job_id"})
            return {}
        if path.startswith("/projects/p1/jobs/") and method == "DELETE":
            self.jobs = [j for j in self.jobs if j["id"] != path.rsplit("/", 1)[1]]
            return {}
        raise AssertionError((method, path))


def test_setup_cai_creates_once_and_never_prints_secrets(monkeypatch, capsys):
    import json
    from ci import setup_cai
    monkeypatch.setenv("SPEND_IMPALA_USER", "u")
    monkeypatch.setenv("SPEND_IMPALA_PASSWORD", "s3cret-value")
    wb = FakeWorkbench()
    project = setup_cai.ensure_project(wb, dry_run=False)
    setup_cai.ensure_env(wb, project, dry_run=False)
    ids = setup_cai.ensure_jobs(wb, project, dry_run=False)
    assert project["name"] == setup_cai.CAI_PROJECT_NAME and set(ids) == {j["name"] for j in cai_jobs.JOBS}
    assert json.loads(wb.env) == {"HF_HOME": "/home/cdsw/.hf_cache", "SPEND_IMPALA_USER": "u",
                                  "SPEND_IMPALA_PASSWORD": "s3cret-value"}
    assert all(j["runtime_identifier"] == cai_jobs.RUNTIME and j["arguments"] == "" for j in wb.jobs)
    n = len(wb.calls)
    setup_cai.ensure_project(wb, dry_run=False)
    setup_cai.ensure_env(wb, project, dry_run=False)
    setup_cai.ensure_jobs(wb, project, dry_run=False)
    assert not [c for c in wb.calls[n:] if c[0] in ("POST", "PATCH")]       # idempotent
    wb.jobs[0]["memory"] = 2                                                  # sized before a change
    setup_cai.ensure_jobs(wb, project, dry_run=False)
    # the runtime goes with every PATCH: CAI 2.1 rejects one without it (engine_or_runtime, HTTP 500)
    assert wb.calls[-1] == ("PATCH", "/projects/p1/jobs/j0", {"cpu": cai_jobs.JOBS[0]["cpu"],
                                                               "memory": cai_jobs.JOBS[0]["memory"],
                                                               "runtime_identifier": cai_jobs.RUNTIME})
    assert "s3cret-value" not in capsys.readouterr().out


def test_setup_cai_sets_a_job_timeout_without_resizing_it():
    """A timeout-only change sends the timeout (and the runtime), never the size: a job resized by hand keeps
    its size."""
    from dataclasses import replace

    from ci import cai_profiles, setup_cai
    p = replace(cai_profiles.SUBLEDGER, jobs=[{"name": "deploy", "script": "d.py", "cpu": 1, "memory": 2,
                                               "timeout": 45}])
    wb = FakeWorkbench()
    project = setup_cai.ensure_project(wb, dry_run=False, profile=p)
    setup_cai.ensure_jobs(wb, project, dry_run=False, profile=p)
    assert wb.jobs[0]["timeout"] == 45 and wb.jobs[0]["kill_on_timeout"] is True
    wb.jobs[0]["timeout"] = "0"
    setup_cai.ensure_jobs(wb, project, dry_run=False, profile=p)
    assert wb.calls[-1] == ("PATCH", f"/projects/p1/jobs/{wb.jobs[0]['id']}",
                            {"runtime_identifier": cai_jobs.RUNTIME, "timeout": 45, "kill_on_timeout": True})
    n = len(wb.calls)
    setup_cai.ensure_jobs(wb, project, dry_run=False, profile=p)
    assert not [c for c in wb.calls[n:] if c[0] == "PATCH"]


def test_setup_cai_keeps_a_job_in_its_resource_group():
    """A job naming its resource group is created there and moved back when it differs; a job without one
    (Spend's) is not checked."""
    from dataclasses import replace

    from ci import cai_profiles, setup_cai
    p = replace(cai_profiles.SUBLEDGER, jobs=[
        {"name": "a", "script": "a.py", "cpu": 4, "memory": 8, "resource_group_id": 3},
        {"name": "b", "script": "b.py", "cpu": 2, "memory": 4}])
    wb = FakeWorkbench()
    project = setup_cai.ensure_project(wb, dry_run=False, profile=p)
    setup_cai.ensure_jobs(wb, project, dry_run=False, profile=p)
    assert wb.jobs[0]["resource_group_id"] == 3 and "resource_group_id" not in wb.jobs[1]
    wb.jobs[1]["resource_group_id"] = 3
    n = len(wb.calls)
    setup_cai.ensure_jobs(wb, project, dry_run=False, profile=p)
    assert not [c for c in wb.calls[n:] if c[0] == "PATCH"]
    wb.jobs[0]["resource_group_id"] = 0
    setup_cai.ensure_jobs(wb, project, dry_run=False, profile=p)
    assert wb.calls[-1] == ("PATCH", f"/projects/p1/jobs/{wb.jobs[0]['id']}",
                            {"cpu": 4, "memory": 8, "runtime_identifier": cai_jobs.RUNTIME, "resource_group_id": 3})


def test_the_subledger_jobs_sit_where_the_cluster_has_them():
    from ci.cai_profiles import SECOND_RESOURCE_GROUP, SUBLEDGER
    at = {j["name"]: (j["cpu"], j["memory"], j["resource_group_id"]) for j in SUBLEDGER.jobs}
    assert at == {"subl-sync-code": (4, 8, SECOND_RESOURCE_GROUP), "subl-model-training": (4, 8, SECOND_RESOURCE_GROUP),
                  "subl-model-evaluation": (2, 24, SECOND_RESOURCE_GROUP),
                  "subl-score-breaks": (4, 8, SECOND_RESOURCE_GROUP),
                  "subl-deploy-scorer": (4, 8, SECOND_RESOURCE_GROUP),
                  "subl-register-champion": (4, 8, SECOND_RESOURCE_GROUP)}
    assert "resource_group_id" not in SUBLEDGER.model                 # the scorer stays on the default group


def test_setup_cai_deploys_the_model_then_the_app_once_the_model_key_is_set(monkeypatch, capsys):
    import json
    from ci import setup_cai
    monkeypatch.setenv("SPEND_IMPALA_USER", "u")
    monkeypatch.setenv("SPEND_IMPALA_PASSWORD", "p")
    monkeypatch.delenv("SPEND_ENDPOINT_API_KEY", raising=False)
    wb = FakeWorkbench()
    project = setup_cai.ensure_project(wb, dry_run=False)
    model = setup_cai.ensure_model(wb, project, dry_run=False)
    build = next(b for m, p, b in wb.calls if p.endswith("/builds"))
    assert build["file_path"] == "cai/model/predict.py" and build["function_name"] == "predict"
    assert build["auto_deploy_model"] and build["auto_deployment_config"]["memory"] == cai_jobs.MODEL["memory"]
    assert wb.models[0]["disable_authentication"] is False
    endpoint = setup_cai.endpoint_env(wb, model)
    assert endpoint == {"SPEND_ENDPOINT_URL": "https://modelservice.ml-x.example/model",
                        "SPEND_ENDPOINT_ACCESS_KEY": "mk-123"}
    setup_cai.ensure_app(wb, project, "SPEND_ENDPOINT_API_KEY" in endpoint, dry_run=False)
    assert wb.apps == []                                                     # no Model API key yet
    monkeypatch.setenv("SPEND_ENDPOINT_API_KEY", "model-key-value")
    model = setup_cai.ensure_model(wb, project, dry_run=False)
    assert len(wb.models) == 1
    endpoint = setup_cai.endpoint_env(wb, model)
    setup_cai.ensure_env(wb, project, dry_run=False, extra=endpoint)
    assert json.loads(wb.env)["SPEND_ENDPOINT_API_KEY"] == "model-key-value"
    setup_cai.ensure_app(wb, project, "SPEND_ENDPOINT_API_KEY" in endpoint, dry_run=False)
    setup_cai.ensure_app(wb, project, True, dry_run=False)
    assert [a["script"] for a in wb.apps] == ["app/run.py"]
    out = capsys.readouterr().out
    assert "model-key-value" not in out and "mk-123" not in out


def _plan(monkeypatch, capsys, profile: str, env: dict) -> tuple[list, str]:
    """setup_cai's calls and output for a profile against an empty workbench."""
    from ci import cai_profiles, setup_cai
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    p, wb = cai_profiles.PROFILES[profile], FakeWorkbench()
    project = setup_cai.ensure_project(wb, dry_run=False, profile=p)
    setup_cai.ensure_jobs(wb, project, dry_run=False, profile=p)
    model = setup_cai.ensure_model(wb, project, dry_run=False, profile=p)
    setup_cai.ensure_env(wb, project, dry_run=False, extra=setup_cai.endpoint_env(wb, model, p), profile=p)
    setup_cai.ensure_app(wb, project, True, dry_run=False, profile=p)
    return [c for c in wb.calls if c[0] in ("POST", "PATCH")], capsys.readouterr().out


SPEND_ENV = {"SPEND_IMPALA_USER": "u", "SPEND_IMPALA_PASSWORD": "pw-secret", "SPEND_ENDPOINT_API_KEY": "mkey-secret"}


def test_spend_profile_writes_exactly_the_pre_profile_setup(monkeypatch, capsys):
    """The values setup_cai.py hard-coded before --profile, written out: the spend plan must not move."""
    import json
    writes, out = _plan(monkeypatch, capsys, "spend", SPEND_ENV)
    rt = cai_jobs.RUNTIME
    job = lambda n, s, c, m: ("POST", "/projects/p1/jobs", {"name": n, "script": s, "cpu": c, "memory": m,  # noqa: E731
                                                            "runtime_identifier": rt, "arguments": "",
                                                            "kill_on_timeout": True})
    assert writes[0] == ("POST", "/projects", {
        "name": "rsingh-spend-analytics", "template": "git", "git_url": "https://github.com/partomia/Spend-Analytics",
        "visibility": "private", "default_project_engine_type": "ml_runtime",
        "description": "Spend Analytics: categorise, personas, forecast, signals (github.com/partomia/Spend-Analytics)"})
    assert writes[1:1 + len(cai_jobs.JOBS)] == [job(j["name"], j["script"], j["cpu"], j["memory"])
                                                for j in cai_jobs.JOBS]
    model, build, env, app = writes[1 + len(cai_jobs.JOBS):]
    assert model[2] == {"project_id": "p1", "name": "spend-scorer", "description": cai_jobs.MODEL["description"],
                        "disable_authentication": False}
    assert build[2] == cai_jobs.model_build_body("p1", "m0")
    assert json.loads(env[2]["environment"]) == {
        "HF_HOME": "/home/cdsw/.hf_cache", "SPEND_IMPALA_USER": "u", "SPEND_IMPALA_PASSWORD": "pw-secret",
        "SPEND_ENDPOINT_URL": "https://modelservice.ml-x.example/model", "SPEND_ENDPOINT_ACCESS_KEY": "mk-123",
        "SPEND_ENDPOINT_API_KEY": "mkey-secret"}
    assert app[2] == {"project_id": "p1", "name": "Spend Insights Console", "subdomain": "rsingh-spend-insights",
                      "script": "app/run.py", "cpu": 2, "memory": 4, "kernel": "python3", "runtime_identifier": rt,
                      "description": "Streamlit console over the published spend run"}
    assert "secret" not in out


def test_subledger_profile_chains_its_own_jobs_with_its_own_keys(monkeypatch, capsys):
    import json
    from ci.cai_profiles import SUBLEDGER
    for k in SPEND_ENV:
        monkeypatch.delenv(k, raising=False)
    writes, out = _plan(monkeypatch, capsys, "subledger", {
        "SUBL_IMPALA_USER": "u", "SUBL_IMPALA_PASSWORD": "pw-secret", "SUBL_ENDPOINT_API_KEY": "mkey-secret"})
    assert writes[0][2]["name"] == "rsingh-subledger" and SUBLEDGER.key_env == "SUBL_CAI_API_KEY"
    jobs = {b["name"]: b for m, p, b in writes if p == "/projects/p1/jobs"}
    assert list(jobs) == ["subl-sync-code", "subl-model-training", "subl-model-evaluation", "subl-score-breaks",
                          "subl-deploy-scorer", "subl-register-champion"]
    # the sub-ledger DAG starts each job with the night's as_of: no CAI dependency (a dependent run would
    # not get it); R44: the jobs are pandas only, no Spark add-on
    assert not [n for n, b in jobs.items() if "parent_job_id" in b]
    assert {v for _, v in SUBLEDGER.id_vars} >= {"SUBL_CAI_SCORE_JOB_ID", "SUBL_CAI_DEPLOY_JOB_ID"}
    assert not [n for n, b in jobs.items() if b.get("runtime_addon_identifiers")]
    build = next(b for m, p, b in writes if p.endswith("/builds"))
    assert build["file_path"] == "cai/subledger/model/predict.py"
    env = json.loads(next(b for m, p, b in writes if m == "PATCH")["environment"])
    assert env["GIT_BRANCH"] == "feature/subledger" and env["SUBL_ENDPOINT_API_KEY"] == "mkey-secret"
    assert env["SUBL_EVAL_REGISTER"] == "1"
    assert not [k for k in env if k.startswith("SPEND_")]                     # R37: no Spend key or login
    apps = [b for m, p, b in writes if p == "/projects/p1/applications"]
    assert apps == [{"project_id": "p1", "name": "Sub-ledger Reconciliation Cockpit",
                     "subdomain": "rsingh-subledger-cockpit", "script": "app/subledger/run.py", "cpu": 2,
                     "memory": 8, "kernel": "python3", "runtime_identifier": cai_jobs.RUNTIME,
                     "description": SUBLEDGER.app["description"], "resource_group_id": 3}]
    assert "secret" not in out


def test_a_resize_keeps_the_runtime_addons(monkeypatch):
    """A CAI PATCH replaces the job's add-ons: the resize of a Spark job sends them again."""
    import dataclasses

    from ci import cai_profiles, setup_cai
    from ci.cai_profiles import SPARK_ADDON
    spark_job = {"name": "subl-spark-job", "script": "cai/jobs/sync_code.py", "cpu": 2, "memory": 8,
                 "addons": [SPARK_ADDON]}
    p = dataclasses.replace(cai_profiles.SUBLEDGER, jobs=[*cai_profiles.SUBLEDGER.jobs, spark_job])
    wb = FakeWorkbench()
    project = setup_cai.ensure_project(wb, dry_run=False, profile=p)
    setup_cai.ensure_jobs(wb, project, dry_run=False, profile=p)
    fe = next(j for j in wb.jobs if j["name"] == "subl-spark-job")
    fe["memory"], fe["runtime_addon_identifiers"] = 1, ["hadoop-cli"]
    setup_cai.ensure_jobs(wb, project, dry_run=False, profile=p)
    assert wb.calls[-1][2]["runtime_addon_identifiers"] == ["hadoop-cli", SPARK_ADDON]
    n = len(wb.calls)
    fe["runtime_addon_identifiers"] = ["hadoop-cli", SPARK_ADDON]
    setup_cai.ensure_jobs(wb, project, dry_run=False, profile=p)
    assert not [c for c in wb.calls[n:] if c[0] == "PATCH"]


def test_a_dependency_the_profile_dropped_is_cleared(capsys):
    """subl-register-champion ran after subl-model-evaluation until the evaluation registered itself."""
    from ci import cai_profiles, setup_cai
    p, wb = cai_profiles.SUBLEDGER, FakeWorkbench()
    project = setup_cai.ensure_project(wb, dry_run=False, profile=p)
    ids = setup_cai.ensure_jobs(wb, project, dry_run=False, profile=p)
    reg = next(j for j in wb.jobs if j["name"] == "subl-register-champion")
    assert reg["parent_id"] == ""
    reg["parent_id"] = ids["subl-model-evaluation"]
    n = len(wb.calls)
    setup_cai.ensure_jobs(wb, project, dry_run=True, profile=p)
    assert "job subl-register-champion: would make manual" in capsys.readouterr().out
    assert not [c for c in wb.calls[n:] if c[0] == "PATCH"]
    setup_cai.ensure_jobs(wb, project, dry_run=False, profile=p)
    patches = [c for c in wb.calls[n:] if c[0] == "PATCH"]
    assert [c[1] for c in patches] == [f"/projects/p1/jobs/{reg['id']}"] and patches[0][2]["parent_id"] == ""
    assert reg["parent_id"] == ""
    n = len(wb.calls)
    setup_cai.ensure_jobs(wb, project, dry_run=False, profile=p)
    assert not [c for c in wb.calls[n:] if c[0] == "PATCH"]


def test_an_addon_the_profile_dropped_is_removed_and_a_retired_job_deleted(capsys):
    """R44 left subl-model-evaluation with the Spark add-on and subl-feature-engineering behind."""
    from ci import cai_profiles, setup_cai
    from ci.cai_profiles import SPARK_ADDON
    p, wb = cai_profiles.SUBLEDGER, FakeWorkbench()
    project = setup_cai.ensure_project(wb, dry_run=False, profile=p)
    setup_cai.ensure_jobs(wb, project, dry_run=False, profile=p)
    ev = next(j for j in wb.jobs if j["name"] == "subl-model-evaluation")
    ev["runtime_addon_identifiers"] = ["hadoop-cli-7.2.18.1101-4", SPARK_ADDON]
    wb.jobs.append({"name": "subl-feature-engineering", "id": "jfe", "cpu": 2, "memory": 24})
    n = len(wb.calls)
    setup_cai.ensure_jobs(wb, project, dry_run=True, profile=p)
    out = capsys.readouterr().out
    assert not [c for c in wb.calls[n:] if c[0] != "GET"]                       # a dry run writes nothing
    assert f"job subl-model-evaluation: would remove add-ons ['{SPARK_ADDON}']" in out
    assert "job subl-feature-engineering: would delete (retired, jfe)" in out
    setup_cai.ensure_jobs(wb, project, dry_run=False, profile=p)
    writes = [c for c in wb.calls[n:] if c[0] != "GET"]
    assert writes == [("PATCH", f"/projects/p1/jobs/{ev['id']}",
                       {"cpu": 2, "memory": 24, "runtime_identifier": cai_jobs.RUNTIME,
                        "runtime_addon_identifiers": ["hadoop-cli-7.2.18.1101-4"]}),
                      ("DELETE", "/projects/p1/jobs/jfe", None)]
    n = len(wb.calls)
    setup_cai.ensure_jobs(wb, project, dry_run=False, profile=p)
    assert not [c for c in wb.calls[n:] if c[0] != "GET"]                       # idempotent


def test_subledger_airflow_variables_are_the_dags_and_never_arm_the_cai_tasks():
    import re

    from ci.cai_profiles import SUBLEDGER
    av = _load(ROOT / "cde" / "scripts" / "set_airflow_variables.py")
    wb = FakeWorkbench()
    wb.project = {"id": "p1", "name": SUBLEDGER.name}
    wb.jobs = [{"name": j["name"], "id": f"id-{j['name']}"} for j in SUBLEDGER.jobs]
    wanted = av.subledger_variables(wb, "ml-x.example", "subl-key")
    dag = (ROOT / "cde" / "dags" / "subledger_dag.py").read_text()
    used = set(re.findall(r'"(SUBL_CAI_[A-Z_]+)"', dag)) | set(re.findall(r"Variable\.get\('(SUBL_CAI_[A-Z_]+)'", dag))
    assert set(wanted) == used - {"SUBL_CAI_ENABLED"}
    assert wanted["SUBL_CAI_API_KEY"] == "subl-key" and wanted["SUBL_CAI_SCORE_JOB_ID"] == "id-subl-score-breaks"
    assert not [k for k in wanted if k.startswith("SPEND_")]


def test_airflow_variables_upsert_only_the_spend_keys_and_never_print_values(capsys):
    import urllib.error
    av = _load(ROOT / "cde" / "scripts" / "set_airflow_variables.py")
    store = {"SPEND_CAI_HOST": "https://old", "SPEND_CAI_PROJECT_ID": "p1", "MULE_CAI_HOST": "https://mule"}
    calls = []

    def airflow(method, path, body=None):
        calls.append((method, path))
        key = path.rsplit("/", 1)[1]
        if method == "GET":
            if key not in store:
                raise urllib.error.HTTPError(path, 404, "not found", {}, None)
            return {"key": key, "value": store[key]}
        store[body["key"]] = body["value"]
        return {}

    wb = FakeWorkbench()
    wb.project = {"id": "p1", "name": "rsingh-spend-analytics"}
    wb.jobs = [{"name": j["name"], "id": f"id-{j['name']}"} for j in cai_jobs.JOBS]
    wanted = av.wanted_variables(wb, "ml-x.example", "api-key-value")
    assert set(wanted) == {"SPEND_CAI_HOST", "SPEND_CAI_PROJECT_ID", "SPEND_CAI_API_KEY",
                           *av.JOB_VARIABLES} and len(wanted) == 7
    assert wanted["SPEND_CAI_HOST"] == "https://ml-x.example"
    assert wanted["SPEND_CAI_TRAIN_JOB_ID"] == "id-spend-model-training"
    av.apply(airflow, wanted, dry_run=True)
    assert all(m == "GET" for m, _ in calls) and store["SPEND_CAI_HOST"] == "https://old"
    av.apply(airflow, wanted, dry_run=False)
    assert {k: store[k] for k in wanted} == wanted and store["MULE_CAI_HOST"] == "https://mule"
    assert ("PATCH", "/variables/SPEND_CAI_HOST") in calls
    assert not [p for m, p in calls if m != "GET" and "SPEND_CAI_PROJECT_ID" in p]   # unchanged
    assert "api-key-value" not in capsys.readouterr().out


class FakeModelApi(FakeApi):
    """FakeApi plus the spend-scorer model: a build that goes built, then its deployment deployed."""

    def __init__(self, build_final="built", deploy_final="deployed"):
        super().__init__()
        self.base = "https://cai/api/v2/projects/proj-1"
        self.build_final, self.deploy_final, self.builds, self.n = build_final, deploy_final, [], 0

    def __call__(self, method, path, body=None, params=None):
        if not path.startswith("/models"):
            return super().__call__(method, path, body, params)
        if path == "/models":
            return {"models": [{"name": cai_jobs.MODEL["name"], "id": "mod-1"}]}
        if method == "POST":
            self.builds.append(body)
            return {"id": "b-1"}
        self.n += 1
        if path.endswith("/deployments"):
            return {"model_deployments": [{"status": self.deploy_final if self.n > 3 else "pending"}]}
        return {"status": self.build_final if self.n > 1 else "building"}


def test_a_model_code_push_rebuilds_the_scorer_after_the_gate(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("GITHUB_STEP_SUMMARY", str(tmp_path / "summary.md"))
    api = FakeModelApi()
    assert trig.run_chain(api, SHA, poll_s=0, rebuild=True) == 0
    b = api.builds[0]
    assert b["project_id"] == "proj-1" and b["model_id"] == "mod-1" and b["auto_deploy_model"]
    assert b["file_path"] == cai_jobs.MODEL["file"] and b["comment"] == f"github {SHA[:7]}"
    assert "redeployed with commit" in capsys.readouterr().out
    assert "rebuild` | deployed" in (tmp_path / "summary.md").read_text()


def test_no_rebuild_without_model_code_or_after_a_rejected_gate():
    api = FakeModelApi()
    assert trig.run_chain(api, SHA, poll_s=0) == 0 and api.builds == []
    api = FakeModelApi()
    api.final = {"spend-model-evaluation": "ENGINE_FAILED"}
    assert trig.run_chain(api, SHA, poll_s=0, rebuild=True) == 1 and api.builds == []


def test_a_failed_build_fails_the_check(capsys):
    assert trig.run_chain(FakeModelApi(build_final="build failed"), SHA, poll_s=0, rebuild=True) == 1
    assert "the running deployment is unchanged" in capsys.readouterr().out


def test_workflow_passes_the_model_code_check_to_the_chain():
    job = (ROOT / ".github" / "workflows" / "ci.yml").read_text().split("\n  cai-pipeline:")[1]
    assert "fetch-depth: 0" in job and "touches_model" in job
    assert "MODEL_CODE_CHANGED: ${{ steps.changes.outputs.model_code_changed }}" in job
