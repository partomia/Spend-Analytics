"""scripts/platform_ctl.py against fake cde/cdp CLIs and a fake CAI API: what stop and start touch,
in which order, and that nothing outside this project's prefixes is ever acted on."""

import importlib.util
import json
import re
import types

import pytest

from spend.config import ROOT


def _load():
    spec = importlib.util.spec_from_file_location("spend_platform", ROOT / "scripts" / "platform_ctl.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def plat(monkeypatch):
    p = _load()
    monkeypatch.setattr(p, "DRY", False)
    return p


def test_no_script_shadows_a_stdlib_module():
    # scripts/ is first on sys.path for every script run from it (CI broke on scripts/platform.py)
    import sys

    assert not {p.stem for p in (ROOT / "scripts").glob("*.py")} & sys.stdlib_module_names


def test_config_names_match_the_deploy_scripts():
    from ci.cai_jobs import JOBS, MODEL
    from ci.cai_profiles import SPEND
    from ci.deploy_registered_model import WORKBENCH_MODEL

    p = _load()
    prj = p.PRJ
    assert prj["cai_project"] == SPEND.name
    assert all(j["name"].startswith(prj["cai_job_prefix"]) for j in JOBS)
    assert {MODEL["name"], WORKBENCH_MODEL["name"]} == set(prj["cai_models"])
    deploy = (ROOT / "cde" / "scripts" / "deploy_jobs.sh").read_text()
    assert prj["cde_job_prefix"] == re.search(r'JOB_PREFIX:-([\w-]+)\}', deploy).group(1) + "-"
    assert prj["cde_dag_jobs"] == [re.search(r'DAG_JOB_NAME:-([\w-]+)\}',
                                             (ROOT / "cde" / "scripts" / "deploy_dag.sh").read_text()).group(1)]
    assert set(p.CFG["stop_order"]) == set(p.LAYERS) and p.CFG["start_order"] == p.CFG["stop_order"][::-1]
    assert p.CFG["stop_order"][0] == "cde"          # the DAG must not start CAI jobs while CAI is stopped


class FakeCde:
    def __init__(self, runs, jobs):
        self.runs, self.jobs, self.calls = runs, jobs, []

    def __call__(self, *args):
        self.calls.append(args)
        if args[:2] == ("run", "list"):
            return self.runs
        if args[:2] == ("job", "list"):
            return self.jobs
        return ""

    def actions(self):
        return [c for c in self.calls if c[1] not in ("list",)]


RUNS = [
    {"id": 7, "job": "rsingh-spend-anl-orchestration", "type": "airflow", "status": "running"},
    {"id": 8, "job": "rsingh-spend-anl-generate-bronze", "type": "spark", "status": "starting"},
    {"id": 9, "job": "rsingh-spend-other-job", "type": "spark", "status": "running"},
    {"id": 10, "job": "rsingh-ogx-stream-bronze", "type": "spark", "status": "running"},
]
JOBS = [
    {"name": "rsingh-spend-anl-orchestration", "schedule": {"enabled": True, "paused": False}},
    {"name": "rsingh-spend-anl-dq-check", "schedule": {"enabled": False}},
    {"name": "rsingh-spend-other-orchestration", "schedule": {"enabled": True, "paused": False}},
]


def test_cde_stop_pauses_and_kills_only_this_project_children_first(plat, monkeypatch):
    fake = FakeCde(RUNS, JOBS)
    monkeypatch.setattr(plat, "cde", fake)
    plat.cde_project("stop")
    assert fake.actions() == [
        ("job", "schedule", "pause", "--name", "rsingh-spend-anl-orchestration"),
        ("run", "kill", "--id", "8"),
        ("run", "kill", "--id", "7"),
    ]
    run_list = next(c for c in fake.calls if c[:2] == ("run", "list"))
    assert "status[in]running,starting" in run_list and "job[rlike]^rsingh-spend-anl-" in run_list


SUBL_RUNS = [{"id": 11, "job": "rsingh-spend-anl-subl-orchestration", "type": "airflow", "status": "running"},
             {"id": 12, "job": "rsingh-spend-anl-subl-generate-legs", "type": "spark", "status": "running"}]
SUBL_JOBS = [{"name": "rsingh-spend-anl-subl-orchestration", "schedule": {"enabled": True, "paused": False}}]


def test_spend_and_subledger_never_act_on_each_other(plat, monkeypatch):
    """Spend's prefix rsingh-spend-anl- also matches rsingh-spend-anl-subl-: each project stops only its own."""
    fake = FakeCde(RUNS + SUBL_RUNS, JOBS + SUBL_JOBS)
    monkeypatch.setattr(plat, "cde", fake)
    plat.cde_project("stop")
    assert not [c for c in fake.actions() if any("subl" in str(x) for x in c)]
    assert ("run", "kill", "--id", "8") in fake.actions()

    fake = FakeCde(RUNS + SUBL_RUNS, JOBS + SUBL_JOBS)
    monkeypatch.setattr(plat, "cde", fake)
    monkeypatch.setattr(plat, "PRJ", plat.PROJECTS["subledger"])
    plat.cde_project("stop")
    assert fake.actions() == [
        ("job", "schedule", "pause", "--name", "rsingh-spend-anl-subl-orchestration"),
        ("run", "kill", "--id", "12"),
        ("run", "kill", "--id", "11"),
    ]


def test_subledger_names_match_its_deploy_scripts_and_its_cai_profile(plat):
    from ci.cai_profiles import SPEND, SUBLEDGER
    prj = plat.PROJECTS["subledger"]
    jobs = (ROOT / "cde" / "scripts" / "deploy_subl_jobs.sh").read_text()
    dag = (ROOT / "cde" / "scripts" / "deploy_subl_dag.sh").read_text()
    assert prj["cde_job_prefix"] == re.search(r'JOB_PREFIX:-([\w-]+)\}', jobs).group(1) + "-"
    assert prj["cde_dag_jobs"] == [re.search(r'DAG_JOB_NAME:-([\w-]+)\}', dag).group(1)]
    assert plat.PROJECTS["spend"]["cde_exclude_prefixes"] == [prj["cde_job_prefix"]]
    assert prj["cai_project"] == SUBLEDGER.name and prj["cai_models"] == [SUBLEDGER.model["name"]]
    assert all(j["name"].startswith(prj["cai_job_prefix"]) for j in SUBLEDGER.jobs)
    assert prj["cai_apps"] == [SUBLEDGER.app["name"]] and SPEND.app["name"] not in prj["cai_apps"]
    # each project's own key: stopping the sub-ledger can never authenticate as Spend
    assert (prj["cai_host_env"], prj["cai_key_env"]) == (list(SUBLEDGER.host_env), SUBLEDGER.key_env)
    spend = plat.PROJECTS["spend"]
    assert (spend["cai_host_env"], spend["cai_key_env"]) == (list(SPEND.host_env), SPEND.key_env)


def test_subledger_cai_stop_touches_only_its_scorer_and_subl_runs(plat, monkeypatch):
    monkeypatch.setattr(plat, "PRJ", plat.PROJECTS["subledger"])
    c = FakeCai("APPLICATION_RUNNING", "deployed")
    c.app = None
    c.deps = [({"id": "m9", "name": "subledger-scorer"}, {"id": "b9"},
               {"id": "d9", "status": "deployed", "created_at": "2026-12-08"})]
    c.job = {"id": "j9", "name": "subl-score-breaks", "schedule": "", "paused": False, "environment": {}}
    c.apps = lambda: []
    c.active_runs = lambda job: [{"id": "r9", "status": "ENGINE_RUNNING"}]
    plat.cai_project("stop", c)
    assert c.calls == [("POST", "/models/m9/builds/b9/deployments/d9:stop"), ("POST", "/jobs/j9/runs/r9:stop")]


def test_the_cai_client_uses_the_projects_own_key(plat, tmp_path, monkeypatch):
    env = tmp_path / ".env"
    env.write_text("SPEND_CAI_HOST=https://cai.example\nSPEND_CAI_API_KEY=spend-k\nSUBL_CAI_API_KEY=subl-k\n")
    real = plat.dotenv
    monkeypatch.setattr(plat, "dotenv", lambda path=None: real(env))
    seen = []
    monkeypatch.setattr(plat.requests, "request", lambda m, url, headers=None, **kw: seen.append(headers) or
                        types.SimpleNamespace(status_code=200, text="x", json=lambda: {
                            "projects": [{"id": "p", "name": plat.PRJ["cai_project"]}]}))
    for name, key in (("spend", "spend-k"), ("subledger", "subl-k")):
        monkeypatch.setattr(plat, "PRJ", plat.PROJECTS[name])
        plat.Cai()
        assert seen[-1]["Authorization"] == f"Bearer {key}"
    env.write_text("SPEND_CAI_HOST=https://cai.example\nSPEND_CAI_API_KEY=spend-k\n")
    with pytest.raises(SystemExit, match="SUBL_CAI_API_KEY"):
        plat.Cai()


def test_cde_start_unpauses_and_dry_run_acts_on_nothing(plat, monkeypatch):
    jobs = [{**j, "schedule": {**j["schedule"], "paused": True}} for j in JOBS]
    fake = FakeCde([], jobs)
    monkeypatch.setattr(plat, "cde", fake)
    plat.cde_project("start")
    assert fake.actions() == [("job", "schedule", "unpause", "--name", "rsingh-spend-anl-orchestration")]

    fake = FakeCde(RUNS, JOBS)
    monkeypatch.setattr(plat, "cde", fake)
    monkeypatch.setattr(plat, "DRY", True)
    plat.cde_project("stop")
    assert fake.actions() == []


class FakeCai:
    SECRET = "s3cr3t-token-value"

    def __init__(self, app_status, dep_status):
        self.calls = []
        self.app = {"id": "a1", "name": "Spend Analytics Application - Live", "status": app_status,
                    "cpu": 4, "memory": 8}
        self.deps = [
            ({"id": "m1", "name": "spend-scorer"}, {"id": "b2"}, {"id": "d-new", "status": dep_status,
                                                                  "created_at": "2026-10-05"}),
            ({"id": "m1", "name": "spend-scorer"}, {"id": "b1"}, {"id": "d-old", "status": "stopped",
                                                                  "created_at": "2026-10-01"}),
            ({"id": "m3", "name": "spend-persona"}, {"id": "b3"}, {"id": "d-ret", "status": dep_status,
                                                                   "created_at": "2026-09-30"}),
        ]
        self.job = {"id": "j1", "name": "spend-model-training", "schedule": "", "paused": False,
                    "environment": {"TOKEN": self.SECRET}}

    def __call__(self, method, path, **kw):
        self.calls.append((method, path))
        return {}

    def p(self, path):
        return path

    def apps(self):
        return [self.app]

    def jobs(self):
        return [self.job]

    def active_runs(self, job):
        return [{"id": "r1", "status": "ENGINE_RUNNING"}] if self.app["status"] != "APPLICATION_STOPPED" else []

    def deployments(self):
        return self.deps


def test_cai_stop_stops_app_every_deployment_and_active_runs(plat):
    c = FakeCai("APPLICATION_RUNNING", "deployed")
    plat.cai_project("stop", c)
    assert c.calls == [
        ("POST", "/applications/a1:stop"),
        ("POST", "/models/m1/builds/b2/deployments/d-new:stop"),
        ("POST", "/models/m3/builds/b3/deployments/d-ret:stop"),
        ("POST", "/jobs/j1/runs/r1:stop"),
    ]


def test_cai_start_restarts_newest_deployment_never_the_retired_model(plat):
    c = FakeCai("APPLICATION_STOPPED", "stopped")
    plat.cai_project("start", c)
    assert c.calls == [
        ("POST", "/models/m1/builds/b2/deployments/d-new:restart"),
        ("POST", "/applications/a1:restart"),
    ]


class StubCaiApi:
    """requests.request for the CAI API v2: a :restart without a JSON body is a 404, as on the cluster."""

    def __init__(self, app_status):
        self.app_status, self.posts, self.post_code, self.apps = app_status, [], 200, None

    def __call__(self, method, url, headers=None, timeout=None, **kw):
        path = url.removeprefix("https://cai.example/api/v2")
        if method == "POST":
            self.posts.append((path, kw.get("json")))
            return self._resp(404 if path.endswith(":restart") and "json" not in kw else self.post_code, "{}")
        if path.endswith("/applications"):
            return self._resp(200, json.dumps({"applications": self.apps or [
                {"id": "a1", "name": "Spend Analytics Application - Live", "status": self.app_status}]}))
        key = path.rsplit("/", 1)[-1]
        return self._resp(200, json.dumps({key: [], "model_builds": [], "model_deployments": []}))

    @staticmethod
    def _resp(code, text):
        return types.SimpleNamespace(status_code=code, text=text, json=lambda: json.loads(text))


def _real_cai(plat):
    c = plat.Cai.__new__(plat.Cai)
    c.base, c.h, c.pid = "https://cai.example/api/v2", {}, "p1"
    return c


def test_app_restart_sends_a_json_body_and_a_non_2xx_is_a_failure(plat, monkeypatch, capsys):
    api = StubCaiApi("APPLICATION_STOPPED")
    monkeypatch.setattr(plat.requests, "request", api)
    c = _real_cai(plat)
    plat.cai_project("start", c)
    assert api.posts == [("/projects/p1/applications/a1:restart", {})]

    api.app_status = "APPLICATION_RUNNING"
    plat.cai_project("restart", c)
    assert api.posts[-1] == ("/projects/p1/applications/a1:restart", {})

    with pytest.raises(RuntimeError, match="HTTP 404"):
        c("POST", c.p("/applications/a1:restart"))
    api.post_code = 503
    monkeypatch.setattr(plat, "Cai", lambda: c)
    with pytest.raises(RuntimeError, match="HTTP 503"):
        plat.layer("cai", "restart", "project")
    assert "ERROR RuntimeError" in capsys.readouterr().out


def test_restart_is_cai_applications_only(plat, monkeypatch):
    seen = []
    monkeypatch.setattr(plat, "PROJECT", {k: (lambda a, k=k: seen.append((k, a))) for k in ("cai", "cde")})
    plat.main(["restart", "--only", "cai"])
    plat.main(["restart"])
    assert seen == [("cai", "restart"), ("cai", "restart")]
    for bad in (["restart", "--only", "cde"], ["restart", "--scope", "platform", "--yes-shared"]):
        with pytest.raises(SystemExit, match="restart is for"):
            plat.main(bad)


def test_subledger_restart_touches_only_the_cockpit(plat, monkeypatch):
    api = StubCaiApi("APPLICATION_RUNNING")
    api.apps = [{"id": "a1", "name": "Spend Analytics Application - Live", "status": "APPLICATION_RUNNING"},
                {"id": "a2", "name": "Sub-ledger Reconciliation Cockpit", "status": "APPLICATION_RUNNING"}]
    monkeypatch.setattr(plat.requests, "request", api)
    monkeypatch.setattr(plat, "PRJ", plat.PROJECTS["subledger"])
    plat.cai_project("restart", _real_cai(plat))
    assert api.posts == [("/projects/p1/applications/a2:restart", {})]


def test_status_never_prints_a_job_environment(plat, capsys):
    plat.cai_project("status", FakeCai("APPLICATION_RUNNING", "deployed"))
    out = capsys.readouterr().out
    assert "spend-model-training" in out and FakeCai.SECRET not in out


def test_layers_run_in_order_shared_services_around_the_workloads(plat, monkeypatch):
    seen = []
    monkeypatch.setattr(plat, "PROJECT", {k: (lambda a, k=k: seen.append(("project", k, a))) for k in ("cai", "cde")})
    monkeypatch.setattr(plat, "SHARED", {k: (lambda a, k=k: seen.append(("shared", k, a))) for k in plat.LAYERS})
    plat.main(["stop"])
    assert seen == [("project", "cde", "stop"), ("project", "cai", "stop")]
    seen.clear()
    plat.main(["stop", "--scope", "platform", "--yes-shared"])
    assert seen == [("project", "cde", "stop"), ("shared", "cde", "stop"), ("project", "cai", "stop"),
                    ("shared", "cai", "stop"), ("shared", "cdw", "stop")]
    seen.clear()
    plat.main(["start", "--scope", "platform", "--yes-shared", "--only", "cai"])
    assert seen == [("shared", "cai", "start"), ("project", "cai", "start")]


def test_platform_scope_needs_yes_shared_and_layers_are_checked(plat):
    with pytest.raises(SystemExit, match="--yes-shared"):
        plat.main(["stop", "--scope", "platform"])
    with pytest.raises(SystemExit, match="--yes-shared"):
        plat.main(["start", "--scope", "platform"])
    with pytest.raises(SystemExit, match="unknown layers"):
        plat.main(["stop", "--only", "nifi"])


def test_credentials_come_from_dotenv_only(plat, tmp_path, monkeypatch):
    env = tmp_path / ".env"
    env.write_text("# comment\nSPEND_CAI_HOST=https://cai.example\nexport SPEND_CAI_API_KEY='k'\n\nBAD LINE\n")
    monkeypatch.setenv("SPEND_CAI_HOST", "https://from-the-shell")
    assert plat.dotenv(env) == {"SPEND_CAI_HOST": "https://cai.example", "SPEND_CAI_API_KEY": "k"}
    with pytest.raises(SystemExit, match="not found"):
        plat.dotenv(tmp_path / "missing")
