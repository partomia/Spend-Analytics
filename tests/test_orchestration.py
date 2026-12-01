"""The DAG and the drill script name CDE jobs, CAI jobs and Airflow Variables by
string; a mismatch with deploy_jobs.sh or the job files only shows up on the
cluster (404 "job not found", or a CAI job reading the wrong env var). Airflow
is not installed locally or in CI, so these checks read the files as text."""

import re

from spend.config import ROOT, settings

DAG = (ROOT / "cde" / "dags" / "spend_dag.py").read_text()
DEPLOY = (ROOT / "cde" / "scripts" / "deploy_jobs.sh").read_text()
DRILL = (ROOT / "cde" / "scripts" / "backfill_drill.sh").read_text()
DEPLOY_DAG = (ROOT / "cde" / "scripts" / "deploy_dag.sh").read_text()
CI = (ROOT / ".github" / "workflows" / "ci.yml").read_text()

CAI_VARS = ["SPEND_CAI_HOST", "SPEND_CAI_PROJECT_ID", "SPEND_CAI_API_KEY", "SPEND_CAI_CATEGORISE_JOB_ID",
            "SPEND_CAI_FEATURES_JOB_ID", "SPEND_CAI_TRAIN_JOB_ID", "SPEND_CAI_EVALUATE_JOB_ID"]


def _const(text: str, name: str) -> str:
    return re.search(rf'^{name}="?\$?{{?(?:{name}:-)?([\w-]+)', text, re.M).group(1)


def _deployed_suffixes() -> set[str]:
    return set(re.findall(r'^create_job "\$\{JOB_PREFIX\}-([\w-]+)"', DEPLOY, re.M))


def test_prefixes_agree():
    prefix = settings()["databases"]["prefix"]
    assert re.search(r'^DB_PREFIX = "(\w+)"', DAG, re.M).group(1) == prefix
    assert _const(DEPLOY, "DB_PREFIX") == _const(DRILL, "DB_PREFIX") == prefix
    job_prefix = re.search(r'^JOB_PREFIX = "([\w-]+)"', DAG, re.M).group(1)
    assert _const(DEPLOY, "JOB_PREFIX") == _const(DRILL, "JOB_PREFIX") == job_prefix == "rsingh-spend-anl"


def test_deployed_jobs_point_at_existing_files():
    files = re.findall(r'^create_job "\$\{JOB_PREFIX\}-[\w-]+"\s+"([\w/.]+)"', DEPLOY, re.M)
    assert len(files) == 6
    for f in files:
        assert (ROOT / f).is_file(), f


def test_dag_and_drill_only_run_deployed_jobs():
    pipeline = {"generate-bronze", "dq-check", "build-silver", "build-gold-features"}
    assert _deployed_suffixes() == pipeline | {"export-parquet", "push-databricks"}
    assert set(re.findall(r'job_name=f"\{JOB_PREFIX\}-([\w-]+)"', DAG)) == pipeline | {"export-parquet",
                                                                                     "push-databricks"}
    # a backfill must not export: each batch is a diff against the last exported snapshot
    assert set(re.findall(r'"\$\{JOB_PREFIX\}-([\w-]+)"', DRILL)) == pipeline


def test_export_job_mounts_the_token_key():
    import yaml
    cred = yaml.safe_load((ROOT / "config" / "export.yaml").read_text())["key_credential"]
    line = next(l for l in DEPLOY.splitlines() if "-export-parquet" in l and l.startswith("create_job"))
    assert line.endswith('--workload-credential "${TOKEN_CREDENTIAL}"')
    assert _const(DEPLOY, "TOKEN_CREDENTIAL") == cred
    assert re.search(r"^\s+dq_gold >> export >> push$", DAG, re.M)


def test_push_job_mounts_the_databricks_token():
    import yaml
    cred = yaml.safe_load((ROOT / "config" / "export.yaml").read_text())["databricks_push"]["credential"]
    line = next(l for l in DEPLOY.splitlines() if "-push-databricks" in l and l.startswith("create_job"))
    assert line.endswith('--workload-credential "${DATABRICKS_CREDENTIAL}"')
    assert _const(DEPLOY, "DATABRICKS_CREDENTIAL") == cred
    # the push runs on small resources of its own, set after the pipeline jobs
    assert DEPLOY.index("RESOURCES=(--driver-cores 1") < DEPLOY.index(line)
    assert DEPLOY.index("RESOURCES=(--driver-cores 1") > DEPLOY.index('create_job "${JOB_PREFIX}-export-parquet"')


def test_dag_has_fourteen_tasks_in_pipeline_order():
    chain = re.search(r"^\s+\((generate >> [^)]+)\)", DAG, re.M | re.S).group(1)
    assert [t.strip() for t in chain.split(">>")] == [
        "generate", "dq_bronze", "silver", "dq_silver", "categorise", "gold", "dq_gold",
        "features", "train", "evaluate", "refresh"]
    assert 'task_id="refresh_endpoint", python_callable=refresh_endpoint' in DAG
    assert re.findall(r'dq_task\("(\w+)", "(\w+)"\)', DAG) == [
        ("dq_bronze", "bronze"), ("dq_silver", "silver"), ("dq_gold", "gold")]
    assert re.findall(r'cai_task\("(\w+)", "(\w+)"\)', DAG) == [
        ("cai_categorise", "SPEND_CAI_CATEGORISE_JOB_ID"),
        ("cai_feature_engineering", "SPEND_CAI_FEATURES_JOB_ID"),
        ("cai_model_training", "SPEND_CAI_TRAIN_JOB_ID"),
        ("cai_model_evaluation", "SPEND_CAI_EVALUATE_JOB_ID")]
    task_ids = re.findall(r'task_id="(\w+)"', DAG) + [t for t, _ in re.findall(r'_task\("(\w+)", "(\w+)"\)', DAG)]
    assert 'task_id="deploy_registry_model", python_callable=deploy_registry_model' in DAG
    assert re.search(r"^\s+evaluate >> registry_deploy$", DAG, re.M)
    assert len(set(task_ids)) == 14


def test_every_overridden_run_repeats_the_db_prefix():
    # run-time args replace the job's own args
    for args in re.findall(r'"args": \[(.+?)\]', DAG, re.S):
        assert args.lstrip().startswith('"--db-prefix", DB_PREFIX')
    assert 'run() { cde job run --name "$1" --arg=--db-prefix --arg="${DB_PREFIX}"' in DRILL


def test_cai_variables_and_environment():
    assert set(re.findall(r'''["'](SPEND_CAI_\w+)["']''', DAG.split('"""', 2)[2])) == set(CAI_VARS)
    for var in CAI_VARS:
        assert var in DAG.split('"""')[1], f"{var} missing from the DAG docstring"
    assert 'env = {"SPEND_RUN_DATE": as_of, "SPEND_TRIGGERED_BY": "airflow"}' in DAG
    # every CAI job the DAG triggers reads both variables
    for job in ("categorise", "feature_engineering", "train_models", "evaluate_models"):
        text = (ROOT / "cai" / "jobs" / f"{job}.py").read_text()
        assert 'os.environ.get("SPEND_RUN_DATE")' in text, job
    # triggered_by enters at feature engineering and travels in the manifest to the model run
    for job in ("categorise", "feature_engineering"):
        text = (ROOT / "cai" / "jobs" / f"{job}.py").read_text()
        assert 'os.environ.get("SPEND_TRIGGERED_BY")' in text, job
    assert all(v in DRILL for v in CAI_VARS if v not in {"SPEND_CAI_FEATURES_JOB_ID", "SPEND_CAI_TRAIN_JOB_ID",
                                                          "SPEND_CAI_EVALUATE_JOB_ID"})


def test_schedule_and_dag_registration():
    assert 'DAILY = "0 21 * * *"' in DAG
    assert 'dag_id="spend_analytics_pipeline"' in DAG
    assert 'DAG_PATH="cde/dags/spend_dag.py"' in DEPLOY_DAG
    assert "rsingh-spend-anl-orchestration" in DEPLOY_DAG and "rsingh-spend-anl-pipeline" in DEPLOY_DAG
    assert _const(DEPLOY, "REPO_NAME") == "rsingh-spend-anl-pipeline"
    assert _const(DEPLOY, "PYTHON_ENV") == "rsingh-spend-anl-python-env"


def test_dag_bounds_every_run_and_task():
    # runs stuck "running" for days hold the shared vcluster quota
    assert "max_active_runs=1," in DAG and "dagrun_timeout=DAGRUN_TIMEOUT," in DAG
    assert '"execution_timeout": SPARK_TIMEOUT,' in DAG.split("default_args = {")[1].split("}")[0]
    for task in ("trigger_cai_job", "refresh_endpoint", "deploy_registry_model"):
        call = re.search(rf"PythonOperator\([^)]*python_callable={task}.*?\)\n", DAG, re.S).group(0)
        assert "execution_timeout=" in call, task
    assert re.search(r"^DAGRUN_TIMEOUT = timedelta\(hours=(\d+)\)", DAG, re.M).group(1) in {str(h) for h in range(1, 24)}
    assert "status[in]running,starting" in DEPLOY_DAG.split("\ncde repository sync")[0]


def test_ci_runs_the_kpi_gate_after_the_tests():
    assert "train-validate:" in CI and "needs: test" in CI
    train = CI.split("train-validate:")[1]
    assert "requirements-train-ci.txt" in train
    assert "--ignore-gate" not in train
    assert "--stub" not in train
    assert "--inject-bad-data" in CI.split("train-validate:")[0]


def test_cde_python_env_has_what_the_jobs_import():
    reqs = (ROOT / "cde" / "resources" / "requirements.txt").read_text()
    jobs = "".join(p.read_text() for p in (ROOT / "cde" / "jobs").glob("*.py"))
    if re.search(r"mapInArrow|mapInPandas|applyInPandas|pandas_udf|toPandas", jobs):
        assert re.search(r"^pyarrow==", reqs, re.M)       # PySpark checks for it on the driver
    assert re.search(r"^great_expectations==1\.23\.2", reqs, re.M)


def test_endpoint_refresh_names_the_model_and_the_registry_model():
    from ci.cai_jobs import MODEL

    assert re.search(r'^ENDPOINT_MODEL = "([\w-]+)"', DAG, re.M).group(1) == MODEL["name"]
    assert re.search(r'^REGISTRY_MODEL = "([\w-]+)"', DAG, re.M).group(1) == settings()["registry"]["model_name"]
    assert ":restart" in DAG and '"action": "categorise"' in DAG


def test_registry_deploy_matches_the_script_and_the_features():
    from ci.deploy_registered_model import WORKBENCH_MODEL
    from spend.features import PERSONA_FEATURES

    assert re.search(r'^REGISTRY_ENDPOINT = "([\w-]+)"', DAG, re.M).group(1) == WORKBENCH_MODEL["name"]
    assert int(re.search(r"^PERSONA_FEATURE_COUNT = (\d+)", DAG, re.M).group(1)) == len(PERSONA_FEATURES)
    task = DAG.split("def deploy_registry_model")[1]
    assert f'"cpu": {WORKBENCH_MODEL["cpu"]}, "memory": {WORKBENCH_MODEL["memory"]}, "replicas": 1' in task
    assert '"kernel": "python3"' in task


def test_registry_versions_are_paged_and_a_stopped_scorer_is_skipped():
    # the model GET returns 10 versions per page, unordered: every version lookup must page
    for name, text in (("DAG", DAG), ("deploy_registered_model.py",
                                       (ROOT / "ci" / "deploy_registered_model.py").read_text())):
        for call in re.findall(r'\(\s*"GET", f"/registry/models/\{[^}]+\}"[^)]*\)', text):
            assert "page_size" in call or "params=" in call, f"{name}: unpaged {call}"
        assert "next_page_token" in text, name
    assert "versions = _versions(api, model[\"model_id\"])" in DAG
    refresh = DAG.split("def refresh_endpoint")[1].split("\ndef ")[0]
    assert "raise AirflowSkipException(f\"{ENDPOINT_MODEL} is stopped" in refresh


def _dag_function(name: str, **namespace):
    import ast

    node = next(n for n in ast.parse(DAG).body if isinstance(n, ast.FunctionDef) and n.name == name)
    exec(compile(ast.Module(body=[node], type_ignores=[]), "spend_dag.py", "exec"), namespace)
    return namespace[name]


class _FakeCai:
    """requests stand-in for the job runs endpoint: scripted POST outcomes, a list of runs."""

    class RequestException(Exception):
        pass

    class HTTPError(RequestException):
        pass

    def __init__(self, posts, runs=()):
        self.posts, self.runs, self.post_calls = list(posts), list(runs), 0

    def post(self, url, **_):
        self.post_calls += 1
        outcome = self.posts.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        status, body = outcome
        resp = type("R", (), {"status_code": status, "json": lambda s: body})()

        def raise_for_status(_=None):
            if status >= 400:
                raise _FakeCai.HTTPError(f"HTTP {status}")
        resp.raise_for_status = raise_for_status
        return resp

    def get(self, url, **_):
        runs = self.runs
        return type("R", (), {"json": lambda s: {"job_runs": runs}})()


def _start_cai_run(fake):
    import json as json_mod
    from datetime import datetime, timedelta, timezone

    class AirflowException(Exception):
        pass

    fn = _dag_function("_start_cai_run", requests=fake, json=json_mod, AirflowException=AirflowException,
                       datetime=datetime, timedelta=timedelta, timezone=timezone,
                       time=type("T", (), {"sleep": staticmethod(lambda s: None)}))
    return fn, AirflowException


def test_cai_run_post_that_timed_out_but_started_is_followed_not_repeated():
    import json as json_mod
    from datetime import datetime, timezone

    env = {"SPEND_RUN_DATE": "2026-11-24", "SPEND_TRIGGERED_BY": "airflow"}
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    fake = _FakeCai([_FakeCai.RequestException("Read timed out")],
                    runs=[{"id": "other", "created_at": now, "environment": json_mod.dumps({"SPEND_RUN_DATE": "x"})},
                          {"id": "mine", "created_at": now, "environment": json_mod.dumps(env)}])
    fn, _ = _start_cai_run(fake)
    assert fn("u", {}, env) == "mine" and fake.post_calls == 1


def test_cai_run_post_retries_5xx_and_fails_fast_on_4xx():
    import pytest

    env = {"SPEND_RUN_DATE": "2026-11-24", "SPEND_TRIGGERED_BY": "airflow"}
    fake = _FakeCai([(503, {}), _FakeCai.RequestException("Name or service not known"), (200, {"id": "r1"})])
    fn, airflow_exc = _start_cai_run(fake)
    assert fn("u", {}, env) == "r1" and fake.post_calls == 3

    fake = _FakeCai([(400, {})])
    fn, _ = _start_cai_run(fake)
    with pytest.raises(_FakeCai.HTTPError):
        fn("u", {}, env)

    fake = _FakeCai([_FakeCai.RequestException("down")] * 4)
    fn, airflow_exc = _start_cai_run(fake)
    with pytest.raises(airflow_exc):
        fn("u", {}, env)
    assert fake.post_calls == 4


def test_cai_run_that_never_left_scheduling_names_the_quota():
    import pytest

    class AirflowException(Exception):
        pass

    statuses = iter(["ENGINE_SCHEDULING", "ENGINE_SCHEDULING", "ENGINE_FAILED"])
    resp = type("R", (), {"raise_for_status": lambda s: None, "json": lambda s: {"status": next(statuses)}})
    fake_requests = type("Q", (), {"RequestException": Exception, "get": staticmethod(lambda *a, **k: resp())})
    fn = _dag_function("trigger_cai_job", requests=fake_requests, AirflowException=AirflowException,
                       AirflowSkipException=AirflowException, Variable=type("V", (), {
                           "get": staticmethod(lambda name, default_var=None: "https://cai" if "HOST" in name else "x")}),
                       _start_cai_run=lambda url, headers, env: "run1", CAI_DEADLINE_MIN=90,
                       TERMINAL_OK={"succeeded"}, TERMINAL_BAD={"failed", "stopped", "timedout"},
                       time=type("T", (), {"sleep": staticmethod(lambda s: None), "time": staticmethod(lambda: 0)}))
    with pytest.raises(AirflowException, match="never left scheduling"):
        fn("2026-11-28", "SPEND_CAI_TRAIN_JOB_ID")
