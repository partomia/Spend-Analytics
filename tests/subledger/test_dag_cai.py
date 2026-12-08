"""The sub-ledger DAG's CAI tasks (Phase 5b step 4) are non-blocking: whatever CAI does, a CAI task
ends success or skipped, never failed, so the CDE stages and dq_check alone decide the run. Airflow
is not installed locally, so the DAG module is imported against stub airflow / cloudera modules and
its CAI calls go to a fake API and a fake clock."""

import importlib.util
import json
import sys
import types
from datetime import datetime, timedelta, timezone

import pytest
import requests

from tests.conftest import ROOT


class Skip(Exception):
    pass


class Op:
    def __init__(self, task_id, **kw):
        self.task_id, self.kw, self.upstream = task_id, kw, set()
        self.retries = kw.get("retries", 1)
        DagStub.tasks[task_id] = self

    def __rshift__(self, other):
        for o in other if isinstance(other, list) else [other]:
            o.upstream.add(self.task_id)
        return other

    def __rrshift__(self, others):
        for o in others:
            self.upstream.add(o.task_id)
        return self


class DagStub:
    tasks: dict = {}

    def __init__(self, **kw):
        self.kw = kw

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


VARS: dict = {}


class Variable:
    @staticmethod
    def get(key, default_var=KeyError):
        if key in VARS:
            return VARS[key]
        if default_var is KeyError:
            raise KeyError(f"Variable {key} does not exist")
        return default_var


@pytest.fixture(scope="module")
def dag():
    mods = {
        "airflow": types.SimpleNamespace(DAG=DagStub),
        "airflow.exceptions": types.SimpleNamespace(AirflowSkipException=Skip),
        "airflow.models": types.SimpleNamespace(Variable=Variable),
        "airflow.operators": types.ModuleType("airflow.operators"),
        "airflow.operators.python": types.SimpleNamespace(PythonOperator=Op),
        "airflow.sensors": types.ModuleType("airflow.sensors"),
        "airflow.sensors.external_task": types.SimpleNamespace(ExternalTaskSensor=Op),
        "cloudera": types.ModuleType("cloudera"),
        "cloudera.cdp": types.ModuleType("cloudera.cdp"),
        "cloudera.cdp.airflow": types.ModuleType("cloudera.cdp.airflow"),
        "cloudera.cdp.airflow.operators": types.ModuleType("cloudera.cdp.airflow.operators"),
        "cloudera.cdp.airflow.operators.cde_operator": types.SimpleNamespace(CDEJobRunOperator=Op),
    }
    saved = {k: sys.modules.get(k) for k in mods}
    sys.modules.update(mods)
    try:
        spec = importlib.util.spec_from_file_location("subledger_dag_under_test",
                                                      ROOT / "cde" / "dags" / "subledger_dag.py")
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
    finally:
        for k, v in saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v
    mod.tasks = dict(DagStub.tasks)
    return mod


class Clock:
    def __init__(self, start: datetime):
        self.t = start.timestamp()

    def time(self):
        return self.t

    def sleep(self, s):
        self.t += s


class Resp:
    def __init__(self, code=200, body=None):
        self.status_code, self.body = code, body or {}

    def json(self):
        return self.body

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")


class FakeCai:
    """Job runs on a script: statuses[job] is the sequence a run's GETs return (the last repeats)."""

    def __init__(self, statuses=None, post_times_out=False):
        self.statuses = statuses or {}
        self.post_times_out = post_times_out
        self.runs, self.posts, self.stops, self.hooks = {}, [], [], []
        self.RequestException, self.HTTPError = requests.RequestException, requests.HTTPError

    def post(self, url, json=None, headers=None, timeout=None):
        if url.startswith("https://hooks"):
            self.hooks.append(json)
            return Resp()
        if url.endswith(":stop"):
            self.stops.append(url.rsplit("/", 1)[1][:-5])
            return Resp()
        job = url.split("/jobs/")[1].split("/")[0]
        self.posts.append((job, json["environment"]))
        rid = f"run{len(self.posts)}"
        self.runs[rid] = {"job": job, "env": json["environment"], "polls": 0,
                          "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")}
        if self.post_times_out:
            self.post_times_out = False
            raise requests.ReadTimeout("read timeout")
        return Resp(body={"id": rid})

    def get(self, url, params=None, headers=None, timeout=None):
        tail = url.rsplit("/", 1)[1]
        if tail == "runs":
            job = url.split("/jobs/")[1].split("/")[0]
            return Resp(body={"job_runs": [{"id": k, "created_at": r["created_at"], "environment": json.dumps(r["env"])}
                                           for k, r in reversed(self.runs.items()) if r["job"] == job]})
        r = self.runs[tail]
        seq = self.statuses.get(r["job"], ["ENGINE_RUNNING", "ENGINE_SUCCEEDED"])
        status = seq[min(r["polls"], len(seq) - 1)]
        r["polls"] += 1
        return Resp(body={"status": status})


JOB_IDS = {"SUBL_CAI_SYNC_JOB_ID": "sync", "SUBL_CAI_TRAIN_JOB_ID": "train", "SUBL_CAI_EVALUATE_JOB_ID": "eval",
           "SUBL_CAI_SCORE_JOB_ID": "score", "SUBL_CAI_DEPLOY_JOB_ID": "deploy"}
START = datetime(2026, 12, 9, 1, 0, tzinfo=timezone.utc)      # a Wednesday's 01:00 run (as_of 12-07)


@pytest.fixture
def cai(dag, monkeypatch):
    VARS.clear()
    VARS.update({"SUBL_CAI_ENABLED": "true", "SUBL_CAI_HOST": "https://ml.example/", "SUBL_CAI_PROJECT_ID": "p1",
                 "SUBL_CAI_API_KEY": "k", "SUBL_ALERT_WEBHOOK": "https://hooks.example/x", **JOB_IDS})
    fake = FakeCai()
    monkeypatch.setattr(dag, "requests", fake)
    clock = Clock(START + timedelta(minutes=55))
    monkeypatch.setattr(dag, "clock", clock)
    return fake


def ctx(run_date=START, params=None, started=START):
    run = types.SimpleNamespace(run_type="scheduled", start_date=started)
    return {"params": {"as_of": "", "mode": "", "retrain": "", **(params or {})}, "dag_run": run,
            "data_interval_end": run_date, "run_id": "scheduled__x"}


def call(dag, task_id, c):
    return dag.tasks[task_id].kw["python_callable"](**c)


def test_the_cai_tasks_follow_dq_check_and_can_never_fail_the_run(dag):
    t = dag.tasks
    assert t["cai_sync"].upstream == {"dq_check"}
    assert t["cai_retrain"].upstream == {"cai_sync"}
    assert t["cai_score"].upstream == {"cai_sync", "cai_retrain"}
    assert t["cai_deploy"].upstream == {"cai_sync", "cai_retrain", "cai_score"}
    for name in ("cai_sync", "cai_retrain", "cai_score", "cai_deploy"):
        kw = t[name].kw
        assert kw["execution_timeout"] is None and kw["retries"] == 0
    assert t["cai_score"].kw["trigger_rule"] == t["cai_deploy"].kw["trigger_rule"] == "none_failed_min_one_success"
    # nothing downstream of a CAI task: dq_check stays the last CDE word
    assert not any(u.startswith("cai_") for n, op in t.items() if not n.startswith("cai_") for u in op.upstream)


def test_off_unless_enabled(dag, cai):
    VARS["SUBL_CAI_ENABLED"] = ""
    with pytest.raises(Skip, match="SUBL_CAI_ENABLED"):
        call(dag, "cai_sync", ctx())
    assert cai.posts == []


def test_a_run_is_started_with_the_nights_as_of_and_followed(dag, cai):
    assert call(dag, "cai_sync", ctx()) == "run1"
    assert cai.posts == [("sync", {"SUBL_AS_OF": "2026-12-07", "SUBL_RUN_ID": "", "SUBL_TRIGGERED_BY": "airflow"})]
    assert call(dag, "cai_score", ctx()) == "run2" and cai.posts[1][0] == "score"
    assert call(dag, "cai_deploy", ctx()) == "run3" and cai.posts[2][0] == "deploy"
    assert cai.hooks == []


def test_a_failed_cai_run_alerts_and_skips(dag, cai, capsys):
    cai.statuses["score"] = ["ENGINE_RUNNING", "ENGINE_FAILED"]
    with pytest.raises(Skip, match="alerted"):
        call(dag, "cai_score", ctx())
    assert "SUBL_CAI_ALERT" in capsys.readouterr().out
    assert len(cai.hooks) == 1 and cai.hooks[0]["task"] == "score" and "ended failed" in cai.hooks[0]["error"]


def test_a_run_stuck_in_scheduling_is_stopped_and_alerted(dag, cai):
    cai.statuses["score"] = ["ENGINE_SCHEDULING"]
    with pytest.raises(Skip, match="still scheduling"):
        call(dag, "cai_score", ctx())
    assert cai.stops == ["run1"] and len(cai.posts) == 1 and len(cai.hooks) == 1


def test_a_run_that_never_got_an_engine_says_so(dag, cai):
    cai.statuses["sync"] = ["ENGINE_SCHEDULING", "ENGINE_SKIPPED"]
    with pytest.raises(Skip, match="without an engine"):
        call(dag, "cai_sync", ctx())


def test_a_long_run_is_stopped_before_the_dagrun_timeout(dag, cai):
    cai.statuses["deploy"] = ["ENGINE_RUNNING"]
    with pytest.raises(Skip, match="not finished by its limit"):
        call(dag, "cai_deploy", ctx())
    # 01:55 + 50 min (deploy's limit) is before 03:50 (04:00 - CAI_MARGIN)
    assert cai.stops == ["run1"]
    assert dag.clock.time() <= (START + timedelta(minutes=55 + 50, seconds=dag.CAI_POLL_S)).timestamp()
    # late in the night: the run's limit comes first, and with under 5 min left nothing starts
    dag.clock.t = (START + dag.DAGRUN_TIMEOUT - dag.CAI_MARGIN - timedelta(minutes=4)).timestamp()
    n = len(cai.posts)
    with pytest.raises(Skip, match="under 5 min left"):
        call(dag, "cai_score", ctx())
    assert len(cai.posts) == n


def test_a_post_that_timed_out_but_created_the_run_is_followed_not_repeated(dag, cai):
    cai.post_times_out = True
    assert call(dag, "cai_sync", ctx()) == "run1"
    assert len(cai.posts) == 1


def test_retraining_on_the_sunday_run_date_only(dag, cai):
    sunday = datetime(2026, 12, 13, 1, 0, tzinfo=timezone.utc)
    assert sunday.weekday() == dag.RETRAIN_WEEKDAY
    with pytest.raises(Skip, match="not the retraining night"):
        call(dag, "cai_retrain", ctx())
    assert cai.posts == []
    dag.clock.t = (sunday + timedelta(minutes=55)).timestamp()
    assert call(dag, "cai_retrain", ctx(run_date=sunday, started=sunday)) == ["run1", "run2"]
    assert [p[0] for p in cai.posts] == ["train", "eval"]
    assert cai.posts[1][1]["SUBL_EVAL_REGISTER"] == "1" and cai.posts[1][1]["SUBL_AS_OF"] == "2026-12-11"
    dag.clock.t = (START + timedelta(minutes=55)).timestamp()
    assert call(dag, "cai_retrain", ctx(params={"retrain": "yes"})) == ["run3", "run4"]
    with pytest.raises(Skip):
        call(dag, "cai_retrain", ctx(run_date=sunday, started=sunday, params={"retrain": "no"}))


def test_a_failed_training_does_not_start_the_evaluation(dag, cai):
    cai.statuses["train"] = ["ENGINE_FAILED"]
    with pytest.raises(Skip, match="alerted"):
        call(dag, "cai_retrain", ctx(params={"retrain": "yes"}))
    assert [p[0] for p in cai.posts] == ["train"]


def test_missing_variables_alert_rather_than_fail(dag, cai):
    del VARS["SUBL_CAI_SCORE_JOB_ID"]
    with pytest.raises(Skip, match="alerted"):
        call(dag, "cai_score", ctx())
