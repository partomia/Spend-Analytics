"""
Airflow DAG (CDE): daily sub-ledger pipeline, a sensor and 11 CDE Spark stages, then 4 non-blocking
CAI tasks (16 tasks).

  wait_spend_silver                       (sensor: Spend's dq_silver for run_date succeeded, R39)
    -> check_pins                         (R36 pre-flight: fail fast if a pinned snapshot is gone)
    -> generate_legs -> generate_settlement -> generate_ops_actions -> build_journal
    -> build_balances + gl_rollup         (both read journal_line only: side by side)
    -> reconcile -> match_candidates
    -> build_training_set                 (incremental, R45: the night's point-in-time rows + snapshots)
    -> dq_check                           (30 checks; a failed check fails the run)
    -> cai_sync                           (CAI subl-sync-code: the project on feature/subledger)
    -> cai_retrain                        (the retraining night only: subl-model-training, then
                                           subl-model-evaluation, which registers a gated champion)
    -> cai_score                          (subl-score-breaks: model_match, break_triage for as_of)
    -> cai_deploy                         (subl-deploy-scorer: a new champion version built and deployed
                                           with the last-good fallback; the version already serving is
                                           left alone, "champion unchanged, no deploy")

Non-blocking CAI tasks (Phase 5b step 4): the CDE stages and dq_check alone decide the run's state.
A CAI step that fails, stalls in scheduling (CAI_STALL_MIN) or runs out of time is stopped, logged
with the marker SUBL_CAI_ALERT, posted to the Variable SUBL_ALERT_WEBHOOK when set, and ends
skipped, never failed. They have no execution_timeout and finish CAI_MARGIN before dagrun_timeout,
which would fail the run. Off unless the Variable SUBL_CAI_ENABLED is "true" (ci/setup_cai.py
--project subledger prints the SUBL_CAI_* job-id Variables). Retraining runs on RETRAIN_WEEKDAY of
the run date (Sunday, the full-rebuild night); {"retrain": "yes" | "no"} overrides it.

The jobs are cde/scripts/deploy_subl_jobs.sh's (rsingh-spend-anl-subl-<stage>). The journal posts
settlement_line and the OPS_* legs, so settlement and ops run before it. At most two jobs run at
once (8 x 4-core executors each), so the run never takes the shared vcluster's quota from CXR and
the MCC stream (docs/SUBLEDGER_SIZING.md).

Sensor: Spend's run for as_of D has logical date D 21:00 UTC (spend_dag.py: as_of = interval end -
1 day), and its dq_silver task succeeds only once silver for D is built and passed Great
Expectations. The sensor waits for exactly that task (reschedule mode, so it holds no worker) and
fails fast if Spend's run failed.

Scheduled daily at 01:00 UTC (06:30 IST, R39): after Collections (00:30, ~21 min), before CXR
(01:30) and the MCC stream (03:30) need the quota, sized to end within 90 min of 04:00's limit.
A scheduled run's as_of is the interval end - 2 days: the run at 01:00 on D+2 processes D, which
Spend's 21:00 run on D+1 built. Manual trigger (Trigger DAG w/ config): {"as_of": "2026-12-02"};
empty = two days ago.

Incremental writes (Phase 4c): generate_settlement runs --mode auto, incremental unless config
incremental (config/subledger.yaml) says full: switched off, a run date (RUN_DATE: the scheduled
run's day, or today for a manual run) on full_rebuild_weekday (Sunday), a first run or a new
generator.version. {"mode": "full"} forces a full rebuild.
"""

import json
import time as clock
from datetime import date, datetime, time, timedelta, timezone

import requests
from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.models import Variable
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from cloudera.cdp.airflow.operators.cde_operator import CDEJobRunOperator

JOB_PREFIX = "rsingh-spend-anl-subl"
DB_PREFIX = "rsingh_spend_anl"
SPEND_DAG_ID = "spend_analytics_pipeline"
SPEND_DQ_TASK = "dq_silver"
SPEND_LOGICAL_HOUR = 21                         # spend_dag.py DAILY
AS_OF = ("{{ params.as_of or ((data_interval_end - macros.timedelta(days=2)).strftime('%Y-%m-%d') "
         "if dag_run.run_type == 'scheduled' else (macros.datetime.utcnow() - macros.timedelta(days=2))"
         ".strftime('%Y-%m-%d')) }}")
MODE = "{{ params.mode or 'auto' }}"            # incremental stages only (generate_settlement)
RUN_DATE = ("{{ data_interval_end.strftime('%Y-%m-%d') if dag_run.run_type == 'scheduled' "
            "else macros.datetime.utcnow().strftime('%Y-%m-%d') }}")
DAILY = "0 1 * * *"
STAGE_TIMEOUT = timedelta(minutes=60)           # settlement, the slowest, ~23 min plus queueing
SENSOR_TIMEOUT = timedelta(hours=2)             # Spend's dq_silver normally ends ~21:17 UTC
DAGRUN_TIMEOUT = timedelta(hours=3)             # 01:00 + 3 h = 04:00, the window's end (R39)
# CAI (non-blocking): job-id Variables, per-job limits in minutes
CAI_JOBS = {"sync": ("SUBL_CAI_SYNC_JOB_ID", 15), "train": ("SUBL_CAI_TRAIN_JOB_ID", 30),
            "evaluate": ("SUBL_CAI_EVALUATE_JOB_ID", 30), "score": ("SUBL_CAI_SCORE_JOB_ID", 30),
            "deploy": ("SUBL_CAI_DEPLOY_JOB_ID", 50)}
CAI_STALL_MIN = 20                              # longer in scheduling: no room on the workbench
CAI_MARGIN = timedelta(minutes=10)              # every CAI step ends this long before dagrun_timeout
CAI_POLL_S = 30
RETRAIN_WEEKDAY = 6                             # Sunday (date.weekday), generate_settlement's full rebuild
CAI_OK = {"succeeded"}
CAI_BAD = {"failed", "stopped", "timedout", "skipped"}


def as_of_date(context) -> date:
    """The as_of AS_OF renders, for the sensor (which takes a function, not a template)."""
    given = (context.get("params") or {}).get("as_of")
    if given:
        return date.fromisoformat(given)
    if context["dag_run"].run_type == "scheduled":
        return (context["data_interval_end"] - timedelta(days=2)).date()
    return (datetime.now(timezone.utc) - timedelta(days=2)).date()


def spend_logical_date(logical_date, **context) -> datetime:
    """The logical date of Spend's DAG run that built silver for this run's as_of."""
    return datetime.combine(as_of_date(context), time(SPEND_LOGICAL_HOUR), tzinfo=timezone.utc)


def run_date(context) -> date:
    """RUN_DATE's date: the scheduled run's day, today for a manual run."""
    if context["dag_run"].run_type == "scheduled":
        return context["data_interval_end"].date()
    return datetime.now(timezone.utc).date()


def retrain_night(context) -> bool:
    given = ((context.get("params") or {}).get("retrain") or "").lower()
    if given in ("yes", "no"):
        return given == "yes"
    return run_date(context).weekday() == RETRAIN_WEEKDAY


class CaiError(Exception):
    pass


class Cai:
    """The rsingh-subledger project's job runs through the CAI API v2 (Variables SUBL_CAI_*)."""

    def __init__(self, deadline: float):
        self.host = Variable.get("SUBL_CAI_HOST").rstrip("/")
        self.project = Variable.get("SUBL_CAI_PROJECT_ID")
        self.headers = {"Authorization": f"Bearer {Variable.get('SUBL_CAI_API_KEY')}",
                        "Content-Type": "application/json"}
        self.deadline = deadline

    def url(self, job: str) -> str:
        return f"{self.host}/api/v2/projects/{self.project}/jobs/{job}/runs"

    def start(self, job: str, env: dict, attempts: int = 4) -> str:
        """POST a run, retrying network errors and 5xx. A POST that timed out may still have created
        the run, so before each retry the job's newest runs are checked for one with this env
        started since the first attempt: never a second run."""
        since = (datetime.now(timezone.utc) - timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%S")
        for attempt in range(1, attempts + 1):
            try:
                resp = requests.post(self.url(job), json={"environment": env}, headers=self.headers, timeout=120)
                if resp.status_code < 500:
                    resp.raise_for_status()
                    return resp.json()["id"]
                error = f"HTTP {resp.status_code}"
            except requests.HTTPError:
                raise
            except requests.RequestException as e:
                error = str(e)
            print(f"CAI run POST failed at {datetime.now(timezone.utc):%H:%M:%S} UTC ({error})")
            if attempt == attempts:
                raise CaiError(f"CAI job run not started after {attempts} attempts: {error}")
            clock.sleep(30 * attempt)
            try:
                runs = requests.get(self.url(job), params={"page_size": 5, "sort": "-created_at"},
                                    headers=self.headers, timeout=60).json().get("job_runs", [])
            except (requests.RequestException, ValueError):
                runs = []
            for run in runs:
                try:
                    run_env = json.loads(run.get("environment") or "{}")
                except ValueError:
                    run_env = {}
                if run.get("created_at", "") >= since and all(run_env.get(k) == v for k, v in env.items()):
                    print(f"the failed POST did start run {run['id']}: following it")
                    return run["id"]
        raise CaiError("unreachable")

    def stop(self, job: str, run_id: str) -> None:
        try:
            requests.post(f"{self.url(job)}/{run_id}:stop", json={}, headers=self.headers, timeout=60)
            print(f"CAI run {run_id}: stop requested")
        except requests.RequestException as e:
            print(f"CAI run {run_id}: stop not sent ({e})")

    def run(self, name: str, env: dict) -> str:
        """Start the job's run and follow it to success; stopped and CaiError when it fails, stalls in
        scheduling for CAI_STALL_MIN or would end after the task's deadline."""
        var, minutes = CAI_JOBS[name]
        job = Variable.get(var)
        if clock.time() + 5 * 60 > self.deadline:
            raise CaiError(f"{name}: under 5 min left before the run's limit, not started")
        run_id = self.start(job, env)
        t0 = clock.time()
        deadline = min(t0 + minutes * 60, self.deadline)
        print(f"CAI {name} run {run_id} started with {env}")
        status, scheduling = "", True
        while True:
            clock.sleep(CAI_POLL_S)
            try:
                r = requests.get(f"{self.url(job)}/{run_id}", headers=self.headers, timeout=60)
                r.raise_for_status()
                status = str(r.json().get("status", "")).lower().replace("engine_", "")
            except requests.RequestException as e:
                print(f"CAI run {run_id}: status not readable ({e})")
            print(f"CAI {name} run {run_id}: {status} ({(clock.time() - t0) / 60:.1f} min)")
            if status in CAI_OK:
                return run_id
            if status in CAI_BAD:
                raise CaiError(f"{name} run {run_id} ended {status}"
                               + (" without an engine (no room on the workbench)" if scheduling else ""))
            scheduling = scheduling and status in ("", "scheduling", "pending")
            if scheduling and clock.time() - t0 > CAI_STALL_MIN * 60:
                self.stop(job, run_id)
                raise CaiError(f"{name} run {run_id} still scheduling after {CAI_STALL_MIN} min: stopped")
            if clock.time() > deadline:
                self.stop(job, run_id)
                raise CaiError(f"{name} run {run_id} not finished by its limit ({status}): stopped")


def cai_env(context) -> dict:
    # SUBL_RUN_ID "": the jobs take the latest CDE run for as_of, not the project environment's pin
    return {"SUBL_AS_OF": as_of_date(context).isoformat(), "SUBL_RUN_ID": "", "SUBL_TRIGGERED_BY": "airflow"}


def alert(context, step: str, error: Exception) -> None:
    msg = {"dag": "subledger_pipeline", "run_id": context.get("run_id"), "task": step,
           "as_of": as_of_date(context).isoformat(), "error": str(error)[:2000],
           "at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    print(f"SUBL_CAI_ALERT {json.dumps(msg)}")
    hook = Variable.get("SUBL_ALERT_WEBHOOK", default_var="")
    if hook:
        try:
            requests.post(hook, json=msg, timeout=30).raise_for_status()
        except requests.RequestException as e:
            print(f"alert webhook failed: {e}")


def cai_step(step):
    """A non-blocking task: off without SUBL_CAI_ENABLED; any error alerts and skips the task."""
    def task(**context):
        if Variable.get("SUBL_CAI_ENABLED", default_var="").lower() != "true":
            raise AirflowSkipException("CAI steps off (Variable SUBL_CAI_ENABLED is not \"true\")")
        try:
            started = context["dag_run"].start_date or datetime.now(timezone.utc)
            return step(Cai((started + DAGRUN_TIMEOUT - CAI_MARGIN).timestamp()), context)
        except AirflowSkipException:
            raise
        except Exception as e:
            alert(context, step.__name__, e)
            raise AirflowSkipException(f"non-blocking CAI step failed (alerted): {e}")
    task.__name__ = step.__name__
    return task


def sync(cai: Cai, context):
    return cai.run("sync", cai_env(context))


def retrain(cai: Cai, context):
    if not retrain_night(context):
        raise AirflowSkipException(f"not the retraining night (run date weekday {RETRAIN_WEEKDAY}, params.retrain)")
    env = cai_env(context)
    return [cai.run("train", env), cai.run("evaluate", {**env, "SUBL_EVAL_REGISTER": "1"})]


def score(cai: Cai, context):
    return cai.run("score", cai_env(context))


def deploy(cai: Cai, context):
    return cai.run("deploy", cai_env(context))


default_args = {
    "owner": "subledger",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": STAGE_TIMEOUT,
}

with DAG(
    dag_id="subledger_pipeline",
    description="Spend silver (pinned) -> generated legs, settlement, ops, journal, balances, GL, "
                "rules reconciliation, match candidates, 30 DQ checks (CDE)",
    default_args=default_args,
    schedule_interval=DAILY,
    # paused on creation: with catchup=False, unpausing runs the latest closed interval at once
    start_date=datetime(2026, 12, 4, 1, 0),
    catchup=False,
    is_paused_upon_creation=True,
    # stages MERGE into the same tables: two runs at once would collide
    max_active_runs=1,
    dagrun_timeout=DAGRUN_TIMEOUT,
    params={"as_of": "", "mode": "", "retrain": ""},
    tags=["subledger", "iceberg", "great-expectations", "reconciliation"],
) as dag:

    def stage(task_id: str, job: str, *extra: str) -> CDEJobRunOperator:
        # run-time args replace the job's own args, so repeat --db-prefix
        return CDEJobRunOperator(
            task_id=task_id,
            job_name=f"{JOB_PREFIX}-{job}",
            overrides={"spark": {"args": ["--db-prefix", DB_PREFIX, "--as-of", AS_OF, *extra]}},
            wait=True,
        )

    wait_spend = ExternalTaskSensor(
        task_id="wait_spend_silver",
        external_dag_id=SPEND_DAG_ID,
        external_task_id=SPEND_DQ_TASK,
        execution_date_fn=spend_logical_date,
        allowed_states=["success"],
        failed_states=["failed", "upstream_failed", "skipped"],
        mode="reschedule",
        poke_interval=300,
        timeout=SENSOR_TIMEOUT.total_seconds(),
        execution_timeout=None,
        retries=0,
    )
    # retries=0: a missing pin needs generate_legs rerun for that as_of, not a retry
    pins = stage("check_pins", "check-pins")
    pins.retries = 0
    legs = stage("generate_legs", "generate-legs")
    settlement = stage("generate_settlement", "generate-settlement", "--mode", MODE, "--run-date", RUN_DATE)
    ops = stage("generate_ops_actions", "generate-ops-actions")
    journal = stage("build_journal", "build-journal")
    balances = stage("build_balances", "build-balances")
    gl = stage("gl_rollup", "gl-rollup")
    recon = stage("reconcile", "reconcile")
    candidates = stage("match_candidates", "match-candidates")
    # incremental (R45): appends the run's new break dates to match_training_set, then the snapshots
    training = stage("build_training_set", "build-training-set")
    # retries=0: a failed check is a finding, not a transient error; --pipeline-run groups the results
    dq = stage("dq_check", "dq-check", "--pipeline-run", "{{ run_id }}")
    dq.retries = 0

    wait_spend >> pins >> legs >> settlement >> ops >> journal >> [balances, gl] >> recon >> candidates >> training >> dq

    def cai_task(task_id: str, step, trigger_rule: str = "all_success") -> PythonOperator:
        # no execution_timeout and no retries: a timed-out or failed task would fail the run
        return PythonOperator(task_id=task_id, python_callable=cai_step(step), trigger_rule=trigger_rule,
                              execution_timeout=None, retries=0)

    cai_sync = cai_task("cai_sync", sync)
    cai_retrain = cai_task("cai_retrain", retrain)
    # after a skipped retrain (not the night, or alerted), on the champion there is; not without the sync
    cai_score = cai_task("cai_score", score, "none_failed_min_one_success")
    cai_deploy = cai_task("cai_deploy", deploy, "none_failed_min_one_success")
    dq >> cai_sync >> cai_retrain
    [cai_sync, cai_retrain] >> cai_score
    [cai_sync, cai_retrain, cai_score] >> cai_deploy
