"""
Airflow DAG (CDE): daily sub-ledger pipeline, 13 tasks, all CDE Spark (no CAI tasks yet: 5b).

  wait_spend_silver                       (sensor: Spend's dq_silver for run_date succeeded, R39)
    -> check_pins                         (R36 pre-flight: fail fast if a pinned snapshot is gone)
    -> generate_legs -> generate_settlement -> generate_ops_actions -> build_journal
    -> build_balances + gl_rollup         (both read journal_line only: side by side)
    -> reconcile -> match_candidates
    -> build_training_set                 (incremental, R45: the night's point-in-time rows + snapshots)
    -> dq_check                           (30 checks; a failed check fails the run)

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

from datetime import date, datetime, time, timedelta, timezone

from airflow import DAG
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
    params={"as_of": "", "mode": ""},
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
