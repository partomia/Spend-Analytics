"""
Airflow DAG (CDE): the one-off backfill of match_training_set (R45), manual trigger only.

  month_6 -> month_5 -> ... -> month_1     build-training-set --break-month, one CDE run per month

Slot k backfills the month k months before as_of's month, oldest first, so a trigger with
{"as_of": "2026-12-05"} builds 2026-06 .. 2026-11 (training.lookback_months = 6; as_of's own month
is the single run before it). A month's run overwrites only that month's rows, so a failed month is
rerun alone. No retries and the default all_success chain: the first failure stops the DAG, and
each run is one cluster attempt. Trigger:

  cde job run --name rsingh-spend-anl-subl-trainset-backfill --config-json '{"as_of": "2026-12-05"}'
"""

from datetime import datetime, timedelta

from airflow import DAG
from cloudera.cdp.airflow.operators.cde_operator import CDEJobRunOperator

JOB = "rsingh-spend-anl-subl-build-training-set"
DB_PREFIX = "rsingh_spend_anl"
LOOKBACK_MONTHS = 6                              # config/subledger.yaml training.lookback_months


def month(k: int) -> str:
    return ("{{ (macros.datetime.strptime(params.as_of, '%Y-%m-%d').replace(day=1) - "
            f"macros.dateutil.relativedelta.relativedelta(months={k})).strftime('%Y-%m') }}}}")


with DAG(
    dag_id="subledger_trainset_backfill",
    description="match_training_set backfill: build-training-set --break-month, one month per run (R45)",
    default_args={"owner": "subledger", "depends_on_past": False, "retries": 0,
                  "execution_timeout": timedelta(minutes=60)},
    schedule_interval=None,
    start_date=datetime(2026, 12, 7),
    catchup=False,
    # months MERGE into the same table: one run at a time
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=6),
    params={"as_of": ""},
    tags=["subledger", "iceberg", "backfill"],
) as dag:
    prev = None
    for k in range(LOOKBACK_MONTHS, 0, -1):
        task = CDEJobRunOperator(
            task_id=f"month_{k}",
            job_name=JOB,
            overrides={"spark": {"args": ["--db-prefix", DB_PREFIX, "--as-of", "{{ params.as_of }}",
                                          "--break-month", month(k)]}},
            wait=True,
        )
        if prev is not None:
            prev >> task
        prev = task
