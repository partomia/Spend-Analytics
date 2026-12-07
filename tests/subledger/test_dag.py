"""The sub-ledger DAG and deploy scripts name CDE jobs by string; a mismatch only shows on the cluster
(404 "job not found"). Airflow is not installed locally or in CI, so these read the files as text
and run the DAG's date functions on their own."""

import ast
import re
from datetime import date, datetime, timedelta, timezone

from tests.conftest import ROOT

DAG = (ROOT / "cde" / "dags" / "subledger_dag.py").read_text()
SPEND_DAG = (ROOT / "cde" / "dags" / "spend_dag.py").read_text()
DEPLOY = (ROOT / "cde" / "scripts" / "deploy_subl_jobs.sh").read_text()
DEPLOY_DAG = (ROOT / "cde" / "scripts" / "deploy_subl_dag.sh").read_text()
ORDER = ["wait_spend", "pins", "legs", "settlement", "ops", "journal", "[balances, gl]", "recon", "candidates", "dq"]
# deployed but not in the DAG until it passes on the cluster book (OOM on 2026-12-07, CDE run 1547)
NOT_SCHEDULED = {"build-training-set"}


def _deployed() -> dict[str, str]:
    return dict(re.findall(r"^create_job (\S+)\s+(\S+)$", DEPLOY, re.M))


def test_every_stage_job_is_deployed_from_an_existing_file():
    jobs = _deployed()
    assert list(jobs) == ["check-pins", "generate-legs", "generate-settlement", "generate-ops-actions",
                          "build-journal", "build-balances", "gl-rollup", "reconcile", "match-candidates",
                          "build-training-set", "dq-check"]
    for f in jobs.values():
        assert (ROOT / f).is_file(), f
    used = re.findall(r'stage\("\w+", "([\w-]+)"', DAG)
    assert sorted(used) == sorted(set(jobs) - NOT_SCHEDULED)


def test_names_stay_inside_the_subledger_and_spend_is_untouched():
    assert re.search(r'^JOB_PREFIX = "([\w-]+)"', DAG, re.M).group(1) == "rsingh-spend-anl-subl"
    for script in (DEPLOY, DEPLOY_DAG):
        assert "rsingh-spend-anl-subl-*" in script and "refusing" in script
    assert 'PYTHON_ENV="${PYTHON_ENV:-rsingh-spend-anl-subl-python-env}"' in DEPLOY
    assert 'REPO_NAME="${REPO_NAME:-rsingh-spend-anl-subl-pipeline}"' in DEPLOY
    # Spend's requirements are read, never written
    assert 'cat "${HERE}/resources/requirements.txt" "${HERE}/resources/subledger_requirements.txt" >' in DEPLOY
    assert "--schedule" not in DEPLOY and "unpause" not in DEPLOY.replace("unpause --name", "")


def test_stage_order_and_the_gates():
    chain = re.search(r"^\s+(wait_spend >> .+)$", DAG, re.M).group(1)
    assert [t.strip() for t in chain.split(">>")] == ORDER
    assert 'external_dag_id=SPEND_DAG_ID' in DAG and 'SPEND_DAG_ID = "spend_analytics_pipeline"' in DAG
    assert 'SPEND_DQ_TASK = "dq_silver"' in DAG and 'dq_task("dq_silver", "silver")' in SPEND_DAG
    assert 'failed_states=["failed", "upstream_failed", "skipped"]' in DAG and 'mode="reschedule"' in DAG
    assert "pins.retries = 0" in DAG and "dq.retries = 0" in DAG


def test_every_run_repeats_the_db_prefix_and_the_as_of():
    assert '"args": ["--db-prefix", DB_PREFIX, "--as-of", AS_OF, *extra]' in DAG
    assert 'DB_PREFIX = "rsingh_spend_anl"' in DAG
    assert '"--pipeline-run", "{{ run_id }}"' in DAG


def test_only_settlement_takes_the_incremental_mode():
    """Phase 4c: the other jobs parse their own arguments and do not know --mode."""
    assert re.findall(r'stage\("(\w+)", "[\w-]+", "--mode", MODE, "--run-date", RUN_DATE\)', DAG) == [
        "generate_settlement"]
    assert DAG.count('"--mode"') == 1 and DAG.count('"--run-date"') == 1
    assert "MODE = \"{{ params.mode or 'auto' }}\"" in DAG and 'params={"as_of": "", "mode": ""}' in DAG
    # the weekly full rebuild follows the run date: the scheduled run's day, today for a manual run
    assert "data_interval_end.strftime('%Y-%m-%d') if dag_run.run_type == 'scheduled'" in DAG


def test_schedule_window_and_paused_registration():
    assert 'DAILY = "0 1 * * *"' in DAG and 'dag_id="subledger_pipeline"' in DAG
    assert "is_paused_upon_creation=True" in DAG and "catchup=False" in DAG and "max_active_runs=1" in DAG
    assert "DAGRUN_TIMEOUT = timedelta(hours=3)" in DAG       # 01:00 + 3 h = 04:00 (R39)
    assert 'DAG_PATH="cde/dags/subledger_dag.py"' in DEPLOY_DAG
    assert "rsingh-spend-anl-subl-orchestration" in DEPLOY_DAG
    assert "status[in]running,starting" in DEPLOY_DAG.split("\nrun cde repository sync")[0]


def _date_functions() -> dict:
    tree = ast.parse(DAG)
    keep = [n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name in ("as_of_date", "spend_logical_date")
            or isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "SPEND_LOGICAL_HOUR"]
    ns = {"date": date, "datetime": datetime, "time": __import__("datetime").time, "timedelta": timedelta,
          "timezone": timezone}
    exec(compile(ast.Module(body=keep, type_ignores=[]), "subledger_dag.py", "exec"), ns)
    return ns


def test_sensor_waits_for_the_spend_run_that_built_the_as_of():
    """Spend's run for as_of D has logical date D 21:00 (spend_dag.py: as_of = interval end - 1 day)."""
    assert 'DAILY = "0 21 * * *"' in SPEND_DAG and "SPEND_LOGICAL_HOUR = 21" in DAG
    ns = _date_functions()
    scheduled = type("R", (), {"run_type": "scheduled"})()
    ctx = {"params": {"as_of": ""}, "dag_run": scheduled,
           "data_interval_end": datetime(2026, 12, 4, 1, 0, tzinfo=timezone.utc)}
    assert ns["as_of_date"](ctx) == date(2026, 12, 2)
    assert ns["spend_logical_date"](None, **ctx) == datetime(2026, 12, 2, 21, 0, tzinfo=timezone.utc)
    manual = {"params": {"as_of": "2026-11-30"}, "dag_run": type("R", (), {"run_type": "manual"})()}
    assert ns["spend_logical_date"](None, **manual) == datetime(2026, 11, 30, 21, 0, tzinfo=timezone.utc)
