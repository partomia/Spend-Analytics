#!/usr/bin/env bash
# Register/update the sub-ledger Airflow DAG (cde/dags/subledger_dag.py, dag_id subledger_pipeline)
# as the airflow CDE job rsingh-spend-anl-subl-orchestration, from the sub-ledger repository.
# Re-run after every DAG change: `cde repository sync` alone does not refresh a registered DAG.
#
# Created paused (is_paused_upon_creation=True; CDE takes an Airflow job's schedule from the DAG):
# with catchup=False, unpausing starts a run for the latest closed interval at once, so arming it
# is a deliberate step (cde job schedule unpause). An update keeps the paused state.
#
#   DRY_RUN=1 ./cde/scripts/deploy_subl_dag.sh
#   ./cde/scripts/deploy_subl_dag.sh
#
# The training-set backfill DAG (R45; manual trigger only, no schedule):
#   DAG_JOB_NAME=rsingh-spend-anl-subl-trainset-backfill DAG_PATH=cde/dags/subledger_trainset_backfill_dag.py \
#     ./cde/scripts/deploy_subl_dag.sh

set -euo pipefail

REPO_NAME="${REPO_NAME:-rsingh-spend-anl-subl-pipeline}"
DAG_JOB_NAME="${DAG_JOB_NAME:-rsingh-spend-anl-subl-orchestration}"
DAG_PATH="${DAG_PATH:-cde/dags/subledger_dag.py}"
DRY_RUN="${DRY_RUN:-0}"

for name in "${REPO_NAME}" "${DAG_JOB_NAME}"; do
  [[ "${name}" == rsingh-spend-anl-subl-* ]] || { echo "refusing ${name}: not a sub-ledger name"; exit 1; }
done

run() {
  if [[ "${DRY_RUN}" == "1" ]]; then echo "    would run: $*"; else "$@"; fi
}

# An in-flight run keeps the old DAG and can fail against the new code
in_flight="$(cde run list --filter "job[eq]${DAG_JOB_NAME}" --filter 'status[in]running,starting' \
  | python3 -c "import json,sys; print(' '.join(str(r['id']) for r in json.load(sys.stdin) or []))")"
if [[ -n "${in_flight}" ]]; then
  echo "${DAG_JOB_NAME} has a run in flight (${in_flight}): not redeploying"
  exit 1
fi

run cde repository sync --name "${REPO_NAME}"

if cde job describe --name "${DAG_JOB_NAME}" &>/dev/null; then
  echo "==> Updating ${DAG_JOB_NAME}"
  run cde job update --name "${DAG_JOB_NAME}" --dag-file "${DAG_PATH}" --mount-1-resource "${REPO_NAME}"
  exit 0
fi

echo "==> Creating ${DAG_JOB_NAME} (paused)"
run cde job create --name "${DAG_JOB_NAME}" --type airflow --dag-file "${DAG_PATH}" --mount-1-resource "${REPO_NAME}"
echo "DAG subledger_pipeline registered paused (daily, 01:00 UTC). Arm it only after approval:"
echo "  cde job schedule unpause --name ${DAG_JOB_NAME}"
