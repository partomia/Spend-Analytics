#!/usr/bin/env bash
# Sync the sub-ledger CDE Repository and (re)create its python env and Spark jobs, one per stage
# (docs/SUBLEDGER_SIZING.md), each reading its application file from the repository. Nothing of
# Spend's is touched: the repository follows feature/subledger, the python env is the
# sub-ledger's own, every name starts with rsingh-spend-anl-subl-. No schedules: the DAG
# (cde/scripts/deploy_subl_dag.sh) runs the jobs.
#
#   DRY_RUN=1 ./cde/scripts/deploy_subl_jobs.sh     # prints what it would do, changes nothing
#   ./cde/scripts/deploy_subl_jobs.sh
#
# Resources (SUBLEDGER_SIZING.md): driver 4 cores / 16 GB, executors 4 cores / 16 GB, dynamic
# allocation min 1 / initial 2 / max 8, so a job peaks at about 36 cores and leaves the shared
# vcluster room for CXR and the MCC stream. Run-time args replace job args, so the DAG repeats
# --db-prefix. Like deploy_jobs.sh, this does not delete jobs it no longer defines.

set -euo pipefail

REPO_NAME="${REPO_NAME:-rsingh-spend-anl-subl-pipeline}"
PYTHON_ENV="${PYTHON_ENV:-rsingh-spend-anl-subl-python-env}"
JOB_PREFIX="${JOB_PREFIX:-rsingh-spend-anl-subl}"
DB_PREFIX="${DB_PREFIX:-rsingh_spend_anl}"
DRY_RUN="${DRY_RUN:-0}"
HERE="$(cd "$(dirname "$0")/.." && pwd)"

for name in "${REPO_NAME}" "${PYTHON_ENV}" "${JOB_PREFIX}-x"; do
  [[ "${name}" == rsingh-spend-anl-subl-* ]] || { echo "refusing ${name}: not a sub-ledger name"; exit 1; }
done

run() {
  if [[ "${DRY_RUN}" == "1" ]]; then echo "    would run: $*"; else "$@"; fi
}

RESOURCES=(--driver-cores 4 --driver-memory 16g --executor-cores 4 --executor-memory 16g
           --min-executors 1 --initial-executors 2 --max-executors 8
           --conf spark.sql.shuffle.partitions=256
           --conf spark.sql.adaptive.enabled=true
           --conf spark.sql.adaptive.coalescePartitions.enabled=true
           --conf spark.driver.maxResultSize=4g)

echo "==> Repository ${REPO_NAME}"
cde repository describe --name "${REPO_NAME}" >/dev/null \
  || { echo "repository ${REPO_NAME} missing (Phase 4a, B4)"; exit 1; }
run cde repository sync --name "${REPO_NAME}"

echo "==> Python environment ${PYTHON_ENV} (Spend's requirements + cde/resources/subledger_requirements.txt)"
REQ_DIR="$(mktemp -d)"
cat "${HERE}/resources/requirements.txt" "${HERE}/resources/subledger_requirements.txt" > "${REQ_DIR}/requirements.txt"
if cde resource describe --name "${PYTHON_ENV}" &>/dev/null; then
  echo "    exists"
else
  run cde resource create --name "${PYTHON_ENV}" --type python-env
fi
run cde resource upload --name "${PYTHON_ENV}" --local-path "${REQ_DIR}/requirements.txt"
if [[ "${DRY_RUN}" != "1" ]]; then
  echo "    building; jobs fail fast until it is ready:"
  for _ in $(seq 1 45); do
    status="$(cde resource describe --name "${PYTHON_ENV}" | python3 -c "import json,sys; print(json.load(sys.stdin).get('status',''))")"
    echo "    status: ${status}"
    [[ "${status}" == "ready" ]] && break
    [[ "${status}" == "failed" ]] && { echo "python-env build failed"; exit 1; }
    sleep 20
  done
  [[ "${status}" == "ready" ]] || { echo "python-env not ready after 15 minutes"; exit 1; }
fi

create_job() {
  local stage=$1 file=$2
  local name="${JOB_PREFIX}-${stage}"
  if cde job describe --name "${name}" &>/dev/null; then
    run cde job delete --name "${name}"
  fi
  echo "==> Job ${name} (${file})"
  run cde job create --name "${name}" --type spark \
    --mount-1-resource "${REPO_NAME}" \
    --application-file "${file}" \
    --python-env-resource-name "${PYTHON_ENV}" \
    "${RESOURCES[@]}" \
    --arg=--db-prefix --arg="${DB_PREFIX}"
}

# the DAG order (cde/dags/subledger_dag.py): the journal posts settlement_line and the OPS_* legs,
# so settlement and ops run before it
create_job check-pins           cde/jobs/subledger/check_pins.py
create_job generate-legs        cde/jobs/subledger/generate_legs.py
create_job generate-settlement  cde/jobs/subledger/generate_settlement.py
create_job generate-ops-actions cde/jobs/subledger/generate_ops_actions.py
create_job build-journal        cde/jobs/subledger/build_journal.py
create_job build-balances       cde/jobs/subledger/build_balances.py
create_job gl-rollup            cde/jobs/subledger/gl_rollup.py
create_job reconcile            cde/jobs/subledger/reconcile_rules.py
create_job match-candidates     cde/jobs/subledger/match_candidates.py
create_job build-training-set   cde/jobs/subledger/build_training_set.py
create_job dq-check             cde/jobs/subledger/dq_check_subl.py

echo ""
echo "Sub-ledger jobs deployed from ${REPO_NAME}. One stage by hand:"
echo "  cde job run --name ${JOB_PREFIX}-generate-legs --arg=--db-prefix --arg=${DB_PREFIX} --arg=--as-of --arg=YYYY-MM-DD --wait"
