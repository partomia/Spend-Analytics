#!/usr/bin/env bash
# Sync the sub-ledger CDE Repository and create or update its python env and Spark jobs, one per
# stage (docs/SUBLEDGER_SIZING.md), each reading its application file from the repository. Only
# what changed is touched: the repository is synced when it is behind its branch, requirements.txt
# is uploaded when it differs, and a job is created when missing or recreated when its spec differs
# (cde/scripts/job_spec_diff.py); the rest is listed as unchanged. Nothing of Spend's is touched:
# the repository follows feature/subledger, the python env is the sub-ledger's own, every name
# starts with rsingh-spend-anl-subl-. No schedules: the DAG (cde/scripts/deploy_subl_dag.sh) runs
# the jobs.
#
#   DRY_RUN=1 ./cde/scripts/deploy_subl_jobs.sh     # lists created / updated / unchanged, changes nothing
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

SIZING=(--driver-cores 4 --driver-memory 16g --executor-cores 4 --executor-memory 16g
        --min-executors 1 --initial-executors 2 --max-executors 8)
RESOURCES=("${SIZING[@]}"
           --conf spark.sql.shuffle.partitions=256
           --conf spark.sql.adaptive.enabled=true
           --conf spark.sql.adaptive.coalescePartitions.enabled=true
           --conf spark.driver.maxResultSize=4g)
# build-training-set (R44, R45): a 24 GB container (20g + 4g overhead), 2 cores per executor (10g a
# task), 12 executors. R45 builds one month per run, about a twentieth of runs 1547-1549's pairs
TRAINSET_RESOURCES=(--driver-cores 4 --driver-memory 16g --executor-cores 2 --executor-memory 20g
                    --min-executors 1 --initial-executors 2 --max-executors 12
                    --conf spark.executor.memoryOverhead=4g
                    --conf spark.sql.shuffle.partitions=800
                    --conf spark.sql.adaptive.enabled=true
                    --conf spark.sql.adaptive.skewJoin.enabled=true
                    --conf spark.sql.adaptive.coalescePartitions.enabled=true
                    --conf spark.driver.maxResultSize=4g)

CREATED=() UPDATED=() UNCHANGED=()

echo "==> Repository ${REPO_NAME}"
repo_json="$(cde repository describe --name "${REPO_NAME}")" \
  || { echo "repository ${REPO_NAME} missing (Phase 4a, B4)"; exit 1; }
read -r repo_url repo_branch repo_sig < <(python3 -c "import json,sys; d=json.load(sys.stdin); \
print(d['git']['repository'], d['git']['branch'], d.get('signature', ''))" <<< "${repo_json}")
head_sig="$(git ls-remote "${repo_url}" "refs/heads/${repo_branch}" | cut -f1)"
if [[ -n "${head_sig}" && "${repo_sig}" == "${head_sig}" ]]; then
  echo "    unchanged: at ${repo_branch} ${head_sig:0:7}"
  UNCHANGED+=("repository ${REPO_NAME}")
else
  echo "    ${repo_sig:0:7} -> ${repo_branch} ${head_sig:0:7}"
  run cde repository sync --name "${REPO_NAME}"
  UPDATED+=("repository ${REPO_NAME}")
fi

echo "==> Python environment ${PYTHON_ENV} (Spend's requirements + cde/resources/subledger_requirements.txt)"
REQ_DIR="$(mktemp -d)"
cat "${HERE}/resources/requirements.txt" "${HERE}/resources/subledger_requirements.txt" > "${REQ_DIR}/requirements.txt"
env_changed=1
if cde resource describe --name "${PYTHON_ENV}" &>/dev/null; then
  mkdir -p "${REQ_DIR}/have"
  if cde resource download --name "${PYTHON_ENV}" --resource-path requirements.txt \
       --local-path "${REQ_DIR}/have/requirements.txt" &>/dev/null \
     && cmp -s "${REQ_DIR}/requirements.txt" "${REQ_DIR}/have/requirements.txt"; then
    env_changed=0
    echo "    unchanged: requirements.txt as uploaded"
    UNCHANGED+=("python-env ${PYTHON_ENV}")
  else
    echo "    requirements.txt differs"
    UPDATED+=("python-env ${PYTHON_ENV}")
  fi
else
  run cde resource create --name "${PYTHON_ENV}" --type python-env
  CREATED+=("python-env ${PYTHON_ENV}")
fi
[[ "${env_changed}" == "1" ]] && run cde resource upload --name "${PYTHON_ENV}" --local-path "${REQ_DIR}/requirements.txt"
if [[ "${DRY_RUN}" != "1" && "${env_changed}" == "1" ]]; then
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

# Create a missing job; recreate only a job whose spec differs (job_spec_diff.py). `cde job update`
# merges --conf into the old conf, so a removed key would stay: a changed job is deleted and created.
# create_job STAGE FILE [RESOURCE ARGS...]: the shared RESOURCES unless a job passes its own
create_job() {
  local stage=$1 file=$2
  shift 2
  local res=("${RESOURCES[@]}")
  [[ $# -gt 0 ]] && res=("$@")
  local name="${JOB_PREFIX}-${stage}" job_json verdict
  echo "==> Job ${name} (${file})"
  if job_json="$(cde job describe --name "${name}" 2>/dev/null)"; then
    if verdict="$(python3 "${HERE}/scripts/job_spec_diff.py" --file "${file}" --repo "${REPO_NAME}" \
                  --python-env "${PYTHON_ENV}" "${res[@]}" \
                  --arg=--db-prefix --arg="${DB_PREFIX}" <<< "${job_json}")"; then
      echo "    unchanged"
      UNCHANGED+=("job ${name}")
      return
    fi
    echo "    ${verdict}"
    run cde job delete --name "${name}"
    UPDATED+=("job ${name}")
  else
    CREATED+=("job ${name}")
  fi
  run cde job create --name "${name}" --type spark \
    --mount-1-resource "${REPO_NAME}" \
    --application-file "${file}" \
    --python-env-resource-name "${PYTHON_ENV}" \
    "${res[@]}" \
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
create_job build-training-set   cde/jobs/subledger/build_training_set.py "${TRAINSET_RESOURCES[@]}"
create_job dq-check             cde/jobs/subledger/dq_check_subl.py

echo ""
[[ "${DRY_RUN}" == "1" ]] && echo "Dry run: nothing changed. Would be:"
summary() { local label=$1; shift; echo "${label} ($#):"; for x in "$@"; do echo "    ${x}"; done; }
summary created "${CREATED[@]+"${CREATED[@]}"}"
summary updated "${UPDATED[@]+"${UPDATED[@]}"}"
summary unchanged "${UNCHANGED[@]+"${UNCHANGED[@]}"}"
echo ""
echo "Sub-ledger jobs deployed from ${REPO_NAME}. One stage by hand:"
echo "  cde job run --name ${JOB_PREFIX}-generate-legs --arg=--db-prefix --arg=${DB_PREFIX} --arg=--as-of --arg=YYYY-MM-DD --wait"
