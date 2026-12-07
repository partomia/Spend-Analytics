**PARKED**

# Phase 4e session - sub-ledger dev environment on the cluster

Read first: docs/SUBLEDGER_SPEC.md (R2, R17, R22, R35-R40, R44), docs/SUBLEDGER_PLAN.md
(Decisions 55 and 64), the 2026-12-06 Phase 5b entry in docs/PROJECT_LOG.md,
cde/scripts/deploy_subl_jobs.sh, cde/scripts/deploy_subl_dag.sh, cde/dags/subledger_dag.py,
subledger/config.py, ci/cai_profiles.py and .cursor/rules/*.mdc.

Goal: a cluster dev environment replaces the laptop as the test environment. The laptop runs unit
tests only. From then on every change goes: push to dev/subledger, sync the dev repository,
trigger the dev DAG, read the result, and promote to feature/subledger (prod subl) only after a
green dev run.

Order of the day: Step 0 (checks 0.1 / 0.2) -> Steps 1-5 (this phase) -> Step 6 (R44 proven in
dev) -> Step 7 (R44 promoted to prod subl) -> Step 8 (the CAI chain, Phase 5b step 2 items 1-5).

Rules for this session:
- Cluster work only in the cluster window (.cursor/rules/cluster-window.mdc: 02:15-19:45 UTC, not
  05:45-06:45 on the 1st); start no stage expected to still be running at 19:45 UTC.
- Dev writes only to rsingh_spend_anl_subldev_{bronze,silver,gold,ref} and
  rsingh-spend-anl-subldev-* CDE resources. Dev never writes to any subl_* database or
  rsingh-spend-anl-subl-* resource. Spend tables are read-only, through pinned snapshots.
- Prod subl (rsingh-spend-anl-subl-pipeline, subledger_pipeline) is touched only in Step 7.
- Never --scope platform. Never stop, restart or modify Spend's CAI app, jobs or models.
- Dry run before every create or write. set -o pipefail on filtered commands.
- Long chains run through Airflow or CAI job dependencies; check progress every 5 min at most.
- No git attribution trailers; no force push.

## Step 0 - Morning checks (stop on NO-GO)

1. Check 0.1, the 2026-12-07 01:00 UTC run (as_of 2026-12-05): dq 30 of 30, prefix
   stability against the version 2 baseline, runtime. It ran the code the subl repository was
   last synced to (0413573 per the Phase 4c log; confirm with `cde repository describe`): R44
   was pushed on 2026-12-06 but deliberately not synced.
2. Check 0.2, out of sample night 2: scripts/subl_r2_oos.py --as-of 2026-12-05; list any false
   pair.

## Step 1 - Code: a dev target that moves only the sub-ledger's own databases

Today `--db-prefix` moves Spend's source databases too ({prefix}_silver, {prefix}_gold are
Spend's), so it cannot name the dev databases. Add instead:
1. config/subledger.yaml `databases.env: subl` with the four own databases as
   `"{prefix}_{env}_bronze"` and so on; `--subl-env subldev` on every CDE job (and
   SUBL_DATABASES_ENV for the CAI jobs) sets it. Spend's databases keep `{prefix}`. A test: with
   env subldev every own table resolves to rsingh_spend_anl_subldev_*, every Spend source is
   unchanged, and no own table resolves to *_subl_* (the "never write to subl_*" guard,
   enforced in config, not by convention).
2. `--sample 0.10` on every CDE job (R35's keyed sample by sha256(seed, cif), the same set every
   run). Dev uses the env name, not R35's `_smoke` suffix; a sampled run with env subl is
   refused (prod is always the full book).
3. The same pinned Spend snapshots as prod: check_pins / generate_legs take `--pins-from subl`,
   reading prod's subl_ref.source_snapshot row for the as_of (a read) and pinning the same
   snapshot ids into subldev_ref.source_snapshot. Fails if prod has no pins for that as_of.
4. Unit tests for 1-3; full suite green on the laptop.

## Step 2 - CDE: repository, jobs and DAG

1. Branch dev/subledger from feature/subledger at the R44 commit; push.
2. CDE repository rsingh-spend-anl-subldev-pipeline on dev/subledger (dry run, then create).
3. deploy_subl_jobs.sh with JOB_PREFIX=rsingh-spend-anl-subldev, REPO_NAME=...-subldev-pipeline,
   the same python-env resource (read only), and args `--subl-env subldev --sample 0.10
   --pins-from subl`. The script's name guard accepts rsingh-spend-anl-subldev-* only for the
   dev variant. Dry run first.
4. DAG subledger_pipeline_dev (cde/dags/subledger_dag_dev.py, or the same file parameterised):
   schedule None, manual trigger only, no Spend sensor (the pins come from prod), the same
   stages in R40 order, max_active_runs=1, as_of from the trigger config (required). Registered
   as rsingh-spend-anl-subldev-orchestration through deploy_subl_dag.sh with the dev names.
   test_dag checks: no schedule, no sensor, every job name rsingh-spend-anl-subldev-*.
5. Sizing: at 10% the stages are small and CDE job start-up (~1 min each, 13 stages in series)
   dominates. If the first run is over 10 min, the dev DAG gets a single task that runs the
   stages in one Spark session (cde/jobs/subledger/run_stages.py loading the same job modules,
   as scripts/run_subl_local.py does). Record the choice and both runtimes.

## Step 3 - CAI: the same project, dev tables chosen by an env var

1. In rsingh-subledger, jobs subldev-model-training -> subldev-model-evaluation (no
   registration into CAI's registry from dev; the dev champion stays in the in-project file
   store), job-level environment SUBL_DATABASES_ENV=subldev, artifacts under
   artifacts/subledger_subldev, MLflow experiment subledger_subldev, registry name
   subledger-match-dev. They never read or write prod subl tables or the prod champion.
2. Code on dev/subledger without disturbing the prod jobs' working tree: a sync job
   subldev-sync-code that checks out dev/subledger into /home/cdsw/dev/ (prod stays at the
   project root on feature/subledger); the dev jobs' scripts are dev/cai/subledger/jobs/*.py.
   Decide this in the session; if CAI cannot point a job at a subdirectory, report it before
   building anything else.
3. ci/cai_profiles.py: a subledger-dev profile (or dev jobs in the subledger profile); the
   spend and subledger plans unchanged (tests). Dry run, then apply.

## Step 4 - First dev run and the 10 min target

1. Sync the dev repository, trigger subledger_pipeline_dev with {"as_of": "2026-12-05"}.
2. Report per stage: state, run time, rows written; dq 30 of 30 on the sample (the checks whose
   thresholds assume the full book are listed, not tuned).
3. Then the CAI dev chain (training, evaluation) on subldev_gold.
4. End-to-end target under 10 minutes (DAG trigger to evaluation done). Record the runtime per
   stage and the total in PROJECT_LOG; if over, record where the time goes and apply Step 2.5.

## Step 5 - Workflow from here on

Write it into docs/SUBLEDGER_PLAN.md as a Decision: push to dev/subledger -> sync
rsingh-spend-anl-subldev-pipeline -> trigger subledger_pipeline_dev -> read the result ->
merge to feature/subledger only after a green dev run -> sync prod subl. The laptop runs unit
tests only (the Spark world tests stay as unit tests).

## Step 6 - R44 proven in dev

The dev run of Step 4 includes build-training-set and the pandas CAI jobs. Green means: dq 30 of
30, build-training-set rows per window and kind reported, training and evaluation succeed and the
gate runs (PASS or FAIL is reported, not required, on a 10% sample).

## Step 7 - R44 promoted to prod subl

1. feature/subledger at the green dev commit; sync rsingh-spend-anl-subl-pipeline.
2. deploy_subl_jobs.sh (build-training-set) and deploy_subl_dag.sh, dry runs first.
3. Trigger subledger_pipeline once manually for as_of 2026-12-05 (or the latest dq-green
   as_of); the run must finish before 19:45 UTC, else defer to the 01:00 run.

## Step 8 - The CAI chain on prod subl (Phase 5b step 2 items 1-5)

setup_cai --profile subledger (dry run; the chain is training -> evaluation -> registration),
then the chain. Report: per-stage state, scheduling and running time, errors, fixes, reruns; the
gate on the cluster book with each KPI next to the local Phase 5.1 value (explain any gap
> 1 pp, don't tune); the snapshot ids read; the registered model name and version. Stop before
Phase 5b step 3 (deploy).
