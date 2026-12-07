# Phase 5b session - sub-ledger CAI project, jobs and scorer endpoint

Read first: docs/SUBLEDGER_SPEC.md (R2, R23-R37 and R40-R43), docs/SUBLEDGER_PLAN.md, the
Phase 5, 5.1 and 4c entries in docs/PROJECT_LOG.md, ci/setup_cai.py, cai/jobs/sync_code.py
and .cursor/rules/*.mdc.

Rules for this session:
- Cluster work only in the cluster window (.cursor/rules/cluster-window.mdc: 02:15-19:45 UTC, not
  05:45-06:45 on the 1st; no run started that would still be running at 19:45 UTC).
- Create only the rsingh-subledger CAI project and its own jobs, model and keys. Never
  stop, restart or modify Spend's CAI app, jobs or models.
- Dry-run before every create.
- Use set -o pipefail on filtered commands.
- Long chains run through Airflow or CAI job dependencies, not agent polling. Check
  status only when you return in a later turn.

## Step 0 - Morning checks

1. Last night's subl DAG run (as_of 2026-12-05): the first nightly incremental settlement.
   Report dq (30 of 30), prefix stability against the version 2 baseline, and the runtime.
2. Out of sample, night 2: run scripts/subl_r2_oos.py for 2026-12-05 and list any false
   pair.
3. Change the weekly full rebuild to run when the DAG run date is a Sunday (not the as_of
   date). Update config, the docs and the expected first full-rebuild date.

Stop on any NO-GO.

## Step 1 - setup_cai.py profiles (Spend behaviour unchanged)

1. Refactor ci/setup_cai.py to take --profile spend|subledger. The constants come from a
   per-profile config: project name, environment variables, app, jobs, model.
   --profile spend must produce exactly what it does today. Add a test that compares the
   spend profile's plan with the current hard-coded values.
2. Subledger profile:
   - project rsingh-subledger, created from this repo;
   - project env GIT_BRANCH=feature/subledger, HF_HOME and the SUBL_ Impala env;
   - jobs subl-sync-code, subl-feature-engineering, subl-model-training,
     subl-model-evaluation, chained with CAI job dependencies;
   - MLflow experiment subledger;
   - model subledger-scorer (cai/subledger/model/predict.py).
   No application yet (Phase 6).
3. Separate keys (R37): the subledger project uses its own Model API key and API v2 key,
   kept in .env as SUBL_* entries. Never print key values.
4. Run a dry-run plan for both profiles. The spend plan must show no changes.

## Step 2 - Create the project and run the jobs

1. Create rsingh-subledger with --profile subledger (dry-run first). Wait for the clone
   and confirm the project is on feature/subledger at the current HEAD.
2. Run subl-sync-code, then trigger the chain (feature engineering, training, evaluation
   with the KPI gate) once, reading the cluster gold tables through Impala.
   Report per job:
   - the time spent in ENGINE_SCHEDULING and the time running;
   - CPU and memory used;
   - CAI quota usage at the time.
   If a job sits in ENGINE_SCHEDULING for more than 20 minutes, record the timestamps and
   quota usage for the platform admin, and do not resubmit in a loop.
3. Gate: the same R30/R31 gate as locally, now on the full cluster book:
   - AUTO_MATCH precision against truth >= 0.995, with Wilson lower bound >= 0.995;
   - combined precision of rules plus model >= 0.995;
   - automation value per band;
   - SUGGEST stays REVIEW_RANKED (R34).
   Compare every KPI with the local Phase 5.1 run. A difference of more than 1 percentage
   point needs an explanation, not tuning.
4. The champion is registered in the CAI model registry.

## Step 3 - Deploy subledger-scorer

1. Build and deploy subledger-scorer from the registered champion.
2. Last-good fallback: if a new build fails to deploy, redeploy the previous good build
   automatically and report it. Write the fallback once in shared code; it is ported to
   Spend's deploy_registry_model later.
3. Contract test against the live endpoint, with all three actions (match,
   classify_break, explain_balance) on real cluster items:
   - one open break;
   - one AUTO-matched pair;
   - one account balance explained down to its journal lines.

## Step 4 - Wire it into the DAG (paused until approved)

1. Add CAI tasks to subledger_dag.py after dq-check: subl-sync-code, then the training
   chain, then a conditional deploy (only if the gate passes and the champion changed).
   Use the same CAI trigger code as ci/trigger_cai_pipeline.py, including the idempotent
   retry.
2. Retrain frequency: weekly, on the Sunday full-rebuild night, with scoring every
   night. Make it configurable.
3. Deploy the DAG change with the DAG paused. STOP and wait for "go schedule".

## Step 5 - platform_ctl

Extend --project subledger to cover the CAI project: status, plus stop and start of the
subledger-scorer deployment. Test with status and a dry-run stop.

## Done when

- setup_cai.py profiles are in place, and the spend plan is unchanged.
- rsingh-subledger exists and its chain ran on the cluster book with real KPIs.
- subledger-scorer is deployed and passes the live contract test, with the fallback in
  place.
- The DAG has the CAI tasks (paused until "go schedule").
- platform_ctl covers the subledger CAI project.

Then write a PROJECT_LOG entry, commit on feature/subledger, push, and sync the subl CDE
repository. Stop.

Later (not this session): out-of-sample night 3, the Phase 5.2 SUGGEST improvements
(global one-to-one assignment, lag and competing-candidate features), and the Phase 6
cockpit app.
