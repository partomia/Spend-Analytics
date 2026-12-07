# Phase 4b session - sub-ledger on CDE, first full-volume run

Read first: docs/SUBLEDGER_SPEC.md (especially R2, R7, R36-R39), docs/SUBLEDGER_PLAN.md,
docs/SUBLEDGER_SIZING.md, docs/PROJECT_LOG.md (the Phase 4a and R1 entries), and
.cursor/rules/start-stop-project.mdc.

Rules for this session:
- Cluster work only inside the cluster window (.cursor/rules/cluster-window.mdc: 02:15-19:45
  UTC, not 05:45-06:45 on the 1st). Do not start a stage expected to still be running at
  19:45 UTC; stop and report instead.
- Write only to rsingh_spend_anl_subl_* databases and rsingh-spend-anl-subl-* CDE resources.
  Spend tables are read-only, through pinned snapshots.
- Dry-run before every create or write.
- Never --scope platform.
- Check job progress every 5 minutes at most; do not poll continuously.
- Code fixes go on feature/subledger: commit, push, resync the subl CDE repository, then
  rerun only the failed stage. At most 2 fix attempts per stage; after that, stop and report.

## Step 1 - CDE resources

1. Sync the CDE repository rsingh-spend-anl-subl-pipeline to the current HEAD of
   feature/subledger. Report the commit.
2. Create a separate python env resource, rsingh-spend-anl-subl-python-env, from Spend's
   cde/resources/requirements.txt plus anything the sub-ledger jobs add. Do not modify
   Spend's python env.
3. Create the CDE jobs, one per stage, named rsingh-spend-anl-subl-<stage>:
   check-pins, generate-legs, build-journal, build-balances, gl-rollup,
   generate-settlement, generate-ops-actions, reconcile, match-candidates, dq-check.
   Spark settings come from docs/SUBLEDGER_SIZING.md, using the same --db-prefix
   convention as Spend. No schedules.
4. Run deploy in dry-run mode first, then for real. Report the job list.

## Step 2 - First full-volume manual run

Set as_of to the latest Spend silver date. This first run builds the full history
(Apr 2025 to as_of).

Run the stages in order (R40: settlement and ops create legs the journal must post). After
each stage, check its outputs before starting the next:
check-pins -> generate-legs -> generate-settlement -> generate-ops-actions -> build-journal ->
build-balances / gl-rollup (in parallel) -> reconcile -> match-candidates -> dq-check.

For each stage, report:
- runtime against the SUBLEDGER_SIZING.md estimate;
- executors and memory used, and any spill or OOM;
- rows written per table, against the local book x the real scale factor
  (10.1x per day, 11.4x over the full history);
- table size on storage.

## Step 3 - Checks on the cluster

1. All 30 dq checks pass on the cluster.
2. Read through Impala (CDW):
   - trial_balance_daily nets to zero per day and per branch;
   - break_queue counts by ageing bucket;
   - suspense (2900) ageing;
   - spot-check 3 accounts with the explain_balance logic as SQL: opening + journal =
     closing.
   Report the Impala query times.
3. Compare the headline KPIs with the local run, scaled: rules close rate, rules precision,
   suspense 90+ bucket, overdraft and insufficient-funds rates. Material differences
   (more than 1 percentage point) need an explanation, not tuning.

## Step 4 - DAG (created paused)

1. Write cde/dags/subledger_dag.py (dag_id subledger_pipeline). It must:
   - wait on a sensor until Spend silver for run_date exists and Spend's silver dq passed;
   - not start before 01:00 UTC (R39);
   - run check-pins first (R36: fail fast if a pinned snapshot is gone);
   - then run the stages in the step 2 order, with dq-check gating the end.
   No CAI tasks yet; those come in 5b.
2. Create the DAG job rsingh-spend-anl-subl-orchestration with the schedule PAUSED.
   Dry-run first.
3. STOP and wait for "go schedule" before unpausing.

## Step 5 - platform_ctl and the Cursor rule

1. Add --project subledger to scripts/platform_ctl.py (status, stop, start). The default
   scope stays one project: stopping the sub-ledger must never touch Spend's workloads, and
   the other way round.
2. Update .cursor/rules/start-stop-project.mdc to cover both projects.
3. Test with status only, for both projects.

## Step 6 - Incremental writes (design only)

From the stage timings, write a short design in docs/SUBLEDGER_SIZING.md for making the
slowest stages (generate-settlement first) incremental by txn_date or batch instead of a
full MERGE. Include the expected runtime at today's volume and in 12 months. Do not
implement it; it is Phase 4c.

## Done when

- The CDE resources and jobs exist.
- The full-volume run completed, with all 30 dq checks passing.
- The Impala checks are reported.
- The KPI comparison against local is reported.
- The DAG job exists, paused.
- platform_ctl supports both projects.
- The incremental-writes design is written.

Then write a PROJECT_LOG entry with stage timings against the estimates, commit on
feature/subledger, push the branch, and stop.

If the window ends before step 2 completes, stop at the last finished stage. Record where
to resume, and continue in the next window.
