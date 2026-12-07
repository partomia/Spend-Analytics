# R1 rollout session

Read first: docs/R1_ROLLOUT_RUNBOOK.md, docs/SUBLEDGER_SPEC.md (rulings R1 and R36-R39),
and .cursor/rules/start-stop-project.mdc.

Work only inside the cluster window (.cursor/rules/cluster-window.mdc: 02:15-19:45 UTC, not
05:45-06:45 on the 1st). If a step is expected to still be running at 19:45 UTC, do not start it.

## Step 0 - Push the branch

Push feature/subledger (commit 7b9c23a). Check A7 showed this triggers nothing.

## Step 1 - Pre-checks (read-only)

Run every pre-check in the runbook:
- platform_ctl status;
- last night's Spend run is green;
- no Spend DAG run is active;
- the Databricks Volume has room for the resync (+6.9 GB);
- main has not moved since r1-silver-columns was cut. If it has, rebase r1-silver-columns
  onto main and rerun Spend's full test suite (expect 236 or more passing).

Report a go/no-go table. STOP and wait for "go merge".

## Step 2 - Merge (only after "go merge")

Open a PR from r1-silver-columns to main with gh. Its description covers: R1, the 3 new
columns, the export rules change, the expected resync, and the spend-scorer redeploy.
Wait for CI to be green, then merge. No direct push to main.

## Step 3 - Runbook steps

Run the runbook steps in order. Continue on your own while each step's go/no-go check
passes:
1. CAI sync_code and CDE repository sync to the merge commit.
2. Silver full refresh.
3. Check the 3 new columns are populated:
   - payee_vpa is non-null for UPI P2P and UPI P2M events;
   - card_hash and card_type are non-null for CARD events;
   - all three are NULL for every other source;
   - the spend_event row count is unchanged against A4 (31.86M, plus or minus today's
     increment).
4. Export resync batch.
5. push_databricks.
6. Set spend.start_batch.
7. Databricks full refresh.
8. Row counts in Databricks equal the manifests, for all three tables.
9. The spend-scorer redeploy finished: report Spend's KPI gate result, confirm the
   endpoint answers cai/model/test_endpoint.py, and confirm the app returns HTTP 200.

On ANY no-go: stop immediately. Report the step, its output, and the matching rollback
row from the runbook. Do NOT roll back without "go rollback".

## Step 4 - Volume cleanup (separate approval)

List the pre-resync batches on the Databricks Volume that are now superseded, with their
sizes. STOP and wait for "go cleanup" before deleting anything. Keep the manifests.

## Step 5 - Bring feature/subledger up to date

Merge main into feature/subledger. Do not rebase: the branch is already pushed, so no
force push. The cherry-picked changes are identical, so conflicts should be trivial;
resolve them in favour of main. Run the full test suite, then push the branch.

## Step 6 - Tonight's Spend run

Confirm tonight's 21:00 UTC Spend run will pick up the new code normally. Note in the log
that tomorrow's first task is to check that run, including an incremental export with no
resync.

## Done when

- R1 is live and every go/no-go is recorded.
- Databricks row counts equal the manifests.
- spend-scorer and the app are healthy.
- feature/subledger has main merged in and its tests are green.

Then write a PROJECT_LOG entry, with each step's timing against the runbook estimate,
commit, push the branch, and stop.
