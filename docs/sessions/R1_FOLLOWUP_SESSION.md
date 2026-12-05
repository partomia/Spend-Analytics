# R1 follow-up session (run on 2026-12-05, inside 04:00-13:00 UTC)

Read first: docs/R1_ROLLOUT_RUNBOOK.md and the R1 entry in docs/PROJECT_LOG.md.

## Step 1 - Check last night's Spend run (read-only)

- The Spend orchestration run of 2026-12-04 21:00 UTC succeeded, every task green.
- The export wrote batch 24 for customer, account and spend_event, incrementally, with no
  resync (rules_hash unchanged against batch 23).
- push_databricks succeeded, and the Databricks pipeline update for batch 24 completed.
- Databricks row counts equal the manifests for all three tables.
- spend-scorer is still on build 14299519 (or newer, from the nightly refresh) and passes
  cai/model/test_endpoint.py. The app returns HTTP 200.

Report a go/no-go table.

## Step 2 - Volume cleanup (pre-approved only if every check in step 1 is GO)

If every check in step 1 is GO:
1. List the data/000001 to data/000022 folders per table again, with their sizes.
2. Delete them. Keep every manifest.
3. List the Volume again, and report the size before and after.
4. Run a Databricks pipeline update (not a full refresh) and confirm it completes, and that
   the row counts still equal the manifests.

If any check in step 1 is NO-GO: delete nothing, report, and stop.

## Step 3 - First scheduled sub-ledger run (read-only)

The DAG subledger_pipeline (CDE job rsingh-spend-anl-subl-orchestration, unpaused on
2026-12-04) runs at 01:00 UTC on 2026-12-05 for as_of 2026-12-03. It is the cluster check
that history stays fixed (prefix stability).

1. Confirm every task before dq_check succeeded, and read
   rsingh_spend_anl_subl_ref.dq_results for this pipeline run (as_of 2026-12-03).
   dq: expect 29/30 with check 5 failing on 2320 and 2340 by the same three lines; any other
   failure is a NO-GO. The three lines (spec: check 5 on the first cluster run; Phase 4b entry in docs/PROJECT_LOG.md) are the
   OPS_AGED_TRANSFER lines of P|C1523791924#2 (864.29) and P|C1942508957#2 (1,528.42) on 2320,
   and of settlement line Ldda33d3925e64a595f2bb25 (5,200.00) on 2340: check 5's difference is
   +2,392.71 on 2320 and -5,200.00 on 2340, 0.00 on the other four clearing GLs. The dq_check task,
   and so the DAG run, shows failed; that is expected. No code change or repository sync before
   this run; the fixes (R41-R43) are in docs/sessions/PHASE4C_SESSION.md.
2. Compare a sample of rows dated before the previous as_of (< 2026-12-02) with the 2026-12-04
   manual build (as_of 2026-12-02, run subl-20261202-238b0608). The manual build's Iceberg
   snapshots, read in Impala with `FOR SYSTEM_VERSION AS OF <snapshot_id>`:

   | Table | Date column | Snapshot of the 2026-12-04 build |
   |---|---|---|
   | rsingh_spend_anl_subl_bronze.generated_leg | value_date | 3830851493915869579 |
   | rsingh_spend_anl_subl_silver.journal_line | posting_date | 2935407026187661219 |
   | rsingh_spend_anl_subl_silver.account_balance_daily | balance_date | 4808065607893330606 |

   Sample: the accounts with `fnv_hash(account_id) % 50 = 0` (about 2%), rows with the date
   column < '2026-12-02'. For each table, compare the old snapshot with the current one: the row
   count, and the sum of `fnv_hash` over the row's columns concatenated, without run_id (it
   changes every run). Then list up to 20 rows that differ, joined on the key (leg_id;
   journal_id + line_no; account_id + balance_date). They must be unchanged: any difference is
   a prefix-stability bug. Report it and do not fix it in this session.
3. Report the DAG's runtime, overall and per task, against the 2026-12-04 manual run (stage
   timings in the Phase 4b entry of docs/PROJECT_LOG.md). The sensor's wait is not part of the
   runtime.

The freeze on feature/subledger and the subl repository ends once step 3 has finished.
(Steps 4 and 5 were agreed on 2026-12-04, while the branch was frozen, and added on 2026-12-05.)

## Step 4 - PR #3 (platform_ctl restart fix)

- Check whether merging [PR #3](https://github.com/partomia/Spend-Analytics/pull/3) triggers
  cai-pipeline or only the tests. Then merge it (go merge); CI must be green.

## Step 5 - Merge main into feature/subledger

- platform_ctl.py will conflict. Keep both sides:
  - the {} body on the restart calls;
  - non-2xx responses treated as errors;
  - the restart action;
  - --project spend|subledger.
- restart --only cai with --project subledger must do nothing and say that no apps exist yet.
- Run tests/test_platform.py and the full suite, then push feature/subledger.
- Save these two steps into this file in the same commit.

## Done when

The cleanup is done (or skipped with a reason), and step 3 is reported. Then write a PROJECT_LOG
entry, commit on feature/subledger, push the branch, and stop.
