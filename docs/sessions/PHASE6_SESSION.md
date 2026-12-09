# Phase 6 session - Sub-ledger Reconciliation Cockpit (Streamlit on CAI)

Read first: docs/SUBLEDGER_README.md, docs/SUBLEDGER_MODEL.md, docs/SUBLEDGER_SPEC.md
(R24, R29, R34, R47, R48), app/ (Spend's app: patterns to reuse and mistakes to avoid),
and .cursor/rules/*.mdc.

Rules for this session:
- Cluster window 02:15-19:45 UTC.
- Spend's app, jobs and models are never touched.
- Dry-run before every create.
- Use set -o pipefail on filtered commands.
- Never print environments or credentials.

## Design rules (from Spend's app incidents)

- Every query is filtered in SQL by as_of or run date, and paginated or limited. Nothing is
  read whole and filtered in pandas. A test runs the app against a storage stub and fails
  on any unfiltered read of a table that grows.
- Cache per (table, as_of), with a TTL. The app peaks well under the container limit;
  measure and report the peak.
- Reads are Impala-only, through the existing storage layer (subledger storage, impala
  backend). No Spark in the app.
- Drill-down actions call subledger-scorer (match, classify_break, explain_balance), with
  a timeout. If the endpoint is down, the page still renders from the gold tables and shows
  "scorer unavailable".
- The header shows the as_of being displayed, the dq status for that as_of (23 critical +
  1 warning pass, 6 reports), and the serving model version (from the scorer's runtime
  block).

## Pages

1. Overview (selectable as_of, default latest dq-passed):
   - rules close rate (count and amount), AUTO_MATCH and SUGGEST counts;
   - breaks by file and by ageing bucket;
   - suspense (2900) ageing;
   - a trend of the last 30 as_of dates.
2. Break queue: a filterable table (file, break type from triage, ageing, amount band).
   Per break, its top candidates with model scores and bands. AUTO_MATCH shown as
   auto-closed; SUGGEST shown as REVIEW_RANKED (R34), with no approve button. Amount
   differences highlighted (amount_mismatch).
3. Break detail: the ledger side, the settlement side, candidates, triage label and
   suggested action, and the ops history (ops_resolution) for that item.
4. Trial balance: by GL, branch and product for an as_of. Nets to zero per day and branch
   (show the check). Drill from a GL line to its journal lines, then to the source event.
5. Account explainer: account id plus date, then explain_balance (opening + journal lines
   + source events = closing), with a tick when it ties.
6. Model and data health:
   - the champion (subledger-match version), its gate result and KPIs from
     subl_model_run;
   - nightly DAG status per stage, and dq results;
   - the endpoint's runtime block (versions, as_of).

Banking wording throughout: break, clearing GL, suspense, settlement cycle, value date.
No marketing language. Synthetic-data note in the footer.

## Step 1 - Build and test, running locally against live Impala

1. Code in app/subledger/, with a run entry like app/run.py. Shared helpers come from
   app/ only where they are generic; Spend's app must not change behaviour.
2. Tests:
   - every page renders against the storage stub;
   - no unfiltered reads;
   - "endpoint down" renders;
   - the header shows the as_of, dq status and model version.
3. Run it locally against live Impala (SUBL_STORAGE_BACKEND=impala). Measure each page's
   load time and the peak memory. Targets: each page under 10 s, peak under 2 GB.
4. Full suite, commit, push.

## Step 2 - Deploy on CAI (after Ravi's go)

1. Add the application to the subledger profile in ci/cai_profiles.py:
   - name "Sub-ledger Reconciliation Cockpit", subdomain rsingh-subledger-cockpit;
   - Second Resource Group, 2 vCPU / 8 GB;
   - env from the project.
   setup_cai --profile subledger --dry-run must show exactly 1 created; Spend's dry run is
   unchanged.
2. Create it, then check:
   - HTTP 200;
   - first page loaded within 30 s;
   - every page renders;
   - a drill-down call to the scorer answers;
   - the app container's memory stays well under its limit after visiting every page.
3. platform_ctl --project subledger covers the app: status, restart --only cai (with the
   {} body), and stop and start.
4. Update docs/SUBLEDGER_README.md with how to open and run the cockpit, plus screenshots
   if you can take them headlessly.

## Done when

- The cockpit runs on CAI with every page working on cluster data.
- Load times and peak memory are reported.
- The tests are green, including the no-unfiltered-reads guard.
- platform_ctl covers the app.

Then write a PROJECT_LOG entry, commit, push, sync, and stop.
