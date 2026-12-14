# RFD PoC: tuning pass, Hue saved queries, demo readiness

For Claude Code, at the repo root, branch demo/trino-federation. Read first: federation/rfd/
BENCHMARK.md, README.md, DEMO_RUNBOOK.md, SIZING.md, d3_federated.sql, d4_heavy.sql, and the
EXPLAIN ANALYZE evidence.

Decisions:
- D7 (REST API) is PARKED. The report and runbook keep it as "not demonstrated; local
  function as fallback". No more deployment attempts.
- Goal: the best results that are legitimately achievable, before the demo. Tuning
  takes precedence over everything else in this session.
- Do NOT run any clean-up step (it waits until after the demo).

## Fairness rules (non-negotiable: the bank will check)

1. Equal compute stays: every engine on 32 worker vCPU for the headline comparison. A
   larger-size run is a separate, labelled "scale" result.
2. Any SQL change (a rewrite, a bounded window, a pushdown-friendly predicate) is applied
   to ALL engines, and results must still match (checksums). It is reported as "tuned SQL".
3. Engine settings are tuned for EVERY engine, not only Trino (Impala MT_DOP, Hive/LLAP
   settings, Trino session properties). Report each engine as default and tuned.
4. Report the full grid: {default SQL, tuned SQL} x {default settings, tuned settings} for
   Hive, Impala and Trino. The headline uses tuned against tuned. Say which change gave
   which gain.
5. Caches, materialized views and pre-aggregates stay separate and labelled.

## Step 1 - Find the levers (read-only, then STOP)

From the existing EXPLAIN ANALYZE, profiles and Tez summaries, list the candidate tunings
with their expected effect, and why. At least these:

D3 (federated, 8.9 s, about 4.7 s of it the Oracle hop):
- Pruning: the rolling window ends at max(txn_date), which is unknown at plan time, so
  every engine reads all 36 months. Test anchoring the window to a value the planner can
  prune on (a two-step anchor, or a date parameter as a dashboard or API would pass it).
  This is the same SQL on every engine.
- Oracle hop:
  - push customer-side filters (zone, segment, country) into the Oracle scan, so fewer
    of the 2M rows travel;
  - check that dynamic filtering reaches the Oracle JDBC scan (the connector's dynamic
    filtering properties and wait timeout);
  - the JDBC fetch size;
  - Oracle-side indexes or column order for the projected columns;
  - the 2 vCPU EC2 Oracle as the limit: report its CPU during the hop.
- Trino: join distribution (broadcast vs partitioned), join reordering with stats,
  task_concurrency, hash_partition_count.

D4 (heavy, 80 s, CPU-bound: 59% in broadcast joins, 31% partial aggregation):
- aggregate the fact by the join keys BEFORE the dimension joins (fewer join rows; the
  same result). Apply it to all engines;
- Trino: join_distribution_type, task_concurrency, writer and hash partitions,
  enable_dynamic_filtering, the spill settings, and the dimension join order;
- Impala: MT_DOP (it ran at 0, one thread per fragment per node), RUNTIME_FILTER settings;
- Hive LLAP: vectorisation, map-join thresholds, the parallelism settings.

Data layout (applies to every engine):
- Iceberg sort order / clustering on the main join and filter keys, if the current order
  doesn't serve them;
- Parquet bloom filters on customer_id and merchant_id;
- file size (now 394 MB on average) against split parallelism on 2 workers.
A layout change rewrites txn_fact: give its time and cost first, and treat it as a
separate go.

STOP: show the list ranked by expected gain against effort, and wait for "go tune" (Ravi
may pick a subset).

## Step 2 - Tune and measure (after "go tune")

### 2.0 Freeze the BEFORE baseline (re-measured, same day)

The existing BENCHMARK.md numbers (2026-12-12) are the published baseline, but the
cluster state has changed since. So the BEFORE has to be re-measured under today's
conditions, immediately before tuning:
- D3 and D4 on Hive, Impala (tuple cache off, as before) and Trino; default SQL and
  default settings; equal compute (32 worker vCPU each); the same suspend and start
  method; 3 rounds; the median.
- Save to evidence/rfd2b/before_<timestamp>.json, with the warehouse sizes, settings,
  SQL hashes and checksums.
- Compare with the 2026-12-12 numbers. If any differs by more than 15%, report it and
  explain (cache, cluster load, statistics); don't hide drift.
- Tag the commit "rfd-before-tuning", so the BEFORE state can be reproduced.

- One change at a time, so each gain is attributable. Measure 3 rounds (cold, then warm),
  the median, with the same suspend and start method as BENCHMARK.md.
- Keep every result in evidence/rfd2b/tuning_*.json: the change, the engine, the
  settings, the SQL hash, wall time, CPU, data read, peak memory and the checksum.
- If the result checksum changes, the change is invalid: revert it.
- Then the full grid (fairness rule 4) for D3 and D4.
- Write a "Tuning" section in BENCHMARK.md:
  - every change and its effect, per engine;
  - the final default-vs-tuned table;
  - whether 10x is now reached, against which baseline, and under which conditions.
  Plain statements only.
- Record all settings in federation/rfd/TUNING.md, as session properties or VW config,
  with how to apply and revert each.

## Step 3 - Save the demo queries in Hue (Data Explorer)

The demo is run from Hue, so the outcomes can be shown live:
1. Find out how to create saved queries in this CDW Hue programmatically (the Hue REST
   API for documents/saved queries, logged in as the workload user from .env). If that
   isn't possible, generate a Hue import file (documents JSON) plus step-by-step import
   instructions for Ravi.
2. Save them in a Hue folder "RFD PoC", for each editor:
   - Trino: D3 (federated), D4 (default and tuned, with the session properties as SET
     SESSION lines), D4 on the materialized view (labelled), the UC2 four-source query,
     the governance demo (the same SELECT for analyst and manager), D6 consumption from
     trino_query_log, the planted-story queries, and validation counts;
   - Impala: D3 and D4 direct (default and tuned, with SET MT_DOP lines), and the
     governance query;
   - Hive: D3 and D4 direct.
   Each saved query gets a description: the RFD item, the expected result and runtime,
   and the evidence file.
3. Test: open each saved query as the PoC user and run it. Record the runtimes in
   DEMO_RUNBOOK.md next to each query name.
4. DEMO_RUNBOOK.md: point each step to its Hue saved query by name, plus the CDV
   dashboard it relates to.

### 2.x The AFTER measurement

When tuning is finished: re-run the identical measurement method as 2.0, with the tuned
SQL and settings applied to every engine. Save to evidence/rfd2b/after_<timestamp>.json.
Tag the commit "rfd-after-tuning".

## Step 4 - Before and after tuning: the report

Regenerate the DOCX and PDF (the same build script), adding a dedicated section,
"Before and after tuning", placed right after the executive summary:
1. A one-page summary table, per query (D3, D4) and per engine (Hive, Impala, Trino):
   BEFORE median s, AFTER median s, improvement (x and %), BEFORE/AFTER CPU s,
   BEFORE/AFTER data read GB, BEFORE/AFTER peak memory GB, and checksums equal (yes/no).
2. Federation ratios BEFORE and AFTER: Trino vs Hive and Trino vs Impala, for D3 and D4,
   on equal compute. State in one sentence whether the ratio grew or shrank, and why
   (tuning also helps the direct engines).
3. Attribution: for each query and engine, a cumulative table and a waterfall chart from
   BEFORE to AFTER, one bar per tuning change (in the order applied), so each gain is
   visible. Changes that gave nothing, or were reverted, are listed too.
4. A grouped bar chart per query: BEFORE vs AFTER wall time for each engine.
5. The exact change list: each SQL rewrite (a diff of BEFORE and AFTER SQL) and each
   setting (name, BEFORE value, AFTER value, where it is set, how to revert).
6. A plain statement: whether 10x is reached AFTER tuning, against which baseline (BEFORE
   Hive, AFTER Hive, BEFORE Impala, AFTER Impala), and under which conditions. The
   materialized view stays separate and labelled.
7. Drift note: the 2026-12-12 published numbers against today's BEFORE re-measurement.
The executive summary leads with AFTER (tuned vs tuned), and also shows BEFORE.
Also export the same data as docs/reports/RFD_Before_After_Tuning.csv and
docs/reports/RFD_Before_After_Tuning.xlsx (one sheet per query, plus the change list), so
the numbers can be reused in the deck.
D7 is marked parked. Render every page of the PDF, and check the new tables and charts
for overflow and legibility. Update the README status table.

Hue: save both versions of D3 and D4 in the "RFD PoC" folder (names ending "- BEFORE" and
"- AFTER", with the AFTER versions' SET SESSION or SET lines), so the demo can run them
side by side.

## Done when

- Tuning is measured and attributed, with results equal across engines.
- The Hue saved queries exist and are tested (or an import file is ready).
- The runbook and report are updated.
Commit and push. Stop.
