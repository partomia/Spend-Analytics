# RFD PoC closure: finish the agreed scope, the demo runbook, and the benchmark report

For Claude Code, at the repo root of partomia/Spend-Analytics, branch demo/trino-federation.
Read first: federation/rfd/README.md, BENCHMARK.md, GOVERNANCE.md, SIZING.md,
DATA_STORIES.md, docs/RFD_CDV_DASHBOARD.md.

## Agreed scope (realigned with the bank; this replaces all earlier scope)

IN:
- UC1: sources (Hive/Iceberg, Oracle, MySQL);
- UC2: D3 federated query;
- UC3: D4-D6 (heavy query, direct vs federation benchmark, memory/CPU, per-user);
- UC4: D7 REST API (parameters, latency, throughput, concurrent connections);
- UC6: RBAC, masking, row filter;
- UC7: BI via Cloudera Data Visualization (the CDV dashboards replace Tableau).
OUT, do not build or document: UC5 (AI / NL-to-SQL), UC8 (BCM, DR, audit, migration,
resource limits), Azure, Tableau.
Primary source A for the demo: iceberg/hive rsingh_spend_anl_fed.txn_fact (2,000,000,002
rows). spend_event_1b is kept only as Phase 1 evidence.

## Rules (unchanged)

- Secrets come from .env only, never printed; passwords via stdin.
- set -o pipefail and real exit codes.
- Don't touch Spend or sub-ledger tables, jobs, DAGs or CAI projects.
- Record every warehouse size change in SIZING.md, and revert it.
- Report measured numbers only. Stop at every STOP.

## Part A - Close the remaining scope

A1. D7 / UC4 REST API (a new CAI project rsingh-fed-api; never rsingh-subledger):
- predict.py runs the D3 query (the federated, Oracle-hop version) through Trino with
  BIND parameters: zone, category, min_spend, days. It returns JSON rows plus the Trino
  query id and server-side runtime.
- Check the per-user CAI quota first (about 13 vCPU). Deploy model fed-spend-api at
  1 vCPU / 4 GB x 2 replicas, on Second Resource Group. If it won't schedule, report the
  quota numbers and stop.
- Show that parameters change the payload: zone=South min_spend=500, against zone=West
  min_spend=5000.
- Load test from the laptop at 1, 5, 10 and 20 concurrent callers, 60 s each: p50, p95,
  p99 latency, throughput (req/s), error rate, and Trino queueing (queued time per
  query). Save the raw results to evidence/rfd2b/d7_load_*.json.
- Show the built-in monitoring: CAI model metrics (requests, latency, replicas),
  screenshots if possible (headless), into evidence/rfd2b/d7_*.png.
- Security: the endpoint requires the CAI model access key, and the Trino user inside is
  the PoC user. State whether the API caller's identity reaches Ranger (it doesn't with
  a service user); say so in the doc, don't hide it.

A2. D6 completeness:
- (a) A durable query log: federation/rfd/capture_query_log.py copies Trino query history
  (system.runtime.queries plus the query info API: user, query id, state, created and end
  times, wall, CPU, peak user memory, physical input bytes, query text hash) into
  iceberg.rsingh_spend_anl_fed.trino_query_log (MERGE on query_id). Run it after every
  benchmark or demo session from now on.
- (b) Per-user summaries for rsingh, federal02 (analyst) and the manager user, from the
  Trino log and Impala's sys.impala_query_log: queries, total wall, CPU s, peak memory,
  data read. If the manager user hasn't run anything, run the D3 query once as each test
  user first.
- (c) Hive per-query memory from the Tez counters (committed and used heap per task
  type), replacing "n/a" in BENCHMARK.md.

A3. Confirm the deck's 3-worker sizing: one 3-worker Trino run of D3 and D4 (3 rounds
each, cold then warm). Record the resize and revert in SIZING.md. Report the scaling
against 2 workers.

A4. Governance loose ends:
- PII_YEAR: change only the Trino-side expression to date_trunc('year', {col}), if the
  policy is owned by Ravi's projects (report the owner first; otherwise stop). Save a
  rollback JSON first. Test the analyst through Trino AND Impala (year only) and the
  manager (full date).
- RFD_FINANCIAL: show the analyst's Governance dashboard and D3 output with amounts NULL.
  If either is unusable for the demo, report it and wait (Ravi decides: keep or remove).
- Benchmark note, everywhere D3 is compared: Hive and Impala read the lake copy of the
  customer master (they cannot reach Oracle); only Trino does the Oracle hop.

A5. Demo runbook: federation/rfd/DEMO_RUNBOOK.md, in the order of the agreed use cases.
For each step:
- what to show (CDV dashboard, Hue/Trino query, API call);
- the exact SQL file or command;
- the expected result and number;
- the fallback if it fails.
Include a pre-demo checklist:
- the VW states and sizes;
- warm-up queries for the cache;
- the API endpoint is up;
- run capture_query_log.py at the start and the end;
- that the analyst and manager logins work.
STOP: report Part A with a status table (item | done | evidence file | measured result).
Wait for "go report".

## Part B - The benchmark report (DOCX and PDF)

Build it from the evidence files with a script (federation/rfd/report/build_report.py,
python-docx; PDF via LibreOffice headless, or docx2pdf if available), so it regenerates
exactly. Output:
- docs/reports/RFD_Federation_Benchmark_Report.docx
- docs/reports/RFD_Federation_Benchmark_Report.pdf
Every number comes from the evidence JSON, never typed by hand. Each table has a footnote
naming its source file.

Structure:
1. Title page: "Data Federation PoC: Benchmark and Evidence Report", the measurement dates,
   the environment (AWS, CDW), "synthetic data", and the version (git commit).
2. Executive summary (one page):
   - scope in and out (as agreed);
   - headline results: D3 8.4x vs Hive and 1.8x vs Impala; D4 2.4x and 2.9x;
     10x reached only with the labelled materialized view or without the Oracle hop;
   - D7 latency and throughput;
   - governance passed;
   - one paragraph of honest caveats.
3. Environment and method:
   - warehouses (type, instance, nodes, vCPU) for each run, from SIZING.md;
   - equal-compute rule; cold and warm definitions; 3 rounds and the median;
   - caches (Hive results cache off, Impala tuple cache on and off), statistics;
   - result-equivalence checks.
4. Data: the txn_fact model and dimensions, row counts, sizes, files, partitions; the
   generation runs (1% / 10% / full) and timings; the validation results on 3 engines;
   the planted data stories.
5. Per-query results, one section each for D3 and D4 (and UC2/UC3 Phase 1 as an
   appendix). Each has:
   - the full SQL (monospace);
   - the result sample (first 10 rows) and the result checksum per engine;
   - a table per engine and run (cold, warm 1, warm 2): wall s, data read GB, CPU s, peak
     memory GB, rows processed;
   - speed-up tables;
   - a bar chart of median wall time per engine (matplotlib PNG, embedded);
   - plan evidence: EXPLAIN ANALYZE excerpts (Trino), ExecSummary (Impala), Tez summary
     (Hive), trimmed to the key operators and with a note on what they show (pushdown,
     runtime filters, the Oracle projection, broadcast joins);
   - the materialized view result, clearly labelled as pre-aggregation.
6. Scaling: 2 against 3 Trino workers (from A3).
7. D6 consumption:
   - per query (all benchmark runs);
   - per user (rsingh, analyst, manager) from the durable log;
   - Hive memory from Tez.
8. D7 REST API:
   - the request and response examples;
   - parameter effects;
   - the load-test table (1/5/10/20 callers: p50, p95, p99, req/s, errors, Trino queue
     time);
   - a latency chart;
   - CAI monitoring screenshots;
   - the identity caveat.
9. Governance (UC6), as evidence:
   - the policy list (names and types; reused tags against new resource policies);
   - side-by-side results for analyst and manager on the same query (masked email and
     card, the US-only row filter, RBAC denials);
   - the SECURITY INVOKER finding;
   - the PII_YEAR outcome.
10. BI via CDV (UC7): the dashboard list, a screenshot of each, load times before and
    after the pre-aggregate, and the analyst view.
11. Findings and caveats:
    - where 10x is and isn't reached, and why (CPU-bound joins, the Oracle hop cost);
    - Hive's warm cache;
    - the Impala tuple cache;
    - D3's lake copy versus the Oracle hop;
    - the coordinator's query retention, and its fix;
    - the CAI quota.
12. Appendix:
    - the full evidence file index;
    - the SIZING.md change log;
    - how to rerun each benchmark (commands);
    - the clean-up plan after the PoC.
Formatting:
- A4; headings and a table of contents;
- tables with header shading; units in the column headers;
- numbers right-aligned with thousands separators;
- monospace for SQL and plans;
- no marketing language.
Check: open the PDF, render every page to PNG, look at a sample (the title, a results
table, a chart, a plan excerpt), and fix any overflow or cut-off tables before you finish.

## Done when

- Part A is closed with evidence.
- DEMO_RUNBOOK.md exists.
- The DOCX and PDF are generated by the script, checked page by page, and committed.
- README.md has the final RFD item -> status table (the agreed scope only).
Commit and push. Stop.
Then list the clean-up after the PoC (not executed): restore Impala's executor count,
delete rsingh-spend-anl-fed-agg-refresh and rsingh-fed-api, apply_policies.py --remove-all,
shared_tag_policies.py remove, remove federal02 from the shared tag policies, and remove
the RFD_FINANCIAL tag if it was kept only for the PoC.
