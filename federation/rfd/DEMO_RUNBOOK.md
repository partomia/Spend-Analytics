# RFD PoC demo runbook

The agreed scope, in order: UC1 sources, UC2 D3 federated query, UC3 D4-D6 (heavy query,
benchmark, consumption), UC4 D7 REST API, UC6 governance, UC7 BI on Cloudera Data Visualization.
Out of scope, not shown: UC5 (AI / NL-to-SQL), UC8 (BCM, DR, audit, migration, resource limits),
Azure, Tableau.

Primary source A: `iceberg.rsingh_spend_anl_fed.txn_fact` (2,000,000,002 rows). All data is
synthetic. Every number below was measured; the evidence file is named next to it.

Commands run from the repo root with `.venv`; credentials come from `.env` (never shown on screen).

## Warehouses for the demo

Trino runs on **federal-trino** (10 workers, created 2026-12-14; `federal-trino-1` was deleted after the
caching-session incident, see `TUNING.md`). Impala: federal-impala-1 (10 executors). Hive: federal-hive-1.
Saved queries: Hue folder **RFD PoC** in each warehouse's Hue (import files and steps: `docs/hue/IMPORT_STEPS.md`).

## Pre-demo checklist (T-60 min)

| # | Check | Command / place | Expected |
|---|---|---|---|
| 1 | Warehouse states and sizes | `.venv/bin/python federation/rfd/run_rfd2b.py sizes` | Trino: federal-trino Running, 10 workers active (production size; the 2-worker benchmark numbers come from federal-trino-1, report section 2); Impala Running, 10 executors; Hive Running, 1-10 groups |
| 2 | Trino not auto-suspended mid-demo | CDW UI, federal-trino: auto-suspend 3,000 s | Start the warm-up within 50 min of the demo |
| 3 | Durable query log, start | `.venv/bin/python federation/rfd/capture_query_log.py` | "captured N queries"; the table grows |
| 4 | Logins | `.venv/bin/python federation/rfd/d3_by_user.py` | manager: 316 rows; analyst on Trino: 51 rows, 21,810 US customers, spend 5,016,719,993 (no 401 / permission errors) |
| 5 | Warm-up: run the saved queries D3 - AFTER and D4 - AFTER once on federal-trino and once on Impala (fills the data caches) | Hue, folder RFD PoC | Trino D3 cold 5.6 s, warm 4.2 s, D4 cold 20.5 s, warm 19.1 s; Impala D3 cold 6.1 s, warm 3.5 s, D4 cold 38.9 s, warm 47.7 s |
| 6 | Warm-up: CDV dashboards (fills the CDV result cache) | `.venv/bin/python dataviz/build_rfd_dashboards.py --verify` | 22 "ok" lines; Executive 1.0-1.2 s |
| 7 | API deployed, then one warm-up call | `.venv/bin/python federation/rfd/api/deploy_api.py --status`: the latest `fed-spend-api` deployment must be `deployed`. If the cluster window stopped it: CAI, project `rsingh-fed-api`, model `fed-spend-api`, deploy / restart the latest build (1 replica, 1 vCPU / 2 GB, default resource group; about 25 s), or `.venv/bin/python federation/rfd/api/d7_attempt.py fed` (rebuild + deploy, about 2 min). Then the warm-up call: `.venv/bin/python federation/rfd/api/d7_call.py '{"zone": "South", "min_spend": 500}'` | `deployed`; HTTP 200, 316 rows, about 5-7 s. A call within 10-30 s of "deployed" can return HTTP 500 (replica not ready): wait 30 s and call again |
| 8 | Oracle and MySQL up (EC2) | Hue on federal-trino: `SELECT count(*) FROM oracle.fed_demo.customer_profile`; `SELECT count(*) FROM mysql.fed_demo.merchant_master` | 2,000,000; 50,000 |
| 9 | Browser tabs open | CDV workspace "RFD PoC"; Hue on federal-trino; a terminal for the D7 call (`d7_call.py`; the deployed model is left running) | logged in as rsingh; a private window as federal02 |

At the end: `capture_query_log.py` again, then `d6_per_user.py` (per-user consumption of the session).

## UC1: the sources

| Show | How | Expected | Fallback |
|---|---|---|---|
| Three sources in one Trino session | Hue (federal-trino): `SHOW CATALOGS`; `SELECT count(*) FROM iceberg.rsingh_spend_anl_fed.txn_fact`; `SELECT count(*) FROM oracle.fed_demo.customer_profile`; `SELECT count(*) FROM mysql.fed_demo.merchant_master` | 2,000,000,002; 2,000,000; 50,000 | `evidence/rfd2b/rfd2b_validate_trino_*.json` (same counts) |
| The same lake table from Hive and Impala | Hue (Impala VW): `SELECT count(*) FROM rsingh_spend_anl_fed.txn_fact` | 2,000,000,002 | `evidence/rfd2b/rfd2b_validate_impala_*.json`, `..._hive_*.json` |

## UC2: D3, the federated query (lake + Oracle)

| Show | How | Expected | Fallback |
|---|---|---|---|
| D3 on Trino | Hue (federal-trino): saved query D3 federated - AFTER (tuned SQL); D3 federated - BEFORE is the original `d3_federated.sql` | 316 rows; summed spend 139,966,112,066; AFTER on federal-trino (10 workers): cold 5.6 s, warm 4.2 s. The 2-worker times (8.9 s median, 2026-12-12) were measured on federal-trino-1 | `evidence/rfd2b/prodsize_trino_cell_20261214T173545Z.json` |
| D3 with a parallel Oracle read (federation technique) | Hue (federal-trino): saved query D3 federated - parallel Oracle read (N=4), right after D3 federated - AFTER | 316 rows, same totals; warm about 2.9 s against 4.3 s for the single Oracle read (lake copy 2.0 s). Say: the Oracle read is split into 4 customer_id ranges in the SQL (UNION ALL); Trino pushes each range down and runs the 4 JDBC reads in parallel, cutting the live-read cost from 2.3 s to 0.8 s. It flattens after N = 2: Oracle Free runs at most 2 CPU threads (Oracle CPU 187% of one core at N = 8). It is a query technique, not an engine comparison (Hive and Impala read the lake copy) | `evidence/rfd2b/d3_parallel_oracle_20261215T074313Z.json` |
| The Oracle hop in the plan | Hue: `EXPLAIN ANALYZE` + the D3 text | a `ScanProject` on `oracle.fed_demo.customer_profile` reading only the projected columns; Iceberg scan with the zone / status / category filters pushed down | `BENCHMARK.md` D3 section |
| Same answer elsewhere | `evidence/rfd2b/rfd2b_checksums_20261213_060038.json` | Hive, Impala and Trino: 316 rows, same sums | - |

Say: Hive and Impala read the lake copy of the customer master (they cannot reach Oracle); only
Trino does the Oracle hop.

Talk point (sources): the Oracle and MySQL sources are deliberately small (Oracle Free, 2 CPU threads; one
t3.large host), like production sources sized for transactions. In D3, Oracle's own execution is about
1.3 s of the 3.7 s live read, and its CPU stays under 40% of one core; the rest is
most likely (inferred) the 2 million rows coming over one connection, read serially as one split. On the lake copy
Trino matches Impala. In production: materialise hot source tables into Iceberg first for large live reads; also
push filters down and read from replicas (`BENCHMARK.md`, "Source systems as a constraint").

## UC3: D4-D6, heavy query, benchmark, consumption

| Show | How | Expected | Fallback |
|---|---|---|---|
| D4 on Trino | Hue (federal-trino): saved query D4 heavy - AFTER (`federation/rfd/d4_heavy.sql`) | 8,640 rows; on federal-trino (10 workers): cold 20.5 s, warm 19.1 s. The 80.0 s median (2026-12-12) was federal-trino-1 at 2 workers | `evidence/rfd2b/prodsize_trino_cell_20261214T173545Z.json` |
| D5 the benchmark table | `federation/rfd/BENCHMARK.md` | D3: 8.4x vs Hive, 1.8x vs Impala; D4: 2.4x, 2.9x; 10x only with the labelled MV (0.6 s) or without the Oracle hop | - |
| Run-to-run repeat and scaling | `BENCHMARK.md` "Scaling"; report section 9 | 2-worker repeat on federal-trino-1: D3 median 7.8 s, D4 84.6 s on 2026-12-14 (8.9 s / 80.0 s on 12-12). Measured scaling (tuned, warm): D4 81.6 s at 32 vCPU (federal-trino-1) -> 19.1 s at 160 vCPU (federal-trino), 4.3x for 5x compute; D3 6.5 -> 4.2 s (the Oracle read is one split). The 3-worker run was not done (the CLI resize was not applied) | `evidence/rfd2b/rfd2b_bench_20261214_110745.json` |
| D6 per query | `BENCHMARK.md` columns CPU s, peak memory, data read | Trino D4: 2,369 CPU s, 3.94 GB peak, 15.0 GB read | - |
| D6 per user | `.venv/bin/python federation/rfd/d6_per_user.py` | Trino: rsingh 95 queries, 8,804 CPU s; rsingh via the API 4; federal02 34 queries, 109 CPU s. Impala: rsingh 95, federal02 8 (no CPU column in Impala's log) | `evidence/rfd2b/d6_per_user_20261214T054814Z.json` |

## UC4: D7, the REST API

| Show | How | Expected | Fallback |
|---|---|---|---|
| A call (deployed model, 1 replica left running) | `.venv/bin/python federation/rfd/api/d7_call.py '{"zone": "South", "min_spend": 500}'` (the model access key is read from the CAI API, the Application key from `FED_API_KEY` in `.env`; neither is printed). Or curl: `curl -s -H "Authorization: Bearer $FED_API_KEY" -H "Content-Type: application/json" -d '{"accessKey": "<model access key from the CAI model page>", "request": {"zone": "South", "min_spend": 500}}' https://modelservice.<CAI host>/model` after `set -a; source .env; set +a` | HTTP 200, 316 rows, 1,516,098 customers, a Trino query id, Trino elapsed about 4.1 s, about 7 s at the client | local fallback: `python federation/rfd/api/predict.py '<json>'`; `evidence/rfd2b/d7_deployed_20261214T190931Z.json` |
| Parameters change the payload | `d7_call.py '{"zone": "West", "min_spend": 5000}'` | 297 rows, 774,336 customers (South / 500: 316) | the same file |
| Load test | measured 2026-12-14 19:07 (20 calls each) | concurrency 2: p50 7.76 s, p95 9.21 s, 0 errors; concurrency 4: p50 13.92 s, p95 21.01 s, 1 error (HTTP 500) on 1 replica | `D7_API.md` |
| Identity | - | Every response carries `trino_user` = `rsingh`: Trino and Ranger see the PoC service user for every call (its policies: manager, clear values), not the caller | `D7_API.md` |
| If the call hangs | CAI model page of `fed-spend-api` (project `rsingh-fed-api`): status must be Deployed; if not, start it (1 replica, 1 vCPU / 2 GB) | deployed in about 25 s | local fallback above |

## UC6: governance (RBAC, masking, row filter)

| Show | How | Expected | Fallback |
|---|---|---|---|
| Manager vs analyst, same query | `.venv/bin/python federation/rfd/governance/masking_test.py after` (analyst: `onboard_date` year only on Trino and Impala) | manager: clear values, 6 countries; analyst: email hashed, card `XXXXXXXXXXXX8427`, only customer 51 (US), US 25,579 rows | `evidence/rfd2b/governance_{before,after}_20261214_*.json` |
| Before / after | `ranger/apply_policies.py --remove`, wait 80 s, `masking_test.py before`; `--apply`, wait 80 s, `after` | before: the analyst sees clear Oracle data, all countries | the same files |
| Policies | Ranger UI: cm_trino and cm_hive `rsingh-rfd-*`; cm_tag tags `PII_HASH`, `PII_LAST_4`, `dp_creditcard` | `GOVERNANCE.md` sections 1-3 | - |
| Row filter on every engine | `.venv/bin/python federation/rfd/d3_by_user.py` | analyst: 51 rows, 21,810 US customers on Trino (Oracle and lake), Impala and Hive; manager: 316 rows, 1,591,359 | `evidence/rfd2b/d3_by_user_20261214T063123Z.json` |
| RBAC denial | as federal02 in Hue: `SELECT * FROM mysql.fed_demo.<a table outside the policy>` | Access Denied | - |

## UC7: BI on Cloudera Data Visualization

| Show | How | Expected | Fallback |
|---|---|---|---|
| Executive | CDV, workspace "RFD PoC", "RFD PoC - Executive" | Spend 2026 INR 239,298.9 crore; loads in about 1 s | `evidence/rfd2b/rfd_cdv_load_times_invoker_*.json` |
| Customer tiering, Operations | the two dashboards | PLATINUM 108,985; UPI outage Maharashtra Aug-2025 | the same file |
| Governance, manager vs analyst | "RFD PoC - Governance" and "RFD PoC - Governance (analyst)" side by side | 1,248,869 vs 15,825 customers; clear vs hashed email and last-4 card; analyst amounts visible (NRI 1,406.5 lakh) | `evidence/rfd2b/rfd_cdv_governance_analyst_*.json` |

**Why the analyst sees 21,810 customers in D3 but 15,825 on the Governance dashboard.** Both are
correct US-only counts; they answer different questions. Reproduced as the manager with an explicit
`country_of_residence = 'US'` (`evidence/rfd2b/analyst_counts_reconcile_*.json`):

| Count | Table | Window | Transactions counted | US customers |
|---|---|---|---|---:|
| D3 | `txn_fact` + customer master | 90 days ending `max(txn_date)` = 31-Dec-2026 | `status = 'SUCCESS'`, `zone = 'South'` (where the transaction happened), the 5 D3 categories | 21,810 |
| Governance KPI | `v_customer_spend_360` | 31-Dec-2026 only | any status, zone and category | 15,825 |
| For scale | customer master | - | - | 25,579 US customers in all (every one active in the 90 days) |

Say it before showing both: the dashboard counts one day, D3 counts 90 days of one zone's purchases.

## Hue saved queries (folder RFD PoC) and where each step uses them

Import first: `docs/hue/IMPORT_STEPS.md`. BEFORE versions are saved too (D3 / D4 - BEFORE) for side-by-side runs.
Times: Trino on federal-trino and Impala on federal-impala-1 at production size (`evidence/rfd2b/prodsize_*`), the
other queries timed on 2026-12-14 (`evidence/rfd2b/hue_saved_queries_test_*.json`). Hive D3 / D4: 32 vCPU AFTER cell
(`TUNING.md`).

| Step | Engine | Saved query | Measured | CDV dashboard |
|---|---|---|---|---|
| UC1 | Trino | Validation counts | 0.9 s, 4 rows | - |
| UC2 | Trino | D3 federated - AFTER | cold 5.6 s, warm 4.2 s | RFD PoC - Customer tiering |
| UC2 | Trino | D3 - Trino lake copy | cold 2.4 s, warm 2.1 s | - |
| UC2 | Trino | UC2 four-source federation | 4.6 s, 84 rows | - |
| UC3 | Trino | D4 heavy - AFTER | cold 20.5 s, warm 19.1 s | RFD PoC - Executive |
| UC3 | Trino | D4 on the materialized view (pre-aggregation, labelled) | 1.6 s, 8640 rows | - |
| UC3 | Impala | D3 direct - AFTER | cold 6.1 s, warm 3.5 s | - |
| UC3 | Impala | D4 direct - AFTER | cold 38.9 s, warm 47.7 s | - |
| UC3 D6 | Trino | D6 consumption per user (durable query log) | 0.8 s, 3 rows | - |
| UC6 | Trino | Governance - Oracle customer_profile (run as analyst and manager) | 0.5 s, 6 rows | RFD PoC - Governance / Governance (analyst) |
| UC6 | Trino | Governance - lake customer_dim (run as analyst and manager) | 0.5 s, 6 rows | same |
| UC6 | Impala | Governance - lake customer_dim (run as analyst and manager) | 2.2 s, 6 rows | - |
| UC7 stories | Trino | Data story 1-3 | 0.9 s, 5 rows; 1.1 s, 30 rows; 1.5 s, 36 rows | RFD PoC - Operations / Executive |

## If something fails

| Symptom | Likely cause | Action |
|---|---|---|
| Trino query hangs at start | VW auto-suspended | Start it in the CDW UI (about 2-4 min), rerun the warm-up |
| `Access Denied` for the analyst on a lake table | a `rsingh-rfd-*` grant was removed | `ranger/apply_policies.py --apply`, wait 80 s |
| CDV visual slow (> 10 s) | cold CDV cache | open it once before the demo (checklist 6) |
| API HTTP 403 | the key is not a key this model accepts | a new Application key from Ravi in `.env` as `FED_API_KEY` |
| Oracle query fails | EC2 / container down | show the evidence file; restart per `federation/rfd/README.md` |
