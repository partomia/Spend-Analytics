# RFD PoC: Data Federation Platform on Cloudera (Trino)

The PoC covers the scope agreed with the bank: UC1 sources (Hive/Iceberg, Oracle, MySQL), UC2 the D3
federated query, UC3 D4-D6 (heavy query, direct vs federation benchmark, memory / CPU, per user), UC4
the D7 REST API, UC6 RBAC, masking and row filter, and UC7 BI on Cloudera Data Visualization. UC5 (AI /
NL-to-SQL), UC8 (BCM, DR, audit, migration, resource limits), Azure and Tableau are out of scope.
Primary source A is `iceberg.rsingh_spend_anl_fed.txn_fact` (2,000,000,002 rows); the Phase 1 tables
below (`spend_event_1b`) are kept as earlier evidence. All data is synthetic (an Indian retail bank).

- **Report:** [`docs/reports/RFD_Federation_Benchmark_Report.pdf`](../../docs/reports/RFD_Federation_Benchmark_Report.pdf)
  (and `.docx`), built from the evidence files by `report/build_report.py`.
- **Demo runbook:** [`DEMO_RUNBOOK.md`](DEMO_RUNBOOK.md). Benchmark: [`BENCHMARK.md`](BENCHMARK.md).
  Governance: [`GOVERNANCE.md`](GOVERNANCE.md). REST API: [`D7_API.md`](D7_API.md). Sizing log:
  [`SIZING.md`](SIZING.md).
- Measurements: 2026-12-12 to 2026-12-14. Clean-up after the PoC: the last section (not executed).
- **Trino warehouse (2026-12-14):** federal-trino-1 went to Error after this session's cache-off attempt (root
  cause in `TUNING.md`); It was deleted by Ravi on 2026-12-14: damaged by this session's iceberg connector change (cache off), replaced by federal-trino. **federal-trino** (10 workers, created by Ravi) is the
  Trino warehouse for testing and the demo; `.env`, the CDV connections and the scripts point at it. The before/after CSV and XLSX are in `docs/reports/`.

## RFD PoC status, agreed scope (2026-12-14)

Scope realigned with the bank: UC1, UC2, UC3, UC4, UC6, UC7 in; UC5, UC8, Azure and Tableau out.
Report: `docs/reports/RFD_Federation_Benchmark_Report.pdf` (built by `report/build_report.py` from the
evidence files). Demo: `DEMO_RUNBOOK.md`.

| RFD item | Status | Result (measured) | Evidence |
|---|---|---|---|
| UC1 sources: Hive/Iceberg, Oracle, MySQL | Done | `txn_fact` 2,000,000,002 rows; Oracle customer master 2,000,000; MySQL `merchant_master` 50,000 and `crm_interactions` 300,000; validated on Trino, Impala and Hive | `evidence/rfd2b/rfd2b_validate_*.json` |
| UC2 D3 federated query | Done | Trino 8.9 s median (Iceberg + Oracle); same result on 3 engines | `evidence/rfd2b/rfd2b_bench_*.json`, `rfd2b_checksums_*.json` |
| UC3 D4 heavy query | Done | Trino 80.0 s median; 8,640 rows on 3 engines | same |
| UC3 D5 direct vs federation | Done | Tuned, data cache on, equal compute (warm median): D3 Trino 3.5x faster than Hive, Impala 2.3x faster than Trino; D4 Trino 2.3x faster than Hive, Impala 2.4x faster than Trino. Trino on the lake copy runs D3 level with Impala; the live Oracle read adds about 4 s. Untuned 2026-12-12: D3 8.4x / 1.8x, D4 2.4x / 2.9x. 10x tuned vs tuned: not reached; only the labelled materialized view (328x). 3-worker Trino: extrapolated **Production size** (federal-trino 10 workers vs Impala 10 executors, which runs a query on one 2-executor group): D3 Trino 4.2 s vs Impala 3.5 s; D4 Trino 19.1 s vs Impala 47.7 s (warm medians; `prodsize_*`). | `BENCHMARK.md`, `TUNING.md`, `PARITY_AUDIT.md`, `evidence/rfd2b/before_*`, `after_*`, `cache_hits_*` |
| UC3 D6 memory / CPU, per user | Done | Per query: CPU, peak memory, data read (Hive memory not measurable in LLAP). Per user from the durable Trino log and Impala's query log | `evidence/rfd2b/d6_per_user_*.json`, `d6_hive_memory_*.json` |
| UC4 D7 REST API | **Demonstrated** (2026-12-14 19:05) | Model `fed-spend-api` deployed (1 replica, 1 vCPU / 2 GB) after the start-up failure was found (the local-test block ran in the model's Jupyter kernel) and fixed; called with the Application key: 316 vs 297 rows for the two parameter sets; 20-call load test p50 7.76 s (concurrency 2), 13.92 s (4) | `D7_API.md`, `evidence/rfd2b/d7_deployed_20261214T190931Z.json` |
| UC6 RBAC, masking, row filter | Done | Analyst: hashed email, last-4 card, year-only onboard date, US rows only on Oracle and the lake copy, on Trino, Impala and Hive; RBAC denial outside the grants; manager unchanged | `GOVERNANCE.md`, `evidence/rfd2b/governance_*_20261214_*.json`, `d3_by_user_*.json` |
| UC7 BI on Cloudera Data Visualization | Done | 4 dashboards (22 visuals) plus the analyst view; Executive first load 1.0-4.3 s on the labelled pre-aggregate (was 18.9-54.9 s) | `docs/RFD_CDV_DASHBOARD.md`, `evidence/rfd2b/rfd_cdv_*.json` |

## Trino vs Impala: which is faster, and why

Both are MPP engines. **On equal compute Impala is faster. Give each engine its deployed size and Trino is
faster on the heavy query, because it puts more cores on one query.** Both results are measured, and they don't
contradict each other.

| Comparison | Query | Impala | Trino | Result |
|---|---|---:|---:|---|
| Equal compute (32 vCPU each, tuned, cache on, warm median) | D3 federated tiering | 2.9 s | 6.5 s | Impala 2.2x faster |
| Equal compute | D4 5-way join, 1.37B rows | 34.1 s | 81.6 s | Impala 2.4x faster |
| Equal compute, CPU used | D4 | 892 CPU-s | about 2,400 CPU-s | Impala uses about 2.6x less CPU for the same answer |
| Production size (as deployed) | D4 | 47.7 s (one 32-vCPU group) | 19.1 s (160 vCPU) | Trino faster with 5x the compute |
| Production size | D3 | 3.5 s | 4.2 s | Impala still ahead |

The CPU row is the key. Impala does the same work in less CPU time per core. Trino wins at production size only
because it puts more cores on the query. Sources: `BENCHMARK.md`, `TUNING.md`, `PARITY_AUDIT.md`, `prodsize_*`
evidence.

**Why Impala is faster per core** (CPU-seconds are measured; how the gap splits between these causes is inferred
from the engines' architectures):
1. **Native code.** Impala is C++ and compiles each query's hot paths (expressions, hash join, aggregation,
   Parquet decoding) into machine code with LLVM. Trino runs on the JVM. It also generates bytecode per query,
   but it pays for garbage collection, object overhead and less control over memory layout. D4 is CPU-bound,
   so this is the main lever.
2. **A built-in Parquet scanner.** Impala's own native scanner is tightly coupled to its execution engine. Trino
   reaches every source through a general connector interface, so any source can be plugged in, at some cost on
   the hot path.
3. **Multi-threaded joins once tuned.** `MT_DOP=16` took Impala's D4 from 212.6 s to 35.3 s. Admission control
   caps a query at 12 cores per node. Trino's settings changed nothing (`task_concurrency=16` and
   broadcast joins were tested).
4. **Metadata kept in memory.** Impala's catalog service keeps table metadata between queries. Trino read it
   from the Hive Metastore on every query, because no cache was configured. This matters on short queries
   like D3, not on D4.
5. **The data cache is not the reason.** Cold against cold, Impala still leads 1.8x on D3 and 2.3x on D4. The
   cache explains at most about 0.4x of the D3 lead and almost none of D4's.

**Why Trino wins at production size, and where Impala can't follow:**
1. **One query can use the whole cluster.** Trino spreads every query's stages across all workers (10 workers,
   160 vCPU) and streams data between stages. Impala's admission control runs a query on one executor group
   (2 executors, 32 vCPU). More executors let Impala run more queries at once; they don't make one query
   faster. D4 went from 81.6 s to 19.1 s on Trino with 5x the compute.
2. **Federation.** Only Trino reads Oracle live. Impala and Hive read a lake copy of the Oracle table
   (`customer_dim`), so on D3 Impala does less work than Trino. On the same lake copy, Trino runs D3 at about
   Impala's level. The live read adds about 4 s, set by the small 2-vCPU Oracle source.

**In one line:** Impala is the more efficient engine per core on lake-only SQL. Trino scales one query across
the cluster and joins live sources without copying them. The choice depends on the workload.

## Latency in Cloudera Trino: the layers, and what was measured

A query's time is a stack of layers, and each layer needs a different fix:

| # | Layer | What happens | Main lever |
|---|---|---|---|
| 1 | Warehouse availability | A suspended warehouse (CDW auto-suspend) has to start before the first query | Auto-suspend setting, warm-up |
| 2 | Network and connection | Client to coordinator round trip, TLS, login | Same region, reuse connections |
| 3 | Queueing | Resource-group admission (16 soft / 80 hard concurrent queries) | Resource groups, autoscaling |
| 4 | Fixed per-query overhead | Parsing, metadata lookup (Hive Metastore, JDBC metadata), planning, scheduling | Metadata caches |
| 5 | Execution | Scans (S3 or the local file cache), joins, aggregation | Workers, file cache, tuning |
| 6 | Live source read | JDBC read from Oracle/MySQL; one split, so serial | Pushdown, parallel range reads, lake copy |
| 7 | Result delivery | Every row passes through the coordinator in pages (`nextUri`) | Spooling protocol, parallel connections |
| 8 | Layer on top | API container, BI tool, its queue and cache | Replicas, BI result cache, pre-aggregates |

Trino is built for interactive analytics in sub-second to second ranges, not millisecond point reads: every
query pays a fixed coordinator overhead. Cold = file cache empty, data from S3; warm = data from local NVMe.

**Measured, layer by layer:**

| Layer | Measurement | Result | Source |
|---|---|---|---|
| 1 | Auto-suspend; start time | Auto-suspend after 3,000 s; start about 2-4 min (seen in operation, not timed); no Trino autoscaling (0-0) | `SIZING.md`, `DEMO_RUNBOOK.md` |
| 2 | `/v1/info` from the laptop over the internet to ap-south-1 | 35-44 ms (network round trip, no query) | `api/evidence/trino_rest_20261217T114036Z.json` |
| 2 | JDBC cold start from a CAI job in the same region (connect to first row, TLS, login) | 1.19-1.54 s | `../client_fetch/CLIENT_FETCH.md` |
| 2 | Round trips from Trino to the Oracle/MySQL EC2 host (same region) | about 1 ms; 81 fetches per D3 run about 0.1 s (inferred) | `BENCHMARK.md` |
| 3 | Queued time, client fetch run | under 1 ms (no contention) | `../client_fetch/CLIENT_FETCH.md` |
| 4 | Trivial query, Trino elapsed, median of 10 | Oracle 79 ms, MySQL 74 ms, Iceberg 101 ms (planning and metadata, not network: no Metastore cache) | `BENCHMARK.md` |
| 4 | Small queries over REST from the laptop, end to end | about 180-200 ms; errors and denials about 70-110 ms | `api/evidence/trino_rest_20261217T114036Z.json` |
| 5 | D3 federated, 10 workers | cold 5.6 s, warm 4.2 s (lake copy: 2.4 / 2.1 s) | `evidence/rfd2b/prodsize_trino_cell_20261214T173545Z.json` |
| 5 | D4 heavy, 10 workers | cold 20.5 s, warm 19.1 s (CPU-bound: cold-to-warm gain 1.04x, against 1.8x on D3) | same, `PARITY_AUDIT.md` |
| 6 | Oracle live read, D3 (2M rows) | scan 3.71 s, Oracle's own execution 1.29 s (35%); remainder a single-split serial read (inferred) | `BENCHMARK.md` |
| 6 | Parallel range reads, D3 | 4.29 s to 2.85 s (N = 4); lake copy 2.02 s | `BENCHMARK.md` |
| 7 | 1M rows, 14 columns, one JDBC connection | 7.1 s (about 18 MB/s), Trino execution 7.0 s; fetch size no effect | `../client_fetch/CLIENT_FETCH.md` |
| 7 | Same 1M rows over N parallel connections | 4: 2.22 s, 8: 1.47 s, 16: 1.55 s (client becomes the limit) | same |
| 7 | Spooling protocol | not enabled; cannot be configured through the exposed warehouse settings | same |
| 8 | CAI model API, 1 replica of 1 vCPU | single call 6.9 s (Trino 4.1 s); p50/p95 7.76 / 9.21 s at concurrency 2, 13.92 / 21.01 s at 4 (one HTTP 500 at the 30 s gateway limit) | `D7_API.md` |
| 8 | Data Visualization dashboards | Executive first load up to 209 s on 2 workers, 1.0-4.3 s with the labelled pre-aggregate; tiering and governance 2-10 s; repeat view from the result cache 0.8 s | `docs/RFD_CDV_DASHBOARD.md` |

**Not measured (gaps):** Trino under concurrent load (p50/p95 with many users, resource-group queueing); the
warehouse start time as a timed number; latency with spooling (not available); Metastore cache on vs off (likely
lowers the ~100 ms Iceberg overhead).

**In one line:** the fixed cost per query is about 75-100 ms. Small governed queries over REST answer in about
0.2 s and federated analytics in 2-6 s at production size. The big latency risks are outside the engine's compute:
a suspended warehouse, single-split live source reads, row delivery through the coordinator, and the replica
count of the layer on top.

## Environment (read from the CDP API, not assumed)

| Component | Software | Compute | Role |
|---|---|---|---|
| Trino VW `federal-trino-1` (until 2026-12-14; now `federal-trino`, 10 workers) | Trino 481 (Cloudera 2026.0.24) | 1 coordinator + 2 workers, r5d.4xlarge (16 vCPU, 128 GiB) | UC2; UC3 Step B |
| Hive VW `federal-hive-1` (`hs2-federal-hive-1`) | Hive 3.1 on Tez with LLAP | 2 x r5d.4xlarge (32 vCPU) | UC3 Step A |
| Impala VW `federal-impala-1` | Impala 4.5 | 50 x r5d.4xlarge (736 cores); the UC3 query ran on 10 executors | UC3 Step A (second baseline) |
| Database Catalog `federal-aw-dl-default` | Hive Metastore | shared | one table definition for Hive, Impala and Trino's hive and iceberg catalogs |
| Source B | Oracle AI Database 26ai Free (23.26), Docker on EC2 (2 vCPU, 7.6 GB) | | `FED_DEMO.CUSTOMER_PROFILE_P1` (Phase 1), `FED_DEMO.CUSTOMER_PROFILE` (RFD 2B) |
| Source C | MySQL 8.4, same EC2 host | | `fed_demo.crm_interactions` |
| SDX Data Lake `federal-aw-dl` | Light Duty: Ranger, Atlas | | governance |

Hive and Trino have the same compute (2 x r5d.4xlarge), so their ratio is like for like (deck assumption A15).
Impala's VW is much larger, so its ratio is not.

**Governance found in the environment** (Ranger REST API, read only):

- `cm_trino` has the 13 default access policies only. Masking comes from 26 tag-based policies in `cm_tag`
  (7 have Trino conditions: `IndianBank_PII`, `PII_LAST_4`, `PII_HASH`, `PII_YEAR`, `PII_NULLIFY`,
  `dp_Passport_Detection`, `dp_creditcard`); `cm_tag` is the tag service of both `cm_trino` and `cm_hive`.
  `cm_hive` also has a resource masking policy `IndianBank_PII` on `*.*.*`.
- Every mask that matches the PoC user (the same workload user for Trino, Hive and Impala) is `MASK_NONE`,
  so all measured results are unmasked and comparable across engines.
- Atlas registered 4 of the 5 new tables in `rsingh_spend_anl_fed` through the metastore hook (not the Iceberg
  copy). No Spend column carries a classification: UC6 will need tags on `email` and `credit_card`.

## Phase 1: the data

| Source | Table | Rows | Size | Load |
|---|---|---:|---:|---|
| A, Hive Parquet | `hive.rsingh_spend_anl_fed.spend_event_1b` | 1,040,497,216 | 13.11 GB, 211 files, 21 partitions | Trino CTAS + 3 INSERTs of 260,124,304 rows: 0.8, 0.7, 0.7, 0.8 min (5.4-6.4 M rows/s) |
| Lakehouse, Iceberg | `iceberg.rsingh_spend_anl_fed.spend_event_1b_ice` | 1,040,497,216 | 18.89 GB, 995 files | 4 batches, 1.3-1.4 min each (3.1-3.3 M rows/s) |
| B, Oracle | `FED_DEMO.CUSTOMER_PROFILE_P1` (renamed from CUSTOMER_PROFILE on 2026-12-12 for RFD 2B) | 196,932 | 41.9 MB with indexes | sqlldr direct path, 7.8 s |
| C, MySQL | `fed_demo.crm_interactions` | 300,000 | 75.5 MB | multi-row INSERTs, 20,517 rows/s; indexes 4.0 s |

- Source A is `silver.spend_event` (32,515,538 rows, 2025-04-01..2026-12-10) x 32 copies (`copy_no` 0..31,
  `event_id || '-' || copy_no`), with `category` from `ref.merchant_category_map` (`UNMAPPED` for the 29% of
  rows without a merchant key) and `zone` mapped from the event state. No state in the data is in the
  North-East, so that zone is empty. The copies compress to 12.6 bytes per row, and per-customer totals are 32x.
- The customer master keeps silver's segment and home state and adds synthetic `full_name`, `email`
  (example.com), `credit_card` (test BIN 400000xx, Luhn-valid), `country_of_residence` (IN except NRI: US, GB,
  AE, SG, CA) and `support_tier`, all from sha256(cif): a rerun gives the same rows.
- The CRM interactions are seeded: channel, topic, a templated complaint, neutral note or compliment, resolved.
- After the loads: Oracle user data 8.32 GB (rule 11.5 GB); EC2 root disk 27.9% free (floor 15%).
- UC3's lake dimensions, so Hive and Impala can run the same SQL: `hive.rsingh_spend_anl_fed.customer_dim`
  (the Oracle master without email and card), `category_map`, `zone_dim` (`run_uc2_uc3.py setup`).

## Phase 2: results (3 rounds each; `logs/phase2_bench_20261212_050227.json`)

**UC2** (`uc2_federated.sql`): WITH subqueries, a rolling 90-day window ending at `max(txn_date)`
(2026-09-12..2026-12-10), zone and category filters, CASE tiering, GROUP BY.

| Statement | Wall s median (range) | Rows | Physical input | CPU s | Peak memory |
|---|---|---:|---:|---:|---:|
| `uc2_two_source` (Hive + Oracle) | 4.3 (4.0-4.3) | 60 | 2.51 GB | 82.8 | 0.87 GB |
| `uc2_four_source` (+ Iceberg gold personas + MySQL CRM) | 3.2 (3.1-3.4) | 88 | 1.77 GB | 54.6 | 0.19 GB |

From EXPLAIN ANALYZE: a runtime filter on `txn_date` lets each filtered scan read 188.9 M of the 1.04 B rows
(778 MB); Oracle gets a 2-column projection (196,932 rows); MySQL gets `resolved = 0` (89,319 rows; the `ts`
window is applied in Trino); Iceberg gets a runtime filter on `run_date`. Trino inlines CTEs, so a CTE used
twice is planned twice: the fact table is scanned four times in `uc2_two_source`. Not changed (no tuning).

**UC3** (`uc3_heavy.sql`): SUM, AVG, a 4-way join, RANK, a 3-month moving average, unchanged on every engine.

| Engine | Wall s median (range) | S3 read GB | CPU s | Peak memory GB | vs Hive warm | vs Hive first run |
|---|---|---:|---:|---:|---:|---:|
| Hive VW (2 nodes) | 71.4 (71.0-72.0); first run 84.3 | 0 (4.43 first run) | 1,286 | n/a | 1.00x | - |
| Impala VW (10 executors) | 19.5 (19.4-19.5) | 4.73 | 235 | 6.72 (sum of nodes) | 3.67x | 4.32x |
| Trino, Hive Parquet (2 workers) | 44.8 (44.4-45.8); first run 45.5 | 4.78 | 1,304 | 1.77 (1.69-3.36) | 1.59x | 1.88x |
| Trino, Iceberg copy | 46.9 (46.5-47.2) | 8.42 | 1,381 | 1.32 | 1.52x | 1.80x |

- **10x is not reached.** Trino on the same compute as Hive is 1.59x faster warm (6.3x short) and 1.88x
  against Hive's first run (5.3x short). Nothing was tuned: no statistics, no settings beyond turning off
  Hive's results cache.
- **Hive warm runs.** The first Hive run read 4.43 GB from S3 (84.3 s). The repeats read 0 bytes from S3 and 0
  from the LLAP cache counters, yet processed the same 1.04 B rows in 69-72 s: they were served by a cache on
  the Hive VW that those counters do not show. Warm is compared with warm.
- **Why Trino's warm run is no faster.** EXPLAIN ANALYZE: of 21.7 CPU-minutes in the source stage, the three
  broadcast joins take 12.9 (59%), the partial aggregation 6.7 (31%) and the scan 1.3 (6%; S3 read 4.8 s). The
  query is CPU-bound; a file cache only removes the read.
- **Impala** runs the same plan shape (ExecSummary) on 10 hosts and spends 5.5x less CPU than Trino
  (0.23 us per row against 1.25 us for Trino and 1.24 us for Hive).
- **Against the deck's sizing:** Trino processed 0.80 M rows per CPU-second (A5 assumes 1.5 M per vCPU), with
  29 of 32 worker vCPU busy (91%). At that rate 30 s needs about 48 vCPU, which is 3 workers, the deck's
  recommendation (a linear extrapolation: confirm with a 3-worker run). Scanned data (4.78 GB) and peak
  memory (1.3-3.4 GB) are far below the deck's A8 (11-15 GB) and Step 3 (49 GB).

**Step D** (Trino query info API `/v1/query/<id>` and `system.runtime.queries`): per-query elapsed, CPU, peak
user memory and physical input are in the table above and in the bench JSON. Per user: `rsingh`, 101
queries retained (94 finished, 6 failed: development errors, 1 running), 989 s wall, 23,402 CPU s, largest
peak 7.46 GB. The coordinator retains about the last 100 queries, so this covers 22:45-23:32 UTC, not the day.

## Validation: 57 checks, all pass

`validate.py p1` (40 checks) and `validate.py p2` (17 checks); results in `evidence/validation_phase1.md` and
`evidence/validation_phase2.md`.

- Source A: 32 x the source rows and amount, per copy and per month; `event_id` unique by construction and
  within a copy; category, zone and all copied fields equal the source row by row (copy 0, 32.5 M rows);
  21 partitions. The Iceberg copy equals Hive per month and row by row (sample), and its snapshot holds
  1,040,497,216 records. Hive VW and Impala VW each count 1,040,497,216 rows in both tables.
- Oracle: all 196,932 rows equal the deterministic generator; Luhn, BIN, email and NRI rules; primary key;
  checked natively as `FED_DEMO`. MySQL: all 300,000 rows equal the seeded generator; every cif exists in the
  Oracle master (federated anti-join); indexes, checked natively as `fed_demo`.
- UC2 and UC3 are recomputed **independently** from the 32.5 M-row source (x32) with silver.customer, the
  category map and a separately written zone mapping, with the window functions computed in Python.
  Every row of both UC2 results and all 6,300 UC3 rows from each of the four engine runs match (largest
  relative difference 1.1e-13). All 3 rounds of every query returned identical results.

## RFD 2B: 2B-row lakehouse, CDV dashboards, governance reuse, D3-D6 (session `docs/sessions/RFD_2B_SESSION.md`)

| RFD item | Asset | How to run | Measured result |
|---|---|---|---|
| Data model, about 2B rows | `cde/jobs/fed/generate_txn_fact.py` (CDE job `rsingh-spend-anl-fed-generate`), parameters from Spend `derive_gen_params.py` -> `gen_params.json`; `DATA_STORIES.md` | `cde job run --name rsingh-spend-anl-fed-generate --arg --fraction --arg 1.0 ...`; wait: `cde_wait.py <run>` | `txn_fact` 2,000,000,002 rows, 36 months, 46.08 GB, 117 files (394 MB average); 1% / 10% / full runs 1709 / 1711 / 1712, full load 63.7 min on up to 23 executors |
| Sources | `load_rfd2b_sources.py` | `load_rfd2b_sources.py both` | Oracle `FED_DEMO.CUSTOMER_PROFILE` 2,000,000 rows in 19.4 s; MySQL `fed_demo.merchant_master` 50,000 rows in 1.8 s |
| Statistics | `rfd2b_stats.py` | `rfd2b_stats.py impala\|trino\|hive` | txn_fact: Impala COMPUTE STATS 33.4 s; Trino ANALYZE 431 s; Hive column stats 2,455 s |
| Validation on 3 engines | `rfd2b_validate.py` | `rfd2b_validate.py all` | All 6 checks pass on Hive, Impala and Trino with identical results (counts = manifest; Jan-2024 shares within 0.03 pt of the Spend mix; 3 planted stories visible) |
| Governance (reuse first) | `governance/register_atlas.py`, `governance/apply_tags.py`, `governance/tag_policy_financial.json`, `governance/shared_tag_policies.py`, `ranger/*.json` + `ranger/apply_policies.py`, `governance/masking_test.py`, `GOVERNANCE.md` | `register_atlas.py plan\|register`; `apply_tags.py newtag\|tag\|verify`; `apply_policies.py [--apply\|--remove\|--remove-all]`; `shared_tag_policies.py plan\|add\|remove`; `masking_test.py before\|after` | 4 existing tags reused (`PII_YEAR` taken off `onboard_date`, `RFD_FINANCIAL` removed, 2026-12-14); 14 `rsingh-rfd-*` policies (6 source controls, 5 analyst access grants, 1 year-only mask on `onboard_date`, 2 US row filters on the lake copy `customer_dim`); `federal02` added to the 4 shared PII tag policies (Ravi, 2026-12-14); views `SECURITY INVOKER`. **Analyst test passed 2026-12-14** (`federal02`): Oracle US only (25,579), hashed email, last-4 card, NULL amounts; manager unchanged. Shared `PII_YEAR` fails in Trino (Hive expression); the PoC column now uses its own cross-engine mask. Analyst D3 on Trino: 51 rows, US only, amounts visible |
| CDV dashboards | `rfd_views.sql`, `cde/jobs/fed/refresh_exec_agg.py` (CDE job `rsingh-spend-anl-fed-agg-refresh`, 06:00 UTC), `dataviz/build_rfd_dashboards.py`, `dataviz/rfd_dashboards.json`, `docs/RFD_CDV_DASHBOARD.md` | `build_rfd_dashboards.py --views`, then without flags, then `--verify [--dashboard Executive --label after]` | 4 "RFD PoC" dashboards, 22 visuals, over Trino (connection `rsingh-rfd-poc-trino`), plus "RFD PoC - Governance (analyst)" (`--analyst`, connection `rsingh-rfd-poc-trino-analyst` as `federal02`: 15,825 US customers, masked). Executive on a labelled pre-aggregate (42,335 rows, same totals as the view): first load **1.0-4.0 s** (was 18.9-54.9 s). Others 2-10 s; cached 0.8 s |
| D3 federated (lake + Oracle) | `d3_federated.sql` | `run_rfd2b.py bench` | Trino 8.9 s median vs Hive 74.6 s (8.4x) and Impala 16.3 s (1.8x), all on 32 worker vCPU. Hive and Impala read the lake copy of the customer master (`customer_dim`, the same 2M rows); they cannot reach Oracle. Only Trino does the Oracle hop. |
| D4 heavy (5-way join, windows) | `d4_heavy.sql` (unchanged on all 3 engines) | `run_rfd2b.py bench`; materialized view: `run_rfd2b.py mv` | Trino 80.0 s vs Hive 188.9 s (2.4x) and Impala 229.3 s (2.9x); with the labelled materialized view 0.6 s |
| D5 benchmark | `run_rfd2b.py`, `BENCHMARK.md`, `rfd2b_checksums.py` | `run_rfd2b.py bench`, `report`; `rfd2b_checksums.py` | Same answer on all engines. 10x not reached on equal compute; reached only with a pre-aggregate or without the Oracle hop (see BENCHMARK.md) |
| D6 consumption | `d6_consumption.sql` | `run_rfd2b.py d6` | Per query and per user from Trino (`system.runtime.queries` + query info API) and Impala (`sys.impala_query_log`); Hive from Tez counters. Sample: `evidence/rfd2b/rfd2b_d6_*.json` |
| Sizing | `SIZING.md` | - | Every change timed. Hive restored. Impala **kept at 10 executors** (Ravi, 2026-12-13). Spend and sub-ledger schedules unpaused 2026-12-13 04:12 UTC; catch-up report in `SIZING.md` |

## Files

| File | What |
|---|---|
| `phase1_spend.py` | Source A: `hive` / `iceberg` builds in 4 batches, `stats` |
| `phase1_sources.py` | Source B (`oracle`), Source C (`mysql`), `sizes` |
| `uc2_federated.sql`, `uc3_heavy.sql` | the queries |
| `run_uc2_uc3.py` | `setup` (lake dims), `uc2`, `uc3`, `bench --rounds 3`, `stepd`, `report` |
| `validate.py` | `p1`, `p2`, `evidence` |
| `evidence/` | validation results; SHOW CREATE / DESCRIBE / SHOW STATS (Trino); native DDL (Oracle, MySQL); Impala SHOW TABLE STATS; Hive DESCRIBE FORMATTED; EXPLAIN and EXPLAIN ANALYZE (Trino, UC2 and UC3); Impala EXPLAIN and ExecSummary; Hive EXPLAIN and Tez summary |
| `logs/` | build logs, bench and run JSON, Impala profiles, Hive operation logs, result sets (`rows_*.csv`) |
| `deck/add_poc_slides.py` | adds the 11 PoC slides to the deck (python-pptx) |

## Rerun

```bash
.venv/bin/python federation/rfd/phase1_spend.py hive && .venv/bin/python federation/rfd/phase1_spend.py iceberg
.venv/bin/python federation/rfd/phase1_sources.py oracle && .venv/bin/python federation/rfd/phase1_sources.py mysql
.venv/bin/python federation/rfd/run_uc2_uc3.py setup
.venv/bin/python federation/rfd/run_uc2_uc3.py bench --rounds 3     # about 12 min; run nothing else on Trino meanwhile
.venv/bin/python federation/rfd/validate.py p1 && .venv/bin/python federation/rfd/validate.py p2
.venv/bin/python federation/rfd/validate.py evidence
python federation/rfd/deck/add_poc_slides.py <original deck> <out.pptx>    # needs python-pptx
```

Settings come from `.env` (`TRINO_*`, `FED_*`, `SPEND_IMPALA_*` for the Hive and Impala VWs); nothing is printed.
Passwords go over stdin only. The validation and the benchmark must not run at the same time (they share the
Trino workers).

## Clean-up after the PoC (not executed; each step needs Ravi's go)

| # | What | Command |
|---|---|---|
| 1 | Impala executors back to the pre-PoC 50 (kept at 10 by decision) | `cdp dw update-vw --cluster-id env-jjwgzn --vw-id impala-1795670345-2pbx --node-count 50` (SIZING.md rows 4-7) |
| 2 | CDE job of the Executive pre-aggregate | `cde job delete --name rsingh-spend-anl-fed-agg-refresh` |
| 3 | CAI project of the D7 API (model `fed-spend-api`; no deployment running) | delete project `rsingh-fed-api` in CAI |
| 4 | Every `rsingh-rfd-*` Ranger policy (cm_trino and cm_hive, including `rsingh-rfd-mask-onboard-year` and the lake row filters `rsingh-rfd-rowfilter-lake-customer`, `-trino`) | `.venv/bin/python federation/rfd/ranger/apply_policies.py --remove-all` |
| 5 | `federal02` out of the four shared PII tag policies | `.venv/bin/python federation/rfd/governance/shared_tag_policies.py remove` |
| 6 | Tags on the PoC columns (four reused tags) | `.venv/bin/python federation/rfd/governance/apply_tags.py untag` |
| 7 | `RFD_FINANCIAL` tag, policy and classification | already removed 2026-12-14 (rollback: `evidence/rfd2b/tags_removed_rollback_20261214T061010Z.json`) |
| 8 | CDV analyst connection and the analyst dashboard | delete `rsingh-rfd-poc-trino-analyst`, "RFD PoC - Governance (analyst)" and its dataset in CDV |
| 9 | Durable query log (keep if useful) | `DROP TABLE iceberg.rsingh_spend_anl_fed.trino_query_log` |
| 10 | Trino warehouse federal-trino-1 (damaged by the connector change, replaced by federal-trino) | **Done**: deleted by Ravi on 2026-12-14 |
| 11 | Client fetch study tables `iceberg.rsingh_spend_anl_fed.bench_fetch_1m` (1M rows) and `bench_fetch_results` (`federation/client_fetch/`) | `DROP TABLE` both on federal-trino |
