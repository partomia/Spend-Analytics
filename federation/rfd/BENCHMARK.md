# RFD 2B benchmark: D3 and D4 on 2B rows. Hive and Impala direct vs Trino

Measured 2026-12-12 23:02-23:58 UTC (Hive 23:02-23:18, Impala 23:30-23:35 and 23:43-23:58, Trino 23:36-23:43). Runner: `federation/rfd/run_rfd2b.py bench`. Raw runs:
`evidence/rfd2b/rfd2b_bench_*.json`. Result equivalence: `evidence/rfd2b/rfd2b_checksums_*.json`.

## Setup

| | Hive VW `federal-hive-1` | Impala VW `federal-impala-1` | Trino VW `federal-trino-1` |
|---|---|---|---|
| Size during the runs | 2 executors, autoscaling capped at 1 group | 2 executors, 1 group | 1 coordinator + 2 workers |
| Worker vCPU | 32 | 32 | 32 |
| Instance | r5d.4xlarge | r5d.4xlarge | r5d.4xlarge |

All workers are r5d.4xlarge (16 vCPU, 128 GiB), so the compute is equal. Every size change and its
time is in `SIZING.md`. The data is the same Iceberg tables for all engines (`txn_fact` with
2,000,000,002 rows, 46 GB, 117 files, plus 4 dimensions), with statistics on all three engines. D3's
Trino run reads `customer_profile` from Oracle. Hive and Impala read its Iceberg copy `customer_dim`
(same 2M rows), because they cannot reach Oracle.

**Method:**
- Each warehouse was suspended and started first, which empties its caches. Then D3 ran 3 times,
  then D4 3 times. Run 1 is cold; runs 2-3 are warm.
- The tables show the median of the 3 runs, plus cold and warm separately.
- Hive's query results cache was off. Trino has no result cache.
- **Impala here sets `ENABLE_TUPLE_CACHE=1`.** A repeated D4 was served from that cache (1.2 s,
  0 bytes read, `NumTupleCacheHits: 1` in the profile). Impala therefore appears twice: as
  configured (tuple cache on), and executing every run (tuple cache off). The speed-ups use the
  tuple-cache-off runs.

**Same answer on every engine:**
- D3: 316 rows, summed spend 139,966,112,066, 20,805,082 transactions.
- D4: 8,640 rows, summed amount 4,592,296,344,207, 1,370,293,929 transactions.

## D3: federated join (lake + Oracle), rolling 90 days, tiering

| Engine | Cold s | Warm s | Median s | Data read GB | CPU s | Peak memory GB | Speed-up vs Hive | Speed-up vs Impala |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Hive direct | 102.7 | 74.5 | 74.6 | 14.13 cold, 0 warm (cache) | 1,399.9 | not measurable (LLAP)* | 1.00x | 0.22x |
| Impala direct, tuple cache off | 23.8 | 16.2 | 16.3 | 5.57 | 100.0 | 1.82 | 4.57x | 1.00x |
| Impala direct, tuple cache on (as configured) | 22.3 | 11.0 | 11.0 | 4.28 | 64.0 | 1.84 | 6.76x | 1.48x |
| **Trino, federated (Iceberg + Oracle)** | **13.4** | **7.6** | **8.9** | 1.88 | 99.0 | 0.60 | **8.38x** | **1.83x** |
| Trino, lake only (Iceberg customer_dim; not federated) | 4.4 | 4.2 | 4.2 | 1.90 | 71.4 | 0.56 | 17.87x | 3.91x |

- **Hive and Impala read the lake copy of the customer master (`customer_dim`, the same 2M rows); they cannot reach Oracle. Only Trino does the Oracle hop.** So Hive and Impala do less work than Trino on D3, not more.
- The Oracle hop costs about 4.7 s of D3's 8.9 s: the federated D3 minus the lake-only D3.
- The 90-day window ends at `max(txn_date)`, a value known only at run time, so no engine prunes
  partitions by it. Every engine reads the date column across all 36 months.

## D4: 5-way join, SUM / AVG, RANK and 3-month moving average, 24 months (1.37B rows)

| Engine | Cold s | Warm s | Median s | Data read GB | CPU s | Peak memory GB | Speed-up vs Hive | Speed-up vs Impala |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Hive direct | 195.5 | 186.6 | 188.9 | 7.23 cold, ~1 warm (cache) | 3,970.4 | not measurable (LLAP)* | 1.00x | 1.21x |
| Impala direct, tuple cache off | 234.4 | 228.8 | 229.3 | 14.84 | 594.0 | 3.26 | 0.82x | 1.00x |
| Impala direct, tuple cache on (as configured) | 237.2 | 1.2 (cache hit) | 1.3 | 0 (cache hit) | 0.8 | 0.48 | (cache) | (cache) |
| **Trino** | **82.8** | **79.6** | **80.0** | 14.99 | 2,369.4 | 3.94 | **2.36x** | **2.87x** |
| *Acceleration, labelled:* Trino + materialized view | 0.8 | 0.6 | 0.6 | 0 | 0.1 | 0.00 | *327.6x* | *397.5x* |

- **The materialized view** `mv_d4_monthly` holds D4's monthly aggregate: 8,640 rows, refreshed in
  81.2 s. The window functions run on top of it.
  - It is a pre-computation, not the engine. It is only as fresh as its last refresh, so it must be
    refreshed after each load.
- **CPU-seconds (an interpretation, not measured directly):** Impala used the fewest (594 s), but
  ran D4 at `MT_DOP=0`, about one thread per fragment per node, so on 2 executors its wall time is
  the longest. Trino spread 2,369 CPU-seconds over 80 s on 2 workers.

\* **Hive peak memory is not measurable here** (checked 2026-12-14, `evidence/rfd2b/d6_hive_memory_20261214T0525Z.json`).
The Hive VW runs tasks inside LLAP daemons, and Tez's per-task heap counters (`COMMITTED_HEAP_BYTES`,
`PHYSICAL_MEMORY_BYTES`) exist only in container mode. Neither the benchmark's logs nor a fresh query
carry them, and `sys.query_data` holds no rows for these queries. Hive CPU (`EXECUTOR_CPU_NS`) and
data read (`S3A_BYTES_READ`) are measured.

## Is 10x reached?

**No, not by Trino on equal compute for the federated query or the heavy query.**

On the same 32 worker vCPU, Trino is faster than both direct engines on both queries:

| Query | Trino vs Hive direct | Trino vs Impala direct (tuple cache off) |
|---|---:|---:|
| D3 (federated on Trino; Hive and Impala read the lake copy of the customer master) | 8.4x | 1.8x |
| D4 (heavy) | 2.4x | 2.9x |

10x is reached only under conditions other than the engine alone:
- **D3 against Hive without the Oracle hop:** 17.9x, by reading the customer master from the lake
  instead of Oracle. That is no longer a federated query.
- **D4 with a materialized view:** 328x vs Hive and 398x vs Impala. This is acceleration by
  pre-aggregation, refreshed in 81 s, and labelled as such. Impala's own tuple cache gives a similar
  effect on a repeat (1.3 s).

No tuning was done to reach 10x. These are the warehouses as configured, at equal size.

## Scaling: 2 vs 3 Trino workers (POC_CLOSURE A3, 2026-12-14)

**3-worker figures are an extrapolation from the 2-worker measurement, not a measurement**
(Ravi, 2026-12-14: the 3-worker run is skipped). Method: the work that runs on the workers is assumed
to scale linearly with the worker count (x 2/3), and the Oracle hop is assumed not to scale (it is one
JDBC read from Oracle). Inputs are the 2026-12-12 medians:

| Query | 2 workers, measured median s | Part that scales | 3 workers, extrapolated s | Basis |
|---|---:|---|---:|---|
| D3 (federated) | 8.9 | 4.2 s lake work (D3 lake-only median); the 4.7 s Oracle hop stays | 4.2 x 2/3 + 4.7 = **7.5** | D3 is partly bound by the Oracle hop, so a third worker gains about 16% |
| D4 | 80.0 | all of it (CPU-bound: 2,369 CPU s on 32 vCPU) | 80.0 x 2/3 = **53.3** | an upper bound on the gain: linear scaling is the best case |

These numbers are for sizing only. They are not quoted as results.

### Why there is no measured 3-worker run

**The 3-worker run was not achieved.** `cdp dw update-vw --node-count 3` (05:34 UTC) and
`--autoscaling {minClusters:3, maxClusters:3}` (05:43) were both accepted ("Update requested") but
not applied: 2 workers stayed active through a suspend / start and for 4 minutes after the second
request. CLI 0.9.163 has no Trino worker option; the resize needs the CDW UI. Both requests were set
back at 05:47 (`SIZING.md` row 10). No measured scaling factor exists.

What the run did give is a **repeat of the 2-worker benchmark** on another day (cold cache after a
suspend / start, 3 rounds; `evidence/rfd2b/rfd2b_bench_20261214_110745.json`):

| Query | Run | Cold s | Warm s | Median s | CPU s | Peak memory GB | Data read GB | Rows |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| D3 | 2026-12-12 | 13.4 | 7.6 | 8.9 | 99.0 | 0.60 | 1.88 | 316 |
| D3 | 2026-12-14 | 14.6 | 7.7 | 7.8 | 94.2 | 0.57 | 1.88 | 316 |
| D4 | 2026-12-12 | 82.8 | 79.6 | 80.0 | 2,369.4 | 3.94 | 14.99 | 8,640 |
| D4 | 2026-12-14 | 89.1 | 84.2 | 84.6 | 2,389.2 | 5.30 | 14.99 | 8,640 |

Run to run, the medians moved by -12% (D3) and +6% (D4) on the same size, data and SQL. Speed-ups
quoted from one run carry about that much noise.

## Tuning (2026-12-14): before and after, equal compute

Method, levers and every run: `TUNING.md`. BEFORE and AFTER were measured the same day with the same
suspend / start method and 3 rounds (median); all checksums equal across engines and BEFORE/AFTER.

| Query | Engine | 12-12 median s | BEFORE median s | AFTER median s | Gain | What changed |
|---|---|---:|---:|---:|---:|---|
| D3 | Hive direct | 74.6 | 77.7 | 23.1 | 3.4x | anchored window (tuned SQL) |
| D3 | Impala direct (tuple cache off) | 16.3 | 15.7 | 3.0 | 5.3x | anchored window + MT_DOP=16 |
| D3 | Trino federated | 8.9 | 7.5 | 6.6 | 1.14x | anchored window |
| D4 | Hive direct | 188.9 | 192.0 | 186.9 | 1.03x | none kept |
| D4 | Impala direct (tuple cache off) | 229.3 | 212.6 | 35.3 | 6.0x | MT_DOP=16 |
| D4 | Trino | 80.0 | 83.0 | 81.8 | 1.01x | none kept |

**Drift against 2026-12-12:** every BEFORE is within 15% of the published median except Trino D3
(7.5 s against 8.9 s, -15.7%), within the run-to-run range already seen for that query (7.8 s on the
2026-12-14 morning repeat). Same size, data, statistics and SQL.

**Ratios (Trino faster by the factor; below 1 means Trino is slower):**

| Query | Trino vs | BEFORE vs BEFORE | AFTER vs AFTER (headline) |
|---|---|---:|---:|
| D3 | Hive direct | 10.4x | 3.5x |
| D3 | Impala direct | 2.1x | 0.45x (Impala 2.2x faster) |
| D4 | Hive direct | 2.3x | 2.3x |
| D4 | Impala direct | 2.6x | 0.43x (Impala 2.3x faster) |

The ratios shrank because the tuning helped the direct engines more: the anchored window gave Hive and
Impala partition pruning they lacked, and MT_DOP gave Impala the multi-threaded joins and aggregation
Trino already had. On D3, Hive and Impala read the lake copy of the Oracle table (`customer_dim`) while
Trino reads Oracle live: the federated comparison is speed plus no copy pipeline to build and keep fresh.

**10x, as measured (Trino AFTER):** D3 against Hive BEFORE 11.8x; against Hive AFTER 3.5x; against
Impala BEFORE 2.4x; against Impala AFTER 0.45x. D4 against Hive BEFORE 2.3x; against Hive AFTER 2.3x;
against Impala BEFORE 2.6x; against Impala AFTER 0.43x. So 10x holds only for tuned Trino D3 against
untuned Hive D3; tuned against tuned, no comparison reaches 10x. The materialized view (D4 in 0.6 s)
remains a separate, labelled pre-aggregation result.

## Source systems as a constraint (measured 2026-12-14 on federal-trino; `evidence/rfd2b/source_diag_20261214T180203Z.json`)

The Oracle and MySQL sources were deliberately kept on low resources: Oracle 26ai Free (limited to 2 CPU threads, 2 GB
RAM, 12 GB of user data) and MySQL 8.4, both in containers on one EC2 t3.large (2 vCPU,
7 GB visible), to reflect production source systems that are sized and protected for transactions, not
analytics. Any federation engine is bounded by what the source can serve.

| Live read (federal-trino, mean of 3 warm runs) | Rows | MB | Splits | Trino scan s | Source exec s | Source CPU s | Fetches | Remainder s | Source share |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Oracle, D3 (customer_profile) | 2,000,000 | 83.5 | 1 | 3.71 | 1.29 | 0.78 | 81 | 2.43 | 35% |
| Oracle, UC2 (customer_profile_p1) | 196,932 | 4.8 | 1 | 0.49 | 0.12 | 0.09 | 4 | 0.37 | 24% |
| MySQL, UC2 (crm_interactions, `resolved = 0` pushed) | 89,319 | 2.1 | 1 | 0.21 | 0.14 | n/a | n/a | 0.07 | 67% |

- **Measured:** Trino pushed only the projected columns for D3 (no customer filter exists in D3) and the `resolved = 0`
  filter for the MySQL read in UC2. Source execution time and CPU are from Oracle `V$SQL` and MySQL `performance_schema`
  (CPU timing is not enabled there).
- **Measured:** source CPU was not the bottleneck: Oracle container CPU at most 35% of one core during D3 (docker stats), Oracle CPU 0.78 s per D3 execution (V$SQL); MySQL container at most 13% of one core; EC2 host (t3.large, 2 vCPU) at most 23%. The t3.large is burstable; 23% is below its 30% baseline, so no CPU-credit throttling applied.
- **Inferred, not measured:** CDW and the EC2 instance are in the same region (ap-south-1), where network round trips
  are about 1 ms, so the 81 fetches per D3 run account for roughly 0.1 s.
- **Inferred:** the remaining 2.4 s moves 84 MB (about 34 MB/s, well below the network capacity), which is consistent
  with a single-connection serial read: Trino's Oracle connector reads the table as one split, so the source read does
  not parallelise across workers, and JDBC row decoding is serial.
- **Measured, not latency:** trivial queries took 79 ms (oracle), 74 ms (mysql) and 101 ms (iceberg), Trino elapsed,
  median of 10. That is Trino's end-to-end query overhead (planning, scheduling, coordinator), not network latency;
  the iceberg query being the slowest shows this.
- **Scope:** D3 (the live Oracle read adds about 4.0 s at 32 vCPU and about 2.1 s at production size; on the lake copy
  Trino matches Impala) and any query that reads MySQL live. D4 reads only the lake and is not affected.
- **Production recommendation, in order:** push filters down to the source; parallel range reads where the source can
  take the load (next section); read replicas; per-source connection limits; materialise hot source tables into
  Iceberg for the largest reads (the lake copy removes the live read altogether). Keep the engines close to the
  sources (same region).

## Parallel live reads from a constrained source (measured 2026-12-15 on federal-trino, 10 workers; `evidence/rfd2b/d3_parallel_oracle_20261215T074313Z.json`)

A Trino federation technique, measured against the same engine; not an engine comparison (Hive and Impala read the
lake copy). The Trino Oracle connector has no read-parallelism setting: it reads a table as one JDBC split (the
connector configuration holds only the connection; its session properties cover pushdown and writes). So the
parallelism comes from the query: the Oracle side of tuned D3 becomes a UNION ALL of N branches, each
`customer_id BETWEEN a AND b` (contiguous ids 1-2,000,000, so 2,000,000 / N rows per range). Trino pushes each range
down and plans each branch as its own source fragment, so the N reads run on different workers at once
(`federation/rfd/d3_parallel_oracle.py`; Hue saved query "D3 federated - parallel Oracle read (N=4)").

**Proof (N = 4, `evidence/rfd2b/d3_parallel_oracle_prove_N4_*.json`; N = 2 and 8 passed the same checks):**
- each Oracle scan carries its own range (1-500,000, 500,001-1,000,000, 1,000,001-1,500,000, 1,500,001-2,000,000),
  500,000 rows and 1 split each;
- Oracle `V$SQL`: one statement with a bound range (`CUSTOMER_ID >= :1 AND CUSTOMER_ID <= :2`), 4 executions,
  2,000,000 rows in all (no repeated full-table read);
- the scans overlap: 2.6 s span against 8.4 s summed scan time;
- checksums: 316 rows equal to D3; as the analyst 51 rows, equal to the analyst's single-read D3
  (the row filter applies to every branch).

| D3 variant | N | Warm median s | Cold s | Live-read cost s (minus lake copy) | Oracle CPU peak (one core) | EC2 host CPU peak | Checksum equal |
|---|---:|---:|---:|---:|---|---:|---|
| Single Oracle read (tuned D3) | 1 | 4.29 | 4.31 | 2.27 | 73% (37% of host) | 30% | yes |
| Parallel Oracle read | 2 | 2.91 | 3.00 | 0.89 | 77% (39% of host) | 48% | yes |
| Parallel Oracle read | 4 | 2.85 | 2.93 | 0.83 | 156% (78% of host) | 81% | yes |
| Parallel Oracle read | 8 | 2.89 | 2.93 | 0.87 | 187% (93% of host) | 101% | yes |
| Lake copy (floor) | - | 2.02 | 1.97 | - | 3% | 12% | yes |

- **Result (same engine):** D3 4.29 s -> 2.85 s (N = 4) against 2.02 s on the lake copy; live-read
  cost 2.27 s -> 0.83 s. Most of the gain comes at N = 2 (0.89 s).
- **Source load:** Oracle CPU 73% of one core at N = 1, 156% at N = 4 (78% of the 2-vCPU host),
  187% at N = 8 (93%); the EC2 host reached 101% at N = 8, where Oracle's statements queued.
  Oracle Free runs at most 2 CPU threads, which is where the gain flattens.
- **Recommendation:** size N to the source's spare capacity, not to the warehouse; on production sources run parallel
  reads off-peak or against a read replica.
- **Other sources:** the technique applies to any JDBC source read as one split, MySQL included. It was not measured on
  MySQL because the PoC's MySQL reads are small (merchant_master 50,000 rows; crm_interactions 89,319 rows read in
  0.21 s), where splitting gains nothing.
