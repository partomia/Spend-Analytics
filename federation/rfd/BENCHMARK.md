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
| Hive direct | 102.7 | 74.5 | 74.6 | 14.13 cold, 0 warm (cache) | 1,399.9 | n/a (Tez) | 1.00x | 0.22x |
| Impala direct, tuple cache off | 23.8 | 16.2 | 16.3 | 5.57 | 100.0 | 1.82 | 4.57x | 1.00x |
| Impala direct, tuple cache on (as configured) | 22.3 | 11.0 | 11.0 | 4.28 | 64.0 | 1.84 | 6.76x | 1.48x |
| **Trino, federated (Iceberg + Oracle)** | **13.4** | **7.6** | **8.9** | 1.88 | 99.0 | 0.60 | **8.38x** | **1.83x** |
| Trino, lake only (Iceberg customer_dim; not federated) | 4.4 | 4.2 | 4.2 | 1.90 | 71.4 | 0.56 | 17.87x | 3.91x |

- The Oracle hop costs about 4.7 s of D3's 8.9 s: the federated D3 minus the lake-only D3.
- The 90-day window ends at `max(txn_date)`, a value known only at run time, so no engine prunes
  partitions by it. Every engine reads the date column across all 36 months.

## D4: 5-way join, SUM / AVG, RANK and 3-month moving average, 24 months (1.37B rows)

| Engine | Cold s | Warm s | Median s | Data read GB | CPU s | Peak memory GB | Speed-up vs Hive | Speed-up vs Impala |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Hive direct | 195.5 | 186.6 | 188.9 | 7.23 cold, ~1 warm (cache) | 3,970.4 | n/a (Tez) | 1.00x | 1.21x |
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

## Is 10x reached?

**No, not by Trino on equal compute for the federated query or the heavy query.**

On the same 32 worker vCPU, Trino is faster than both direct engines on both queries:

| Query | Trino vs Hive direct | Trino vs Impala direct (tuple cache off) |
|---|---:|---:|
| D3 (federated) | 8.4x | 1.8x |
| D4 (heavy) | 2.4x | 2.9x |

10x is reached only under conditions other than the engine alone:
- **D3 against Hive without the Oracle hop:** 17.9x, by reading the customer master from the lake
  instead of Oracle. That is no longer a federated query.
- **D4 with a materialized view:** 328x vs Hive and 398x vs Impala. This is acceleration by
  pre-aggregation, refreshed in 81 s, and labelled as such. Impala's own tuple cache gives a similar
  effect on a repeat (1.3 s).

No tuning was done to reach 10x. These are the warehouses as configured, at equal size.
