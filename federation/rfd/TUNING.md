# RFD PoC tuning pass (POC_TUNING_SESSION.md), 2026-12-14

Runner: `federation/rfd/tune_rfd2b.py`. Raw runs: `evidence/rfd2b/tuning_<engine>_<cell|single>_*.json`
(each run: engine, query, SQL variant and SHA-256, settings, wall, CPU, data read, peak memory, result
checksum). Equal compute throughout: 2 workers / executors (32 vCPU) per engine; Hive and Impala were
resized only for their own block and reverted right after (`SIZING.md` rows 12-13).

**Measurement rules.** Grid cells: the warehouse is suspended and started first (cold caches), then D3 x3
and D4 x3; the median of 3 is reported. Single runs (attribution of one change at a time) are 1 warm
run each and are labelled "single run": they show direction, not a median. A run counts only if its
checksum equals the default-SQL reference (`tune_rfd2b.same`: every field exact, except the per-row
averages of D4, which may differ by one rounding unit per row; Hive and Trino round `AVG` differently
even on the original SQL).

## Levers and what they did

| # | Lever | Engines | Result | Kept |
|---|---|---|---|---|
| 1 | D3 window anchored to a date (`d3_federated_tuned.sql`) | all | see the grid | yes (tuned SQL) |
| 2 | Impala `MT_DOP=16` | Impala | see the grid | yes (Impala tuned setting) |
| 3 | D4 fact pre-aggregation before the joins (`d4_heavy_preagg_REJECTED.sql`) | tested on Trino | single run 502.0 s vs 83.0 s median (5,472 vs ~2,400 CPU s): the grouping by customer, city, category, merchant type and month is a larger hash aggregation than the joins it saves | **no** (reverted; tuned D4 SQL = the original) |
| 4 | Trino `task_concurrency=16` | Trino | single run D4 84.4 s vs 83.0 s median; D3 5.9 s vs 6.3 s | no (no gain) |
| 5 | Hive `tez.grouping.min-size=268435456` (fewer, larger tasks; D4 had 544 tasks of about 13 MB) | Hive | single run D4 187.3 s vs 192.0 s median | no (no gain) |
| 7 | Oracle covering index `IX_CP_D3_COVER` (CUSTOMER_ID, SEGMENT, HOME_STATE, COUNTRY_OF_RESIDENCE), 88 MB | Trino D3 | single run 5.0 s vs 5.1 s without; Oracle host CPU stayed at 7-17% (2 vCPU), so the hop is bound by Trino's single JDBC split, not by Oracle | no (dropped at 11:15 UTC) |
| 8 | Trino `join_distribution_type=BROADCAST` | Trino | single run D3 5.1 s; in 3-round cells no gain (D3 7.3 s tuned SQL + broadcast vs 6.6 s tuned SQL alone; D4 84.8 vs 81.8 s) | no |

Not done (decision 2026-12-14): lever 6 (data layout rewrite) and D7.

## Settings: how to apply and revert

| Engine | Setting | Default | Tuned | Where | Apply | Revert |
|---|---|---|---|---|---|---|
| Impala | `MT_DOP` | 0 | 16 | query option (session) | `SET MT_DOP=16;` before the query | `SET MT_DOP=0;` (or a new session) |
| Impala | `ENABLE_TUPLE_CACHE` | 1 (as configured) | 0 in every cell | query option | `SET ENABLE_TUPLE_CACHE=0;` (benchmark rule: measure execution, not the cache) | `SET ENABLE_TUPLE_CACHE=1;` |
| Hive | `hive.query.results.cache.enabled` | true | false in every cell | session | `SET hive.query.results.cache.enabled=false;` (benchmark rule) | `=true` |
| Trino | none kept | - | - | - | - | - |
| Oracle | `IX_CP_D3_COVER` | absent | absent (tested, dropped) | FED_DEMO schema | `CREATE INDEX IX_CP_D3_COVER ON CUSTOMER_PROFILE (CUSTOMER_ID, SEGMENT, HOME_STATE, COUNTRY_OF_RESIDENCE)` | `DROP INDEX IX_CP_D3_COVER` |

The tuned SQL is a file, not a setting: `d3_federated_tuned.sql` (Hive and Impala variants derived by the
same rules as the original, in `tune_rfd2b.py`).

## The grid (3 rounds each, cold first run, median; `evidence/rfd2b/grid_20261214T130925Z.json`)

| Engine | SQL | Settings | D3 median s | D4 median s | File |
|---|---|---|---:|---:|---|
| Hive | default | default | 77.7 | 192.0 | `tuning_hive_cell_20261214T115150Z.json` (**BEFORE**) |
| Hive | tuned | default | **23.1** | **186.9** | `tuning_hive_cell_20261214T120935Z.json` (**AFTER**: no Hive setting was kept) |
| Impala | default | default | 15.7 | 212.6 | `tuning_impala_cell_20261214T123727Z.json` (**BEFORE**) |
| Impala | tuned | default | 5.4 | 212.2 | `tuning_impala_cell_20261214T125238Z.json` |
| Impala | default | MT_DOP=16 | 6.3 | 32.3 | `tuning_impala_cell_20261214T125719Z.json` |
| Impala | tuned | MT_DOP=16 | **3.0** | **35.3** | `tuning_impala_cell_20261214T130211Z.json` (**AFTER**) |
| Trino | default | default | 7.5 | 83.0 | `tuning_trino_cell_20261214T105351Z.json` (**BEFORE**) |
| Trino | tuned | default | **6.6** | **81.8** | `tuning_trino_cell_20261214T111415Z.json` (**AFTER**: no Trino setting was kept) |
| Trino | default | BROADCAST | 8.5 | 83.3 | `tuning_trino_cell_20261214T112243Z.json` (tested, not kept) |
| Trino | tuned | BROADCAST | 7.3 | 84.8 | `tuning_trino_cell_20261214T112942Z.json` (tested, not kept) |

Hive's two mixed cells were not measured: with no Hive setting kept, they would repeat the two Hive cells
above with the same configuration ("do not measure twice"). Every run's checksum equals the reference
(D3: 316 rows, 1,591,359 customers, 20,805,082 transactions, spend 139,966,112,066; D4: 8,640 rows,
1,370,293,929 transactions, total 4,592,296,344,207).

## Attribution (which change gave which gain; median of 3 unless marked single run)

| Engine / query | Change | From s | To s | Gain |
|---|---|---:|---:|---:|
| Hive D3 | lever 1, anchored window (cold read 14.13 -> 1.57 GB; CPU 1,445 -> 216 s) | 77.7 | 23.1 | 3.4x |
| Hive D4 | lever 5, split grouping (single run 187.3 s) | 192.0 | - | none, not kept |
| Impala D3 | lever 1, anchored window (read 5.57 -> 0.47 GB) | 15.7 | 5.4 | 2.9x |
| Impala D3 | + lever 2, MT_DOP=16 | 5.4 | 3.0 | 1.8x |
| Impala D4 | lever 2, MT_DOP=16 (CPU 567 -> 892 s: more threads busy, less wall) | 212.6 | 35.3 (AFTER cell; 32.3 with the default SQL) | 6.0x |
| Trino D3 | lever 1, anchored window (read 1.88 -> 0.60 GB; CPU 102 -> 63 s) | 7.5 | 6.6 | 1.14x |
| Trino D3 | levers 4, 7, 8 | 6.6 | - | none, not kept |
| Trino D4 | levers 3, 4, 8 | 83.0 | 81.8 (no change kept; same SQL) | 1.01x (noise) |
