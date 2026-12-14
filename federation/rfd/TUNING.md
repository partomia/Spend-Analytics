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

## Caching session: configuration changes (original values recorded before each change)

| # | Time (UTC) | Warehouse | Setting | Original | Changed to | Why | Restored |
|---|---|---|---|---|---|---|---|
| C1 | 2026-12-14 13:41-13:44 | Trino iceberg connector `connector-1786512585-wz5d` (the environment's default Iceberg connector, created by federal12; attached only to federal-trino-1). `update-vw --config` was refused ("edit the Trino connector directly"), so the change goes through `update-connector` | `fs.cache.enabled` | `true` (with `fs.cache.directories=/data/trino/caches/iceberg`, `fs.cache.max-disk-usage-percentages=30`, `fs.cache.ttl=7d`, `fs.cache.preferred-hosts-count=2`) | `false` | cache OFF pass (Trino has no session property for it) | **NOT restored: the warehouse is in Error** (below) |

How to apply / revert: `cdp dw update-connector --cluster-id env-jjwgzn --connector-id connector-1786512585-wz5d --config file://<payload>`
with the connector's full configuration, only this value changed (original saved before the change).
Impala and Hive need no configuration change: `SET DISABLE_DATA_CACHE=1` (Impala) and
`SET hive.llap.io.enabled=false` (Hive) per session, if they take effect (checked in the runs).

### C1 outcome: federal-trino-1 in Error (2026-12-14 14:08:48 UTC)

1. 13:42 `update-connector` set `fs.cache.enabled=false` on the iceberg connector (accepted). The warehouse
   did not pick it up: its effective config still said `true`, and a cache-OFF pass run at 13:44-13:51
   (`nocache_trino_cell_20261214T135116Z.json`) shows 98.6-100% `bytesReadFromCache` on every run, the cold
   one included. That file is therefore NOT a cache-off result; it shows that **Trino's file system cache
   survives a suspend / start** (cold runs read from cache), unlike Impala's (3-6% hits on cold runs).
2. 13:52:23 `update-vw --associated-connectors` re-associated the iceberg connector at its latest config
   (the other three connectors passed with their current config ids). The warehouse went to Updating; its
   config then showed `fs.cache.enabled=false` (iceberg connector config 9e7891bf...), and the MySQL
   connector also moved to a newer config (e6797ab2... -> 4b262014...; that connector had been edited by
   someone else before), although its old id was passed.
3. 14:08:48 status **Error**, still Error at 14:14. `list-vw-events` returns "unable to get Virtual
   Warehouse". Stopped here, per the session rule; no revert attempted without Ravi's go.

Revert prepared (not run): restore the iceberg connector config (`fs.cache.enabled=true`, saved original),
then `update-vw --associated-connectors` with the original ids
(mysql e6797ab2-1eaa-4f33-a847-dbb100fa5e7c, oracle 754864ef-2572-4870-9fec-89af2ed9dd18,
iceberg 4701e8f9-cfd9-495f-b138-2940451762ca, hive 97cab941-19d9-46d7-bb17-51e77df52b52).

### After the error (Ravi's instructions, 2026-12-14)

- 14:18:45 UTC the warehouse left Error and went to Updating (new warehouse config 14ce8c38...); not
  triggered by this session. Connectors then: mysql 4b262014..., iceberg 9e7891bf... (cache off), oracle
  754864ef..., hive 97cab941....
- 2026-12-14 14:37 UTC Ravi is rebuilding federal-trino-1. This session changes nothing until it is Running.
- Target state (revert, step 1): iceberg `fs.cache.enabled=true`; connectors on the config ids running before
  13:42 UTC: mysql e6797ab2-1eaa-4f33-a847-dbb100fa5e7c, oracle 754864ef-2572-4870-9fec-89af2ed9dd18,
  iceberg 4701e8f9-cfd9-495f-b138-2940451762ca, hive 97cab941-19d9-46d7-bb17-51e77df52b52.
- **MySQL connector config 4b262014 (Friday edit) is NOT applied; apply it as a separate change after the
  benchmark, with Ravi present, and verify it alone.** (Later: CDW applied it anyway at 13:52 and 15:26; it is not the cause of the Error, see below.)

### Root cause and revert (2026-12-14 15:2x UTC, on Ravi's go)

- **Likely root cause (this session's change):** after `update-connector` at 13:42 the stored iceberg
  connector config was `fs.cache.enabled=false` plus `fs.cache.preferred-hosts-count=2`, without
  `fs.cache.directories`, `fs.cache.max-disk-usage-percentages` and `fs.cache.ttl` (CDW dropped those three
  although the full config was sent). Trino refuses to start a catalog with a property nothing uses, and
  `preferred-hosts-count` is unused when the cache is off; every Trino warehouse built from that connector
  then fails, which matches federal-trino-1 (Error 14:08:48, again 14:42:56 during the rebuild) and
  federal-trino-2 (created by Ravi, failed, deleted). Not confirmed from the coordinator log (not readable
  from the API); Hive and Impala were unaffected.
- 15:26:13 UTC: iceberg connector restored to its saved original config (all five `fs.cache.*` keys,
  `fs.cache.enabled=true`).
- 15:26:28 UTC: federal-trino-1 re-associated with the pre-13:42 connector config ids (mysql e6797ab2,
  oracle 754864ef, iceberg 4701e8f9, hive 97cab941). Outcome: see below.
- Lesson: Trino's file system cache cannot be switched off safely through the CDW connector API; Trino is
  reported as "cold only (cache cannot be disabled in CDW)".

### Why the MySQL connector is on 4b262014, not e6797ab2 (2026-12-14 16:0x UTC)

- The revert ran (15:26:28, `update-vw --associated-connectors` with mysql e6797ab2, accepted) and was
  **overridden**: CDW applied each connector's current (latest) config, whatever config id was passed. The
  same happened at 13:52 (e6797ab2 passed, 4b262014 applied). Re-association by config id cannot select an
  older connector version.
- `describe-config` of both versions: identical URL (`jdbc:mysql://10.10.2.198:3306?sslMode=REQUIRED`), user
  (`trino`) and `connector.name`; the only possible difference is `connection-password`, which CDW masks in
  both. So e6797ab2 cannot be restored through the API (its password is not readable), and the Friday edit
  is likely a password change only. A JDBC catalog does not connect at start-up, so a password change alone
  would not normally put Trino in Error: the remaining cause of the Error is not established (the iceberg
  connector is back to its original cache-on config). The coordinator log in the CDW UI is needed.
- No change made after this; Trino stays in Error until Ravi decides (instruction: stop if it stays in Error).

### Trino D4: the waterfall, and why the pre-aggregation gave nothing

| Step | Change | D4 median s (Trino) | Effect | Evidence |
|---|---|---:|---|---|
| BEFORE | default SQL, default settings | 83.0 | - | `tuning_trino_cell_20261214T105351Z.json` |
| + tuned SQL | none for D4 (the anchored window is a D3 change; D4's window is already literal) | 81.8 | 1.01x, noise | `tuning_trino_cell_20261214T111415Z.json` |
| tested | `task_concurrency=16` (single run) | 84.4 | none | `tuning_trino_single_20261214T110714Z.json` |
| tested | `join_distribution_type=BROADCAST` (3-round cell, tuned SQL) | 84.8 | none (joins were already broadcast) | `tuning_trino_cell_20261214T112942Z.json` |
| tested | fact pre-aggregation before the joins (single run) | 502.0 | 6.1x slower | `tuning_trino_single_20261214T110314Z.json` |
| AFTER | no change kept | 81.8 | 1.01x | |

**Why the pre-aggregation rewrite gave Trino nothing.** In the original plan
(`trino_explain_analyze_d4_2b.txt`, fragment 5) the optimizer did **not** push the partial aggregation below
the joins: `Aggregate[PARTIAL]` (keys zone, category_group, segment, merchant type, month; 19.8% of CPU) sits
above all four joins, and every join outputs all 1,370,293,929 rows (customer join 31.2% of CPU, geo 20.5%,
category 12.8%, merchant 4.6%). It cannot do better without the dimensions: those keys come from the joins.
The rewrite moved an aggregation below the customer, geo and category joins, but its grouping keys include
customer_id, city and month, which reduce the rows only about 2.1x (56.0M -> 26.8M on Jun-2026). That
aggregation built a hash table of hundreds of millions of groups: peak memory 101.7 GB against 5.3 GB for the
original, 5,472 CPU s against about 2,400, so it cost far more than the join work it saved. (Its plan could
not be read afterwards: the coordinator kept no history across restarts, and Trino is down.)

### Root cause CONFIRMED from the diagnostic bundle (2026-12-14 16:45 UTC)

Ravi collected the warehouse diagnostic bundle (trino-1795671924-kqnz-1213161930-1214161930-87114.zip).
The coordinator failed at every start from 13:53:26 UTC to the end of the bundle (14:35) with:

    ERROR main io.trino.server.Server Configuration errors:
    1) Error: Configuration property 'fs.cache.directories' was not used. Did you mean to use 'fs.cache.enabled'?
    2) Error: Configuration property 'fs.cache.max-disk-usage-percentages' was not used
    3) Error: Configuration property 'fs.cache.ttl' was not used. Did you mean to use 'fs.cache.enabled'?

(`evidence/rfd2b/trino_incident_coordinator_errors_20261214.txt`.) The warehouse's own iceberg catalog
template kept rendering the three cache keys, while the connector set `fs.cache.enabled=false`; Trino rejects
catalog properties that nothing uses, so the coordinator crash-looped and the warehouse went to Error.
**Cause: this session's cache-off change.** The MySQL connector edit (4b262014) is not involved (no MySQL error
in the log); the earlier "likely MySQL" assessment is withdrawn.

State at 16:45 UTC: the iceberg connector and the warehouse's iceberg catalog block are back to the original
(`fs.cache.enabled=true` with directories, 30%, 7d), but the coordinator does not answer (HTTP 404) and the
warehouse status is still Error since 15:26:30: it needs a restart (suspend / start or rebuild) to start with
the corrected config. Not done by this session (instruction: stop if it stays in Error).

Lesson: in CDW, Trino's file system cache cannot be switched off on a connector alone; the warehouse's catalog
template still renders the cache keys. Do not repeat.

### Restart attempt on Ravi's go (2026-12-14 16:46-16:54 UTC)

- 16:46:34 `suspend-vw` refused: "can't stop Virtual Warehouse (Trino) in status 'Error'" (HTTP 400).
- 16:47:15 `start-vw` refused: "can't start Virtual Warehouse (Trino) in status 'Error'" (HTTP 500).
- 16:48:04 `rebuild-vw` accepted (the only restart CDW allows from Error): Deleting from 16:48:15, **Error at
  16:54:24**. Same pattern as Ravi's rebuild at 14:36-14:42 (Deleting -> Error). The failure is in the delete
  phase of the rebuild, before new Trino pods start, so it is not the (corrected) cache configuration. Reason
  not readable from the API; the diagnostic bundle ends at 14:35. Stopped (instruction: stop if Error).
- Needed: the reason the delete phase fails (CDW UI events for federal-trino-1, or a new diagnostic bundle
  covering 16:48-16:55 UTC: the warehouse namespace's pods / PVCs / finalizers), or Cloudera support.

### Incident summary and the replacement warehouse (2026-12-14)

1. 13:42-13:52 UTC: this session switched Trino's iceberg file system cache off through the CDW connector API
   (`update-connector`, then `update-vw --associated-connectors`). CDW also applied the MySQL connector's
   Friday edit (4b262014) at the same time.
2. 13:53:26 onward: the coordinator failed at every start: "Configuration property 'fs.cache.directories' /
   'fs.cache.max-disk-usage-percentages' / 'fs.cache.ttl' was not used" (the warehouse template kept the
   keys while the connector disabled the cache); 14:08:48 the warehouse went to Error.
3. 15:26: the iceberg connector was restored (cache on); the warehouse kept the Error status. 14:36 (Ravi)
   and 16:48 (this session, on Ravi's go) rebuilds failed in their delete phase; suspend / start are refused
   in Error. federal-trino-2 (Ravi) failed and was deleted.
4. ~17:27: Ravi created **federal-trino** (trino-1797268153-ztlh; 10 workers, r5d.4xlarge; iceberg cache on;
   connectors iceberg eaf9757a, hive 97cab941, oracle 754864ef, mysql 4b262014). It replaces federal-trino-1
   for testing and the demo. federal-trino-1 was left as is by this session, then **deleted by Ravi on 2026-12-14: damaged by this session's iceberg connector change (cache off), replaced by federal-trino** (absent from `list-vws` at 17:50 UTC).
5. On federal-trino: no warehouse, connector or catalog configuration change by this session (session
   properties only). Verified 17:32: catalogs and 1-row selects on iceberg, hive, mysql and oracle; the
   governance test as analyst and manager (`evidence/rfd2b/governance_after_federal_trino_20261214_230312.json`).
6. Repointed: `.env` TRINO_HOST (old value kept as a comment), `run_rfd2b.py` VW id, both CDV connections,
   DEMO_RUNBOOK.md, README.md. The durable query log (`capture_query_log.py`) reads federal-trino's coordinator
   from now on; federal-trino-1's history up to 13:3x is in `trino_query_log` already.
