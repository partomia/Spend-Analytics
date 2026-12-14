# RFD PoC: warehouse sizing log

Every size change made for the RFD 2B session, with its time, so it can be reverted after the PoC.
Session: `docs/sessions/RFD_2B_SESSION.md`. All instance types are r5d.4xlarge (16 vCPU, 128 GiB,
2 x 300 GB NVMe).

## Baseline (read 2026-12-12 19:20-19:30 UTC, before any change)

| Warehouse | Type | Size now | Autoscaling (min-max groups) | Auto-suspend | Notes |
|---|---|---|---|---|---|
| federal-hive-1 | Hive (LLAP) | 1 group of 2 executors (32 vCPU, 262 GiB); 2 coordinators | 1-10 | disabled | Scale-out wait 60 s: a long query can add groups |
| federal-impala-1 | Impala | 50 executors (736 vCPU, 5.8 TiB); groups of 10 | 5-10 | disabled | HA active-passive, 2 coordinators; spill to S3 (300 GB); shared with other projects' CDV connections |
| federal-trino-1 | Trino 481 | 1 coordinator + 2 workers | API reports 0-0 (no autoscaling) | 3,000 s | Memory pool 70 GiB per node (coordinator `/v1/status`); `query.max-memory` and `query.max-memory-per-node` are templated in the VW config, resolved values not exposed; spill on (`/data/trino/caches/spill`); file cache on for hive and iceberg catalogs (30% of disk, TTL 7 d); resource group: 16 soft / 80 hard concurrent |
| CDE federal-cde-vc | Spark 3.5.4 | quota 100 vCPU / 300 GiB (requests 107 / 323 GiB) | service: r5.4xlarge, 2-50 nodes (+25 spot) | - | Shared with other projects |

## Changes

| # | Time (UTC) | Warehouse | From | To | Why | Reverted (time) |
|---|---|---|---|---|---|---|
| 1 | 2026-12-12 19:37 | CDE schedules `rsingh-spend-anl-orchestration` (21:00 UTC) and `rsingh-spend-anl-subl-orchestration` (01:00 UTC) | unpaused | paused (`cde job schedule pause`) | Ravi: run the PoC work now; the Spend and sub-ledger pipelines may stop; CDE service and VC stay up | **Unpaused** 2026-12-13 04:12 UTC (Ravi: "start the pipelines"); see "Pipelines restart" below |
| 2 | 2026-12-12 22:41 | federal-hive-1 | autoscaling 1-10 groups (2 executors each) | 1-1 group (2 executors, 32 vCPU) | Benchmark fairness: Hive must not scale out past Trino's 2 workers during the runs | **Restored** 2026-12-12 23:58: max 10 groups; verified (nodeCount 2, 1-10, scale wait 60 s) |
| 3 | 2026-12-12 22:41 | federal-impala-1 | autoscaling min 5 / max 10 groups | min 1 / max 1 | Benchmark fairness (step toward a small Impala) | |
| 4 | 2026-12-12 22:52-22:59 | federal-impala-1 | 50 executors (`nodeCount` 50, custom) | 10 executors (`--t-shirt-size xsmall`; 160 vCPU) | `--node-count 2` is refused ("No config changes detected", twice: from the 50-node custom size and from xsmall); xsmall (10) is the smallest size the API accepts for this existing VW. Impala therefore runs the benchmark with 5x Trino's worker vCPU; every result reports it | |
| 5 | 2026-12-12 23:17-23:27 | federal-impala-1 | 10 executors (xsmall) | **2 executors (32 vCPU)**, suspended 23:18:26, started 23:27 | The benchmark's cache cycle (suspend, start). On start the VW came up with `nodeCount` 2: the `--node-count 2` request refused earlier as "no change" was applied at restart. Impala then ran the benchmark at the same 2-executor size as Hive and Trino. Impala was stopped for about 9 minutes (23:18-23:27) | |
| 6 | 2026-12-12 23:13-23:16 | federal-impala-1 | - | suspend / start (2 executors) | Cache cycle before the tuple-cache-off runs (Impala stopped about 2 min) | - |
| 7 | 2026-12-12 23:58-00:11 | federal-impala-1 | 2 executors, groups 1-1 | requested `--node-count 50`, groups min 5 / max 10; then suspend / start (00:09-00:11) | Restore after the benchmark | **Partly restored**: groups min 5 / max 10 are back; executors came up at **10, not 50** (watched to 00:19). The node count went 2 -> 10 (the xsmall preset) and did not reach 50 after a restart either. Left running at 10 rather than cycling a shared VW again. **Kept at 10 by Ravi's decision, 2026-12-13** (increase later if needed) |
| 8 | 2026-12-13 04:27 | CDE (new job) | - | job `rsingh-spend-anl-fed-agg-refresh`, daily 06:00 UTC, up to 12 executors x 4 cores / 8g | The Executive dashboard's pre-aggregate (`docs/RFD_CDV_DASHBOARD.md`). Outside the nightly window; skips in seconds when `txn_fact` is unchanged | Delete after the PoC: `cde job delete --name rsingh-spend-anl-fed-agg-refresh` |
| 9 | 2026-12-13 06:14-06:16 | CAI app `Sub-ledger Reconciliation Cockpit` (project rsingh-subledger, Second Resource Group) | 4 vCPU / 8 GB | **2 vCPU / 8 GB** (API v2 PATCH; the app restarted, about 2 min down) | Ravi: free per-user CAI quota. With about 13 vCPU of quota and 11 in long-running apps and models, 4 vCPU sub-ledger jobs could not schedule (training stopped after 20 min on 2026-12-13). Now 9 vCPU long-running, so one 4 vCPU job fits | Back to 4 vCPU when the quota is raised. **Drift:** `ci/cai_profiles.py` on `feature/subledger` still says 4 vCPU, so a `setup_cai --profile subledger` apply would revert this |
| 10 | 2026-12-14 05:34-05:47 | federal-trino-1 | 1 coordinator + 2 workers | requested **3 workers**: `--node-count 3` (05:34), then `--autoscaling {minClusters:3,maxClusters:3}` (05:43) | POC_CLOSURE A3: the deck's 3-worker sizing | **Not applied**: 2 workers stayed active through a suspend / start (05:35-05:37) and 4 min after the autoscaling request (the API keeps reporting 0-0). The D3 / D4 runs of 05:37-05:41 therefore ran at 2 workers (`evidence/rfd2b/rfd2b_bench_20261214_110745.json`). Both requests set back at 05:47 (`--node-count 2`, autoscaling 0-0). The CLI (0.9.163) has no Trino worker option; the resize needs the CDW UI |
| 11 | 2026-12-14 07:02-07:21 | CAI project rsingh-subledger: app `Sub-ledger Reconciliation Cockpit` and model `subledger-scorer` | running (2 + 2 vCPU) | **stopped 07:02:18-07:02:27** (`platform_ctl.py stop --project subledger --only cai`, from `feature/subledger`) | Ravi: free CAI quota for one `fed-spend-api` deployment (D7). It still did not deploy in 15 min (07:03-07:18) with about 5 of ~13 vCPU in use, so the quota was not the cause | **Restarted 07:19-07:21**: the scorer's restart returned HTTP 500 `restartModelNotFound` (known CAI issue), so a new deployment of the same build a5a8312e (2 vCPU / 8 GB, 1 replica, same environment) was created: deployed 07:20:59; Cockpit `:restart`, APPLICATION_RUNNING 07:20:59, HTTP 302 to login. Down about 18 min |
| 12 | 2026-12-14 11:30 | federal-hive-1 | autoscaling 1-10 groups (2 executors) | 1-1 group (2 executors, 32 vCPU) | POC_TUNING: equal compute for the Hive measurement block | **Reverted** 12:10-12:14:31 (autoscaling 1-10, 2 executors, Running; the update restarted the VW, about 2 min) |
| 13 | 2026-12-14 12:14-12:25 | federal-impala-1 | 10 executors, autoscaling 5-10 groups | **2 executors (32 vCPU)**, autoscaling 1-1 (`--node-count 2`, applied by a suspend / start at 12:23-12:25; Impala unavailable about 10 min in all) | POC_TUNING: equal compute for the Impala measurement block | **Reverted** 13:02-13:08:38 (`--node-count 10`, autoscaling 5-10; Running with 10 executors; applied by the update itself, about 6 min) |
| 14 | 2026-12-14 13:42-14:37 | federal-trino-1 (iceberg connector, then the warehouse) | iceberg `fs.cache.enabled=true`; connectors mysql e6797ab2, oracle 754864ef, iceberg 4701e8f9, hive 97cab941 | cache OFF attempt (`update-connector`, then `update-vw --associated-connectors` 13:52); the warehouse went to **Error** 14:08:48, Updating from 14:18:45; **Ravi rebuilding it** | caching session (cache OFF pass) | **Reverted 15:26 UTC** (on Ravi's go): iceberg connector restored to its original config (cache on); federal-trino-1 re-associated with the pre-13:42 ids (mysql e6797ab2, oracle 754864ef, iceberg 4701e8f9, hive 97cab941). Confirmed cause (coordinator log): with `fs.cache.enabled=false` the warehouse template still rendered `fs.cache.directories`, `max-disk-usage-percentages` and `ttl`, which Trino rejects as unused (`TUNING.md`). Config corrected 15:26. Restart on Ravi's go 16:46-16:54: suspend and start refused in Error; `rebuild-vw` failed in its delete phase (Error 16:54:24), as Ravi's rebuild at 14:42 did. Open. federal-trino-2 (Ravi) failed the same way and was deleted. MySQL connector config 4b262014 (Friday edit) is NOT applied; apply it as a separate change after the benchmark, with Ravi present, and verify it alone **Deleted by Ravi on 2026-12-14**: damaged by the connector change (cache off), replaced by federal-trino (absent from `list-vws` at 17:50 UTC). |

Approved plan ("go", 2026-12-12): reduce the existing Impala warehouse for the fair benchmark instead
of creating a new one; Hive, Trino, Oracle and MySQL as the analysis fits.

## Before the tuning pass (POC_TUNING, read 2026-12-14 10:46 UTC)

| Warehouse | Status | Executors / workers | Autoscaling groups |
|---|---|---|---|
| federal-hive-1 | Running | 2 executors | 1-10 |
| federal-impala-1 | Running | 10 executors | 5-10 |
| federal-trino-1 | Running | 2 workers | 0-0 (none) |

The tuning measurements need 2 executors per engine (32 worker vCPU). Impala and Hive are resized just
before their own measurement block and reverted immediately after (rows below).

## Production-size parity: federal-trino vs federal-impala-1 (read 2026-12-14 17:32 UTC, nothing resized)

federal-trino (trino-1797268153-ztlh) was created by Ravi on 2026-12-14 after federal-trino-1 failed; it replaces
federal-trino-1 for testing and the demo. federal-trino-1 was deleted by Ravi on 2026-12-14: damaged by this session's iceberg connector change (cache off), replaced by federal-trino. No warehouse, connector or catalog configuration is changed by this
session on federal-trino (session properties only).

| Item | federal-trino | federal-impala-1 |
|---|---|---|
| Executing nodes | 10 workers (`system.runtime.nodes`, active) | 10 executors (`nodeCount` 10) |
| Node type | r5d.4xlarge: 16 vCPU, 128 GiB, 2 x 300 GB NVMe | r5d.4xlarge: same |
| Executing vCPU / RAM | 160 vCPU / 1,280 GiB | 160 vCPU / 1,280 GiB (the VW reports 175 cores and 1,422,592 MB in all, including coordinators and services) |
| Coordinators; execute work? | 1; no (`node-scheduler.include-coordinator=false`) | 2, active-passive; no |
| Memory per node | memory pool 70.0 GiB, heap 100.0 GiB (coordinator `/v1/status`; workers are the same node type) | process limit not exposed |
| Data cache | on: iceberg `fs.cache.enabled=true`, 30% of the cache disk (`/data/trino/caches/iceberg`), TTL 7 d | on: `data_cache` (size templated, not exposed), LRU |
| Autoscaling / auto-suspend | none (0-0); auto-suspend after 3,000 s | groups 5-10 (10 executors now); auto-suspend disabled |
| Connectors | iceberg eaf9757a (cache on), hive 97cab941, oracle 754864ef, mysql 4b262014 (Friday edit, applied by CDW) | - |
| **Per query** | all 10 workers (160 vCPU) | **one executor group of 2 executors (32 vCPU)**: the 10 executors are 5 groups (`default-group-000`..`004`); a query is admitted to one group (profiles of 2026-12-14 17:36-17:40: 2 hosts, `impala-executor-000-0/1`). The other groups add concurrency, not per-query compute |

## Revert plan after the PoC

Impala (rows 3-4) is shared with other projects' dashboards, so it is restored right after the
benchmark, not at the end of the PoC:

    cdp dw update-vw --cluster-id env-jjwgzn --vw-id impala-1795670345-2pbx --node-count 50 \
        --autoscaling '{"minClusters":5,"maxClusters":10}'
    cdp dw update-vw --cluster-id env-jjwgzn --vw-id compute-1795671915-kvqz --autoscaling '{"maxClusters":10}'

The exact pre-change state of each VW is in `federation/rfd/evidence/rfd2b/vw_baseline_*.json`.

**Status 2026-12-13 00:20 UTC:** Hive is fully restored. Impala is running and serving at 10
executors instead of its 50 (groups min 5 / max 10 restored); the API did not bring it back to 50.
**Decision (Ravi, 2026-12-13): Impala stays at 10 executors**, to be increased later if there is a
need. To do it then: set the size in the CDW console (Edit -> size), or `--node-count 50` followed by
one suspend / start. Both restart a warehouse that other projects use.

Restore every row of the baseline table above: the same group size, autoscaling min-max and
auto-suspend values, and delete any warehouse created for the PoC. Unpause the two schedules:

    cde job schedule unpause --name rsingh-spend-anl-orchestration
    cde job schedule unpause --name rsingh-spend-anl-subl-orchestration

## Pipelines restart (2026-12-13)

**Order of events:** Ravi said "start the pipelines", and both schedules were unpaused at 04:12 UTC.
His later instruction to report the catch-up first and unpause before 19:45 UTC arrived after that,
so the report below was written while the catch-up runs were already in flight.

**How each catches up on the paused nights (paused 2026-12-12 19:37 to 2026-12-13 04:12 UTC):**

| | Spend (`rsingh-spend-anl-orchestration`) | Sub-ledger (`rsingh-spend-anl-subl-orchestration`) |
|---|---|---|
| Schedule | 21:00 UTC daily | 01:00 UTC daily |
| Catch-up setting | `catchup=False`, `max_active_runs=1` (`cde/dags/spend_dag.py`) | `catchup=False`, `max_active_runs=1` (`cde/dags/subledger_dag.py`, branch `feature/subledger`) |
| Slots missed | one: 2026-12-12 21:00 | one: 2026-12-13 01:00 |
| What unpausing did | one run at once for the latest closed interval: run **1713**, `as_of` 2026-12-11 (interval end - 1 day) | one run at once: run **1714**, `as_of` 2026-12-11 (interval end - 2 days) |
| Missed days | none lost. The generator is prefix-stable: the world is simulated day by day from a fixed seed, `--as-of` only says where it stops, and bronze is dropped and rebuilt every run. Any run covers every day up to its `as_of` | none lost. The high-water mark is read from its own tables, not from the last run, so it recomputes from where the tables really end |
| State before the catch-up | silver `spend_event` max `txn_date` 2026-12-10 | high-water mark **2026-12-10** on every table it rewrites (`settlement_line`, `stl_*`, `break_truth`, `generated_leg`); latest `source_snapshot.as_of` 2026-12-10 |
| Dependency | - | its sensor waits for Spend's run with logical date 2026-12-11 21:00 (= 1713) to pass `dq_silver`; it did at 04:30, and 1714 moved on to `subl-check-pins` and `subl-generate-legs` |

**A risk that predates the pause:** Spend's two runs before it failed:
- 1671 (Dec 10) and 1692 (Dec 11), both at `cai_categorise`.
- 1692's log: the CAI job "never left scheduling ... no room for its vCPU / memory". That is the
  per-user CAI quota (about 12 vCPU, shared by every `rsingh` project; `docs/PROJECT_LOG.md`).
- On 2026-12-13 04:25 UTC, 11 vCPU of long-running CAI workloads ran under `rsingh`:
  - Spend app, 2 vCPU
  - spend-scorer, 2 vCPU
  - spend-persona-registry, 1 vCPU
  - Sub-ledger Cockpit app, 4 vCPU
  - subledger-scorer, 2 vCPU
- The catch-up run's `cai_categorise` **succeeded** (about 04:31 UTC). The later CAI stages
  (feature engineering, training, evaluation) and the sub-ledger's CAI scoring compete for the same
  1 vCPU of headroom, so they can still hit it. Nothing was stopped or resized here.

**Tomorrow's check (first scheduled runs: Spend 2026-12-13 21:00, sub-ledger 2026-12-14 01:00):**
- Spend green, every task.
- Sub-ledger: dq 23 critical + 1 warning pass; 6 reports; prefix stability (rows dated on or before
  the previous `as_of` unchanged).

**CAI quota (read 2026-12-13):**
- The workspace (CAI 2.1.0) has no resource-pool configuration, so the classic per-user quota applies
  across all resource groups. It is set in Site Administration -> Quotas; this API key cannot read the
  admin API (HTTP 401).
- Inferred from placements: about 13 vCPU for `rsingh`. With 11 in use, a 2 vCPU job placed in
  seconds and a 4 vCPU job did not.
- Resource groups do not add quota. The Second Resource Group (4-8 x m5.8xlarge, 4 always on) is
  the right home for the jobs: it schedules at once. default_settings has 1 x m5.2xlarge that must
  scale up first.
- The real fix is a custom quota for `rsingh` (for example 32 vCPU / 128 GB) set by a CAI site admin.
