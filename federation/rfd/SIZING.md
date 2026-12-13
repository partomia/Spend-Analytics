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
| 1 | 2026-12-12 19:37 | CDE schedules `rsingh-spend-anl-orchestration` (21:00 UTC) and `rsingh-spend-anl-subl-orchestration` (01:00 UTC) | unpaused | paused (`cde job schedule pause`) | Ravi: run the PoC work now; the Spend and sub-ledger pipelines may stop; CDE service and VC stay up | |
| 2 | 2026-12-12 22:41 | federal-hive-1 | autoscaling 1-10 groups (2 executors each) | 1-1 group (2 executors, 32 vCPU) | Benchmark fairness: Hive must not scale out past Trino's 2 workers during the runs | **Restored** 2026-12-12 23:58: max 10 groups; verified (nodeCount 2, 1-10, scale wait 60 s) |
| 3 | 2026-12-12 22:41 | federal-impala-1 | autoscaling min 5 / max 10 groups | min 1 / max 1 | Benchmark fairness (step toward a small Impala) | |
| 4 | 2026-12-12 22:52-22:59 | federal-impala-1 | 50 executors (`nodeCount` 50, custom) | 10 executors (`--t-shirt-size xsmall`; 160 vCPU) | `--node-count 2` is refused ("No config changes detected", twice: from the 50-node custom size and from xsmall); xsmall (10) is the smallest size the API accepts for this existing VW. Impala therefore runs the benchmark with 5x Trino's worker vCPU; every result reports it | |
| 5 | 2026-12-12 23:17-23:27 | federal-impala-1 | 10 executors (xsmall) | **2 executors (32 vCPU)**, suspended 23:18:26, started 23:27 | The benchmark's cache cycle (suspend, start). On start the VW came up with `nodeCount` 2: the `--node-count 2` request refused earlier as "no change" was applied at restart. Impala then ran the benchmark at the same 2-executor size as Hive and Trino. Impala was stopped for about 9 minutes (23:18-23:27) | |
| 6 | 2026-12-12 23:13-23:16 | federal-impala-1 | - | suspend / start (2 executors) | Cache cycle before the tuple-cache-off runs (Impala stopped about 2 min) | - |
| 7 | 2026-12-12 23:58-00:11 | federal-impala-1 | 2 executors, groups 1-1 | requested `--node-count 50`, groups min 5 / max 10; then suspend / start (00:09-00:11) | Restore after the benchmark | **Partly restored**: groups min 5 / max 10 are back; executors came up at **10, not 50** (watched to 00:19). The node count went 2 -> 10 (the xsmall preset) and did not reach 50 after a restart either. Left running at 10 rather than cycling a shared VW again. **Open: restore to 50 executors** (see below) |

Approved plan ("go", 2026-12-12): reduce the existing Impala warehouse for the fair benchmark instead
of creating a new one; Hive, Trino, Oracle and MySQL as the analysis fits.

## Revert plan after the PoC

Impala (rows 3-4) is shared with other projects' dashboards, so it is restored right after the
benchmark, not at the end of the PoC:

    cdp dw update-vw --cluster-id env-jjwgzn --vw-id impala-1795670345-2pbx --node-count 50 \
        --autoscaling '{"minClusters":5,"maxClusters":10}'
    cdp dw update-vw --cluster-id env-jjwgzn --vw-id compute-1795671915-kvqz --autoscaling '{"maxClusters":10}'

The exact pre-change state of each VW is in `federation/rfd/evidence/rfd2b/vw_baseline_*.json`.

**Status 2026-12-13 00:20 UTC:** Hive is fully restored. Impala is running and serving, but at 10
executors instead of its 50 (groups min 5 / max 10 restored). The API did not bring it back to 50
with `--node-count 50` plus a restart. Options for whoever owns the VW: set the size in the CDW
console (Edit -> size), or try `--node-count 50` again followed by one suspend / start. Both
restart a warehouse that other projects use.


Restore every row of the baseline table above: the same group size, autoscaling min-max and
auto-suspend values, and delete any warehouse created for the PoC. Unpause the two schedules:

    cde job schedule unpause --name rsingh-spend-anl-orchestration
    cde job schedule unpause --name rsingh-spend-anl-subl-orchestration
