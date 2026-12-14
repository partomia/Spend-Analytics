# Resource and cache parity audit (POC caching session, Step 1, 2026-12-14 13:30 UTC)

Read-only. Sources: `cdp dw describe-vw` and `describe-vw-config` (all three warehouses), the engines' own
settings (`SET` in Hive and Impala, `SHOW SESSION` and `/v1/status` in Trino), the Impala profiles and
Hive logs of the tuning runs (`logs/impala_profile_20261214_17*-18*`, `logs/hive_log_20261214_17*`), and
`evidence/rfd2b/before_*.json`, `after_*.json`, `tuning_*.json`. "Not exposed" means CDW templates the
value (`{{ .Values.x }}`) and neither the API nor the engine returns the resolved number.

## The engines as measured in BEFORE and AFTER

| Item | Trino (federal-trino-1) | Impala (federal-impala-1) | Hive LLAP (federal-hive-1) |
|---|---|---|---|
| Workers / executors | 2 workers | 2 executors (resized from 10 for the block) | 2 LLAP daemons (autoscaling capped at 1 group) |
| Node type, vCPU, RAM | r5d.4xlarge, 16 vCPU, 128 GiB, 2 x 300 GB NVMe | same | same |
| Coordinators; do they execute work? | 1; no (`node-scheduler.include-coordinator=false`) | 2, active-passive; no (only the root fragment ran on the coordinator, 81 fragment instances on each executor) | HiveServer2 + query coordinator (Tez AM); no (LLAP daemons do the work) |
| Per-query / per-node memory | memory pool 70 GiB per node (`/v1/status`, coordinator); JVM heap 100 GiB (coordinator); `query.max-memory-per-node` not exposed. Peak per query 0.6 GB (D3), 5.3 GB (D4) | `MEM_LIMIT=0` (process limit applies; not exposed). Admitted 11.66 GB for D4 AFTER, estimate 5.7 GB per host; peak 2.3 GB (D3), 7.3 GB (D4) | LLAP daemon 48 GB (`hive.llap.daemon.memory.per.instance.mb=49152`), 12 executors, about 4 GB each (`hive.tez.container.size=4096`). Peak per query not measurable (LLAP) |
| Threads per node | `task_concurrency=8` (default; 16 tested, no gain); worker threads default | `MT_DOP=0` BEFORE, `16` AFTER. Admission caps a query at 12 cores per node (`max-query-cpu-core-per-node-limit.root.default=12`, `mt_dop_auto_fallback=true`) | 12 LLAP executors per daemon (fixed by the VW), IO threads 12 |
| **Data cache** | **ON**: file system cache on the `iceberg` and `hive` catalogs (`fs.cache.enabled=true`, `fs.cache.max-disk-usage-percentages=30`, TTL 7 d, local NVMe). Hit counters not readable: no `jmx` catalog | **ON**: data cache on local disk (`data_cache=` templated size, LRU). Measured hits: cold runs about 3-6% hit, warm runs 98-100% hit (`DataCacheHitBytes`) | **ON**: LLAP IO cache, 200 GB per daemon (`hive.llap.io.memory.size=204800Mb`, mmap on SSD). Warm runs read 0 bytes from S3 (D3) or 0.4-3.0 GB (D4); the LLAP IO hit counters are not printed for these Iceberg reads |
| Result / intermediate cache | none | tuple cache: off in every measured run (`ENABLE_TUPLE_CACHE=0`; on by default) | query results cache: off in every measured run (on by default) |
| Metadata caching | Iceberg via the Hive Metastore, no HMS cache configured (default); Oracle and MySQL JDBC metadata cache off (no `metadata.cache-ttl`, default 0) | catalogd + local catalog on the coordinators (`catalog_topic_mode=minimal`): table metadata cached; S3 file handles cached (`cache_s3_file_handles=true`) | HiveServer2 metastore client cache (default) |
| Spill | not recorded per query; peak 5.3 GB against a 70 GiB pool, so no memory pressure | none (`ScratchBytesWritten` 0 in all 31 profiles) | Tez shuffle sort spills: about 32 million records per D3 run, about 105 thousand per D4 run (local disk, normal) |

## Cold and warm (from the existing evidence; cold = run 1 after a suspend / start)

| Query | Engine | BEFORE cold s | BEFORE warm median s | AFTER cold s | AFTER warm median s |
|---|---|---:|---:|---:|---:|
| D3 | Hive | 103.0 | 76.4 | 32.9 | 22.9 |
| D3 | Impala | 25.3 | 15.6 | 6.4 | 2.9 |
| D3 | Trino | 24.5 | 6.8 | 11.8 | 6.5 |
| D4 | Hive | 200.5 | 191.6 | 201.0 | 186.1 |
| D4 | Impala | 217.3 | 211.5 | 37.5 | 34.1 |
| D4 | Trino | 86.6 | 82.3 | 84.6 | 81.6 |

Warm median = runs 2-3 (only 3 runs per cell were taken). Peak memory and spill per run: see the table above.

## How much of Impala's lead could be its data cache

Cold against cold (both caches empty after the suspend / start), AFTER: D3 Impala 6.4 s against Trino 11.8 s
(1.8x); D4 37.5 s against 84.6 s (2.3x). Warm against warm: D3 2.9 s against 6.5 s (2.2x); D4 34.1 s against
81.6 s (2.4x). So the data cache explains at most about 0.4x of Impala's D3 lead and almost none of its D4
lead: D4 is CPU-bound, and Impala's lead there comes with `MT_DOP=16` (212.6 -> 35.3 s with the cache on in
both cells). Trino also had its file system cache on; its cold-to-warm gain was 1.8x on D3 and 1.04x on D4.
Hive's warm runs read nothing from S3 on D3, so its cache also served nearly everything.

## Asymmetries found

1. Cache hit ratios are measurable only for Impala. Trino (no `jmx` catalog) and Hive (no LLAP IO counters for
   these reads) show no hit counters; warm-run S3 reads stand in for Hive.
2. Cache sizes differ and are partly not exposed: Hive 200 GB per daemon; Trino 30% of the cache volume;
   Impala not exposed. The working set (about 15 GB for D4, 0.5-2 GB for D3) fits all three, so size is not
   a limit here.
3. Metadata: Impala and Hive keep table metadata in memory between queries; Trino reads it from the Hive
   Metastore each time (no HMS cache) and its Oracle JDBC metadata cache is off.
4. Impala's `MT_DOP=16` is capped at 12 cores per node by admission control; Hive has 12 executors per
   daemon; Trino uses its default worker threads on 16 vCPU.
5. Trino D3 also reads Oracle live (one JDBC split on a 2-vCPU Oracle Free); Hive and Impala read the lake copy.
6. Only 3 runs per cell: "warm median" rests on 2 runs.

## Checksums

71 runs in `tuning_*.json` checked against the reference: 0 mismatches (every BEFORE, AFTER and grid cell).
