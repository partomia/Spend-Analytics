# Benchmarking method

## Fair comparison: equal compute
- Same worker count and node type per engine (here 2 x r5d.4xlarge = 32 vCPU each). Cap autoscaling for the run
  (Hive groups 1-1, Impala node count 2) and revert afterwards; log original and new values in a sizing log first.
- Impala on CDW runs each query on ONE executor group (here 2 executors). A 10-executor Impala VW is 5 groups for
  concurrency; one query still uses 32 vCPU. State this whenever Impala's "size" is quoted.
- Hive LLAP: per-query peak memory is not measurable (tasks share the daemon JVM); CPU from EXECUTOR_CPU_NS and data
  read from S3A_BYTES_READ are measurable. Say "not measurable (LLAP)", never 0.

## Runs
- Suspend/start the warehouse before a block where caches must be empty; then 1 cold + 2-3 warm runs; report the warm
  median and the cold run separately (min-max when there are enough runs).
- Trino's file-system data cache survives suspend/start: its "cold" run is not data-cold (98-100% hits). Report the
  hit % (bytesReadFromCache / (+ bytesReadExternally) from query info connector metrics) so nobody reads it as cold.
- Impala data-cache hit % from the profile (DataCacheHitBytes / Hit+Miss; counters repeat per instance, the ratio is
  fine). Hive: LLAP IO counters were zero for Iceberg reads; derive hit % from S3 bytes vs the cold run's, labelled.
- Flag any warm run under 90% cache hit as "not cache-equal".
- Result/intermediate caches (Hive results cache, Impala tuple cache) OFF in every measured run
  (`SET hive.query.results.cache.enabled=false`, `ENABLE_TUPLE_CACHE=0`). A tuple-cache row, if shown at all, is
  labelled "result cache (repeat query), not engine speed".
- Re-measure the baseline on the day; compare against the published numbers (drift table) before claiming gains.

## BEFORE / AFTER and attribution
- BEFORE = default SQL and settings; AFTER = tuned SQL plus the settings kept. Same day, same method, checksums equal.
- Tune one lever at a time on a grid (engine x SQL variant x setting), median of 3 per cell; show a cumulative
  attribution table and waterfall per engine/query. Keep a "changes that gave nothing or were reverted" table.
- Levers that worked here: anchoring a rolling window to literal dates (partition pruning on Hive and Impala:
  Hive D3 cold read 14.1 -> 1.6 GB, 3.4x) and Impala `MT_DOP=16` (D4 212.6 -> 35.3 s, 6.0x; admission caps it at 12
  cores per node). Levers that gave nothing: Trino task_concurrency 16, BROADCAST joins, Hive grouping size,
  an Oracle covering index; a D4 pre-aggregation rewrite was 6x slower.
- Checksum tolerance: AVG rounding differs per engine; compare per-row averages with a tolerance, sums exactly.

## The "10x" statement
- State it per comparison, tuned vs tuned, equal compute. Here: not reached by any engine comparison. Reached only
  without the live source hop (lake copy) or with a labelled materialized view (pre-computation). A tuned-vs-untuned
  ratio is a footnote, never a headline.

## Production size and scaling
- Production size = each engine as deployed (Trino 10 workers / 160 vCPU; Impala 10 executors, one 32-vCPU group per
  query). Label it "not equal compute"; put vCPU per query and CPU seconds next to every time.
- Trino scales one query across workers: D4 81.6 s at 32 vCPU -> 19.1 s at 160 vCPU (4.3x for 5x compute, same CPU
  seconds). Queries with a single-split live read scale less (D3 6.5 -> 4.2 s).
- A planned 3-worker run was not possible: the CDW resize was "accepted but not applied". Measure two real sizes rather
  than extrapolating; label any extrapolation as such.

## Per-query and per-user consumption
- Per query: CPU, peak memory, data read from Trino query info (`/v1/query/<id>`), Impala profile, Hive Tez summary.
- Per user: the Trino coordinator keeps only ~100 queries; copy `system.runtime.queries` into an Iceberg table
  (MERGE on query_id) regularly. Impala has `sys.impala_query_log` (no CPU column).
