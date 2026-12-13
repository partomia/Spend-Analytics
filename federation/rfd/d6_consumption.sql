-- D6: per-query memory and CPU, and per-user consumption. Run by run_rfd2b.py d6 (splits on "-- name:").
-- Where each number comes from:
--   Trino   system.runtime.queries (what the coordinator still retains: users, states, wall time);
--           CPU and peak memory per query come from the coordinator's query info API
--           (/v1/query/<id>: queryStats.totalCpuTime, peakUserMemoryReservation), added by run_rfd2b.py.
--   Impala  sys.impala_query_log (the CDW Impala query log): per-node peak memory, bytes read, admitted
--           memory, time; CPU time is in the profile only (captured per benchmark run).
--   Hive    sys.query_data is empty and sys.query_history absent on this Hive VW (measured 2026-12-12), so
--           Hive's CPU (EXECUTOR_CPU_NS) and bytes read (S3A_BYTES_READ) come from the Tez counters each
--           benchmark run records (logs/hive_log_*.txt, logs/rfd2b_bench_*.json).

-- name: trino_per_user
SELECT "user",
       count(*)                                                       AS queries,
       count_if(state = 'FINISHED')                                   AS finished,
       count_if(state = 'FAILED')                                     AS failed,
       round(sum(to_milliseconds("end" - started)) / 1000.0, 1)       AS wall_s,
       min(created)                                                   AS first_query,
       max(created)                                                   AS last_query
FROM system.runtime.queries
WHERE created >= current_timestamp - INTERVAL '1' DAY
GROUP BY "user"
ORDER BY queries DESC;

-- name: trino_per_query
SELECT query_id, "user", state, source,
       round(to_milliseconds("end" - started) / 1000.0, 1)            AS wall_s,
       queued_time_ms, planning_time_ms,
       substr(regexp_replace(query, '\s+', ' '), 1, 100)               AS query_text
FROM system.runtime.queries
WHERE created >= current_timestamp - INTERVAL '1' DAY
  AND state IN ('FINISHED', 'FAILED')
ORDER BY to_milliseconds("end" - started) DESC
LIMIT 25;

-- name: impala_per_user
SELECT db_user,
       count(*)                                                       AS queries,
       sum(CASE WHEN query_state = 'FINISHED' THEN 1 ELSE 0 END)      AS finished,
       sum(CASE WHEN query_state = 'EXCEPTION' THEN 1 ELSE 0 END)     AS failed,
       round(sum(total_time_ms) / 1000.0, 1)                          AS wall_s,
       round(sum(bytes_read_total) / 1e9, 2)                          AS read_gb,
       round(max(pernode_peak_mem_max) / 1e9, 2)                      AS max_node_peak_gb,
       round(sum(cluster_memory_admitted) / 1e9, 1)                   AS admitted_gb_total
FROM sys.impala_query_log
WHERE start_time_utc >= now() - INTERVAL 1 DAY
GROUP BY db_user
ORDER BY queries DESC;

-- name: impala_per_query
SELECT query_id, db_user, query_state, query_type,
       round(total_time_ms / 1000.0, 1)                               AS wall_s,
       round(bytes_read_total / 1e9, 2)                               AS read_gb,
       round(pernode_peak_mem_max / 1e9, 2)                           AS max_node_peak_gb,
       round(pernode_peak_mem_mean / 1e9, 2)                          AS mean_node_peak_gb,
       backends_count,
       substr(regexp_replace(`sql`, '\\s+', ' '), 1, 100)             AS query_text
FROM sys.impala_query_log
WHERE start_time_utc >= now() - INTERVAL 1 DAY
  AND query_type = 'QUERY'
ORDER BY total_time_ms DESC
LIMIT 25
