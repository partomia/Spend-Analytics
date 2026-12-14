-- D6 consumption per user (durable query log)
-- RFD UC3 / D6: per user and source from iceberg.rsingh_spend_anl_fed.trino_query_log (run capture_query_log.py first)
SELECT query_user, coalesce(source, '') AS source, count(*) AS queries, round(sum(wall_ms) / 1e3, 1) AS wall_s,
       round(sum(cpu_ms) / 1e3, 1) AS cpu_s, round(max(peak_user_memory_bytes) / 1e9, 3) AS peak_mem_gb,
       round(sum(physical_input_bytes) / 1e9, 2) AS read_gb
FROM iceberg.rsingh_spend_anl_fed.trino_query_log GROUP BY 1, 2 ORDER BY 1, 2
