# Live sources (Oracle, MySQL) in federation

## How the JDBC connectors read
- Trino's Oracle and MySQL connectors read a table as ONE JDBC split: one connection, one sequential stream, regardless
  of worker count. There is no read-parallelism property (Oracle session properties cover pushdown, dynamic filtering
  and writes only; `write_parallelism` is for writes).
- Pushdown: projected columns always; simple predicates (equality, ranges, IN); aggregation/topN when enabled.
  Predicates with subquery-derived bounds are applied in Trino.
- Oracle NUMBER without precision breaks `oracle.system.query(...)` pass-through (DECIMAL precision 0); query the
  catalog table instead (aggregates are pushed down anyway).

## Diagnose the source before blaming the engine
- Per live scan from Trino query info: scan wall, rows, bytes, splits, pushed constraint.
- Source side for the same statements: Oracle `V$SQL` deltas (elapsed_time, cpu_time, rows_processed, fetches,
  executions) via sqlplus with the password on stdin; MySQL `performance_schema.events_statements_summary_by_digest`
  (timer_wait, rows_sent, rows_examined; CPU timing usually off).
- Load: `docker stats` per container (100% = one core) and `vmstat 1` on the host (% of all host CPUs). Always state
  the unit: "% of one core" vs "% of the 2-vCPU host". t3 burstable hosts: compare with the CPU-credit baseline (30%
  for t3.large).
- Decompose: scan wall = source execution + remainder. Here Oracle explained 35% of a 3.7 s scan; the remainder
  (2.4 s for 84 MB, ~34 MB/s) was inferred as the single-connection serial read plus JDBC decoding. Trivial-query
  times (~75-100 ms) are Trino query overhead, not network latency (the Iceberg trivial query was slowest).
  Same-region round trips are ~1 ms (inferred).

## Parallel range reads (a query technique)
- Split the source side of the query into a UNION ALL of N branches, each `key BETWEEN a AND b` (simple ranges so they
  push down; never mod()). Use contiguous keys or quantiles for equal-row ranges. Each branch becomes its own source
  fragment, so N reads run on different workers.
- Prove before timing:
  - plan: N scans, each "constraint on [KEY]"; the range values are in the query-info plan JSON as
    `domain.values.sortedRanges` (base64 of a LONG_ARRAY block: int name length, "LONG_ARRAY", int count, null flag
    byte, then little-endian longs = the bounds for short decimals);
  - source: one statement text with bind ranges (`KEY >= :1 AND KEY <= :2`), N executions, total rows = table rows
    (no repeated full read);
  - overlap: stage task firstStartTime/lastEndTime; span of all scans << sum of scan durations;
  - checksums equal, for every governance profile (row filters still apply per branch).
- Results here (same engine): D3 4.29 s single read -> 2.85 s (N = 4) vs 2.02 s lake copy; live-read cost 2.27 ->
  0.83 s; most of the gain at N = 2. Source load: Oracle 73% of one core at N = 1, 156% at N = 4, 187% at N = 8
  (Oracle Free's 2-thread cap); host 101% at N = 8, statements queueing (elapsed >> CPU in V$SQL).
- Recommendation: size N to the source's spare capacity, not the warehouse; off-peak or against a read replica.

## Recommendation order for production (as agreed in the report)
1. Push filters down to the source.
2. Parallel range reads where the source can take the load.
3. Read replicas.
4. Per-source connection limits.
5. Materialise hot source tables into Iceberg for the largest reads (the lake copy removes the live read; on it Trino
   matched tuned Impala). Keep engines in the same region as the sources.
- Small source reads (MySQL 50k-90k rows in 0.21 s) gain nothing from splitting; say so rather than measuring it.
