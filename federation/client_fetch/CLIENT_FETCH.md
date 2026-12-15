# Trino client fetch benchmark

A separate study: how fast a JDBC client fetches 1,000,000 rows from Trino, for comparison with Snowflake's published
"1 million rows, about 1 second" JDBC figure. It measures **driver and transfer speed, not query compute**: the
query is a plain `SELECT *` of a fixed table, and Trino spends about 0.39 CPU s on it.

Measured 2026-12-15 (run `20261215T071157Z`). Evidence: `client_fetch_20261215T071157Z.json`,
`table_bench_fetch_1m.json`. Scripts: `FetchBench.java` (the Java harness), `run_fetch.py` (the CAI job),
`launch.py` (upload, run, collect; no timing on the laptop).

## Results (1 cold + 5 warm runs per setting; fetch = execute to last row, warm median with min-max)

| Client | Driver | Protocol used | Encoding | Rows | Columns | Bytes/row | Cold start s | Fetch median s (min-max) | Rows/s | MB/s | Trino server time s | Client CPU | Settings |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---|---|
| CAI job, same region | Simba Trino JDBC 2.1.8.1007 | direct | json (direct protocol) | 1,000,000 | 14 | 132 | 1.54 | 7.20 (7.14-7.36) | 138,836 | 18.3 | 7.14 | 34% of one core (4.2% of the host) | EnableSpooling=0, fetch size not set (driver default) |
| CAI job, same region | Simba Trino JDBC 2.1.8.1007 | direct | json (direct protocol) | 1,000,000 | 14 | 132 | 1.19 | 7.09 (7.00-7.20) | 141,081 | 18.6 | 7.03 | 35% of one core (4.4% of the host) | EnableSpooling=0, setFetchSize(10000) |
| CAI job, same region | Simba Trino JDBC 2.1.8.1007 | direct | json (direct protocol) | 1,000,000 | 14 | 132 | 1.21 | 7.03 (7.01-7.28) | 142,317 | 18.8 | 6.99 | 35% of one core (4.3% of the host) | EnableSpooling=0, setFetchSize(100000) |
| CAI job, same region | Simba Trino JDBC 2.1.8.1007 | direct | json (direct protocol) | 1,000,000 | 14 | 132 | 1.22 | 7.14 (7.02-7.35) | 140,008 | 18.5 | 7.10 | 34% of one core (4.2% of the host) | EnableSpooling=1 (encodings advertised: json+zstd, json+lz4, json) |
| - | open-source Trino JDBC (reference) | - | - | - | - | - | - | - | - | - | - | - | not run: no open-source Trino JDBC jar on the machine; nothing downloaded |

- Every one of the 24 timed runs returned exactly 1,000,000 rows and the checksum `sum(amount_inr)` =
  2760238633.32.
- **Cold start** = open the connection to the first row, in the JVM's first run (TLS, login, query start).
  Warm runs: about 0.6 s to the first row.
- **Bytes/row and MB/s** use the row width as text (the values' text length plus one separator per column:
  132 bytes, 132 MB for 1M rows). Trino reports its own output size as
  149 MB, so per its measure the rate is about 21 MB/s.
- **Trino server time** = the query's elapsed time (median): queued under 1 ms, analysis about
  0.07 s, planning 3 ms, execution 7.3 s with 0.39 CPU s. The
  execution time is the time the rows take to stream out. Trino reports 0 s blocked on the client for these
  queries, so that metric does not separate the transfer here.

## Effect of each setting

- **Fetch size** (`Statement.setFetchSize`; the Simba guide documents no fetch-size or page-size connection
  property): accepted (the driver reports 10,000 and 100,000 back) but **no measurable effect**: medians
  7.03-7.20 s across all settings, inside the run-to-run range.
- **Spooling protocol**: **not enabled on the server**; enabling it needs a warehouse configuration change, not done
  here. A read-only check (a small SELECT advertising json+zstd, json+lz4 and json) was answered with inline rows.
  With `EnableSpooling=1` the driver advertised the encodings (its log: "Spooling protocol enabled ...
  PreferredEncodings=json+zstd,json+lz4,json") and fell back to the direct protocol without an error: its full
  debug log (539 MB) has 0 mentions of a segment. So the
  `EnableSpooling=1` row is the **direct protocol**, not a spooling result, and `SpoolingPreferredEncoding` /
  `SpoolingMaxOutOfOrderSegments` were not tested (they only apply once the server spools).
- No session property was set.

## Environment

- **Trino:** trino-vw, Trino 481 (Cloudera build 0.481.1.2026.0.24.0-37); 1 coordinator and 10 workers
  (r5d.4xlarge, 16 vCPU each, 160 worker vCPU); data cache on as configured; no configuration changed.
- **Client host:** a CAI job in the PoC project, same environment and region as the warehouse
  (Standard 2026.08.1-b5 runtime, Python 3.11.15); request 4 vCPU /
  16 GB; the JVM sees 8 vCPU and 15.9 GB
  (the node: 32 vCPU, 129 GB).
- **Java:** openjdk version "1.8.0_452", the runtime's own JRE (from its Hadoop CLI add-on; it has no javac). The harness was
  compiled for Java 8 (`javac --release 8`) on the laptop and uploaded with its source. No JDK was installed.
- **Driver:** Simba Trino JDBC 2.1.8.1007 (`com.simba.trino.jdbc42.Driver`, TrinoJDBC42.jar, the Cloudera
  download), uploaded to the CAI project under `drivers/` (5,749,364 bytes, sha256
  `fb9ad5c669232e94...`, equal to the local file). EULA-licensed: not in git (`drivers/` is ignored).
- **URL:** `jdbc:trino://<host>:443;AuthenticationType=LDAP Authentication;SSLTrustStorePath=<JRE cacerts>;
  SSLTrustStorePwd=changeit;Catalog=iceberg;Schema=poc_lake` with UID / PWD as connection properties (from `.env`,
  never printed). `SSL=1` together with LDAP is refused by this driver ("SSL value is not valid for given
  AuthenticationType"); with LDAP and a TrustStore the connection is TLS.
- **Table:** `iceberg.poc_lake.bench_fetch_1m`, 1,000,000 rows, created once from the transactions table
  (`the transactions table WHERE txn_date = DATE '2026-06-15' LIMIT 1000000`); 14 columns:
  txn_id bigint, txn_ts timestamp(6) with time zone, txn_date date, customer_id bigint, merchant_id bigint, mcc integer, channel varchar, category varchar, amount_inr decimal(14,2), fee_inr decimal(10,2), status varchar, is_international boolean, city varchar, risk_score double. Stored as 2 Iceberg files, 16 MB.

## N parallel connections (client-side split; measured 2026-12-15, run `20261215T072704Z`)

The table split into N disjoint slices on `mod(txn_id, N) = i`, one connection and one query per slice, all
connections opened first and the slices started together (same CAI job, Simba driver, direct protocol,
`EnableSpooling=0`). Wall time = from the start to the last slice's last row. 1 cold + 5 warm per N; every run
returned exactly 1,000,000 rows in total and the same checksum (2760238633.32). Evidence:
`client_fetch_parallel_20261215T072704Z.json`.

| Setting | Driver | Protocol | Encoding | Rows (per slice) | Cold wall s | Wall median s (min-max) | Rows/s | MB/s | Per-stream MB/s | Client CPU | Coordinator CPU |
|---|---|---|---|---|---:|---:|---:|---:|---:|---|---|
| 1 connection (single query, above) | Simba Trino JDBC 2.1.8.1007 | direct | json | 1,000,000 | 7.62 | 7.20 | 138,836 | 18.3 | 18.3 | 34% of one core | not sampled |
| 4 parallel connections (not a single-query result) | Simba Trino JDBC 2.1.8.1007 | direct | json | 1,000,000 (249,712 + 250,464 + 249,734 + 250,090) | 2.80 | 2.22 (2.14-2.28) | 450,477 | 59.4 | 15.1 | 154% of one core (19% of the host) | 17% avg, 23% peak of 16 processors |
| 8 parallel connections (not a single-query result) | Simba Trino JDBC 2.1.8.1007 | direct | json | 1,000,000 (124,808 + 125,636 + 125,039 + 125,024 + 124,904 + 124,828 + 124,695 + 125,066) | 2.13 | 1.47 (1.43-1.53) | 678,480 | 89.5 | 11.6 | 232% of one core (29% of the host) | 29% avg, 40% peak of 16 processors |
| 16 parallel connections (not a single-query result; run `20261215T073224Z`) | Simba Trino JDBC 2.1.8.1007 | direct | json | 1,000,000 (16 slices of 61,995-62,890) | 2.08 | 1.55 (1.19-1.63) | 645,842 | 85.2 | 5.5 | 452% of one core (56% of the host) | 36% avg, 60% peak of 16 processors |

- **N = 16 is slower than N = 8** (median 1.55 s against 1.47 s), so no larger N was run. Each stream fell to
  5.5 MB/s while the client used 452% of one core, more than the job's 4-vCPU request
  (inferred: the client host becomes the limit beyond 8 connections). Every N = 16 run returned exactly 1,000,000 rows
  and the same checksum. Evidence: `client_fetch_parallel_20261215T073224Z.json`.
- MB/s use the row width as text (132 bytes/row), as above. Per-stream MB/s = each slice's
  bytes over its own fetch time (median over the slices of the warm runs).
- **Coordinator CPU** from its `/v1/status` (process CPU load, sampled every 0.5 s during each run; the coordinator
  has 16 processors). It grows with the number of streams: every result row passes through the
  coordinator in the direct protocol.
- Aggregate throughput rose 3.2x with 4 connections and 4.9x with 8, while each
  stream ran at 15 and 12 MB/s (one connection: 18 MB/s). So a single
  connection, not the coordinator's capacity, limits the single-query rate here (inferred: the direct protocol is one
  sequential HTTP stream per query).
- This is N queries on N connections, the way a client can parallelise today without server changes; it is not the
  speed of one query. With 8 connections the 1M rows arrived in 1.47 s, against Snowflake's published
  0.96-1.12 s for one fetch (conditions unknown).

## Spooling (server-side; not enabled, not configured here)

- The spooling protocol is a server-side feature: workers write the result as compressed segments to object storage
  and the client downloads them in parallel, so a large result no longer flows through the coordinator as one
  stream. Trino's documentation positions it as the way to speed up large result sets. On trino-vw it is **not
  enabled** (read-only check above), and nothing was configured here.
- What the warehouse exposes (`describe-vw-config`, read-only, 2026-12-15): the coordinator has 26 configuration
  blocks (the worker 17), among them `trino-config-properties` (config.properties, editable key-value pairs; today
  19 keys on the coordinator, 11 on the worker, none `protocol.spooling.*`). There is **no
  `spooling-manager.properties` block** (the file that names the spooling manager, its storage location and its S3
  settings). So `protocol.spooling.enabled` and `protocol.spooling.shared-secret-key` look addable as custom
  properties in config.properties, but the spooling manager itself cannot be configured through the exposed blocks:
  enabling spooling would need Cloudera to support that file (or an equivalent) on the VW. Not tested, nothing
  changed; note that Trino refuses to start on a property it does not use, so such a change belongs with Cloudera.

## Comparison with Snowflake

| | Rows | Fetch s | Rows/s | MB/s | Conditions |
|---|---:|---:|---:|---:|---|
| Snowflake (published) | 1,000,000 | 0.96-1.12 | about 0.9-1.0 million | unknown | not stated in the source: row width, columns, warehouse size, result format, result cache |
| Trino, Simba JDBC, direct protocol, one connection (this study) | 1,000,000 | 7.03-7.20 | about 139,000-142,000 | about 18-19 (text width) | 14 columns, 132 bytes/row as text, result cache: none (Trino has none), client in the same region |
| Trino, Simba JDBC, direct protocol, 8 parallel connections (this study; not one query) | 1,000,000 | 1.43-1.53 | about 678,000 | about 90 (text width) | as above; 8 queries on 8 connections |

Source of the Snowflake figure: a Snowflake graphic ("1 million rows. About 1 second. JDBC fetch time:
0.96-1.12 seconds", Universal Core driver benchmarks). Its conditions are not given, so the comparison is on
rows/s only, with **conditions unknown**: on these numbers Snowflake's figure is about
7x the rows/s measured here.

**Reading (inferred, not measured):** neither side is CPU-bound: Trino used about 0.39 CPU s and the
client about 35% of one core. With the direct protocol every row passes through the
coordinator, which pages the result to the client over HTTP as JSON in one sequential stream; that stream rate is the
limit seen here. Trino's spooling protocol (workers write compressed result segments to object storage, the client
downloads them in parallel) is the mechanism meant to remove it; it is not enabled on this warehouse, so its
effect is not measured.

## Caveats

- One client host, one table shape, one time of day; 5 warm runs per setting.
- The open-source Trino JDBC driver was not run (no jar available; nothing downloaded).
- The parallel rows are N queries on N connections; the client splits the table on a numeric key it knows.
- The study table and the results table are on the post-PoC clean-up list.
