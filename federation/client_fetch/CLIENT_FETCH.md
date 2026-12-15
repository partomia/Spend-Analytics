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

## Comparison with Snowflake

| | Rows | Fetch s | Rows/s | MB/s | Conditions |
|---|---:|---:|---:|---:|---|
| Snowflake (published) | 1,000,000 | 0.96-1.12 | about 0.9-1.0 million | unknown | not stated in the source: row width, columns, warehouse size, result format, result cache |
| Trino, Simba JDBC, direct protocol (this study) | 1,000,000 | 7.03-7.20 | about 139,000-142,000 | about 18-19 (text width) | 14 columns, 132 bytes/row as text, result cache: none (Trino has none), client in the same region |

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
- The study table and the results table are on the post-PoC clean-up list.
