# JDBC client fetch benchmark (driver and transfer speed)

## Setup
- Fixed test table created once (e.g. 1,000,000 rows, 14 mixed-type columns via CTAS ... LIMIT); record columns,
  types, rows, bytes per row (text width), stored size and a checksum column (sum of one numeric column).
- Client in the same region (a CAI job), never the laptop for headline numbers (a laptop fetch was 2x slower).
- Harness in Java: count rows and sum the checksum column only; measure open-connection-to-first-row (cold start, the
  JVM's first run) and execute-to-last-row; process CPU via OperatingSystemMXBean; 1 cold + 5 warm per setting.
- Server side per run: find the query by a tag comment in the SQL (system.runtime.queries), then /v1/query/<id>.

## Simba Trino JDBC (Cloudera-shipped, 2.1.8)
- Class `com.simba.trino.jdbc42.Driver`; URL is semicolon style: `jdbc:trino://<host>:443;AuthenticationType=LDAP
  Authentication;SSLTrustStorePath=<JRE cacerts>;SSLTrustStorePwd=changeit;Catalog=...;Schema=...`, UID/PWD as
  properties. `SSL=1` together with LDAP is rejected ("SSL value is not valid for given AuthenticationType").
- No fetch-size/page-size property documented; `setFetchSize` is accepted but had no effect.
- `EnableSpooling=1` falls back silently when the server has no spooling. Record the protocol actually used: driver
  log (LogLevel=6, no "segment" lines = direct) plus the read-only server probe. Encoding/segment settings only
  matter once the server spools.
- EULA-licensed: keep the jar out of git (ignore `drivers/`), verify uploads by size and sha256.

## Results pattern (direct protocol)
- One query: ~7.1 s for 1M rows (~140k rows/s, ~18 MB/s text width); Trino used ~0.4 CPU s; client ~34% of one core.
  The single sequential stream through the coordinator is the limit (inferred).
- N parallel connections on disjoint slices (mod(key, N) = i): N = 4 2.22 s, N = 8 1.47 s (~678k rows/s, ~90 MB/s),
  N = 16 slower (client CPU-bound). Label "N queries on disjoint slices, not one query". Coordinator CPU grows with N.
- Spooling (server-side) is the fix for single-query large results; on CDW it needs a spooling-manager config the
  warehouse does not expose.
- Comparisons with vendor figures (e.g. "1M rows in ~1 s"): list the vendor's conditions or "not stated"; no parity
  claim. State the MB/s basis (text width vs Trino output size).
