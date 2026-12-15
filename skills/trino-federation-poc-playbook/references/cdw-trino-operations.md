# CDW Trino / Impala / Hive operations

## CLI and APIs (read-only first)
- Warehouses: `cdp dw list-vws --cluster-id <env-id>`, `cdp dw describe-vw --cluster-id ... --vw-id ...`.
- Config: `cdp dw describe-vw-config` -> `config.applicationConfigs.{trino-coordinator,trino-worker,...}.configBlocks`
  (id, content.keyValues or content.text). Print key NAMES only; values can contain hosts and secrets.
- Connectors: `cdp dw list-connectors --cluster-id ...` (custom JDBC connectors hold only connector.name,
  connection-url, connection-user, connection-password).
- Trino coordinator: `/v1/status` (processors, processCpuLoad, systemCpuLoad, heap) for coordinator CPU sampling;
  `/v1/query/<id>` for queryStats (queued, analysis, planning, execution, elapsed, CPU, outputDataSize) and stages
  (plan JSON, operatorSummaries, tasks with firstStartTime / lastEndTime). Basic auth with the LDAP user.
- `SHOW SESSION LIKE '<catalog>.%'` lists what a connector can do per session (read-only capability check).

## Resizes and their traps
- Record the original (node count, autoscaling min/max groups, t-shirt size) in a sizing log before any change; revert
  after the block. A suspend/start applies some changes (Impala nodeCount); Impala was down ~10 min during one.
- "Accepted but not applied": a Trino `--node-count 3` and an autoscaling change returned OK but the worker count
  never changed. Verify with `system.runtime.nodes`, not the API's acceptance.

## The incident (learn from it)
- Trying to disable Trino's file-system cache by updating the iceberg connector config removed fs.cache.* keys while
  the VW template still rendered others. Trino refuses to start on a property nothing uses
  ("Configuration property 'fs.cache.directories' ... was not used") -> warehouse in Error.
- Recovery failed: restoring the connector did not help; suspend/start are refused in Error; rebuilds failed in their
  delete phase. Connector config ids are ignored on re-association (CDW applies the latest config). A diagnostic bundle
  (CDW UI) gave the root cause. The fix was a new warehouse; the damaged one was deleted by the owner.
- Rule since: session properties only; any warehouse, connector or catalog change is made by the platform owner in the
  UI; never "try something else" on a failing warehouse - stop and report the exact error.

## What CDW exposes for Trino (relevant to large results)
- Coordinator config blocks include trino-config-properties (config.properties key-values); there is no
  spooling-manager.properties block. `protocol.spooling.*` keys might be addable, but the spooling manager (storage
  location, S3 settings) cannot be configured through the exposed blocks -> spooling is a platform (Cloudera) item.
- Check spooling read-only: POST a small SELECT with header `X-Trino-Query-Data-Encoding: json+zstd,json+lz4,json`;
  inline `data` arrays = not enabled; a `data` object with `segments` = spooling.

## Hue and access
- CDW Hue signs in through Knox SSO; the Hue REST API rejects the workload password (401). Deliver saved queries as
  import files (see `hue-cdv.md`).
- Trino user tags: queries carry `source`; set it (e.g. the API's model name) so per-user consumption separates sources.
