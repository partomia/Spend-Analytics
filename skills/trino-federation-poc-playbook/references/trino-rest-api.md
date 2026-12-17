# Trino as an API, and data products on it

Measured on CDW Trino 481 (2026-12-17) with plain HTTP calls (python requests, no Trino library), as a Ranger admin
("manager") and a governed analyst. Evidence pattern: one capture script per study that records every request
(SQL, headers without the login), every state, columns, first rows and errors into one JSON, then a report builder.

## Choosing the API shape (ask "whose identity must reach Ranger?")

| Option | Identity at Trino/Ranger | Interface | When |
|---|---|---|---|
| Trino REST (native) | the caller, or the end user via `X-Trino-User` impersonation | SQL over HTTP | default answer: no extra component; data products = views |
| Thin REST gateway (FastAPI) | the caller (Basic forwarded) | REST resources, GET/PUT/POST/DELETE | customer wants resource URLs / OpenAPI; optional facade |
| CAI model API | one service user | fixed POST | one fixed query hosted on CAI; caller identity lost |

Customers may not accept a custom gateway ("I won't be able to use it"): lead with the native API and present the
gateway only as an optional facade. Keep both reports separate.

## Protocol facts (verified)

- `POST /v1/statement` (body = SQL) returns id, infoUri, nextUri, `stats.state` QUEUED - never rows. `GET nextUri` until
  absent; columns and data pages arrive on the way. `SELECT current_user` took 1 POST + 4 GETs.
- `DELETE nextUri` cancels (HTTP 204); `/v1/query/{id}` then shows FAILED / USER_CANCELED.
- `GET /v1/query` and `/v1/query/{id}`: a non-admin sees only its own queries (403 on others); admins see all. Use
  `/v1/query` to spot `WAITING_FOR_RESOURCES` (workers scaled to zero; 148 s cold start seen) before blaming a client.
- `/v1/info` and `/v1/info/state` need no login.
- Query errors are HTTP 200 + error object (errorName, errorCode, errorType, errorLocation); login errors are HTTP 401.
- JSON types: bigint/double as numbers, decimal (Oracle NUMBER) as strings (no precision loss), timestamps as strings.
- The protocol is stateless; the client carries session state: `X-Trino-Added-Prepare` after PREPARE (send it back as
  `X-Trino-Prepared-Statement: name=<urlencoded SQL>` on EXECUTE), `X-Trino-Set-Catalog/Schema` after USE.
- `X-Trino-Source`, `X-Trino-Client-Tags`, `X-Trino-Client-Info` show on `/v1/query/{id}` (usage tracking per app).
- `X-Trino-Session` is governed: Ranger refused the analyst `query_max_run_time` (PERMISSION_DENIED); the admin's
  1 s limit stopped a query with EXCEEDED_TIME_LIMIT.
- Impersonation: login as a principal allowed by a Ranger impersonation policy, set `X-Trino-User` to the end user ->
  the end user's masks apply. The reverse ("Principal X cannot become user Y") is refused.
- Paging: 200,000 rows x 14 columns = 21 data pages, 25 calls, 29 MB JSON, 2.6 s from a laptop. Results stream through
  the coordinator; spooling not configured on CDW.
- curl: pass the login with `-K <(printf 'user = "%s:%s"\n' "$U" "$P")` so it is not on the command line.
  `EXPLAIN` does not accept bind parameters ("Incorrect number of parameters"); `LIMIT ?` works.

## Data products natively

- A product = a `SECURITY INVOKER` view in a product schema (the PoC's views already were; check with
  `SHOW CREATE VIEW`). Invoker views run with the reader's rights, so Ranger masks/row filters on the base tables apply
  per consumer, also inside federated joins. A DEFINER view would leak the owner's rights.
- Contract and discovery through the same API: `SHOW TABLES`, `information_schema.columns`, `SHOW CREATE VIEW`
  (shows the COMMENT). Non-admins cannot read the `system` catalog (`system.metadata.table_comments` -> Access Denied).
- Lifecycle over the API: `CREATE OR REPLACE VIEW ... SECURITY INVOKER` (v1, v2), `COMMENT ON VIEW`, `DROP VIEW`; the
  analyst's CREATE was refused. New views in a schema whose Ranger policy covers `table *` are readable without a Ranger
  change. Test lifecycle on a throwaway view in the PoC's own lake schema, drop it, and confirm it is gone.
- Gaps of the native API: no resource URLs, no API keys/quotas (put the bank's API gateway in front, Trino resource
  groups), pages instead of one response, JWT/OAuth only if the warehouse is configured (not tested).

## Gateway lessons (if a facade is wanted)

See `cai-model-api.md` ("Three ways to expose federated data") for the FastAPI gateway: bind `:name` -> typed `?`,
SELECT/WITH-only guard, validate PUT with `SELECT * FROM (<sql>) LIMIT 0`, map "Invalid credentials" -> 401 before
"Access Denied" -> 403, async POST -> 202 + Location with in-memory state, only the submitter sees its query.
Run captures on a different port (8089) than the user's demo gateway (8088); "address already in use" means one is
already running.

## Safe test design

- Write tests only where the PoC owns the data: refusal of writes tested with `CREATE TABLE` in the lake schema as the
  analyst (with a cleanup step if it ever succeeds), never DML against Oracle/MySQL sources.
- Warm up once before a capture and record it separately; state "workers warm" in the caveats.
- After the run, grep the evidence and the built report for every `.env` secret value and for "Authorization": zero hits.
