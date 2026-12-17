# Governance across engines (Ranger)

## Policy design that worked
- PoC-scoped resource policies (prefix them, e.g. `poc-rfd-*`) in cm_trino and cm_hive: access, masks, row filters;
  plus reused tag policies (PII_HASH, PII_LAST_4, credit card) by adding the analyst user to them rather than copying.
- Trino applies cm_hive masks to the iceberg catalog: a Hive-only mask expression can fail in Trino. Use a
  cross-engine expression for the PoC column (e.g. year-only date) instead of changing a shared policy.
- Row filter example: analyst sees country = 'US' only, on the Oracle catalog and on the lake copy.

## Traps
- Trino views default to SECURITY DEFINER: the analyst saw clear data through dashboard views. Recreate views
  SECURITY INVOKER so the caller's policies apply.
- Policies take ~60-80 s to propagate; wait before re-testing after apply/remove.
- Masked values must still pass checksum logic per profile (compare analyst vs analyst, manager vs manager).

## Test matrix (store as evidence)
- Same query as manager and analyst, before and after the policies: rows, first email/card shown, countries.
- D3 per profile on every engine/path (Trino federated, Trino lake, Impala lake, Hive lake): manager 316 rows, analyst
  51 rows with equal checksums across paths.
- RBAC: a table outside the grant -> PERMISSION_DENIED; inside -> rows.
- Write a pass/fail list per check (15 checks here) after any warehouse change; a new warehouse must pass it before use.

## Identity through an API
- A model/API that logs in to Trino as one service user applies that user's policies, not the caller's. Production
  design: a least-privilege service user, or per-caller impersonation (an impersonation policy can be prepared).

## A non-admin user in Hue on Trino (needs more than JDBC)
A user who can query over JDBC can still fail every Hue run, because Hue runs metadata calls first and
admins pass them silently through the Ranger admin group in the shared `all - ...` policies. Before
the demo, sign in to Hue as the test user and run `SELECT current_user` (a reused browser SSO session
quietly runs as the admin). Then grant, metadata only:
- cm_trino `use, show` on the `hive` catalog and `hive.default`: Hue opens with `USE "hive"."default"`;
  without it Hue sends `USE "default"` and every run fails with `MISSING_CATALOG_NAME`.
- cm_trino `select, show` on `<catalog>.information_schema.*.*` for each catalog (`SHOW SCHEMAS` reads
  `information_schema.schemata`).
- cm_hive `read` on databases `global` (ShowSchemas) and the lake schema (ShowTables): Trino's hive and
  iceberg catalogs check cm_hive at database level with action read, and `select` does not satisfy it.
Diagnose with Trino `system.runtime.queries` (what Hue actually sent, per user) and the Ranger audit API
`/service/assets/accessAudit?requestUser=<u>&accessResult=0` (service, resource and action denied).
Re-check masks, row filters and deliberate denials after each grant. Hue also sends the whole editor
buffer as one statement when statements lack `;` (SYNTAX_ERROR). Worked example: GOVERNANCE.md
policies 15-17 in this PoC.
