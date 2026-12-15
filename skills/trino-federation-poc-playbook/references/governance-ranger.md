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
