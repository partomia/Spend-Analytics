# RFD PoC governance: reuse first

Which controls protect the RFD PoC data, where each comes from, and why. Session:
`docs/sessions/RFD_2B_SESSION.md` step 3.

## What already existed (read 2026-12-12, nothing in this repo)

- Ranger tag service `cm_tag` (the tag service of both `cm_hive` and `cm_trino`): 26 tag-based
  masking policies. Those with Trino as well as Hive/Impala mask conditions: `PII_HASH` (hash),
  `PII_LAST_4` (show last 4), `PII_NULLIFY` (null), `PII_YEAR` (year only), `dp_creditcard`
  (show first 4), `dp_Passport_Detection`. They mask for the test users `federal01` and `federal07`;
  `rsingh` is MASK_NONE or not listed (sees clear values).
- Atlas classifications for all of these tags. No Spend column carried any tag.
- Trino's `hive` and `iceberg` catalogs are authorised by the **Hive** Ranger service (`cm_hive`,
  catalog property `ranger.service.name`), so a tag on a `cm_hive` column applies to Impala, Hive
  and Trino alike. The `oracle` and `mysql` catalogs are authorised by `cm_trino`.
- `cm_trino` holds only its 13 default policies (`trino` user and the Ranger admins group).

## 1. Reused: tags on the lake tables (no new tag, no new policy)

| Column | Reused tag | Existing policy that now applies | Effect for the analyst (federal01) |
|---|---|---|---|
| `customer_dim.email` | `PII_HASH` | PII_HASH | hashed (Hive/Impala and Trino) |
| `customer_dim.full_name` | `PII_HASH` | PII_HASH | hashed |
| `customer_dim.credit_card` | `dp_creditcard` (status accepted) | dp_creditcard | first 4 digits shown |
| `customer_dim.mobile` | `PII_LAST_4` | PII_LAST_4 | last 4 digits shown |
| `customer_dim.onboard_date` | `PII_YEAR` | PII_YEAR | year only |

Applied by `federation/rfd/governance/apply_tags.py` (Atlas REST, workload user). Ranger tagsync
carried all five into the `cm_hive` tag store (resource ids 595-599) within a minute.

**The gap this had to bridge:** Atlas here does not register Iceberg tables. Measured: an Iceberg
table created by Impala, by Hive or by Spark on CDE never appeared (2+ minutes), while a Parquet table
appeared in under 10 s; Spend's own Iceberg tables are not in Atlas either. Ranger matches tags by
resource path (database/table/column), not by format, so `apply_tags.py register` creates the
`hive_table` / `hive_column` entities for the five PoC Iceberg tables with the hook's own types and
qualified names (`rsingh_spend_anl_fed.<table>.<column>@cm`). Undo: `apply_tags.py untag`.

**Not tagged, with the reason:** `txn_fact.amount_inr` as FINANCIAL. No FINANCIAL classification
exists. The only financial one, `MCC_SENSITIVE_FINANCIAL`, belongs to another project, and its policy
masks in Hive/Impala only (MASK_NULL), so it would hide amounts in Impala but not in Trino. Creating
a new tag is outside "reuse"; it is listed as a follow-up.

## 2. New: cm_trino resource policies for the source systems (Oracle, MySQL)

Oracle and MySQL tables are not in Atlas, so no tag can reach them. Six policies in
`federation/rfd/ranger/*.json`, applied by `federation/rfd/ranger/apply_policies.py` (dry run by
default; `--apply` only with Ravi's go; `--remove` deletes them):

| Policy | Type | Resource | Rule |
|---|---|---|---|
| rsingh-rfd-analyst-use-catalogs | access | oracle, mysql | analyst: use, show |
| rsingh-rfd-analyst-use-fed-demo | access | oracle/mysql . fed_demo | analyst: use, show |
| rsingh-rfd-analyst-select-sources | access | customer_profile, merchant_master | analyst: select (read-only) |
| rsingh-rfd-mask-oracle-email | mask | oracle customer_profile.email | analyst: MASK_HASH |
| rsingh-rfd-mask-oracle-credit-card | mask | oracle customer_profile.credit_card | analyst: MASK_SHOW_LAST_4 |
| rsingh-rfd-rowfilter-oracle-country | row filter | oracle customer_profile | analyst: `country_of_residence = 'IN'` |

## Test profiles

`analyst_a` and `manager_b` do not exist in this environment. The existing test user `federal01`
(already the masked user of every reused tag policy) stands in for **Analyst A**; `rsingh` stands in
for **Manager B** (clear values, all rows).

## The test (same query, both users, before and after)

Script: `federation/rfd/governance/masking_test.py before|after`. It runs the same queries as each
profile: `customer_dim` through Trino and Impala (the reused tag policies), and Oracle
`customer_profile` through Trino (the new cm_trino policies), plus a row count per country.

| Run | Profile | Trino, lake `customer_dim` | Impala, lake `customer_dim` | Trino, Oracle `customer_profile` | Oracle rows by country |
|---|---|---|---|---|---|
| before (2026-12-12 22:23 UTC) | manager (`rsingh`) | clear: name, email, mobile, card, full onboard date | clear (same values) | clear | 6 countries (IN 1,915,132; US 25,579; ...) |
| before | analyst (`federal01`) | pending | pending | pending | pending |
| after `--apply` (2026-12-13 09:36 UTC) | manager (`rsingh`) | clear (unchanged) | clear (unchanged) | clear (unchanged) | 6 countries (unchanged) |
| after `--apply` | analyst (`federal01`) | pending | pending | pending | pending |

The six `rsingh-rfd-*` cm_trino policies were applied on Ravi's go on 2026-12-13 at about 09:34 UTC
(all HTTP 200; undo: `apply_policies.py --remove`). One item blocks the analyst rows. On 2026-12-13 the workload password of `rsingh` was tried for
`federal01` (on Ravi's word that they match): Impala and Trino both returned HTTP 401, so it differs.
Still needed:
`FED_ANALYST_USER` / `FED_ANALYST_PASSWORD` for `federal01` in `.env`. The script never prints them.

Expected once both are in place: the analyst sees hashed email and name, the last 4 digits of the
mobile, the first 4 of the card and the onboard year only on the lake (tags, before and after). On
Oracle the analyst sees clear values before `--apply`. After it, email is hashed, the card shows
the last 4 digits, and only `IN` rows come back. The manager is unchanged throughout.
