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

## 1. Tags on the lake tables (five reused, one new)

| Column | Reused tag | Existing policy that now applies | Effect for the analyst (federal01) |
|---|---|---|---|
| `customer_dim.email` | `PII_HASH` | PII_HASH | hashed (Hive/Impala and Trino) |
| `customer_dim.full_name` | `PII_HASH` | PII_HASH | hashed |
| `customer_dim.credit_card` | `dp_creditcard` (status accepted) | dp_creditcard | first 4 digits shown |
| `customer_dim.mobile` | `PII_LAST_4` | PII_LAST_4 | last 4 digits shown |
| `customer_dim.onboard_date` | `PII_YEAR` | PII_YEAR | year only |
| `txn_fact.amount_inr` | **`RFD_FINANCIAL` (new)** | **rsingh-rfd-mask-financial (new)** | NULL (Hive/Impala and Trino) |

Applied by `federation/rfd/governance/apply_tags.py tag` (Atlas REST, workload user). Ranger tagsync
carried the five reused tags into the `cm_hive` tag store (resource ids 595-599) within a minute, and
`RFD_FINANCIAL` (resource id 600) within 90 s on 2026-12-13.

**The gap this had to bridge: Atlas does not register Iceberg tables here.** Measured: an Iceberg
table created by Impala, by Hive or by Spark on CDE never appeared (2+ minutes), while a Parquet table
appeared in under 10 s; Spend's own Iceberg tables are not in Atlas either. Ranger matches tags by
resource path (database/table/column), not by format, so the PoC registers its own tables:

    .venv/bin/python federation/rfd/governance/register_atlas.py plan       # what is missing
    .venv/bin/python federation/rfd/governance/register_atlas.py register   # create what is missing
    .venv/bin/python federation/rfd/governance/register_atlas.py register --table txn_fact

- It creates `hive_table` / `hive_column` entities with the hook's own types and qualified names
  (`rsingh_spend_anl_fed.<table>.<column>@cm`), reading the column list live from Trino (`DESCRIBE`).
- **Rerunnable:** a table already in Atlas is kept, and only the columns it lacks (added since) are
  created. Nothing is changed or deleted. Rerun after a schema change, before tagging a new column.
  Rerun 2026-12-13: all five tables in Atlas, 0 entities to create.
- `apply_tags.py register` calls the same code. Undo of the tags: `apply_tags.py untag`.

**The one new tag: `RFD_FINANCIAL` on `txn_fact.amount_inr`** (added on Ravi's request, 2026-12-13).
Nothing reusable existed: the only financial classification, `MCC_SENSITIVE_FINANCIAL`, belongs to
another project, and its policy masks in Hive/Impala only, so it would hide amounts in Impala but not
in Trino.
- `apply_tags.py newtag` creates the Atlas classification and the cm_tag policy
  `rsingh-rfd-mask-financial` (`governance/tag_policy_financial.json`). It follows the pattern of
  the existing tag policies: `federal01` and `federal07` get `MASK_NULL` in both Hive/Impala and
  Trino; `rsingh` gets `MASK_NONE`.
- Effect: the analyst sees NULL amounts, so spend sums on the dashboards are empty for the analyst.
  Counts, channels and failure rates stay visible.
  - A softer mask (amounts rounded to the nearest 1,000) is a one-line change to a CUSTOM mask, if
    the analyst should still see totals.
- The tag is on the base table only. The Executive pre-aggregate `agg_zone_category_monthly` is a
  separate table and is not tagged.

## 2. New: cm_trino resource policies for the source systems (Oracle, MySQL)

Oracle and MySQL tables are not in Atlas, so no tag can reach them. Six policies in
`federation/rfd/ranger/*.json`, applied by `federation/rfd/ranger/apply_policies.py` (dry run by
default; `--apply` creates or updates; `--remove` deletes them). Applied on Ravi's go on
2026-12-13 at about 04:00 UTC; the row filter was changed to `'US'` at about 04:15 UTC (the RFD's
literal test):

| Policy | Type | Resource | Rule |
|---|---|---|---|
| rsingh-rfd-analyst-use-catalogs | access | oracle, mysql | analyst: use, show |
| rsingh-rfd-analyst-use-fed-demo | access | oracle/mysql . fed_demo | analyst: use, show |
| rsingh-rfd-analyst-select-sources | access | customer_profile, merchant_master | analyst: select (read-only) |
| rsingh-rfd-mask-oracle-email | mask | oracle customer_profile.email | analyst: MASK_HASH |
| rsingh-rfd-mask-oracle-credit-card | mask | oracle customer_profile.credit_card | analyst: MASK_SHOW_LAST_4 |
| rsingh-rfd-rowfilter-oracle-country | row filter | oracle customer_profile | analyst: `country_of_residence = 'US'` |

## Test profiles

`analyst_a` and `manager_b` do not exist in this environment. The existing test user `federal01`
(already the masked user of every reused tag policy) stands in for **Analyst A**; `rsingh` stands in
for **Manager B** (clear values, all rows).

## The test (same query, both users, before and after)

Script: `federation/rfd/governance/masking_test.py before|after`. It runs the same queries as each
profile:
- `customer_dim` through Trino and Impala (the reused tag policies);
- `txn_fact.amount_inr` through Trino and Impala (the new `RFD_FINANCIAL` tag);
- Oracle `customer_profile` through Trino (the new cm_trino policies), for six customers including
  customer 51, the first US resident, plus a row count per country.

**Before / after method:** "before" runs with the six cm_trino policies removed
(`apply_policies.py --remove`), "after" with them applied (`--apply`), about 75 s apart for Ranger to
sync. The tags stay on throughout, so the lake masking is the same in both runs.

| Run (UTC) | Profile | Lake `customer_dim` (Trino, Impala) | `txn_fact.amount_inr` (Trino, Impala) | Oracle `customer_profile` (Trino) | Oracle rows by country |
|---|---|---|---|---|---|
| before, 2026-12-13 04:20 | manager (`rsingh`) | clear: name, email, mobile, card, full onboard date; same on both | clear (353.27, 173.82, ...) on both | clear, 6 of 6 customers | 6 countries (IN 1,915,132; US 25,579; ...) |
| after, 2026-12-13 04:22 | manager (`rsingh`) | clear (unchanged) | clear (unchanged) | clear (unchanged) | 6 countries (unchanged) |
| before | analyst (`federal01`) | pending | pending | pending | pending |
| after | analyst (`federal01`) | pending | pending | pending | pending |

Evidence: `evidence/rfd2b/governance_{before,after}_20261213_*.json` (file names in local time, IST;
the UTC time is the `at` field inside).

**The analyst rows are blocked on credentials.**
- `federal01` does not share `rsingh`'s password: on 2026-12-13 Impala and Trino both returned
  HTTP 401 with it.
- Ravi then named **`federal02`** as the analyst (`FED_ANALYST_USER` / `FED_ANALYST_PASSWORD` in
  `.env`). At 05:55 UTC, Impala and Trino also returned HTTP 401 (`Invalid credentials`) for
  `federal02` with the password in `.env`. That user's CDP workload password is either not set or
  different. No further attempt was made.

**`federal02` and the reused tag policies.** The six cm_trino policies and `rsingh-rfd-mask-financial`
now name `federal02` as well as `federal01`. The five reused tag policies (`PII_HASH`, `PII_LAST_4`,
`PII_YEAR`, `dp_creditcard`) mask `federal01` and `federal07` by name, not by group, so they do not
cover `federal02`.
- A PoC copy of them is not possible: Ranger allows one masking policy per tag ("Another policy
  already exists for matching resource: policy-name=[PII_HASH]", HTTP 400).
- The options are:
  - add `federal02` to those four shared policies (a change to policies other projects use; Ravi's
    decision);
  - or run the test as `federal01`, which needs its password.
- Until then, `federal02` would see clear PII on `customer_dim`. It would still see masked email
  and card, US-only rows on Oracle, and NULL amounts.

Once the password works:
1. `apply_policies.py --remove`, wait 75 s, `masking_test.py before`;
2. `apply_policies.py --apply`, wait 75 s, `masking_test.py after`;
3. the analyst view of the Governance dashboard (CDV as the analyst).

Expected for the analyst:
- **Lake (tags, before and after):** hashed email and name, the last 4 digits of the mobile, the
  first 4 of the card, the onboard year only, and NULL amounts.
- **Oracle before:** clear values, all countries.
- **Oracle after:** email hashed, card showing the last 4 digits, and only `US` rows (customer 51 of
  the six; 25,579 by country).
- **Manager:** unchanged throughout.
