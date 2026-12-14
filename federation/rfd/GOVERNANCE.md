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
- Trino's `hive` catalog is authorised by the **Hive** Ranger service (`cm_hive`). The `iceberg`,
  `oracle` and `mysql` catalogs are authorised by `cm_trino` (catalog, schema, table and column
  access; measured 2026-12-14 as `federal02`, whose `iceberg` reads were denied until a `cm_trino`
  grant existed). An earlier version of this file said `iceberg` used `cm_hive`; that was wrong.
  Tag masks still reach Trino's `iceberg` catalog: `cm_tag` is the tag service of both.
- `cm_trino` holds only its 13 default policies (`trino` user and the Ranger admins group).

## 1. Tags on the lake tables (five reused, one new)

| Column | Reused tag | Existing policy that now applies | Effect for the analyst (federal01, federal02) |
|---|---|---|---|
| `customer_dim.email` | `PII_HASH` | PII_HASH | hashed (Hive/Impala and Trino) |
| `customer_dim.full_name` | `PII_HASH` | PII_HASH | hashed |
| `customer_dim.credit_card` | `dp_creditcard` (status accepted) | dp_creditcard | first 4 digits shown |
| `customer_dim.mobile` | `PII_LAST_4` | PII_LAST_4 | last 4 digits shown |
| `customer_dim.onboard_date` | `PII_YEAR` | PII_YEAR | year only in Impala/Hive; **full date in Trino** (finding below) |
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
  the existing tag policies: `federal01`, `federal02` and `federal07` get `MASK_NULL` in both
  Hive/Impala and Trino; `rsingh` gets `MASK_NONE`.
- Effect: the analyst sees NULL amounts, so spend sums on the dashboards are empty for the analyst.
  Counts, channels and failure rates stay visible.
  - A softer mask (amounts rounded to the nearest 1,000) is a one-line change to a CUSTOM mask, if
    the analyst should still see totals.
- The tag is on the base table only. The Executive pre-aggregate `agg_zone_category_monthly` is a
  separate table and is not tagged.

  The analyst reads its amounts in clear; untag-free options are a `cm_hive` column mask on it or
  dropping it from the analyst's grants.

## 2. New: rsingh-rfd-* Ranger policies (source systems and the analyst's access)

Oracle and MySQL tables are not in Atlas, so no tag can reach them. Eleven policies in
`federation/rfd/ranger/*.json` (each file names its service), applied by
`federation/rfd/ranger/apply_policies.py`:
- dry run by default; `--apply` creates or updates;
- `--remove` deletes the masks and row filters only (the access grants stay, so the analyst can
  still log in for a "before" run); `--remove-all` deletes every `rsingh-rfd-*` policy.

Applied on Ravi's go on 2026-12-13 at about 04:00 UTC; row filter changed to `'US'` at about 04:15
UTC (the RFD's literal test). Access grants 7-11 added 2026-12-14 04:09-04:19 UTC, when `federal02`
logged in for the first time.

| # | Policy | Service | Type | Resource | Rule (analyst = federal01, federal02) |
|---|---|---|---|---|---|
| 1 | rsingh-rfd-analyst-use-catalogs | cm_trino | access | catalogs oracle, mysql, iceberg | use, show |
| 2 | rsingh-rfd-analyst-use-fed-demo | cm_trino | access | oracle/mysql . fed_demo | use, show |
| 3 | rsingh-rfd-analyst-select-sources | cm_trino | access | customer_profile, merchant_master | select (read-only) |
| 4 | rsingh-rfd-mask-oracle-email | cm_trino | mask | oracle customer_profile.email | MASK_HASH |
| 5 | rsingh-rfd-mask-oracle-credit-card | cm_trino | mask | oracle customer_profile.credit_card | MASK_SHOW_LAST_4 |
| 6 | rsingh-rfd-rowfilter-oracle-country | cm_trino | row filter | oracle customer_profile | `country_of_residence = 'US'` |
| 7 | rsingh-rfd-analyst-impersonate-self | cm_trino | access | trinouser federal01, federal02 | impersonate (themselves only) |
| 8 | rsingh-rfd-analyst-execute-queries | cm_trino | access | queryid `20*` | execute |
| 9 | rsingh-rfd-analyst-select-lake | cm_hive | access | rsingh_spend_anl_fed . * . * | select (Impala/Hive) |
| 10 | rsingh-rfd-analyst-use-lake-schema | cm_trino | access | iceberg . rsingh_spend_anl_fed | use, show |
| 11 | rsingh-rfd-analyst-select-lake-tables | cm_trino | access | iceberg . rsingh_spend_anl_fed . * . * | select, show |

Why 7-11: a CDP user with a workload password still cannot run a Trino query here. In turn, Trino
refused `federal02` with "cannot become user", "Cannot execute query", "Cannot access catalog
iceberg" and "Cannot select from columns", and Impala with "does not have privileges to execute
SELECT". The shared defaults grant these to `federal11`/`federal12` by name; they were not edited.
Policy 8 uses `20*`, not `*`: Ranger allows one policy per resource and the default `all - queryid`
holds `*`. Trino query ids start with the date (`20261214_...`), so `20*` matches every query.

## 3. The four shared PII tag policies now include federal02 (Ravi's decision, 2026-12-14)

`PII_HASH`, `PII_LAST_4`, `PII_YEAR` and `dp_creditcard` named `federal01` and `federal07` only. A
PoC copy is not possible (Ranger: one masking policy per tag, error 3010). On Ravi's go,
`federal02` was added at 04:20 UTC to each masking item that already names `federal01` (10 items in
4 policies); nothing else was changed. These policies are used by other projects too.

    .venv/bin/python federation/rfd/governance/shared_tag_policies.py plan | add | remove

The policies as they were are saved in `evidence/rfd2b/shared_tag_policies_backup_20261214T042048Z.json`
(`remove` undoes the change).

## 4. Views: SECURITY INVOKER (fixed 2026-12-14)

The dashboard views (`federation/rfd/rfd_views.sql`) were Trino's default, `SECURITY DEFINER`:
they read their sources as their owner (`rsingh`). Measured as `federal02` through
`v_customer_spend_360` on 31-Dec-2026: all 6 countries, clear email and card, real amounts. Ranger
did not apply to the reader. All four views were recreated `SECURITY INVOKER`; the same query then
gave the analyst US only (15,825 customers), hashed email, last-4 card and NULL amounts, and the
manager the same result as before (6 countries, clear). All 22 dashboard visuals passed afterwards
(`evidence/rfd2b/rfd_cdv_load_times_invoker_*.json`).

The Executive pre-aggregate `agg_zone_category_monthly` is a table, not a view: an analyst with
select on it reads amounts in clear (see section 1).

## Test profiles

`analyst_a` and `manager_b` do not exist in this environment. **Analyst A = `federal02`** (named by
Ravi; workload password in `.env` as `FED_ANALYST_WORKLOAD_PASSWORD`). `federal01` gets the same
policies but its password is not available. **Manager B = `rsingh`** (clear values, all rows).

## The test (same query, both users, before and after)

Script: `federation/rfd/governance/masking_test.py before|after`. It runs the same queries as each
profile:
- `customer_dim` through Trino and Impala (the reused tag policies);
- `txn_fact.amount_inr` through Trino and Impala (the new `RFD_FINANCIAL` tag);
- Oracle `customer_profile` through Trino (the cm_trino masks and row filter), for six customers
  including customer 51, the first US resident, plus a row count per country.

**Method:** "before" ran with policies 4-6 removed (`apply_policies.py --remove`, 04:21 UTC),
"after" with them applied (`--apply`, 04:23 UTC), each after 80 s for Ranger to sync. The tags and
the access grants stay on throughout, so the lake masking is the same in both runs.

| Run (UTC) | Profile | Lake `customer_dim` | `txn_fact.amount_inr` | Oracle `customer_profile` (Trino) | Oracle rows by country |
|---|---|---|---|---|---|
| before, 2026-12-14 04:22 | manager (`rsingh`) | clear on Trino and Impala | clear (353.27, 173.82, ...) | clear, 6 of 6 customers | 6 countries (IN 1,915,132; US 25,579; ...) |
| after, 2026-12-14 04:24 | manager (`rsingh`) | unchanged | unchanged | unchanged | unchanged |
| before, 2026-12-14 04:22 | analyst (`federal02`) | name, email hashed; mobile `+xx-xxxxxx4416`; card `4012xxxxxxxxxxxx`; onboard year only on Impala, **full date on Trino** | NULL on Trino and Impala | clear, 6 of 6 customers | 6 countries |
| after, 2026-12-14 04:24 | analyst (`federal02`) | unchanged | unchanged | **customer 51 only (US); email SHA-256 hash; card `XXXXXXXXXXXX8427`** | **US 25,579 only** |

Between the runs, only the analyst's two Oracle results changed. The manager's results are identical,
apart from timings.

Evidence: `evidence/rfd2b/governance_{before,after}_20261214_*.json` (file names in local time, IST;
the UTC time is the `at` field inside). The 2026-12-13 manager-only runs are kept beside them.

### Findings

- **`PII_YEAR` does not mask in Trino.** Its Trino item is `trino:CUSTOM` with
  `TRUNC({col}, 'YYYY')`, a Hive expression. Trino returned the full date (2017-12-24), while Impala
  returned 2017-01-01. A Trino expression such as `date_trunc('year', {col})` would fix it. That is
  a change to a shared policy, so it was not made: Ravi's decision.
- **Hashes differ by engine:** Trino's `MASK_HASH` gives a 16-byte base64 value, and Impala's a
  64-hex SHA-256. Both hide the value, but they cannot be joined across engines.
- **Oracle `full_name` is clear for the analyst.** The RFD asks for email and card masks only. Lake
  `full_name` is hashed by `PII_HASH`.

## 5. The analyst view of the Governance dashboard

"RFD PoC - Governance (analyst)" (`dataviz/build_rfd_dashboards.py --analyst`):
- the same three visuals as "RFD PoC - Governance";
- its own dataset "RFD PoC - Customer spend 360 (analyst)" (same view);
- its own CDV connection `rsingh-rfd-poc-trino-analyst`, which logs in as `federal02`.

Through CDV, 2026-12-14:

| Visual | Manager (`rsingh-rfd-poc-trino`) | Analyst (`rsingh-rfd-poc-trino-analyst`) |
|---|---|---|
| Customers with spend on 31-Dec-2026 | 1,248,869 | 15,825 (US only) |
| Spend by residence | RESIDENT, NRI with amounts | NRI, amount empty (NULL) |
| Top 20 Kerala customers | clear email and card | hashed email, card `XXXXXXXXXXXX0441`, all US |

The CDV import's compatibility check fails on the analyst connection (HTTP 500), so the file is
imported through the manager connection and the dataset is then moved to the analyst one (`repoint`
in the script). Evidence: `evidence/rfd2b/rfd_cdv_governance_analyst_*.json`.
