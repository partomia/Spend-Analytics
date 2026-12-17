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

## 1. Tags on the lake tables (four reused; two taken off on 2026-12-14)

| Column | Reused tag | Existing policy that now applies | Effect for the analyst (federal01, federal02) |
|---|---|---|---|
| `customer_dim.email` | `PII_HASH` | PII_HASH | hashed (Hive/Impala and Trino) |
| `customer_dim.full_name` | `PII_HASH` | PII_HASH | hashed |
| `customer_dim.credit_card` | `dp_creditcard` (status accepted) | dp_creditcard | first 4 digits shown |
| `customer_dim.mobile` | `PII_LAST_4` | PII_LAST_4 | last 4 digits shown |
| `customer_dim.onboard_date` | ~~`PII_YEAR`~~ removed 2026-12-14 | **PoC policy `rsingh-rfd-mask-onboard-year` (cm_hive)** | year only in Trino, Impala and Hive (section 6) |
| `txn_fact.amount_inr` | ~~`RFD_FINANCIAL`~~ removed 2026-12-14 | (policy deleted) | clear (section 6) |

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

**`RFD_FINANCIAL` (2026-12-13 to 2026-12-14, removed).** A new tag on `txn_fact.amount_inr`, with
the cm_tag policy `rsingh-rfd-mask-financial` (`governance/tag_policy_financial.json`): `MASK_NULL`
for the analysts in Hive/Impala and Trino. It made the analyst's D3 useless (spend all NULL, every
customer in one tier) and the analyst's dashboard empty, so on Ravi's decision the tag, the policy
and the classification were removed on 2026-12-14 at 06:10 UTC (`apply_tags.py remove`). Rollback:
`evidence/rfd2b/tags_removed_rollback_20261214T061010Z.json`; `apply_tags.py newtag` and `tag`
recreate it.

## 2. New: rsingh-rfd-* Ranger policies (source systems and the analyst's access)

Oracle and MySQL tables are not in Atlas, so no tag can reach them. Seventeen policies in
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
| 1 | rsingh-rfd-analyst-use-catalogs | cm_trino | access | catalogs oracle, mysql, iceberg, hive (hive added 2026-12-17) | use, show |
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
| 12 | rsingh-rfd-mask-onboard-year | **cm_hive** | mask | rsingh_spend_anl_fed . customer_dim . onboard_date | CUSTOM `CAST(concat(CAST(year({col}) AS varchar(4)), '-01-01') AS date)` (section 6) |
| 13 | rsingh-rfd-rowfilter-lake-customer | cm_hive | row filter | rsingh_spend_anl_fed . customer_dim | `country_of_residence = 'US'` (Impala, Hive) |
| 14 | rsingh-rfd-rowfilter-lake-customer-trino | cm_trino | row filter | hive, iceberg . rsingh_spend_anl_fed . customer_dim | `country_of_residence = 'US'` (Trino) |
| 15 | rsingh-rfd-analyst-use-hive-default | cm_trino | access | hive . default | use, show (no table access) |
| 16 | rsingh-rfd-analyst-information-schema | cm_trino | access | hive, iceberg, oracle, mysql . information_schema . * . * | select, show (metadata only) |
| 17 | rsingh-rfd-analyst-hive-metadata-read | cm_hive | access | global, rsingh_spend_anl_fed, default . * . * | read (Trino's ShowSchemas / ShowTables checks) |

Why 7-11: a CDP user with a workload password still cannot run a Trino query here. In turn, Trino
refused `federal02` with "cannot become user", "Cannot execute query", "Cannot access catalog
iceberg" and "Cannot select from columns", and Impala with "does not have privileges to execute
SELECT". The shared defaults grant these to `federal11`/`federal12` by name; they were not edited.
Policy 8 uses `20*`, not `*`: Ranger allows one policy per resource and the default `all - queryid`
holds `*`. Trino query ids start with the date (`20261214_...`), so `20*` matches every query.

Why `hive` in 1 and policy 15 (Ravi's go, 2026-12-17 about 06:08 UTC): Hue's Trino editor opens every
run with `USE "hive"."default"`. Without access to the `hive` catalog, Hue sent `USE "default"`
for `federal02` and every query failed with `MISSING_CATALOG_NAME` before the SQL was sent. The grant
is use/show only. Checked as `federal02` after the change: the `USE` succeeds, `SHOW CATALOGS` lists
hive, iceberg, mysql, oracle; `crm_interactions` is still denied; Oracle and lake masks and the US row
filter are unchanged. Reading the lake tables through the `hive` catalog fails anyway (they are
Iceberg tables: `UNSUPPORTED_TABLE_TYPE`).

Why 16 and 17 (same day, about 06:17-06:19 UTC): Hue then listed the catalogs but failed on
`SHOW SCHEMAS FROM <catalog>`, so it still fell back to `USE "default"`. The Ranger audit showed two
checks. For oracle and mysql, cm_trino wanted `select` on `information_schema.schemata` (policy 16).
For hive and iceberg, Trino checks **cm_hive** with action `read` at database level: `ShowSchemas` on
the resource `global`, and `ShowTables` on the database (policy 17). `rsingh` passes both through the
Ranger admin group in the shared `all - ...` policies. After 16 and 17, `federal02` lists
`iceberg`: information_schema, rsingh_spend_anl_fed (and its tables); `oracle`/`mysql`: fed_demo; the
masks, the US row filter and the `crm_interactions` denial were re-checked and are unchanged.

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
| before, 2026-12-14 04:22 | analyst (`federal02`) | name, email hashed; mobile `+xx-xxxxxx4416`; card `4012xxxxxxxxxxxx`; onboard year only on Impala, **full date on Trino** (stale; see Findings) | NULL on Trino and Impala | clear, 6 of 6 customers | 6 countries |
| after, 2026-12-14 04:24 | analyst (`federal02`) | unchanged | unchanged | **customer 51 only (US); email SHA-256 hash; card `XXXXXXXXXXXX8427`** | **US 25,579 only** |

Between the runs, only the analyst's two Oracle results changed. The manager's results are identical,
apart from timings.

Evidence: `evidence/rfd2b/governance_{before,after}_20261214_*.json` (file names in local time, IST;
the UTC time is the `at` field inside). The 2026-12-13 manager-only runs are kept beside them.

### Findings

- **`PII_YEAR` fails in Trino (corrected 2026-12-14).** The policy (id 186) was created by `rsingh`
  on 2026-09-30 ("PII_YEAR IndianBank"). Results:
  - **Trino:** the analyst's queries that read `onboard_date` through the `iceberg` catalog fail
    with "Invalid column mask ... Function 'trunc' not registered". The 04:22 "full date" reading
    above was taken before Trino had synced the policy.
  - **Impala:** the analyst gets the year only (2017-01-01).
  - **Manager:** the full date on both engines.

  **Cause:** for the `iceberg` catalog, Trino applies the policy's `hive:select` item,
  `TRUNC({col}, 'YYYY')`, which is Hive syntax. Measured: with only the Trino item changed to
  `date_trunc('year', {col})` (05:26 UTC), the error was the same.
  - The change was rolled back at 05:29 from
    `evidence/rfd2b/pii_year_rollback_20261214T052615Z.json`
    (`governance/pii_year_trino.py apply | rollback`).
  - Tests: `evidence/rfd2b/pii_year_test_*.json`.

  **A fix that works on all three engines:** `CAST(concat(CAST(year({col}) AS varchar(4)), '-01-01') AS date)`.
  - Read-only, as the manager, it gave 2017-01-01 on Trino, Impala and Hive
    (`evidence/rfd2b/pii_year_candidate_*.json`).
  - Using it means changing the Hive item too, which other projects use. Ravi decided not to change
    the shared policy; the PoC's column uses its own policy instead (section 6).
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
| Spend by residence | RESIDENT, NRI with amounts | NRI only, 1,406.5 lakh (amounts visible since 2026-12-14 06:10) |
| Top 20 Kerala customers | clear email and card | hashed email, card `XXXXXXXXXXXX8788`, all US, spend shown |

The CDV import's compatibility check fails on the analyst connection (HTTP 500), so the file is
imported through the manager connection and the dataset is then moved to the analyst one (`repoint`
in the script). A re-import added a second dataset and dashboard of the same name; `repoint` now
moves every dataset of that name, and the older duplicate (dashboard 464, dataset 82) was deleted.
Evidence: `evidence/rfd2b/rfd_cdv_governance_analyst_20261214_114844.json`.

## 6. onboard_date and amounts after the 2026-12-14 changes (Ravi's decisions)

**onboard_date.**
- The `PII_YEAR` tag is off this column only. The shared `PII_YEAR` policy is unchanged.
- Its replacement is one PoC policy, `rsingh-rfd-mask-onboard-year`, with an expression that is
  valid in all three engines (`ranger/12_mask_onboard_year.json`).
- It is a **cm_hive** policy, not cm_trino. Measured at 06:12-06:14 UTC:
  - a cm_trino mask alone masked Trino, but left Impala showing the full date;
  - a cm_trino mask plus a cm_hive mask failed in Trino with "Multiple masks for the same column
    found". Trino's `iceberg` catalog applies cm_hive masks as well.
- Result at 06:16 UTC (`evidence/rfd2b/onboard_year_test_20261214T061629Z.json`):
  - analyst: year only on Trino and Impala (2017-01-01);
  - manager: the full date on Trino, Impala and Hive (2017-12-24).

**Amounts (RFD_FINANCIAL removed).** D3 as each profile at 06:17 UTC
(`evidence/rfd2b/d3_by_user_20261214T061709Z.json`):

| Profile | Engine | Rows | Customers | Spend 90 d (INR) |
|---|---|---:|---:|---:|
| manager | Trino (federated) | 316 | 1,591,359 | 139,966,112,066 |
| analyst | Trino (federated) | 51 | 21,810 (US only, NRI) | 5,016,719,993 |
| analyst | Impala (lake copy of the customer master) | 316 | 1,591,359 | 139,966,112,066 |

**Row-filter gap closed (2026-12-14 06:27 UTC, Ravi: UC6 is in scope).** The Oracle row filter did not
reach the lake copy, `customer_dim`; through Impala the analyst saw every customer (the last row
above). Two PoC row filters, `country_of_residence = 'US'` for the analysts, now cover it:
`rsingh-rfd-rowfilter-lake-customer` (cm_hive: Impala, Hive) and
`rsingh-rfd-rowfilter-lake-customer-trino` (cm_trino: Trino's hive and iceberg catalogs). D3 at
06:31 UTC (`evidence/rfd2b/d3_by_user_20261214T063123Z.json`):

| Profile | Trino federated (Oracle) | Trino, lake copy | Impala, lake copy | Hive, lake copy |
|---|---|---|---|---|
| analyst | 51 rows, 21,810 customers | 51 rows, 21,810 | 51 rows, 21,810 | 51 rows, 21,810 |
| manager | 316 rows, 1,591,359 | 316, 1,591,359 | 316, 1,591,359 | 316, 1,591,359 |

Every engine and source gives the analyst the same US-only answer (spend 5,016,719,993 on each), and
the manager is unchanged (139,966,112,066).

**Why the analyst sees 21,810 customers in D3 but 15,825 on the Governance dashboard.** Both are
correct US-only counts; they answer different questions. Reproduced as the manager with an explicit
`country_of_residence = 'US'` (`evidence/rfd2b/analyst_counts_reconcile_*.json`):

| Count | Table | Window | Transactions counted | US customers |
|---|---|---|---|---:|
| D3 | `txn_fact` + customer master | 90 days ending `max(txn_date)` = 31-Dec-2026 | `status = 'SUCCESS'`, `zone = 'South'` (where the transaction happened), the 5 D3 categories | 21,810 |
| Governance KPI | `v_customer_spend_360` | 31-Dec-2026 only | any status, zone and category | 15,825 |
| For scale | customer master | - | - | 25,579 US customers in all (every one active in the 90 days) |
