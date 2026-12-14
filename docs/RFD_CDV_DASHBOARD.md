# RFD PoC dashboards (Cloudera Data Visualization over Trino)

Four dashboards in the CDV instance `IndianBank-Spend-analytics` (8.1.4), workspace **RFD PoC**:
`RFD PoC - Executive`, `RFD PoC - Customer tiering`, `RFD PoC - Operations`, `RFD PoC - Governance`.
Spend's dashboard and connection are not touched.

## How it is built

- **Connection** `rsingh-rfd-poc-trino` (CDV type "Cloudera Data Warehouse Trino", `trino:cdw-trino`): the
  federal-trino VW (since 2026-12-14; federal-trino-1 before) on port 443, TLS (`SOCK: ssl`), LDAP/basic auth (`AUTH: ldap`), as the workload
  user. CDV supports Trino here (GA since CDV 8.1.0), so the dashboards show federated data products
  directly; no Tableau fallback was needed. The parameter keys were read from the CDV 8.1 frontend
  (the public docs do not list them); the first attempt with guessed keys failed the import's
  compatibility check.
- **Data products** (Trino views, `federation/rfd/rfd_views.sql`, in `iceberg.rsingh_spend_anl_fed`):

  | View | Sources | Grain |
  |---|---|---|
  | `v_zone_category_monthly` | Iceberg txn_fact + category_dim | month x zone x state x category x channel |
  | `v_failure_heatmap` | Iceberg txn_fact | month x channel x hour x state |
  | `v_customer_spend_360` | Iceberg txn_fact + **Oracle** customer_profile + **MySQL** merchant_master | transaction |
  | `v_customer_tier_90d` | Iceberg txn_fact + **Oracle** customer_profile | customer (D3 tiering, rolling 90 days) |

  Plus one **pre-aggregate table** (not a view): `agg_zone_category_monthly`, the same columns and
  grain as `v_zone_category_monthly`, 42,335 rows instead of 2B. The dataset "RFD PoC - Zone
  category monthly" reads it since 2026-12-13 (see "Executive pre-aggregate" below).

  `v_customer_tier_90d` is an addition to the three views the session names: a tier count needs two
  aggregation levels (per customer, then per tier), which a single CDV visual cannot express.
- **Dashboards as code**: `dataviz/build_rfd_dashboards.py` reuses `dataviz/build_dashboard.py` (same
  record builders, export format, migration import and workspace move). Export:
  `dataviz/rfd_dashboards.json` (4 datasets, 22 visuals, 4 dashboards).
- **Date ranges**: every visual filters `month_start` or `txn_date` in its own query; the tiering
  visuals use the view's fixed 90-day window. Nothing scans the 2B table unbounded.
- **Visual types**: KPI, bars, lines and tables (the types the reused builder supports). The zone x
  category "heat map" is a zone x category grid shown as a table.

    .venv/bin/python dataviz/build_rfd_dashboards.py --views    # (re)create the Trino views
    .venv/bin/python dataviz/build_rfd_dashboards.py            # export file + import + workspace
    .venv/bin/python dataviz/build_rfd_dashboards.py --verify   # every visual through CDV, timed

## Load times (measured 2026-12-12 22:05-22:20 UTC, each visual's query through the CDV Data API)

Trino VW: 1 coordinator + 2 workers (r5d.4xlarge). Three passes: the first after the views were
created, then with CDV's result cache on (10-minute retention), then with that cache switched off so
every query went to Trino again (Trino's file cache warm).

| Dashboard | Visual | First load s | Warm s (Trino, CDV cache off) | Cached s (CDV cache) | Rows |
|---|---|---:|---:|---:|---:|
| Executive | Spend 2026 (INR crore) | 208.9 | 20.6 | 0.8 | 1 |
| Executive | Transactions 2026 (millions) | 30.1 | 17.5 | 0.8 | 1 |
| Executive | Spend growth 2026 vs 2025 (%) | 107.2 | 37.6 | 0.8 | 1 |
| Executive | Monthly spend by channel, 36 months (INR crore) | 54.1 | 52.8 | 0.8 | 216 |
| Executive | YoY spend growth by channel, 2026 vs 2025 (%) | 37.9 | 37.8 | 0.8 | 6 |
| Executive | Top 10 states by spend, 2026 (INR crore) | 20.7 | 20.7 | 0.8 | 10 |
| Executive | Zone x category spend, 2026 (INR crore; heat-map grid as a table) | 20.6 | 21.1 | 0.8 | 96 |
| Customer tiering | PLATINUM customers | 3.2 | 7.1 | 0.8 | 1 |
| Customer tiering | GOLD customers | 3.0 | 3.1 | 0.8 | 1 |
| Customer tiering | NRI customers active in 90 days | 3.8 | 3.9 | 0.8 | 1 |
| Customer tiering | Customers by tier and segment | 4.4 | 4.3 | 0.8 | 18 |
| Customer tiering | Customers by tier and home zone | 4.3 | 4.2 | 0.8 | 18 |
| Customer tiering | NRI customers by country of residence and tier | 4.2 | 4.1 | 0.8 | 15 |
| Customer tiering | Average 90-day spend by tier and segment (INR) | 4.3 | 4.6 | 0.8 | 18 |
| Operations | Failure rate by channel, 2026 (%) | 9.4 | 9.3 | 0.8 | 6 |
| Operations | Failure rate by hour of day and channel, 2026 (%) | 9.5 | 9.5 | 0.8 | 144 |
| Operations | UPI failure rate by state, Aug-2025 (%): the outage | 1.8 | 1.8 | 0.8 | 10 |
| Operations | UPI failure rate, Maharashtra vs all states, 2025 (%) | 6.2 | 6.3 | 0.8 | 12 |
| Operations | ATM share of transactions, 36 months (%): the decline | 44.3 | 44.0 | 0.8 | 36 |
| Governance | Customers with spend on 31-Dec-2026 (row filter: analyst sees US only) | 2.2 | 2.3 | 0.8 | 1 |
| Governance | Spend on 31-Dec-2026 by residence (INR lakh) | 3.1 | 3.3 | 0.8 | 2 |
| Governance | Top 20 customers, Kerala, 31-Dec-2026: masked vs clear PII | 2.8 | 2.5 | 0.8 | 20 |

Reading the numbers:
- Tiering, Governance and the outage visuals load in 2-10 s even when federated with Oracle
  (and MySQL for the 360 view).
- The Executive visuals aggregate up to 2B rows (17-53 s warm on 2 workers). The 36-month trend and
  the ATM decline read all 36 months by design. The first load (up to 209 s) also included Trino's
  file cache filling from S3.
- Once loaded, CDV's result cache serves a repeat view in 0.8 s.
- The Executive numbers above are from before the pre-aggregate; see the next section for after.

## Executive pre-aggregate (2026-12-13)

**What:** the dataset "RFD PoC - Zone category monthly" (all 7 Executive visuals, and the ATM-share
visual on Operations) now reads the Iceberg table `rsingh_spend_anl_fed.agg_zone_category_monthly`
instead of the view.
- **It is a pre-aggregate, not the engine.** It is only as fresh as its last refresh.
- It covers zone x category x month and the channel YoY: it keeps the view's full grain (month x
  zone x state x category x channel) and its columns, so no visual changed.

**Refresh:** CDE job `rsingh-spend-anl-fed-agg-refresh` (`cde/jobs/fed/refresh_exec_agg.py`).
- Scheduled daily at 06:00 UTC, outside the nightly window (Spend 21:00, sub-ledger 01:00).
- It compares the current snapshot ids of `txn_fact` and `category_dim` with those stored on the
  table (`rfd.source_snapshots`), and skips when nothing changed. Measured: the skip run took
  seconds without reading the fact table.
- A real rebuild took 79.9 s of Spark time (run 1719, 12 executors; 2.5 min with start-up).
  `--force` rebuilds regardless.
- **Equivalence:** the table and the view return the same 42,335 rows, 2,000,000,002 transactions,
  1,949,317,681 successful, 42,687,062 failed, and INR 6,609,147,243,038 of spend.

**Before and after** (each visual's query through the CDV Data API, 2026-12-13, Trino at 1
coordinator + 2 workers; log files in `federation/rfd/evidence/rfd2b/rfd_cdv_load_times_{before,after}_*.json`):

| Visual | Before s (view over 2B rows) | After s (pre-aggregate) |
|---|---:|---:|
| Executive: Spend 2026 (INR crore) | 24.7 | 1.1 |
| Executive: Transactions 2026 (millions) | 18.9 | 1.3 |
| Executive: Spend growth 2026 vs 2025 (%) | 39.5 | 4.0 |
| Executive: Monthly spend by channel, 36 months | 54.9 | 3.1 |
| Executive: YoY spend growth by channel | 40.6 | 1.0 |
| Executive: Top 10 states by spend, 2026 | 21.5 | 1.1 |
| Executive: Zone x category spend, 2026 | 21.0 | 1.3 |
| Operations: ATM share of transactions, 36 months | 45.9 | 4.3 |

- **Every Executive visual loads in under 5 s on first load (1.0-4.0 s).** The new table means new
  query text, so these are Trino runs, not CDV cache hits.
- Each "after" query ran once, so this is a first load, not the median of several runs.
- The other four Operations visuals came back at 0.8 s in the after pass. Their queries did not
  change, so CDV's result cache served them; they are not part of this comparison.
- The CDV cache (`CACHE` on the connection) remains a second layer: a repeat view in 0.8 s.

## Governance dashboard (analyst vs manager)

The Governance dashboard reads `v_customer_spend_360`, whose PII comes from Oracle. It exists twice:
- "RFD PoC - Governance" over `rsingh-rfd-poc-trino` (the manager, `rsingh`): clear values, all
  residences, 1,248,869 customers on 31-Dec-2026.
- "RFD PoC - Governance (analyst)" over `rsingh-rfd-poc-trino-analyst` (the analyst, `federal02`;
  `build_rfd_dashboards.py --analyst`): 15,825 customers (US only), hashed email, card showing the
  last 4, spend empty (NULL amounts).

The views are `SECURITY INVOKER` since 2026-12-14. Before that (Trino's default, DEFINER), the
analyst saw everything through them. Details: `federation/rfd/GOVERNANCE.md` sections 4 and 5.
