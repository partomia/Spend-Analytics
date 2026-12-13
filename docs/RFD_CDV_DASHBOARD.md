# RFD PoC dashboards (Cloudera Data Visualization over Trino)

Four dashboards in the CDV instance `IndianBank-Spend-analytics` (8.1.4), workspace **RFD PoC**:
`RFD PoC - Executive`, `RFD PoC - Customer tiering`, `RFD PoC - Operations`, `RFD PoC - Governance`.
Spend's dashboard and connection are not touched.

## How it is built

- **Connection** `rsingh-rfd-poc-trino` (CDV type "Cloudera Data Warehouse Trino", `trino:cdw-trino`): the
  federal-trino-1 VW on port 443, TLS (`SOCK: ssl`), LDAP/basic auth (`AUTH: ldap`), as the workload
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
| Governance | Customers with spend on 31-Dec-2026 (row filter: analyst sees IN only) | 2.2 | 2.3 | 0.8 | 1 |
| Governance | Spend on 31-Dec-2026 by residence (INR lakh) | 3.1 | 3.3 | 0.8 | 2 |
| Governance | Top 20 customers, Kerala, 31-Dec-2026: masked vs clear PII | 2.8 | 2.5 | 0.8 | 20 |

Reading the numbers:
- Tiering, Governance and the outage visuals load in 2-10 s even when federated with Oracle
  (and MySQL for the 360 view).
- The Executive visuals aggregate up to 2B rows (17-53 s warm on 2 workers). The 36-month trend and
  the ATM decline read all 36 months by design. The first load (up to 209 s) also included Trino's
  file cache filling from S3.
- Once loaded, CDV's result cache serves a repeat view in 0.8 s.
- Not done, but available if a sub-second Executive dashboard is needed: back `v_zone_category_monthly`
  with a Trino materialized view (at most 36 months x 42 states x 16 categories x 6 channels = 145,152 rows instead of 2B). That is a pre-aggregate, and would be
  labelled as one.

## Governance dashboard (analyst vs manager)

The Governance dashboard reads `v_customer_spend_360`, whose PII comes from Oracle. Opened through
`rsingh-rfd-poc-trino` (the manager profile, `rsingh`) it shows clear values and all residences. The
analyst view needs a second connection as `federal01` once the `cm_trino` policies are applied and that
user's password is available (see `federation/rfd/GOVERNANCE.md`). It is not built yet.
