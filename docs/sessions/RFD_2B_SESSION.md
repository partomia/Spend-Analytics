# RFD PoC build: 2B-row analytical table, governance reuse, CDV dashboards, VW sizing

For Claude Code, at the repo root of partomia/Spend-Analytics, branch demo/trino-federation.
Read first:
- federation/README.md and docs/sessions/TRINO_RFD_SESSION.md. This session replaces that
  file's Phase 1 step 1 (the replicated spend_event_1b) and its Phase 2 benchmark sizing;
- the requirement table D1-D7 below;
- every governance artifact in the repo (step 0.3);
- dataviz/ and docs/CDV_DASHBOARD.md (the CDV build scripts and knowledge).

Requirements this session must satisfy (from the bank's RFD):
- D1 Source A holds 1B+ rows in Parquet/ORC, queryable by Hive, Impala and Trino.
- D3 Federated join Hive + Oracle: WITH, CASE WHEN, GROUP BY, region/category filters,
  rolling window.
- D4 Heavy query: SUM, AVG, window functions (PARTITION BY), deep multi-way joins.
- D5 The same SQL, unchanged, via the federation platform, against direct execution;
  the target is 10x.
- D6 Per-query memory and CPU, and per-user consumption.
- D7 REST API on the D4/D5 query (done later, in TRINO_RFD_SESSION Phase 3).
Scope: four sources only (Hive/Iceberg, Oracle, MySQL). No other databases.

## Rules

- Secrets come from .env only, never printed; passwords via env/stdin. Use
  set -o pipefail on any filtered command and report real exit codes.
- Never touch Spend or sub-ledger tables, jobs, DAGs or CAI projects. New objects only in:
  - Iceberg/Hive database rsingh_spend_anl_fed;
  - CDE jobs named rsingh-spend-anl-fed-*;
  - MySQL fed_demo and Oracle FED_DEMO;
  - new CDV dashboards whose names start "RFD PoC".
- CDE and Spark runs stay outside 19:45-02:15 UTC (the nightly runs). Trino, Hive and
  Impala queries are fine at any time.
- EC2 host: keep at least 15% disk free. Oracle (Free): stay under 11.5 GB of user data.
- Smallest unit first: 1% of the data, then 10%, then full. Stop at every STOP with
  measured numbers.
- Virtual warehouse resizing is allowed (Ravi has permission), but do it only after
  showing the plan at a STOP, and record every size change and its time in
  federation/rfd/SIZING.md, so the change can be reverted after the PoC.

## Step 0 - Discovery and sizing (read-only, then STOP)

1. Current compute: for the CDW environment, list every Virtual Warehouse (Hive, Impala,
   Trino): type, t-shirt size or node count, autoscaling min/max, auto-suspend, and the
   Trino memory properties (query.max-memory, query.max-memory-per-node, spill). Use the
   cdp CLI or the CDW API with the credentials in .env. For CDE, the virtual cluster's
   CPU and memory quota, and how much the Spend and sub-ledger jobs use at peak.
2. Storage: the S3 bucket or prefix rsingh_spend_anl_fed will write to, with its free
   quota if any.
3. Governance reuse: search the repo for Ranger, Atlas, tags, classification, masking,
   row filter, policies, PII and governance (code, JSON, YAML, docs). List each artifact:
   - what it does (tag definitions, Atlas classifications, tag-based Ranger policies,
     resource policies, scripts that apply them);
   - which tables it covers;
   - how it is applied (REST API, CLI or by hand).
4. CDV reuse: read dataviz/build_dashboard.py, dataviz/spend_dashboards.json and
   docs/CDV_DASHBOARD.md. Report how dashboards are created (API, export/import JSON,
   manual), which data connection they use, and whether CDV in this environment can use a
   Trino data connection. Check the CDV connection types available; do not assume.
5. Propose the sizing plan as a table, per phase: generation (CDE), validation (Impala),
   benchmark (Hive, Impala, Trino), demo (Trino plus CDV), and idle after the PoC:
   - Fairness rule for the D5 benchmark: the direct engine and Trino run on comparable
     compute (the same node count and node type where possible), and every speed-up is
     reported with both sizes. A speed-up from a bigger warehouse is not a result.
   STOP: report steps 0.1-0.5 and wait for "go sizing" (and any changes Ravi makes to the
   plan).

## Step 1 - The data model (designed for business insight, not just volume)

Fact: iceberg.rsingh_spend_anl_fed.txn_fact, Iceberg v2 on Parquet (zstd), about
2,000,000,000 rows, 36 months (2024-01-01 to 2026-12-31). Partitioned by month(txn_date);
written sorted by (state, category) inside each partition; target data files of 256-512 MB.
It is the same Parquet the Hive, Impala and Trino warehouses all read (D1).

Columns: txn_id BIGINT, txn_ts TIMESTAMP, txn_date DATE, customer_id BIGINT,
account_id BIGINT, channel (UPI_P2M, UPI_P2P, CARD_POS, CARD_ECOM, ATM, NETBANKING),
product (DEBIT_CARD, CREDIT_CARD, UPI, NETBANKING), merchant_id BIGINT, mcc, category,
amount_inr DECIMAL(14,2), fee_inr DECIMAL(10,2), cashback_inr DECIMAL(10,2),
status (SUCCESS, FAILED, REVERSED), failure_reason, is_international BOOLEAN,
txn_country, state, city, city_tier, zone (North, South, East, West, Central,
North-East), device_type, hour_of_day, is_weekend, risk_score DOUBLE.

Dimensions (small, broadcast in Spark, and also placed in the source systems):
- customer_dim, 2,000,000 customers, in Iceberg AND loaded into Oracle
  FED_DEMO.CUSTOMER_PROFILE (about 1 GB; check the Oracle cap first):
  - customer_id, segment (MASS, AFFLUENT, NRI, SALARIED, SME, SENIOR), home_state, zone,
    age_band, income_band, kyc_level, onboard_date;
  - country_of_residence: IN; for NRI customers US, GB, AE, SG, CA;
  - email (synthetic, example.com) and credit_card (a 16-digit test number that passes
    Luhn, test BINs only), for the D-series masking demo;
  - support_tier.
- merchant_dim, about 50,000 merchants, in Iceberg and in MySQL fed_demo.merchant_master:
  merchant_id, name, category, mcc, city, state, is_online, acquirer.
- category_dim and geo_dim (state, city, tier, zone, lat, lon): Iceberg only.

Realism (so business questions give sensible answers): derive the generator's parameters
from the existing Spend data, read once, aggregated:
- the category mix by city tier and segment;
- per-category amount distributions (log-normal mean and sigma);
- channel mix by category;
- hour-of-day and day-of-week profiles;
- monthly seasonality, including festive spikes (Oct-Nov), and month-end salary effects.
Add:
- year-on-year growth of about 18% in UPI;
- a failure rate of 1-3%, by channel and hour;
- about 1.5% international for AFFLUENT and NRI customers;
- 2-3 planted business stories for the dashboards, for example:
  - a UPI failure spike in one state in one month;
  - a travel-category surge in the South zone in the festive season;
  - a fall in ATM usage over 36 months.
  Document the planted stories in federation/rfd/DATA_STORIES.md, so the demo can point
  at them.
The generator is deterministic: every value is a pure function of (seed, row id).

## Step 2 - Spark generation on CDE (1% -> 10% -> full)

1. cde/jobs/fed/generate_txn_fact.py (CDE Spark 3.5, Iceberg). Build from
   spark.range(N) with deterministic hashing; broadcast-join the small dims. Never collect
   to the driver. Write to Iceberg with a sorted write, with the dimensions written first.
2. A CDE job, rsingh-spend-anl-fed-generate, with --fraction 0.01 | 0.1 | 1.0 and
   --months-from/--months-to, so the full load can run in monthly batches. Each batch
   overwrites its own partitions (idempotent), and a failed batch is rerun alone.
3. Run 1% (about 20M rows): report runtime, executors, peak memory, output GB, file
   count and size. From that, project 10% and 100%. STOP if the projection for the full
   load is over 3 hours, or the storage over 200 GB.
4. Run 10% (about 200M), then the full 2B in monthly batches. Report each batch.
5. After the full load:
   - Iceberg rewrite_data_files only if files are under 128 MB on average;
   - Impala COMPUTE STATS;
   - Hive ANALYZE TABLE ... COMPUTE STATISTICS FOR COLUMNS;
   - Trino ANALYZE.
   Report the time each took.
6. Validation, on all three engines:
   - count(*) per month equals what was generated;
   - category shares within 2 points of the Spend-derived mix;
   - each planted story is visible with one SQL query.
   Report a table: engine, query, runtime, result.

## Step 3 - Governance: reuse first

From step 0.3:
1. If the repo has tag-based work (Atlas classifications plus Ranger tag policies):
   apply the same tags to the new tables' columns, without creating new tag definitions.
   PII (email, credit_card, and any mobile or name column) and FINANCIAL (amount_inr) as
   in the Spend project; the existing tag policies then apply to these tables by
   inheritance. Show that a tag policy already masks a column of txn_fact or customer_dim
   in Impala and Trino, with no new policy written.
2. Oracle and MySQL tables are not in Atlas, so tags cannot reach them. For those, write
   cm_trino resource policies (masking on email and credit_card, the country row filter,
   and RBAC for analyst_a and manager_b) as JSON in federation/rfd/ranger/, plus a script
   that applies them through the Ranger REST API. Ravi runs the script, or approves you
   running it. Never use his credentials without that go.
3. Write federation/rfd/GOVERNANCE.md: which controls come from reused tags, which from
   new resource policies, and why (Atlas coverage). Include the test: the same query as
   analyst_a and as manager_b, before and after, through Trino and Impala.

## Step 4 - CDV dashboards (new; reuse the scripts and knowledge)

Reuse the build approach in dataviz/ (the same scripted creation and JSON definitions);
never modify Spend's dashboards. Create new datasets and a new dashboard set named
"RFD PoC - ...":
1. Data connection: Trino if CDV supports it here (step 0.4), so the dashboards show
   federated data products. Otherwise use Impala on the Iceberg tables plus the Iceberg
   copies of the dims, and state that the federated view is shown through Tableau instead.
2. Data products (views) the dashboards use, created in iceberg.rsingh_spend_anl_fed:
   - v_customer_spend_360: txn_fact + Oracle customer_profile + MySQL merchant_master,
     through Trino;
   - v_zone_category_monthly and v_failure_heatmap: Iceberg only, through Impala or Trino.
3. Dashboards:
   - Executive: spend trend over 36 months, YoY growth by channel, zone x category
     heat map, the top states;
   - Customer tiering: PLATINUM, GOLD and SILVER from the D3 CASE logic, by segment and
     zone, plus NRI by country;
   - Operations: failure rate by channel, hour and state (the planted UPI spike), and
     the ATM decline;
   - Governance: one visual shown as analyst_a and as manager_b (masked versus clear),
     for D-series RBAC.
   Every visual filters on a date range in its query (no unbounded scans of the 2B table).
   Report each visual's load time.
4. Export the definitions to dataviz/rfd_dashboards.json, plus a short
   docs/RFD_CDV_DASHBOARD.md.

## Step 5 - D3, D4, D5, D6 queries and the benchmark

1. federation/rfd/d3_federated.sql: txn_fact (Hive engine path, or Iceberg via the hive
   catalog) joined with oracle customer_profile. It has WITH, CASE WHEN tiering, GROUP BY,
   zone and category filters, and a rolling 90-day window from max(txn_date).
2. federation/rfd/d4_heavy.sql: SUM, AVG, window functions (rank, moving average over
   PARTITION BY), and a 5-way join (txn_fact, customer_dim, merchant_dim, category_dim,
   geo_dim). ANSI SQL that runs UNCHANGED on Hive, Impala and Trino; check before
   timing.
3. Benchmark (after the sizing go). Each run 3 times, cold then warm; report the median:
   - direct: Hive VW and Impala VW on the Iceberg tables;
   - via the federation platform: Trino on the same tables (cold, then warm with the
     Trino file cache);
   - optional acceleration: a Trino materialized view or pre-aggregate for D4, reported
     separately and labelled as such.
   For every run, record:
   - wall time, data scanned, CPU time and peak memory (Trino query stats, the Impala
     profile, Hive/Tez counters);
   - the warehouse sizes at the time.
   Write federation/rfd/BENCHMARK.md: a comparison table, speed-up factors against Hive
   direct and against Impala direct, and a plain statement of whether 10x was reached and
   under which conditions.
4. D6: per-query memory and CPU, and per-user consumption for the test users (from
   Trino's system.runtime.queries or its query history, and from Impala/Hive query
   history). federation/rfd/d6_consumption.sql plus a sample output.

## Done when

- txn_fact (about 2B rows) and its dims exist, with stats, validated on all three
  engines.
- Governance reuse is shown (or reported as not possible, with the reason).
- The new CDV dashboards work, with their load times.
- D3-D6 have SQL, measured results and BENCHMARK.md.
- federation/rfd/SIZING.md records every warehouse size change, and the plan to revert
  after the PoC.
Update federation/rfd/README.md (RFD item -> asset -> how to run -> measured result).
Commit and push demo/trino-federation. Stop.
