# Trino federation RFD demo build (Data Federation Platform - Use cases, v2)

Branch: demo/trino-federation. Code under federation/rfd/. Read federation/README.md and
docs/sessions/TRINO_FED_SESSION.md first (the current federation setup).
Same rules as before:
- passwords via env/stdin only;
- set -o pipefail on filtered commands;
- never touch subl_* tables, CDE jobs, CAI sub-ledger jobs or the DAGs;
- Trino (CDW) and the EC2 host are outside the cluster-window rule;
- EC2 disk floor: keep at least 15% free; Oracle stays under 11.5 GB of user data.
Stop at every STOP. Report measured numbers only.

SCOPE (agreed with the bank): four sources only - Hive, Iceberg, Oracle, MySQL. No
MongoDB, Elasticsearch or other NoSQL. Do not install or configure any other database.

Data story for every use case: an Indian retail bank (synthetic).
- Source A (Hive, Parquet, 1B+ rows): card and UPI spend (the RFD's "massive data lake").
- Lakehouse (Iceberg): the same spend as Iceberg, plus the Spend and sub-ledger gold
  tables (used for acceleration and the data products).
- Source B (Oracle): customer master (with the sensitive columns) and the switch
  settlement.
- Source C (MySQL), the RFD's "other database": core banking transactions plus customer
  service interactions (free-text notes, for UC5).

## Phase 1 - Data for UC1, UC2 and UC6 (functional first)

1. Source A, 1B+ rows in Hive Parquet:
   - create hive.rsingh_spend_anl_fed.spend_event_1b (format PARQUET, partitioned by
     txn_month) through Trino CTAS from iceberg.rsingh_spend_anl_silver.spend_event, cross
     joined with sequence(0, 31) AS copy_no;
   - columns: event_id || '-' || copy_no AS event_id, cif, account_id, txn_date,
     txn_month, amount, channel, merchant_key, category (from ref.merchant_category_map),
     event_state, event_city, event_city_tier, zone (North/South/East/West/Central/
     North-East, mapped from event_state), copy_no;
   - target about 1.04B rows. Report rows, files and GB on storage, and the CTAS runtime.
     If the CTAS would take over 60 min at the Trino VW's size, do it in 4 batches
     (copy_no ranges) and report each;
   - also create the same data as iceberg.rsingh_spend_anl_fed.spend_event_1b_ice (Iceberg,
     partitioned by month), for the acceleration comparison in UC3.
2. Source B, the Oracle customer master FED_DEMO.CUSTOMER_PROFILE (about 197k rows),
   from iceberg silver.customer plus synthetic attributes, deterministic by cif hash:
   - segment, home_state, zone;
   - country_of_residence: IN for most customers; for the NRI segment US, GB, AE, SG, CA
     (so the row filter country = 'US' is meaningful);
   - email (synthetic, name-based, example.com domain);
   - credit_card (a synthetic 16-digit number that passes Luhn, test BIN 4000-00xx; never a
     real BIN);
   - support_tier.
   Load it natively (sqlldr or batched inserts). Check Oracle user data stays under 11.5 GB.
3. Source C, MySQL fed_demo.crm_interactions (instead of MongoDB):
   - about 300k rows: interaction_id, cif, ts, channel (call, email, branch, app), topic
     (card block, UPI failure, KYC, loan, charges), note (templated synthetic complaint or
     compliment text, so sentiment varies), resolved (bool);
   - indexes on cif and ts. Keep it under 1 GB; check the EC2 disk stays above the 15%
     floor. Report rows and size.

## Phase 2 - UC2 and UC3 queries

1. federation/rfd/uc2_federated.sql: ONE statement joining hive spend_event_1b with
   oracle customer_profile. It must include:
   - WITH subqueries;
   - a rolling time window (last 90 days of txn_date, relative to max(txn_date));
   - filters on zone (the "global region") and category (the "product category");
   - CASE WHEN customer tiering (for example PLATINUM / GOLD / SILVER by 90-day spend);
   - GROUP BY aggregations.
   Also a variant joining all four sources: + Iceberg (gold or spend_event_1b_ice), + MySQL
   (cbs_txn or crm_interactions).
   Run it and report the runtime, rows, and physical input from the Trino query stats.
2. federation/rfd/uc3_heavy.sql: SUM and AVG, window functions (PARTITION BY ... ORDER BY,
   rank, moving average), and a 4+ way join (spend_event_1b, customer_profile, category
   map, zone dim). Plain ANSI SQL that runs unchanged on Hive, Impala and Trino.
   Run it and record wall time, bytes scanned, CPU time and peak memory:
   a) Step A, direct: Hive (CDW Hive VW) on hive.spend_event_1b, and Impala on the same
      table;
   b) Step B, via Trino: cold run, then warm run (Trino file cache), then on the Iceberg
      copy;
   c) Step C: a comparison table (engine, run, wall s, scanned GB, CPU s, peak memory),
      with speed-up factors against Hive direct;
   d) Step D: per-query memory and CPU from Trino (system.runtime.queries or the query
      info API), plus a per-user summary of today's queries.
   Report the numbers as measured. Do not tune to reach a 10x target; if it isn't reached,
   say by how much.
3. Write federation/rfd/run_uc2_uc3.py to rerun both and print the comparison table.

## Phase 3 - UC4 REST API (CAI model endpoint, low-code)

In a NEW CAI project, rsingh-fed-api (not rsingh-subledger):
- predict.py: input {"zone": "...", "category": "...", "min_spend": 500, "days": 90}. It
  runs the parameterised UC2 query through Trino (bind parameters, never string-formatted
  SQL) and returns JSON rows plus the Trino query id and runtime.
- Deploy it as model fed-spend-api, on Second Resource Group, 2 vCPU / 4 GB, 2 replicas.
- Test with curl:
  - zone=South min_spend=500, then zone=West min_spend=5000: payloads differ;
  - 20 concurrent calls (a small load script): report p50 and p95 latency, and the
    throughput.
- Show the built-in monitoring: the CAI model metrics (requests, latency, replicas), as
  screenshots if possible.

## Phase 4 - UC5 AI (at least one capability)

1. NL to SQL (primary): a small CAI application, "Ask the federation":
   - the user types a question, and an LLM generates Trino SQL from a schema card
     (the tables, columns and join keys of the 4 sources);
   - it shows the SQL, runs it read-only, then shows the result;
   - LLM: an API key from .env (LLM_PROVIDER, LLM_API_KEY, LLM_MODEL); stop and ask Ravi
     if absent;
   - guardrails: SELECT-only, a LIMIT injected, and a 60 s query timeout.
   Sample questions:
   - "total spend by category for PLATINUM customers last month in the South zone";
   - "customers with unresolved UPI failure complaints and spend over 50,000".
2. In-engine AI functions (optional): if Ravi confirms an "ai" catalog can be added in CDW
   (Trino AI functions, external LLM), run
   SELECT ai_analyze_sentiment(note) FROM mysql.fed_demo.crm_interactions LIMIT 50.
   Otherwise, the same through the NL app: sentiment computed by the LLM on rows fetched
   via Trino, labelled as app-side.

## Phase 5 - UC6 governance, UC7 BI, UC8 evidence

1. UC6. The policies are written as a script for Ravi to apply in Ranger (cm_trino):
   - RBAC: analyst_a is denied hive and iceberg rsingh_spend_anl_subl_ref.* and
     oracle.fed_demo.switch_settlement; manager_b has full access;
   - masking on oracle.fed_demo.customer_profile.email (hash) and .credit_card (partial
     mask, show last 4) for analyst_a;
   - row filter: analyst_a sees country_of_residence = 'US' only.
   federation/rfd/uc6_check.py runs the SAME query as each user and prints the
   difference.
2. UC7: create data-product views in iceberg.rsingh_spend_anl_fed:
   - customer_spend_360 (Hive spend + Oracle profile + MySQL interactions);
   - zone_category_monthly.
   Write the Tableau connection steps (Trino connector, host, port 443, SSL, LDAP user)
   in federation/rfd/TABLEAU.md, with the views to use.
3. UC8 evidence:
   - the audit trail: a query to show (Ranger audit for cm_trino, and Trino query history);
   - resource limits: show the CDW Trino memory properties in effect, and whether resource
     groups can be configured in this CDW version (read-only check; report).

## Done when

All five phases have run, or each one is reported with its blocker.
federation/rfd/README.md maps each RFD item to its asset, how to run it, and its measured
result. Commit and push. Stop.

## What Ravi must do (Cursor cannot)

- CDW (optional): an "ai" connector for Trino AI functions, only if UC5's in-engine
  option is wanted.
- CDP: create two test users or groups (analyst_a, manager_b) and give them access to
  the Trino VW; apply the Ranger policies from Phase 5.
- Tableau Desktop (or Power BI) on the demo laptop, with the Trino driver.
- An LLM API key for Phase 4.
