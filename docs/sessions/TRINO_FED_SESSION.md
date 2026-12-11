# Trino federation demo - Iceberg + MySQL + Oracle (time-critical)

Goal: one Trino query that joins Iceberg (this project), MySQL and Oracle. Functionality
first, volume second.

Parked work: the sub-ledger ENGINE_TIMEDOUT investigation and the R49 retrain are on hold.
Do not touch subl_* tables, jobs, DAGs or the CAI project in this session.

## Rules

- New branch demo/trino-federation from main. Code under federation/.
- Write only to: Iceberg database rsingh_spend_anl_fed, MySQL database fed_demo, Oracle
  user FED_DEMO (in FREEPDB1). Spend and sub-ledger tables are read-only.
- Settings and credentials come from .env; never print secrets.
  REQUIRED (stop and list which are missing):
  - FED_EC2_HOST, FED_EC2_KEY (path to the .pem), FED_EC2_USER;
  - FED_MYSQL_CONTAINER, FED_ORACLE_CONTAINER, FED_ORACLE_CONNECT;
  - FED_MYSQL_ROOT_USER, FED_MYSQL_ROOT_PASSWORD, FED_ORACLE_ADMIN_USER,
    FED_ORACLE_SYSTEM_PASSWORD;
  - TRINO_HOST, TRINO_PORT, TRINO_USER, TRINO_PASSWORD.
  OPTIONAL (use the default when absent; write the value used back into .env):
  - TRINO_HTTP_SCHEME=https, TRINO_CATALOG_ICEBERG=iceberg, TRINO_CATALOG_MYSQL=mysql,
    TRINO_CATALOG_ORACLE=oracle;
  - FED_MYSQL_DB=fed_demo, FED_MYSQL_APP_USER=fed_demo, FED_ORACLE_APP_USER=FED_DEMO;
  - FED_MYSQL_APP_PASSWORD, FED_ORACLE_APP_PASSWORD: if empty, generate a strong random
    password, write it into .env (never print it), and use it when creating the user.
- MySQL and Oracle run in Docker on the EC2 host; reach them over ssh with docker exec:
  - sudo docker exec -i $FED_MYSQL_CONTAINER mysql -u$FED_MYSQL_ROOT_USER ...
  - sudo docker exec -i $FED_ORACLE_CONTAINER sqlplus -s /nolog, then CONNECT on stdin.
- Passwords are passed through environment variables or stdin (MYSQL_PWD for mysql,
  sqlplus /nolog plus CONNECT on stdin), never as command-line arguments, so they never
  appear in the process list or shell history on the EC2 host.
- Trino (already verified): federal-trino-1, Trino 481, with the catalogs iceberg, hive,
  mysql, oracle, tpcds, tpch and system. Use the trino python client
  (trino.dbapi.connect, BasicAuthentication, http_scheme https). Three-part names:
  iceberg.<schema>.<table>. Trino SQL is not Impala SQL; write Trino SQL.
- First, move the earlier scratchpad test (trino_iceberg_test.py) into
  federation/trino_smoke.py, add trino to requirements-dev.txt, and use the project venv
  reading the TRINO_* entries.
- Oracle is the Free edition: 12 GB user data limit (ORA-12954 beyond it). Never plan a
  load over 10 GB there.
- set -o pipefail on any filtered command. Report numbers measured, not estimated.
- Stop at each STOP. Speed matters: keep each report short.

## Step 1 - Connectivity and the federation smoke test (target: 30 min)

1. EC2 host: docker ps; nproc; free -g; df -h on the volumes behind each container's data
   directory (docker inspect mounts). Report the free disk for MySQL and Oracle data.
2. MySQL:
   - version;
   - CREATE DATABASE fed_demo, and a user fed_demo with access to it only;
   - table smoke(id INT PRIMARY KEY, name VARCHAR(20)) with 3 rows;
   - check that local_infile is enabled (needed for fast loads); report it, don't change
     it yet.
3. Oracle:
   - create user FED_DEMO in FREEPDB1 (quota on USERS);
   - table SMOKE(ID NUMBER PRIMARY KEY, NAME VARCHAR2(20)) with 3 rows;
   - report the current user-data size (sum of dba_segments, excluding SYS/SYSTEM) against
     12 GB;
   - check that sqlldr exists in the container.
4. Trino (federation/trino_smoke.py):
   - SHOW SCHEMAS FROM mysql and FROM oracle: confirm that fed_demo and FED_DEMO are
     visible. If they aren't, the catalogs log in as a user without access. Report which
     schemas are visible and stop; Ravi will fix the catalog user or the grants;
   - SELECT * from mysql.fed_demo.smoke and oracle.fed_demo.smoke (Trino shows Oracle
     names in lowercase);
   - ONE query joining three catalogs: 3 rows from iceberg.rsingh_spend_anl_silver.customer
     joined on id = (row_number) to the MySQL and Oracle smoke tables. Any join that
     returns rows proves federation;
   - write test: CREATE TABLE mysql.fed_demo.trino_write AS SELECT the first 100,000 rows
     of iceberg.rsingh_spend_anl_silver.spend_event (narrow columns), and the same into
     oracle.fed_demo. Report rows/s for each. This tells us whether Trino itself can be
     the loader. If the catalog user can't create tables, report it; that is not a
     failure of federation.
   Output: one table, check | result | evidence. STOP if any check failed, with the error.
   Otherwise continue.

## Step 2 - Size inventory (target: 10 min)

The 10 largest Iceberg tables across rsingh_spend_anl_* databases: rows (from Iceberg
snapshot summaries, "total-records", not count(*)), on-disk size and column count.
Confirm whether any table is within 50% of 2,000,000,000 rows. Expected answer: none; the
largest are about 130M (account_balance_daily) and about 91M (journal_line).

## Step 3 - Measure load speed (target: 30 min)

Measure 1,000,000 rows into each database, by the fastest path that works. Try in this
order and keep the first that works:
1. Trino INSERT ... SELECT (already measured in step 1, scaled to 1M rows).
2. EC2-side: export 1M rows from Iceberg to CSV on the EC2 host (with a python trino
   client on EC2 if EC2 can reach Trino; otherwise export on the laptop and scp the file),
   then:
   - MySQL: LOAD DATA LOCAL INFILE (enable local_infile for this session only);
   - Oracle: sqlldr direct=true.
Tables to load (narrow columns only; keep the keys used for joins):
- MySQL fed_demo.cbs_txn, from rsingh_spend_anl_silver.spend_event: event_id, cif,
  account_id, txn_ts, txn_date, amount, channel, merchant_key, payee_vpa, card_type.
  Add copy_no INT DEFAULT 0; the primary key is (event_id, copy_no).
- Oracle FED_DEMO.SWITCH_SETTLEMENT, from rsingh_spend_anl_subl_silver.settlement_line:
  the line id, source file, ext_ref, amount, settlement date, cycle or batch id, and
  network. Primary key on the line id.
Report per database: rows/s, bytes per row on disk, and the extrapolated time and disk for
(a) the full base table, (b) 2,000,000,000 rows. For Oracle, also the maximum rows within
10 GB.

STOP. Propose the plan with those numbers (step 4), and wait for "go load".

## Step 4 - Disk budget (no volume growth; this overrides the 2B scaling below)

The volume is NOT grown, and no 2B scaling is attempted. Fit both databases in the 39 GB
that is free today, on the shared root disk, keeping at least 15% of the disk free at the
end:
- Oracle: at most 9 GB more user data (under the 12 GB Free cap, with headroom).
- MySQL: at most 18 GB more, after allowing for staging files and InnoDB overhead.
- Staging: stream data where possible (Trino INSERT, or a pipe into LOAD DATA or sqlldr).
  If a CSV is used, write it in chunks and delete each chunk after it is loaded. Never
  hold a full extract on disk.
From the bytes per row measured in step 3, compute:
- MySQL rows = 18 GB / bytes per row. Load spend_event in full (about 32M rows) if it
  fits; if there is room left, add replicated copies (copy_no 1..k) up to the budget.
- Oracle rows = 9 GB / bytes per row. Load settlement_line in full (about 37M rows) if it
  fits; otherwise the most recent months that fit.
Report the planned rows and GB per database, and df -h before and after each load. Stop a
load as soon as free disk falls below 15%.

## (Superseded) Step 4 - the original plan, kept for reference only

- Oracle: load the full settlement_line (about 37M rows) if it fits within 10 GB;
  otherwise the most recent N months that fit. 2B in Oracle is not possible on Free:
  state it.
- MySQL: load the full spend_event base first (about 32M rows), so the demo works.
  Then scale toward 2B with in-database replication:
  INSERT INTO cbs_txn SELECT ..., copy_no = k FROM cbs_txn WHERE copy_no = 0, for
  k = 1..62 (32M x 63 is about 2.0B), with event_id kept and copy_no making the key unique.
  Run it in the background on the EC2 host (nohup with a log), only if the disk check
  shows room (base bytes/row x 2B x 1.3, plus 20% free).
  Give the estimated finish time.
- Iceberg (optional, needs a separate go): rsingh_spend_anl_fed.journal_line_2b, by
  replicating journal_line about 22 times with copy_no, through a one-off CDE Spark job
  (run outside 19:45-02:15 UTC). Report its estimated storage first.

## Step 5 - Demo queries (after the base loads; 2B scaling can still be running)

Write federation/demo_queries.sql and run each query once through Trino, reporting the
runtime and row count:
1. Three-way reconciliation: Iceberg journal_line (one date, one channel) joined to
   MySQL cbs_txn on the source event id and to Oracle SWITCH_SETTLEMENT on ext_ref. Show
   matched and unmatched counts.
2. Aggregations by channel and date across the three catalogs.
3. Customer view: Iceberg silver.customer joined to MySQL cbs_txn, filtered to one cif.
4. EXPLAIN for queries 1 and 3, showing the filters pushed down to MySQL and Oracle.
Every query is selective (a date, a channel or a cif), never a full scan of the MySQL or
Oracle tables.
Also write federation/README.md: what each system plays, the table sizes, how to rerun
the loads, and how to run the demo queries.

## Done when

- Federation is proven: the 3-catalog query works.
- The base tables are loaded in MySQL and Oracle, with measured sizes.
- The demo queries run, with their timings.
- The 2B MySQL scaling is either running, with an ETA, or reported as not possible on
  this disk.

Commit and push demo/trino-federation. Stop.
