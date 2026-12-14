# Trino federation demo: Iceberg + MySQL + Oracle

One Trino query (federal-trino, Trino 481; federal-trino-1 until 2026-12-14) joins three systems:

| System | Plays | Table(s) |
|---|---|---|
| Iceberg (this project's lakehouse) | the bank's ledger and customer master | `iceberg.rsingh_spend_anl_subl_silver.journal_line`, `iceberg.rsingh_spend_anl_silver.customer` (read-only) |
| MySQL 8.4 (Docker on the EC2 host) | the core banking system's transaction store | `mysql.fed_demo.cbs_txn`, from `silver.spend_event` |
| Oracle 23ai Free (Docker on the EC2 host) | the payment switch's settlement records | `oracle.fed_demo.switch_settlement`, from `subl_silver.settlement_line` |

The Spend and sub-ledger Iceberg tables are only read. Writes go only to MySQL `fed_demo`, Oracle
`FED_DEMO` (FREEPDB1) and, if ever needed, Iceberg `rsingh_spend_anl_fed`.

## Table sizes

Measured on 2026-12-11/12:

| Table | Rows | On disk | Bytes/row | Source |
|---|---:|---:|---:|---|
| `mysql.fed_demo.cbs_txn` | 32,515,538 | 10.52 GB (`cbs_txn.ibd`; 8.87 GB as loaded, before the covering date index was rebuilt) | 323 (273) | all of `silver.spend_event` (2025-04-01 to 2026-12-10) |
| `oracle.fed_demo.switch_settlement` | 35,937,854 | 8.27 GB (table and its 3 indexes) | 230 | `subl_silver.settlement_line`, settle dates 2025-05-01 to 2026-12-09 (the newest months within 9 GB; April 2025 left out) |

Oracle user data (all non-SYS segments): 8.51 GB of the Free edition's 12 GB. The EC2 root disk
(50 GB, shared by both containers): 15 GB free (72% used) after the loads.

Largest Iceberg tables (`size_inventory.py`): `subl_silver.account_balance_daily` 135.3M rows,
`subl_silver.journal_line` 92.1M live rows (182.9M records, 90.8M position deletes), `settlement_line`
37.6M, `subl_gold.recon_match_exact` 34.4M, `silver.spend_event` 32.5M. None is within 50% of
2,000,000,000 rows.

## Files

| File | What |
|---|---|
| `ec2.py` | ssh to the EC2 host; `mysql()` / `sqlplus()` run SQL in the containers. Passwords go on stdin (the remote shell's `read` builtin, then `MYSQL_PWD` by name, or a `CONNECT` line to `sqlplus -s /nolog`), never on a command line |
| `grants.sql` | the grants Trino's catalog users need (below); `ec2.grants()` applies them |
| `trino_smoke.py` | visibility, both smoke tables, the three-catalog join, and `--write` (100,000 rows into each) |
| `size_inventory.py` | the largest Iceberg tables from snapshot summaries, with a `count(*)` check |
| `load.py` | `ddl`, `test` (1,000,000 rows each), `load mysql|oracle`, `replicate`, `sizes` |
| `demo_queries.sql`, `run_demo.py` | the demo queries, run once each with runtime and row count |

Settings come from `.env`: `FED_EC2_*`, `FED_MYSQL_*`, `FED_ORACLE_*`, `TRINO_*` (never printed).

## Grants: demo only, and broad

`grants.sql` gives the catalog users what the demo needs, on dummy demo databases only:

- MySQL `trino`@`%`: `SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, INDEX ON fed_demo.*`.
- Oracle `TRINO_DEMO`: `SELECT / INSERT / UPDATE / DELETE / CREATE / DROP ANY TABLE`, and `FED_DEMO`
  has unlimited quota on USERS.

The Oracle `ANY TABLE` privileges are **broad**: they reach every schema in FREEPDB1, not just
`FED_DEMO`. Do not use them on a database with real data; there, grant object privileges on the demo
tables to the catalog user instead.

## How Trino writes here

- Oracle refuses a Trino `CREATE TABLE AS` for `TRINO_DEMO` (ORA-01031), and Trino's transactional
  insert needs a LOCK privilege on its temporary table (ORA-41900). So tables are created natively
  (`load.py ddl`), and writes use `SET SESSION oracle.non_transactional_insert = true` (and the same for
  mysql). Non-transactional inserts cannot be combined with the cluster's query retries, so the loading
  session sets `retry_policy = 'NONE'`.
- Trino's Oracle connector cannot create a `timestamp(6) with time zone` column: `txn_ts` is cast to
  `timestamp(6)`.
- A failed non-transactional insert can leave partial rows: rerun a load on an emptied table (or the
  month in question).

## Rerunning the loads

```bash
.venv/bin/python federation/load.py ddl --drop                      # empty tables: MySQL primary key only, Oracle none
.venv/bin/python federation/purge_logs.py --every 120 --while-pid <loader pids> &   # see "Redo logs" below
.venv/bin/python federation/load.py load mysql --by-key             # spend_event in ascending event_id ranges
.venv/bin/python federation/load.py load oracle --max-rows 36500000 # settlement_line, newest months within 9 GB
.venv/bin/python federation/load.py sizes
```

Each load streams `INSERT ... SELECT` through Trino (nothing staged on the EC2 disk), checks the EC2
root disk after every chunk and stops below 15% free, then builds the indexes. A rerun skips complete
chunks; for MySQL key chunks it compares per-date counts natively and loads only the missing dates
(the Spend nightly run rewrote `spend_event` during the load, adding 2026-12-10).

What made it fast on this host (2 vCPU, 7.6 GB, a ~3,000 IOPS disk; the loads were I/O-bound):

| Step | Rows/s measured |
|---|---:|
| 100,000 rows, no keys or indexes (smoke test) | MySQL 29,303; Oracle 82,990 |
| 1,000,000 rows, keys and indexes maintained during the insert | MySQL 2,536; Oracle 10,654 |
| 1,000,000 rows, secondary indexes after, MySQL tuned (below) | MySQL 16,863 insert, 13,447 with indexes; Oracle 14,531, 13,182 |
| full load, both at once, month chunks | fell to 5,065 (MySQL) and 5,697 (Oracle) as the random-order keys outgrew memory |
| full load, MySQL in key order, Oracle with no primary key until the end | MySQL 29,000-42,000; Oracle 90,000-148,000 |

- MySQL: InnoDB stores the table in primary-key order, so chunks follow `event_id` (`--by-key`); the
  demo container's buffer pool is raised to 1.5 GB (left at 1.5 GB) and the per-commit fsync relaxed
  during the load (`innodb_flush_log_at_trx_commit = 2`, `sync_binlog = 0`, restored to 1 / 1 after).
  Final run: 10.0 min of inserts and 7.3 min of index builds; the covering date index rebuild 5.3 min.
- Oracle: the primary key and indexes are built after the load (8.0 min); 29.2M of the rows went in in
  13.1 min.
- Trino's MySQL connector does not push a range filter on a varchar column down to MySQL (it would read
  the whole table), so the loader counts MySQL key chunks natively over ssh.

**Redo logs.** Oracle runs in ARCHIVELOG mode and MySQL keeps a binary log, both on the same disk as
the data: 5.08 GB of Oracle archive logs had built up after about 9M rows. `purge_logs.py` deletes the
archived logs (RMAN) and the closed binary logs every 2 minutes while a load runs. Demo databases only:
this gives up point-in-time recovery.

Disk budget (no volume growth): MySQL at most 18 GB more, Oracle at most 9 GB more (under the 12 GB
Free cap), both on the 50 GB root disk, at least 15% free at the end.
- MySQL: 18 GB / 273 bytes/row = about 66M rows; the full base (32.5M) is loaded. A replicated copy
  (`load.py replicate --copies 1`, another ~8.9 GB) would leave about 7 GB free, under the 15% floor
  (8.0 GB), so none was made.
- Oracle: 9 GB / 230 bytes/row = about 39M rows; 37.6M rows would be 8.7 GB, but at the planning figure
  (246 bytes/row from the 1M test) only 36.6M fitted, so the load was capped at 36.5M (May 2025 onward).
- 2,000,000,000 rows: about 550 GB in MySQL and 460-490 GB in Oracle at these sizes; neither fits this
  disk, and Oracle Free stops at 12 GB.

## Running the demo queries

```bash
.venv/bin/python federation/trino_smoke.py          # federation proof (add --write for the write test)
.venv/bin/python federation/run_demo.py             # all queries; --only 1,3 for some
```

Measured 2026-12-12 (each query run once):

| Query | Runtime | Rows | Result |
|---|---:|---:|---|
| 1. three-way reconciliation, journal 2026-12-03 UPI_P2M | 2.1 s | 1 | 46,209 journal events: all 46,209 in cbs_txn, 43,540 matched in all three, 2,669 with no switch line |
| 2. volume by channel and date, 2026-12-01..07 | 1.1 s | 63 | journal lines, CBS transactions and switch lines per date and channel (380 s before the covering index) |
| 3. customer view, cif C76411222 | 0.5 s | 278 | the customer's profile (Iceberg) with each CBS transaction (MySQL) |
| 4a. EXPLAIN 1 | 0.4 s | | MySQL gets `txn_date`, `channel`, `copy_no`; Oracle gets the `SETTLE_DATE` range with the `GROUP BY` |
| 4b. EXPLAIN 3 | 0.3 s | | MySQL gets `cif = 'C76411222'` and `copy_no` |

Trino pushes down to MySQL equality and date ranges but not ranges on varchar columns, and not a
`GROUP BY` on a varchar column; Oracle gets the whole aggregate.

The smoke tables (`smoke`, `trino_write`) stay in both databases; `trino_smoke.py --write` recreates
`trino_write`.
