-- Federation demo queries (Trino SQL): Iceberg + MySQL + Oracle in one statement.
-- Run with: .venv/bin/python federation/run_demo.py
-- Every query is selective (a date, a channel or a cif): the MySQL and Oracle tables are never scanned
-- in full; the date / cif filters are pushed down to them (see the two EXPLAINs).

-- name: 1. three-way reconciliation (journal 2026-12-03, UPI_P2M)
WITH j AS (
  SELECT DISTINCT source_id, ext_ref
  FROM iceberg.rsingh_spend_anl_subl_silver.journal_line
  WHERE posting_date = DATE '2026-12-03' AND channel = 'UPI_P2M'
    AND source_kind = 'spend_event' AND leg = 'posting'),
c AS (
  SELECT event_id FROM mysql.fed_demo.cbs_txn
  WHERE txn_date BETWEEN DATE '2026-12-02' AND DATE '2026-12-03' AND channel = 'UPI_P2M' AND copy_no = 0),
s AS (
  SELECT DISTINCT ext_ref FROM oracle.fed_demo.switch_settlement
  WHERE settle_date BETWEEN DATE '2026-12-03' AND DATE '2026-12-05')
SELECT count(*)                                                AS journal_events,
       count(c.event_id)                                       AS in_cbs,
       count(s.ext_ref)                                        AS in_switch,
       count_if(c.event_id IS NOT NULL AND s.ext_ref IS NOT NULL) AS matched_all_three,
       count_if(c.event_id IS NULL)                            AS unmatched_cbs,
       count_if(s.ext_ref IS NULL)                             AS unmatched_switch
FROM j
LEFT JOIN c ON c.event_id = j.source_id
LEFT JOIN s ON s.ext_ref = j.ext_ref;

-- name: 2. volume by channel and date across the three catalogs (2026-12-01 to 2026-12-07)
WITH j AS (
  SELECT posting_date AS d, channel, count(*) AS n, sum(dr_amount) AS amount
  FROM iceberg.rsingh_spend_anl_subl_silver.journal_line
  WHERE posting_date BETWEEN DATE '2026-12-01' AND DATE '2026-12-07' AND leg = 'posting'
    AND source_kind = 'spend_event'
  GROUP BY 1, 2),
c AS (
  SELECT txn_date AS d, channel, count(*) AS n, sum(amount) AS amount
  FROM mysql.fed_demo.cbs_txn
  WHERE txn_date BETWEEN DATE '2026-12-01' AND DATE '2026-12-07' AND copy_no = 0
  GROUP BY 1, 2),
s AS (
  SELECT settle_date AS d, channel, count(*) AS n, sum(amount) AS amount
  FROM oracle.fed_demo.switch_settlement
  WHERE settle_date BETWEEN DATE '2026-12-01' AND DATE '2026-12-07'
  GROUP BY 1, 2)
SELECT coalesce(j.d, c.d, s.d) AS d, coalesce(j.channel, c.channel, s.channel) AS channel,
       j.n AS journal_lines, c.n AS cbs_txns, s.n AS switch_lines,
       j.amount AS journal_dr, c.amount AS cbs_amount, s.amount AS switch_amount
FROM j
FULL JOIN c ON c.d = j.d AND c.channel = j.channel
FULL JOIN s ON s.d = coalesce(j.d, c.d) AND s.channel = coalesce(j.channel, c.channel)
ORDER BY 1, 2;

-- name: 3. customer view (one cif)
SELECT cu.cif, cu.segment, cu.income_band, cu.home_city, t.txn_date, t.txn_ts, t.channel, t.amount,
       t.merchant_key, t.payee_vpa
FROM iceberg.rsingh_spend_anl_silver.customer cu
JOIN mysql.fed_demo.cbs_txn t ON t.cif = cu.cif AND t.copy_no = 0
WHERE cu.cif = 'C76411222'
ORDER BY t.txn_ts DESC;

-- name: 4a. EXPLAIN query 1
EXPLAIN
WITH j AS (
  SELECT DISTINCT source_id, ext_ref
  FROM iceberg.rsingh_spend_anl_subl_silver.journal_line
  WHERE posting_date = DATE '2026-12-03' AND channel = 'UPI_P2M'
    AND source_kind = 'spend_event' AND leg = 'posting'),
c AS (
  SELECT event_id FROM mysql.fed_demo.cbs_txn
  WHERE txn_date BETWEEN DATE '2026-12-02' AND DATE '2026-12-03' AND channel = 'UPI_P2M' AND copy_no = 0),
s AS (
  SELECT DISTINCT ext_ref FROM oracle.fed_demo.switch_settlement
  WHERE settle_date BETWEEN DATE '2026-12-03' AND DATE '2026-12-05')
SELECT count(*), count(c.event_id), count(s.ext_ref)
FROM j
LEFT JOIN c ON c.event_id = j.source_id
LEFT JOIN s ON s.ext_ref = j.ext_ref;

-- name: 4b. EXPLAIN query 3
EXPLAIN
SELECT cu.cif, cu.segment, t.txn_date, t.channel, t.amount
FROM iceberg.rsingh_spend_anl_silver.customer cu
JOIN mysql.fed_demo.cbs_txn t ON t.cif = cu.cif AND t.copy_no = 0
WHERE cu.cif = 'C76411222';
