-- Data story 1: UPI outage: UPI failure rate 9% (normal about 2%), 80% of fa
-- Planted story 1: UPI outage: UPI failure rate 9% (normal about 2%), 80% of failures `BANK_SERVER_DOWN` (Maharashtra, Aug-2025); DATA_STORIES.md
SELECT state, date_trunc('month', txn_date) m, avg(CASE WHEN status='FAILED' THEN CAST(1 AS DOUBLE) ELSE 0 END) FROM iceberg.rsingh_spend_anl_fed.txn_fact WHERE channel LIKE 'UPI%' AND txn_date BETWEEN DATE '2025-06-01' AND DATE '2025-10-31' GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 5
