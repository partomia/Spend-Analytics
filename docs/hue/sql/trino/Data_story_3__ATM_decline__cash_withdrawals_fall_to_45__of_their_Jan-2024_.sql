-- Data story 3: ATM decline: cash withdrawals fall to 45% of their Jan-2024 
-- Planted story 3: ATM decline: cash withdrawals fall to 45% of their Jan-2024 share by Dec-2026, while UPI grows (All, 36 months); DATA_STORIES.md
SELECT date_trunc('month', txn_date) m, sum(CASE WHEN channel='ATM' THEN 1 ELSE 0 END) * 100.0 / count(*) FROM iceberg.rsingh_spend_anl_fed.txn_fact GROUP BY 1 ORDER BY 1
