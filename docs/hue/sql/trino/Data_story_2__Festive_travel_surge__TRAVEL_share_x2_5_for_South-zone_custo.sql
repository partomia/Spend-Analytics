-- Data story 2: Festive travel surge: TRAVEL share x2.5 for South-zone custo
-- Planted story 2: Festive travel surge: TRAVEL share x2.5 for South-zone customers (South, Oct-Nov 2024/2025/2026); DATA_STORIES.md
SELECT zone, month(txn_date) mo, sum(CASE WHEN category='TRAVEL' THEN 1 ELSE 0 END) * 100.0 / count(*) FROM iceberg.rsingh_spend_anl_fed.txn_fact WHERE txn_date BETWEEN DATE '2025-08-01' AND DATE '2025-12-31' GROUP BY 1, 2 ORDER BY 1, 2
