-- D3: federated join, lake + Oracle, through Trino.
--   txn_fact (2B rows, Iceberg on S3; read through Trino's iceberg catalog: the hive catalog refuses
--   Iceberg tables) joined with Oracle FED_DEMO.CUSTOMER_PROFILE (2M customers, the system of record).
--   WITH, CASE WHEN tiering, GROUP BY, zone and category filters, a rolling 90-day window ending at
--   max(txn_date).
-- Tier cut-offs measured on the full data (2026-12-12, Impala, same window and categories, all zones):
--   p70 = 206k INR, p95 = 577k INR  ->  PLATINUM >= 600k (about top 5%), GOLD >= 210k (next ~25%).
-- Direct comparison (Hive, Impala): run_rfd2b.py swaps oracle.fed_demo.customer_profile for the
-- Iceberg copy rsingh_spend_anl_fed.customer_dim (same 2M rows) and drops the catalog prefix; for
-- Impala only, INTERVAL '90' DAY becomes INTERVAL 90 DAY (Impala wants an integer, Trino a string).
WITH bounds AS (                                     -- the rolling window ends at the newest transaction
    SELECT max(txn_date) AS max_d
    FROM iceberg.rsingh_spend_anl_fed.txn_fact
),
cust_90d AS (                                        -- per customer: 90 days, South zone, 5 categories
    SELECT t.customer_id,
           sum(t.amount_inr)          AS spend_90d,
           count(*)                   AS txn_90d,
           count(DISTINCT t.category) AS categories_used
    FROM iceberg.rsingh_spend_anl_fed.txn_fact t
    CROSS JOIN bounds b
    WHERE t.txn_date > b.max_d - INTERVAL '90' DAY
      AND t.txn_date <= b.max_d
      AND t.status = 'SUCCESS'
      AND t.zone = 'South'                                                        -- region filter
      AND t.category IN ('GROCERY', 'DINING', 'TRAVEL', 'ELECTRONICS', 'APPAREL') -- category filter
    GROUP BY t.customer_id
),
tiered AS (
    SELECT customer_id, spend_90d, txn_90d, categories_used,
           CASE WHEN spend_90d >= 600000 THEN 'PLATINUM'
                WHEN spend_90d >= 210000 THEN 'GOLD'
                ELSE 'SILVER' END AS tier
    FROM cust_90d
)
SELECT t.tier,
       p.segment,
       p.home_state,
       CASE WHEN p.country_of_residence = 'IN' THEN 'RESIDENT' ELSE 'NRI' END AS residence,
       count(*)                          AS customers,
       sum(t.txn_90d)                    AS txns,
       round(sum(t.spend_90d), 2)        AS spend_90d,
       round(avg(t.spend_90d), 2)        AS avg_spend_per_customer,
       round(avg(t.categories_used), 2)  AS avg_categories_used
FROM tiered t
JOIN oracle.fed_demo.customer_profile p ON p.customer_id = t.customer_id
GROUP BY t.tier, p.segment, p.home_state,
         CASE WHEN p.country_of_residence = 'IN' THEN 'RESIDENT' ELSE 'NRI' END
ORDER BY t.tier, p.segment, p.home_state, residence
