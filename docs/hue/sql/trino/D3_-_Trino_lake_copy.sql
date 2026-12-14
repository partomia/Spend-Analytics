-- D3 - Trino lake copy
-- D3 reading the Iceberg copy of the customer master instead of Oracle (engine speed without the Oracle hop). Expected 316 rows; customers 1,591,359; spend 139,966,112,066. Production size: cold 2.4 s, warm median 2.1 s (prodsize_trino_cell_20261214T173545Z.json)
WITH cust_90d AS (                                        -- per customer: 90 days, South zone, 5 categories
    SELECT t.customer_id,
           sum(t.amount_inr)          AS spend_90d,
           count(*)                   AS txn_90d,
           count(DISTINCT t.category) AS categories_used
    FROM iceberg.rsingh_spend_anl_fed.txn_fact t
    WHERE t.txn_date > DATE '2026-10-02'                     -- 90 days ending 2026-12-31
      AND t.txn_date <= DATE '2026-12-31'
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
JOIN iceberg.rsingh_spend_anl_fed.customer_dim p ON p.customer_id = t.customer_id
GROUP BY t.tier, p.segment, p.home_state,
         CASE WHEN p.country_of_residence = 'IN' THEN 'RESIDENT' ELSE 'NRI' END
ORDER BY t.tier, p.segment, p.home_state, residence
