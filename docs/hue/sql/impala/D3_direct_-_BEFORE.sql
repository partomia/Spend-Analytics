-- D3 direct - BEFORE
-- RFD D5 direct engine (lake copy of the customer master). Expected 316 rows; customers 1,591,359; spend 139,966,112,066. BEFORE at 32 vCPU: cold 25.3 s, warm median 15.6 s (tuning_impala_cell_20261214T123727Z.json)
WITH bounds AS (                                     -- the rolling window ends at the newest transaction
    SELECT max(txn_date) AS max_d
    FROM rsingh_spend_anl_fed.txn_fact
),
cust_90d AS (                                        -- per customer: 90 days, South zone, 5 categories
    SELECT t.customer_id,
           sum(t.amount_inr)          AS spend_90d,
           count(*)                   AS txn_90d,
           count(DISTINCT t.category) AS categories_used
    FROM rsingh_spend_anl_fed.txn_fact t
    CROSS JOIN bounds b
    WHERE t.txn_date > b.max_d - INTERVAL 90 DAY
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
JOIN rsingh_spend_anl_fed.customer_dim p ON p.customer_id = t.customer_id
GROUP BY t.tier, p.segment, p.home_state,
         CASE WHEN p.country_of_residence = 'IN' THEN 'RESIDENT' ELSE 'NRI' END
ORDER BY t.tier, p.segment, p.home_state, residence
