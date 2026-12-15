-- D3 federated - parallel Oracle read (N=4)
-- RFD UC2 / D3, tuned SQL with the Oracle read split into 4 customer_id ranges (UNION ALL; each range pushed down, the 4 JDBC reads run in parallel). Expected 316 rows; customers 1,591,359; spend 139,966,112,066. Federal-trino, 10 workers: warm median 2.85 s, cold 2.93 s; single Oracle read 4.29 s, lake copy 2.02 s (d3_parallel_oracle_20261215T074313Z.json)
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
JOIN (
    SELECT customer_id, segment, home_state, country_of_residence FROM oracle.fed_demo.customer_profile WHERE customer_id BETWEEN 1 AND 500000
    UNION ALL
    SELECT customer_id, segment, home_state, country_of_residence FROM oracle.fed_demo.customer_profile WHERE customer_id BETWEEN 500001 AND 1000000
    UNION ALL
    SELECT customer_id, segment, home_state, country_of_residence FROM oracle.fed_demo.customer_profile WHERE customer_id BETWEEN 1000001 AND 1500000
    UNION ALL
    SELECT customer_id, segment, home_state, country_of_residence FROM oracle.fed_demo.customer_profile WHERE customer_id BETWEEN 1500001 AND 2000000
) p ON p.customer_id = t.customer_id
GROUP BY t.tier, p.segment, p.home_state,
         CASE WHEN p.country_of_residence = 'IN' THEN 'RESIDENT' ELSE 'NRI' END
ORDER BY t.tier, p.segment, p.home_state, residence
