-- D4 direct - AFTER
-- No Hive setting was kept by the tuning: AFTER = same SQL. Expected 8,640 rows; transactions 1,370,293,929; total 4,592,296,344,207. AFTER at 32 vCPU: cold 201.0 s, warm median 186.1 s (tuning_hive_cell_20261214T120935Z.json)
SET hive.query.results.cache.enabled=false;
WITH monthly AS (
    SELECT g.zone                                       AS zone,
           cd.category_group                            AS category_group,
           c.segment                                    AS segment,
           CASE WHEN t.merchant_id IS NULL THEN 'NO_MERCHANT'
                WHEN m.is_online THEN 'ONLINE' ELSE 'OFFLINE' END AS merchant_type,
           year(t.txn_date) * 100 + month(t.txn_date)    AS txn_ym,
           SUM(t.amount_inr)                            AS total_amt,
           AVG(t.amount_inr)                            AS avg_amt,
           COUNT(*)                                     AS txn_cnt,
           SUM(t.cashback_inr)                          AS cashback_amt,
           AVG(t.risk_score)                            AS avg_risk
    FROM rsingh_spend_anl_fed.txn_fact t
    JOIN rsingh_spend_anl_fed.customer_dim c   ON c.customer_id = t.customer_id
    JOIN rsingh_spend_anl_fed.geo_dim g        ON g.state = t.state AND g.city = t.city
    JOIN rsingh_spend_anl_fed.category_dim cd  ON cd.category = t.category
    LEFT JOIN rsingh_spend_anl_fed.merchant_dim m ON m.merchant_id = t.merchant_id
    WHERE t.status = 'SUCCESS'
      AND t.txn_date >= DATE '2025-01-01' AND t.txn_date < DATE '2027-01-01'
    GROUP BY g.zone, cd.category_group, c.segment,
             CASE WHEN t.merchant_id IS NULL THEN 'NO_MERCHANT'
                  WHEN m.is_online THEN 'ONLINE' ELSE 'OFFLINE' END,
             year(t.txn_date) * 100 + month(t.txn_date)
)
SELECT zone, category_group, segment, merchant_type, txn_ym, total_amt, avg_amt, txn_cnt, cashback_amt, avg_risk,
       RANK() OVER (PARTITION BY zone, txn_ym ORDER BY total_amt DESC)                       AS rank_in_zone_month,
       AVG(total_amt) OVER (PARTITION BY zone, category_group, segment, merchant_type
                            ORDER BY txn_ym ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)       AS moving_avg_3m,
       SUM(total_amt) OVER (PARTITION BY zone, txn_ym)                                       AS zone_month_total
FROM monthly
ORDER BY zone, txn_ym, rank_in_zone_month, category_group, segment, merchant_type
