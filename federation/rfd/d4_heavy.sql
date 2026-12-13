-- D4 / D5: the heavy analytical query. ANSI SQL that runs UNCHANGED on Hive, Impala and Trino
-- (Trino session catalog = iceberg, schema-qualified names below).
--   SUM, AVG, COUNT; window functions RANK() and a 3-month moving average over PARTITION BY;
--   a 5-way join: txn_fact x customer_dim x merchant_dim x category_dim x geo_dim.
-- Scope: successful transactions of the last 24 months (2025-01 to 2026-12, about 1.4B rows of 2B).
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
