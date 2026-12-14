-- REJECTED (POC_TUNING lever 3, measured 2026-12-14 11:03 UTC on Trino, single run): 502.0 s and 5,472 CPU s
-- against 83.0 s / about 2,400 CPU s for d4_heavy.sql: rejected for speed. Its avg_amt checksum
-- (44,904,208 vs 44,904,212) is the same per-row AVG rounding difference Hive shows on the original
-- d4_heavy.sql, so the result itself was equal. Kept as evidence only; not used.
-- D4, TUNED SQL (POC_TUNING lever 3): the same 5-way join, aggregates and window functions as
-- d4_heavy.sql, with the fact aggregated BEFORE the customer, geo and category joins:
--   1. txn_fact LEFT JOIN merchant_dim (50k rows; it only yields merchant_type), then GROUP BY the
--      remaining join keys (customer_id, state, city, category), merchant_type and the month:
--      measured on Jun-2026, 2.1x fewer rows than the fact (56,029,671 -> 26,806,280);
--   2. those rows join customer_dim, geo_dim and category_dim and are aggregated to the D4 grain.
-- AVG is carried as SUM and COUNT, so every output column equals the original (checksums). ANSI SQL,
-- unchanged on Hive, Impala and Trino.
WITH fact_agg AS (
    SELECT t.customer_id, t.state, t.city, t.category,
           CASE WHEN t.merchant_id IS NULL THEN 'NO_MERCHANT'
                WHEN m.is_online THEN 'ONLINE' ELSE 'OFFLINE' END AS merchant_type,
           year(t.txn_date) * 100 + month(t.txn_date)    AS txn_ym,
           SUM(t.amount_inr)                            AS amt_sum,
           COUNT(t.amount_inr)                          AS amt_n,
           COUNT(*)                                     AS txn_cnt,
           SUM(t.cashback_inr)                          AS cashback_sum,
           SUM(t.risk_score)                            AS risk_sum,
           COUNT(t.risk_score)                          AS risk_n
    FROM rsingh_spend_anl_fed.txn_fact t
    LEFT JOIN rsingh_spend_anl_fed.merchant_dim m ON m.merchant_id = t.merchant_id
    WHERE t.status = 'SUCCESS'
      AND t.txn_date >= DATE '2025-01-01' AND t.txn_date < DATE '2027-01-01'
    GROUP BY t.customer_id, t.state, t.city, t.category,
             CASE WHEN t.merchant_id IS NULL THEN 'NO_MERCHANT'
                  WHEN m.is_online THEN 'ONLINE' ELSE 'OFFLINE' END,
             year(t.txn_date) * 100 + month(t.txn_date)
),
monthly AS (
    SELECT g.zone                                       AS zone,
           cd.category_group                            AS category_group,
           c.segment                                    AS segment,
           f.merchant_type                              AS merchant_type,
           f.txn_ym                                     AS txn_ym,
           SUM(f.amt_sum)                               AS total_amt,
           SUM(f.amt_sum) / SUM(f.amt_n)                AS avg_amt,
           SUM(f.txn_cnt)                               AS txn_cnt,
           SUM(f.cashback_sum)                          AS cashback_amt,
           SUM(f.risk_sum) / SUM(f.risk_n)              AS avg_risk
    FROM fact_agg f
    JOIN rsingh_spend_anl_fed.customer_dim c   ON c.customer_id = f.customer_id
    JOIN rsingh_spend_anl_fed.geo_dim g        ON g.state = f.state AND g.city = f.city
    JOIN rsingh_spend_anl_fed.category_dim cd  ON cd.category = f.category
    GROUP BY g.zone, cd.category_group, c.segment, f.merchant_type, f.txn_ym
)
SELECT zone, category_group, segment, merchant_type, txn_ym, total_amt, avg_amt, txn_cnt, cashback_amt, avg_risk,
       RANK() OVER (PARTITION BY zone, txn_ym ORDER BY total_amt DESC)                       AS rank_in_zone_month,
       AVG(total_amt) OVER (PARTITION BY zone, category_group, segment, merchant_type
                            ORDER BY txn_ym ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)       AS moving_avg_3m,
       SUM(total_amt) OVER (PARTITION BY zone, txn_ym)                                       AS zone_month_total
FROM monthly
ORDER BY zone, txn_ym, rank_in_zone_month, category_group, segment, merchant_type
