-- D4 on the materialized view (pre-aggregation, labelled)
-- RFD UC3 / D4 acceleration: reads iceberg.rsingh_spend_anl_fed.mv_d4_monthly (refreshed by run_rfd2b.py mv). Expected 8,640 rows in about 1 s. Not an engine result (rfd2b_bench_20261213_050815.json)
WITH monthly AS (SELECT * FROM iceberg.rsingh_spend_anl_fed.mv_d4_monthly)
SELECT zone, category_group, segment, merchant_type, txn_ym, total_amt, avg_amt, txn_cnt, cashback_amt, avg_risk,
       RANK() OVER (PARTITION BY zone, txn_ym ORDER BY total_amt DESC)                       AS rank_in_zone_month,
       AVG(total_amt) OVER (PARTITION BY zone, category_group, segment, merchant_type
                            ORDER BY txn_ym ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)       AS moving_avg_3m,
       SUM(total_amt) OVER (PARTITION BY zone, txn_ym)                                       AS zone_month_total
FROM monthly
ORDER BY zone, txn_ym, rank_in_zone_month, category_group, segment, merchant_type
