-- UC3: a heavy analytical query in plain ANSI SQL that runs unchanged on Hive (CDW Hive VW),
-- Impala and Trino (session catalog hive, schema rsingh_spend_anl_fed).
--
-- Tables (all in the lake, so Hive and Impala can read them; run_uc2_uc3.py setup creates the three dims):
--   spend_event_1b  1,040,497,216 rows, Hive Parquet, partitioned by txn_month
--   customer_dim    the Oracle customer master's non-sensitive columns, copied to Hive Parquet
--   category_map    merchant_key -> category (from rsingh_spend_anl_ref.merchant_category_map)
--   zone_dim        state -> zone
-- For Trino on the Iceberg copy, run_uc2_uc3.py replaces the fact table name only, with
-- iceberg.rsingh_spend_anl_fed.spend_event_1b_ice.
--
-- SUM and AVG, a 4-way join, and window functions: RANK, a 3-month moving average, a partition total.
WITH monthly AS (
    SELECT c.segment,
           z.zone_name                             AS zone_name,
           COALESCE(m.category, 'UNMAPPED')        AS category,
           s.txn_month,
           SUM(s.amount)                           AS total_amt,
           AVG(s.amount)                           AS avg_amt,
           COUNT(*)                                AS txn_cnt
    FROM rsingh_spend_anl_fed.spend_event_1b s
    JOIN rsingh_spend_anl_fed.p1_customer_dim c      ON c.cif = s.cif
    JOIN rsingh_spend_anl_fed.zone_dim z          ON z.state_name = s.event_state
    LEFT JOIN rsingh_spend_anl_fed.category_map m ON m.merchant_key = s.merchant_key
    GROUP BY c.segment, z.zone_name, COALESCE(m.category, 'UNMAPPED'), s.txn_month
)
SELECT segment, zone_name, category, txn_month, total_amt, avg_amt, txn_cnt,
       RANK() OVER (PARTITION BY zone_name, txn_month ORDER BY total_amt DESC)           AS rank_in_zone_month,
       AVG(total_amt) OVER (PARTITION BY segment, zone_name, category ORDER BY txn_month
                            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)                    AS moving_avg_3m,
       SUM(total_amt) OVER (PARTITION BY zone_name, txn_month)                           AS zone_month_total
FROM monthly
ORDER BY zone_name, txn_month, rank_in_zone_month, segment, category
