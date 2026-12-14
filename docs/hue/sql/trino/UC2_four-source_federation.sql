-- UC2 four-source federation
-- RFD UC2 Phase 1: Hive + Oracle + Iceberg gold + MySQL in one query (rows_uc2_four_source.csv, BENCHMARK Phase 1)
-- Hive (spend) + Oracle (customer master) + Iceberg (gold customer_persona, latest run)
-- + MySQL (CRM interactions: unresolved tickets in the same 90 days).
WITH bounds AS (
    SELECT max(txn_date) AS max_d
    FROM hive.rsingh_spend_anl_fed.spend_event_1b
),
spend_90d AS (
    SELECT s.cif, sum(s.amount) AS spend_90d, count(*) AS txn_90d
    FROM hive.rsingh_spend_anl_fed.spend_event_1b s
    CROSS JOIN bounds b
    WHERE s.txn_date > b.max_d - INTERVAL '90' DAY
      AND s.zone = 'South'
      AND s.category IN ('GROCERY', 'DINING', 'TRAVEL', 'ELECTRONICS', 'APPAREL')
    GROUP BY s.cif
),
persona AS (                                       -- Iceberg gold: each customer's latest persona
    SELECT cp.cif, cp.persona_name
    FROM iceberg.rsingh_spend_anl_gold.customer_persona cp
    WHERE cp.run_date = (SELECT max(run_date) FROM iceberg.rsingh_spend_anl_gold.customer_persona)
),
open_tickets AS (                                  -- MySQL CRM: unresolved interactions, same window
    SELECT i.cif, count(*) AS open_tickets
    FROM mysql.fed_demo.crm_interactions i
    CROSS JOIN bounds b
    WHERE i.resolved = 0                           -- MySQL BOOLEAN is tinyint(1); Trino sees tinyint
      AND i.ts > CAST(b.max_d - INTERVAL '90' DAY AS timestamp)
    GROUP BY i.cif
)
SELECT CASE WHEN s.spend_90d >= 5000000 THEN 'PLATINUM'
            WHEN s.spend_90d >= 1500000 THEN 'GOLD'
            ELSE 'SILVER' END                          AS tier,
       p.segment,
       coalesce(pe.persona_name, 'UNPROFILED')         AS persona_name,
       count(*)                                        AS customers,
       round(sum(s.spend_90d), 2)                      AS spend_90d,
       count(o.cif)                                    AS customers_with_open_tickets,
       coalesce(sum(o.open_tickets), 0)                AS open_tickets
FROM spend_90d s
JOIN oracle.fed_demo.customer_profile_p1 p ON p.cif = s.cif
LEFT JOIN persona pe                    ON pe.cif = s.cif
LEFT JOIN open_tickets o                ON o.cif = s.cif
GROUP BY 1, 2, 3
ORDER BY 1, 2, 4 DESC
