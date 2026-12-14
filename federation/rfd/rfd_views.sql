-- RFD 2B step 4.2: the data products the "RFD PoC - ..." dashboards read. Trino views in
-- iceberg.rsingh_spend_anl_fed (created through Trino; CDV connection rsingh-rfd-poc-trino).
-- Plain views, SECURITY INVOKER (since 2026-12-14): each reader's own Ranger masks and row filters
-- apply through the view. Trino's default, DEFINER, read the sources as the owner (rsingh), so the
-- analyst saw clear PII, all countries and real amounts through the view (measured 2026-12-14).
-- Nothing is copied. Each dashboard visual adds its own date range on top
-- (no visual scans the 2B-row table without one).
-- Run by dataviz/build_rfd_dashboards.py --views (splits on the "-- name:" markers).

-- name: v_zone_category_monthly
-- Iceberg only. Month x zone x state x category x channel. A filter on month_start reaches the
-- table as a txn_date range (Trino unwraps date_trunc), so Iceberg prunes the monthly partitions.
CREATE OR REPLACE VIEW iceberg.rsingh_spend_anl_fed.v_zone_category_monthly SECURITY INVOKER AS
SELECT date_trunc('month', t.txn_date)                                   AS month_start,
       t.zone, t.state, t.category, c.category_group, t.channel,
       count(*)                                                          AS txns,
       count_if(t.status = 'SUCCESS')                                    AS success_txns,
       count_if(t.status = 'FAILED')                                     AS failed_txns,
       CAST(sum(CASE WHEN t.status = 'SUCCESS' THEN t.amount_inr END) AS double) AS amount_inr
FROM iceberg.rsingh_spend_anl_fed.txn_fact t
JOIN iceberg.rsingh_spend_anl_fed.category_dim c ON c.category = t.category
GROUP BY 1, 2, 3, 4, 5, 6;

-- name: v_failure_heatmap
-- Iceberg only. Month x channel x hour x state: volume, failures, and the BANK_SERVER_DOWN share
-- (the planted UPI outage, Maharashtra, Aug-2025).
CREATE OR REPLACE VIEW iceberg.rsingh_spend_anl_fed.v_failure_heatmap SECURITY INVOKER AS
SELECT date_trunc('month', txn_date)                         AS month_start,
       channel, hour_of_day, state, zone,
       count(*)                                              AS txns,
       count_if(status = 'FAILED')                           AS failed_txns,
       count_if(failure_reason = 'BANK_SERVER_DOWN')         AS bank_server_down_txns
FROM iceberg.rsingh_spend_anl_fed.txn_fact
GROUP BY 1, 2, 3, 4, 5;

-- name: v_customer_spend_360
-- Federated, three sources: lake transactions + Oracle customer master + MySQL merchant master.
-- Transaction grain; visuals filter txn_date. PII columns come from Oracle, so the cm_trino
-- policies (federation/rfd/ranger) mask them for the analyst.
CREATE OR REPLACE VIEW iceberg.rsingh_spend_anl_fed.v_customer_spend_360 SECURITY INVOKER AS
SELECT t.txn_date, t.customer_id, t.channel, t.category, t.status,
       CAST(t.amount_inr AS double)                                          AS amount_inr,
       t.zone                                                                AS txn_zone,
       p.full_name, p.email, p.mobile, p.credit_card,
       p.segment, p.zone AS home_zone, p.home_state, p.country_of_residence,
       CASE WHEN p.country_of_residence = 'IN' THEN 'RESIDENT' ELSE 'NRI' END AS residence,
       m.name AS merchant_name, m.acquirer,
       CASE WHEN t.merchant_id IS NULL THEN 'NO_MERCHANT'
            WHEN m.is_online = 1 THEN 'ONLINE' ELSE 'OFFLINE' END            AS merchant_type
FROM iceberg.rsingh_spend_anl_fed.txn_fact t
JOIN oracle.fed_demo.customer_profile p ON p.customer_id = t.customer_id
LEFT JOIN mysql.fed_demo.merchant_master m ON m.merchant_id = t.merchant_id;

-- name: v_customer_tier_90d
-- Federated (lake + Oracle). D3's tiering per customer, all zones: the rolling 90 days ending at
-- max(txn_date), the same five categories and cut-offs as federation/rfd/d3_federated.sql.
CREATE OR REPLACE VIEW iceberg.rsingh_spend_anl_fed.v_customer_tier_90d SECURITY INVOKER AS
WITH bounds AS (SELECT max(txn_date) AS max_d FROM iceberg.rsingh_spend_anl_fed.txn_fact),
cust AS (
    SELECT t.customer_id, sum(t.amount_inr) AS spend_90d, count(*) AS txn_90d
    FROM iceberg.rsingh_spend_anl_fed.txn_fact t CROSS JOIN bounds b
    WHERE t.txn_date > b.max_d - INTERVAL '90' DAY AND t.txn_date <= b.max_d
      AND t.status = 'SUCCESS'
      AND t.category IN ('GROCERY', 'DINING', 'TRAVEL', 'ELECTRONICS', 'APPAREL')
    GROUP BY t.customer_id)
SELECT c.customer_id,
       CASE WHEN c.spend_90d >= 600000 THEN 'PLATINUM'
            WHEN c.spend_90d >= 210000 THEN 'GOLD' ELSE 'SILVER' END       AS tier,
       CAST(c.spend_90d AS double) AS spend_90d, c.txn_90d,
       p.segment, p.zone AS home_zone, p.home_state, p.country_of_residence,
       CASE WHEN p.country_of_residence = 'IN' THEN 'RESIDENT' ELSE 'NRI' END AS residence
FROM cust c
JOIN oracle.fed_demo.customer_profile p ON p.customer_id = c.customer_id;
