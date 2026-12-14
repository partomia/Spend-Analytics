-- Validation counts
-- RFD UC1: txn_fact 2,000,000,002; Oracle customer_profile 2,000,000; MySQL merchant_master 50,000; crm_interactions 300,000
SELECT 'txn_fact' AS t, count(*) AS rows_ FROM iceberg.rsingh_spend_anl_fed.txn_fact
UNION ALL SELECT 'oracle customer_profile', count(*) FROM oracle.fed_demo.customer_profile
UNION ALL SELECT 'mysql merchant_master', count(*) FROM mysql.fed_demo.merchant_master
UNION ALL SELECT 'mysql crm_interactions', count(*) FROM mysql.fed_demo.crm_interactions
