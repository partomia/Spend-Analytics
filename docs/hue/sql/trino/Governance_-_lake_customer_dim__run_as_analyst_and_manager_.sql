-- Governance - lake customer_dim (run as analyst and manager)
-- RFD UC6: analyst sees hashed name and email, masked mobile and card, year-only onboard date, US row only (customer 51); manager clear (governance_after_federal_trino_20261214_230312.json)
SELECT * FROM (SELECT customer_id, full_name, email, mobile, credit_card, onboard_date FROM iceberg.rsingh_spend_anl_fed.customer_dim WHERE customer_id IN (1, 2, 3, 51, 1872705, 491875) ORDER BY customer_id) x
