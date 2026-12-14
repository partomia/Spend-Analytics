-- Governance - Oracle customer_profile (run as analyst and manager)
-- RFD UC6: analyst sees email hashed, card last 4, only customer 51 (US); manager sees clear values, 6 customers (governance_after_federal_trino_20261214_230312.json)
SELECT customer_id, full_name, email, credit_card, country_of_residence FROM oracle.fed_demo.customer_profile WHERE customer_id IN (1, 2, 3, 51, 1872705, 491875) ORDER BY customer_id
