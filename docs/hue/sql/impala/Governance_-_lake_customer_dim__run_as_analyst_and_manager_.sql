-- Governance - lake customer_dim (run as analyst and manager)
-- RFD UC6 on Impala: analyst sees hashed name and email (SHA-256), masked mobile and card, year-only onboard date, customer 51 only; manager clear
SELECT customer_id, full_name, email, mobile, credit_card, onboard_date FROM rsingh_spend_anl_fed.customer_dim WHERE customer_id IN (1, 2, 3, 51, 1872705, 491875) ORDER BY customer_id
