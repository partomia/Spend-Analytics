# Validation, phase1 (2026-12-12 05:07 IST)

40 checks, 40 PASS, 0 FAIL.

| ID | Check | Expected | Actual | Result | Note |
|---|---|---|---|---|---|
| A1 | source event_id is unique | 32515538 | 32515538 | PASS |  |
| A2 | no source event_id ends in -<digits> (so event_id||'-'||copy_no cannot collide) | 0 | 0 | PASS |  |
| A3 | hive rows = 32 x source rows | 1040497216 | 1040497216 | PASS |  |
| A4 | hive sum(amount) = 32 x source | 3584933224740.8 | 3584933224740.76 | PASS |  |
| A5 | 32 copies (0..31), each with exactly the source row count | 32 x 32,515,538 | 32 copies, counts [32515538] | PASS |  |
| A6 | every event_id ends in -<its copy_no> | 0 | 0 | PASS |  |
| A7 | event_id unique within a copy (copy 7) | 32515538 | 32515538 | PASS |  |
| A8 | per month: rows and amount = 32 x source, all months | 21 months | 21 months match | PASS |  |
| A9 | txn_month partition matches txn_date on every row | 0 | 0 | PASS |  |
| A10 | copy 0 joins 1:1 to the source on event_id | 32515538 | 32515538 | PASS |  |
| A11 | category = the map's category (UNMAPPED when none), copy 0 | 0 | 0 | PASS |  |
| A12 | zone = the state's zone, copy 0 | 0 | 0 | PASS |  |
| A13 | amount, cif, date, channel, state equal the source, copy 0 | 0 | 0 | PASS |  |
| A14 | every copy has the same category x zone counts | 0 | 0 | PASS |  |
| A15 | no unmapped state (zone 'Other') | 0 | 0 | PASS | 5 zones present; North-East rows: 0 (no North-East state in the data) |
| A16 | hive partitions (txn_month) | 21 | 21 | PASS |  |
| A17 | hive files / bytes on S3 | Parquet files | 211 files, 13.11 GB | PASS |  |
| B1 | iceberg = hive per month (rows and amount) | 21 months | 21 months match | PASS |  |
| B2 | iceberg snapshot total-records | 1,040,497,216 | 1,040,497,216 | PASS | 995 data files, 18.89 GB |
| B3 | iceberg has all 32 copies | 32 | 32 | PASS |  |
| B4 | row-level: hive EXCEPT iceberg is empty (copy 31, 2026-12) | 0 | 0 | PASS |  |
| C1 | Hive VW reads spend_event_1b | 1,040,497,216 | 1,040,497,216 | PASS |  |
| C3 | Hive VW reads spend_event_1b_ice (Iceberg) | 1,040,497,216 | 1,040,497,216 | PASS |  |
| C2 | Impala VW reads spend_event_1b | 1,040,497,216 | 1,040,497,216 | PASS |  |
| C4 | Impala VW reads spend_event_1b_ice (Iceberg) | 1,040,497,216 | 1,040,497,216 | PASS |  |
| D1 | Oracle rows = silver.customer rows | 196932 | 196932 | PASS |  |
| D2 | every Oracle row equals the deterministic generator's row (all 14 columns) | 0 | 0 | PASS |  |
| D3 | credit_card: 16 digits on test BIN 400000xx | 196932 | 196932 | PASS |  |
| D4 | credit_card passes Luhn | 196932 | 196932 | PASS |  |
| D5 | email on example.com | 196932 | 196932 | PASS |  |
| D6 | country: IN unless NRI; NRI never IN | 0 / 0 | 0 / 0 | PASS | US rows: 1,707 |
| D7 | native (as FED_DEMO): rows and distinct cif; primary key | 196932 196932; P:PK_CUSTOMER_PROFILE | 196932 196932; P:PK_CUSTOMER_PROFILE | PASS | 41.9 MB with indexes |
| D8 | Oracle user data under 11.5 GB | < 11.5 GB | 8.32 GB | PASS |  |
| E1 | MySQL rows | 300000 | 300000 | PASS |  |
| E2 | every MySQL row equals the seeded generator's row (all 7 columns) | 0 | 0 | PASS |  |
| E3 | every interaction's cif exists in the Oracle customer master (federated anti-join) | 0 | 0 | PASS |  |
| E4 | 4 channels, 5 topics, ts within the spend range | 4, 5, 2025-04-01..2026-12-10 | 4, 5, 2025-04-01..2026-12-10 | PASS | 89,319 unresolved |
| E5 | native (as fed_demo): indexes on cif and ts, primary key; rows unique | PRIMARY,ix_crm_cif,ix_crm_ts; 300000 300000 | ix_crm_cif,ix_crm_ts,PRIMARY; 300000 300000 | PASS |  |
| E6 | crm_interactions under 1 GB on disk | < 1 GB | 75.5 MB | PASS |  |
| E7 | EC2 root disk above the 15% free floor | >= 15% free | 27.9% free (15.0 GB) | PASS |  |
