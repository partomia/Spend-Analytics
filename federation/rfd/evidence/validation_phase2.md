# Validation, phase2 (2026-12-12 05:07 IST)

17 checks, 17 PASS, 0 FAIL.

| ID | Check | Expected | Actual | Result | Note |
|---|---|---|---|---|---|
| W1 | UC2 rolling window: 90 days after max(txn_date) - 90 | 90 days | 90 days, 2026-09-12..2026-12-10 | PASS |  |
| U1 | UC2 two-source: row count vs independent recompute | 60 | 60 | PASS |  |
| U2 | UC2 two-source: every row (customers, txns, spend, avg) equals the recompute | 0 | 0 | PASS |  |
| U3 | persona: one row per customer in the latest run (no fan-out in the join) | 196186 | 196186 | PASS | run_date 2026-12-06 |
| U4 | UC2 four-source: row count vs independent recompute | 88 | 88 | PASS |  |
| U5 | UC2 four-source: every row (customers, spend, open tickets) equals the recompute | 0 | 0 | PASS | open tickets counted natively in MySQL as fed_demo |
| V1 | UC3 recompute: groups = 4 segments x 5 zones x 15 categories x 21 months | 6300 | 6300 | PASS |  |
| V-hive | UC3 hive: all rows (sums, avg, rank, 3-month moving avg, zone total) equal the recompute | 0 of 6300 differ | 0 of 6300 differ | PASS | largest relative difference in total_amt 1.1e-13 |
| V-impala | UC3 impala: all rows (sums, avg, rank, 3-month moving avg, zone total) equal the recompute | 0 of 6300 differ | 0 of 6300 differ | PASS | largest relative difference in total_amt 6.5e-14 |
| V-trino_hive | UC3 trino_hive: all rows (sums, avg, rank, 3-month moving avg, zone total) equal the recompute | 0 of 6300 differ | 0 of 6300 differ | PASS | largest relative difference in total_amt 6.8e-14 |
| V-trino_iceberg | UC3 trino_iceberg: all rows (sums, avg, rank, 3-month moving avg, zone total) equal the recompute | 0 of 6300 differ | 0 of 6300 differ | PASS | largest relative difference in total_amt 3.3e-14 |
| R-hive | hive: all rounds succeeded with the same result | 3 rounds | 3 ok, stable=True | PASS | phase2_bench_20261212_050227.json |
| R-impala | impala: all rounds succeeded with the same result | 3 rounds | 3 ok, stable=True | PASS | phase2_bench_20261212_050227.json |
| R-trino_hive | trino_hive: all rounds succeeded with the same result | 3 rounds | 3 ok, stable=True | PASS | phase2_bench_20261212_050227.json |
| R-trino_iceberg | trino_iceberg: all rounds succeeded with the same result | 3 rounds | 3 ok, stable=True | PASS | phase2_bench_20261212_050227.json |
| R-uc2_two_source | uc2_two_source: all rounds succeeded with the same result | 3 rounds | 3 ok, stable=True | PASS | phase2_bench_20261212_050227.json |
| R-uc2_four_source | uc2_four_source: all rounds succeeded with the same result | 3 rounds | 3 ok, stable=True | PASS | phase2_bench_20261212_050227.json |
