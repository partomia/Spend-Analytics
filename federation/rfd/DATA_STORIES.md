# RFD PoC data: what is real, what is added, and the planted stories

`iceberg.rsingh_spend_anl_fed.txn_fact` (about 2,000,000,000 rows, 2024-01 to 2026-12) and its
dimensions are synthetic. The generator (`cde/jobs/fed/generate_txn_fact.py`) is deterministic:
every value is a pure function of (seed 20261213, row id), so a rerun writes the same rows.

## Derived from the Spend data (read once, aggregated)

`federation/rfd/derive_gen_params.py` reads Spend silver/ref with aggregate queries only and writes
`cde/jobs/fed/gen_params.json`:

| Parameter | From Spend |
|---|---|
| Segment mix; age and income band per segment | `silver.customer` (32.5M-event book, 197k customers) |
| Category mix by city tier x segment | `silver.spend_event` joined to `ref.merchant_category_map` |
| Amount per category (log-normal mean and sigma of ln amount); segment amount factor | `spend_event.amount` |
| Channel mix per category; credit-card share of card spend per segment | `spend_event.channel`, `card_type` |
| MCC codes per category | `ref.mcc_category` |
| Hour-of-day and day-of-week profiles | `spend_event.txn_ts` |
| Calendar-month factor; day-of-month factor (days 3-7 carry about 2x the spend: salary and EMI) | `spend_event` |
| Cities (34) with tier, lat, lon and customer weight | `ref.pincode_geo`, `silver.customer` |

Mappings: Spend `ATM_CASH` becomes channel `ATM` with category `CASH_WITHDRAWAL`; `UPI_P2P` becomes
category `P2P_TRANSFER` (neither has a merchant). Segments: `SME_OWNER` -> `SME`; `MASS` aged 56+ ->
`SENIOR`; `MASS` with MID/HIGH/VERY_HIGH income -> `SALARIED`.

## Added (not in Spend), with the reason

- 8 cities: Guwahati, Shillong, Agartala, Imphal (North-East), Bhopal, Raipur (Central), Patna, Ranchi
  (East). Spend has no North-East city and one Central city; the RFD model has six zones.
- Hours 00-04: 0.4% each (Spend has no transactions before 05:00).
- Volume growth 12% a year; UPI (both channels) a further 18% a year.
- Festive season (Oct-Nov): volume +15% / +12%, ELECTRONICS x1.6 and APPAREL x1.5.
- Failure rate 1.2-2.8% by channel, x1.4 between 00:00 and 06:00 and x1.2 between 19:00 and 23:00;
  reversals 0.4%.
- International: 1.5% of AFFLUENT and NRI merchant transactions, cards only, amount x2, FX fee 3.5%
  (credit) or 2% (debit). For international rows, state/city/zone are the customer's home location.
- PII for the masking demo: `full_name`, `email` (@example.com), `mobile` (+91-9 and 9 hashed
  digits), `credit_card` (public test BINs 411111, 401288, 555555, 510510, 422222, with a valid Luhn
  digit). None belongs to a real person.

## Planted stories (each visible with one query)

| # | Story | Where | Query |
|---|---|---|---|
| 1 | UPI outage: UPI failure rate 9% (normal about 2%), 80% of failures `BANK_SERVER_DOWN` | Maharashtra, Aug-2025 | `SELECT state, date_trunc('month', txn_date) m, avg(CASE WHEN status='FAILED' THEN CAST(1 AS DOUBLE) ELSE 0 END) FROM txn_fact WHERE channel LIKE 'UPI%' AND txn_date BETWEEN DATE '2025-06-01' AND DATE '2025-10-31' GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 5` |
| 2 | Festive travel surge: TRAVEL share x2.5 for South-zone customers | South, Oct-Nov 2024/2025/2026 | `SELECT zone, month(txn_date) mo, sum(CASE WHEN category='TRAVEL' THEN 1 ELSE 0 END) * 100.0 / count(*) FROM txn_fact WHERE txn_date BETWEEN DATE '2025-08-01' AND DATE '2025-12-31' GROUP BY 1, 2 ORDER BY 1, 2` |
| 3 | ATM decline: cash withdrawals fall to 45% of their Jan-2024 share by Dec-2026, while UPI grows | All, 36 months | `SELECT date_trunc('month', txn_date) m, sum(CASE WHEN channel='ATM' THEN 1 ELSE 0 END) * 100.0 / count(*) FROM txn_fact GROUP BY 1 ORDER BY 1` |

Measured values for each story are in the validation report (step 2.6).
