# Sub-ledger CDE jobs: sizing for Phase 4b

Phase 4a (2026-12-04). An estimate from measured local timings and the measured cluster scale;
the first cluster run (Phase 4b, same day) is under "Measured" below, and the incremental-writes
design for Phase 4c after it.

## Window (R39)

The sub-ledger DAG waits on a snapshot sensor (Spend silver for run_date, DQ passed) and starts
no earlier than **01:00 UTC**; it must finish by **04:00 UTC**. Headroom rule: at most half of the
window, **90 min**, at 10.1x.

Neighbours on the shared vcluster (100 CPU / 300 GiB quota), from `cde job list`: Collections
00:30 (about 21 min), CXR 01:30, MCC live stream 03:30 daily, CASA-ALB 06:00 on the 1st. CXR and
the MCC stream overlap the window, so the jobs cap their executors (below) instead of taking the
quota.

## Inputs

- **Scale.** Cluster vs laptop, measured 2026-12-04 (Impala counts): customers 196,635 / 19,416 =
  **10.1x**; days 611 / 543 = 1.125x; spend_event 31,861,818 / 2,801,881 = **11.4x** (= 10.1 x
  1.125). The jobs rebuild the full history each run (full MERGE, Phase 2 note), so today's work
  scales with 11.4x; 10.1x is the per-day factor R39 names. Both are shown.
- **Local timings**, full book as of 2026-09-25 (`run_subl_local.py legs settlement ops journal
  balances gl recon candidates dq --sample 1`, local[12], 12 cores, driver 12g, 2026-12-04;
  exit 0, 30 of 30 checks PASS): 590 s in all.
- **CDE fixed cost per job:** ~60 s for a job that does almost nothing (scratch run 1446, two
  DROP TABLE); 1.5 min is used per job to cover executor ramp-up.
- **Throughput factor.** Cluster wall = local wall x scale x (12 local cores / 32 executor cores)
  x 1.3 (S3 and Iceberg I/O, shuffle over the network vs a laptop SSD). That is 4.9x the local wall
  at 10.1x and 5.6x at 11.4x. Conservative: the B3 scratch MERGE (10M rows on 8 executor cores)
  ran in about 4x the laptop's time for 1M rows on 12 cores, against 15x if it scaled linearly;
  small laptop jobs are overhead-bound, so the factor is not tighter than this.

## Executors

Per job: 4 cores / 16 GB executors, dynamic allocation min 1, initial 2, **max 8** (32 cores);
driver 4 cores / 16 GB (local runs needed 8-12 GB for the plan strings: Phase 1 note). Peak about
36 cores and ~150 GiB, about a third of the quota, leaving room for CXR and the MCC stream.
`balances` and `gl` read journal_line only and can run in parallel; the rest is a chain.

## Estimate per stage

| Stage (CDE job) | Local | 10.1x | 11.4x (today) | Notes |
|---|---:|---:|---:|---|
| pre-flight (sensor, check_pins, pin_sources) | - | 2 | 2 | R36 check + 8 pins |
| legs (generate_legs) | 122 s | 11.5 | 12.8 | simulation per account in applyInPandas |
| settlement (generate_settlement) | 229 s | **20.2** | **22.7** | **bottleneck**: 39% of the local time |
| ops (generate_ops_actions) | 33 s | 4.2 | 4.6 | |
| journal (build_journal) | 50 s | 5.6 | 6.1 | ~88M lines at 10x (Phase 2 estimate) |
| balances (build_balances) | 24 s | 3.5 | 3.7 | parallel with gl |
| gl (gl_rollup) | 12 s | (2.5) | (2.6) | parallel with balances: off the critical path |
| recon (reconcile_rules) | 81 s | 8.1 | 9.0 | |
| candidates (match_candidates) | 10 s | 2.3 | 2.4 | |
| dq (dq_check_subl) | 29 s | 3.9 | 4.2 | 30 checks |
| **Critical path, min** | 590 s | **~61** | **~68** | gl in parallel |

Minutes unless stated. The score stage (CAI, 5b) is not included.

## Verdict

- **Fits:** about 61 min at 10.1x and 68 min at today's 11.4x, against 90 min (50% of the window).
  From 01:00 UTC the run ends around 02:00-02:10, about 1 h 50 min before 04:00.
- **Bottleneck: settlement** (generate_settlement, ~20-23 min, a third of the run), then legs
  (~12 min) and recon (~8-9 min). These three are 65% of the critical path; tune them first if 4b
  measures more than this.
- **Growth.** The full-history rebuild grows with the days: ~0.16% a day, so one more year
  (611 -> 976 days) adds ~60% to the data-bound part (55 of the 68 min), about 100 min in all, over the 90 min limit
  by end-2027. Incremental writes (new days only, the Phase 1 and 2 open item) remove that; plan
  them in 4b before the first cluster month-end.
- 4b checks this estimate on the first cluster run per stage and records the measured times here.

## Measured (Phase 4b, 2026-12-04)

First full-volume run on the cluster: as_of 2026-12-02, full history from Apr 2025 (611 days),
run subl-20261202-238b0608, stages run by hand in the R40 order (CDE runs 1454-1464). Wall time
from the CDE run's start to its end. Executors, spill and peak task memory from each run's Spark
event log (`cde run logs --type driver/event`, complete once it ends with ApplicationEnd; read
right after a run it can still be partial). The Spark history server sits behind Knox SAML SSO,
which the CLI cannot pass, so the event log is the source.

| Stage (CDE run) | Measured | Estimate (11.4x) | Executors (x 4 cores) | Tasks | Spill | Peak task memory | Rows vs local |
|---|---:|---:|---:|---:|---:|---:|---|
| check-pins (1454) | 2.9 | 2 | 2 | 8 | 0 | - | - |
| legs (1455) | 7.9 | 12.8 | 8 (3 at once) | 7,965 | 0 | - | generated_leg 9.8x (after ops) |
| settlement (1456) | 16.2 | 22.7 | 8 | 46,748 | 0 | 0.81 GB | 11.05-11.38x |
| ops (1457) | 4.0 | 4.6 | 8 | 9,973 | 0 | 0.42 GB | ops_resolution 11.1x |
| journal (1458) | 3.6 | 6.1 | 8 | 957 | 0 | 1.51 GB | 90.5M lines, 10.8x |
| balances (1459) | 3.25 | 3.7 | 8 | 538 | 0 | 1.48 GB | 11.3x |
| gl (1460, parallel) | (1.4) | (2.6) | 6 | 205 | 0 | 0.24 GB | 2.4x (GL x branch x day) |
| recon (1462) | 6.85 | 9.0 | 8 | 6,139 | 0 | 0.75 GB | 11.1-11.9x |
| candidates (1463) | 2.5 | 2.4 | 8 | 3,341 | 0 | 1.54 GB | 12.9x |
| dq (1464) | 3.8 | 4.2 | 7 | 17,194 | 0 | 0.88 GB | 30 checks |
| **Critical path** | **51.0** | **~68** | | | | | gl in parallel |

Minutes. No OOM and no failed task in any run; peak task memory at most 1.5 GB against 16 GB
executors. Every stage but candidates ran under its estimate; the throughput factor (1.3) was
conservative. Settlement is still the bottleneck (32% of the critical path). The first recon run
(1461) failed after 2.8 min on a Spark 3.5 API difference (`F.substring` with a Column length,
Spark 4 only; fixed in b66f439) and is not counted.

Rows: generated_leg is 9.8x, not 11.4x, because the bank-level legs (INTEREST_ACCRUAL,
ATM_REPLENISH, OPENING_ATM_CASH) scale with days only and the opening legs with accounts; every
customer and OPS leg type is 11.0-12.0x. trial_balance_daily is 2.4x: the same 103 branches and
27 GLs, 1.125x the days, and denser GL x sub-key x product combinations per branch-day.
match_candidate scales with the open items (12.9x).

Storage: journal_line 4.2 GB, recon_match_exact 2.3 GB, settlement_line 2.1 GB, the five stl_*
files 1.5 GB, account_balance_daily 1.1 GB, generated_leg 0.5 GB; about 12 GB in all.

**Verdict:** 51 min at 11.4x, 57% of the 90-min budget; from 01:00 UTC the run ends around
01:55 plus the Airflow overhead (a minute or two per task).

## Incremental writes (design for Phase 4c)

Status (2026-12-06): settlement is incremental (`subledger/incremental.py`, 75-day lookback, rows
after the tables' high-water mark replaced by a scoped DELETE and an append). On the cluster it
took 5.1 min against 15.2 in full and matched the full rebuild row for row. The other stages
below are still full rebuilds. The weekly full rebuild runs when the DAG run date is a Sunday
(`incremental.full_rebuild_weekday`), first on 2026-12-13 (as_of 2026-12-11).

Today every stage rebuilds the full history. A stage's time is a fixed part (about 1.5 min: pod
start and executor ramp-up) plus a data part that grows with the days. One more year
(611 to 976 days, 1.6x) on the measured run: 9 x 1.5 = 13.5 min fixed + 37.5 x 1.6 = 60 min data,
**about 74 min in 12 months**, inside 90 but with little headroom, and over it a few months
later. Incremental writes make the data part depend on a fixed lookback window, not the history.

Precondition: prefix stability. A row dated on or before the previous as_of never changes when
a later as_of runs (Decision 42; the first scheduled run on 2026-12-05 checks it on the
cluster: `docs/sessions/R1_FOLLOWUP_SESSION.md`, step 3). Then each stage rebuilds only the
rows whose date can still change, and writes them with a MERGE whose delete scope is that
window. The window per stage is the longest lag that can still produce a row dated after the
previous as_of:

| Stage | Recompute (window) | Why this window | Data share today / in 12 months | Expected today | In 12 months |
|---|---|---|---:|---:|---:|
| settlement (first) | legs with txn_date >= as_of - 72 d; lines with settle_date in the window | chargeback 20-60 d + recovery line up to 11 d; every other lag <= 3 d | 12% / 7% | ~3.3 | ~3.3 |
| legs | the account-months of as_of's month and the one before | the simulation runs per account-month; calibration_days 30 | 10% / 6% | ~2.1 | ~2.1 |
| ops | breaks opened >= as_of - 130 d | aged transfer 30 + review 60 + lag 10 + outcome 15 + duplicate 10; escalation at 90 | 21% / 13% | ~2.0 | ~2.0 |
| journal | legs with value_date > previous as_of, and the legs settlement and ops rewrote | posting is 1:1 per leg | <1% | ~1.6 | ~1.6 |
| balances, gl | days > previous as_of, from the previous closing balance | running sums | <1% | ~1.7 | ~1.7 |
| recon | items open at the previous as_of + items and lines dated >= as_of - 72 d | the settlement window; R1 pairs are stored once (Decision 42) | 12% / 7% | ~2.1 | ~2.1 |
| candidates | unchanged (already a snapshot of the open items) | | - | 2.5 | 2.5 |
| dq | unchanged in 4c (full-history checks) | the checks are the safety net for the windows | 100% | 3.8 | ~5.0 |
| check-pins | unchanged | | - | 2.9 | 2.9 |

Expected: **about 22 min today and about 23 min in 12 months**, against 51 today and ~74 in 12
months for the full rebuild. Settlement goes first: it is the largest data part (14.7 of 16.2
min) and its window is the shortest relative to the history.

Notes for 4c:
- The windows come from config (`settlement.chargeback_days_max`, `chargeback_recovery_days_max`,
  `ops.*`), computed in code, not hard-coded, so a config change widens them.
- A full rebuild stays available (`--full`) and runs on each month-end, so a window bug cannot
  persist past a month; dq compares the incremental and the full rebuild on that day.
- dq can later check full history on month-ends only and the window on other days.
- The windows assume the volume per day stays near today's; customer growth scales the data parts
  linearly.
