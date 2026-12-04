# Sub-ledger CDE jobs: sizing for Phase 4b

Phase 4a (2026-12-04). An estimate from measured local timings and the measured cluster scale;
4b replaces it with the first cluster runs.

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
