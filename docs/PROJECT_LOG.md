# Project Log

Purpose: recover full context in a new session without replaying any prior
conversation. Chronological, most-recent-day-last. Times are IST (UTC+5:30)
unless marked UTC; the platform (CDE CLI, Impala) reports UTC. Cross-refs:
`PLAN.md` (names, access, decisions, phase checklist), `README.md`
(architecture and how to run), `docs/DEMO_RUNBOOK.md` (setup and demo script).

## 2026-09-29: Day 1

### Spec review

Reviewed the build spec against the four sibling repos (Mule, Collections, CASA,
Churn; all local, none modified) and the Cloudera AI MLOps workshop. Adopted as
`PLAN.md` decisions:

- The CAI daily run becomes three chained jobs, Feature Engineering -> Model
  Training -> Model Evaluation, handing off through `artifacts/<run_date>/`; the
  DAG grows to 10 tasks and 7 Airflow Variables (decision 1).
- CI gains a `train-validate` job that runs the real models on CPU with the KPI
  gate enforced: GitHub -> Train & Validate -> KPI Gate (decision 2).
- The spec's "14 category shares sum to 1" conflicts with cash, P2P and
  uncategorised spend existing; shares use categorised merchant spend and
  `uncategorised_share` is separate (decision 3).

### Phase 0: scaffold + spike

- venv (Python 3.11): sentence-transformers 6.1.0, chronos-forecasting 2.3.2,
  torch 2.14.0, transformers 5.17.0, pyspark 4.0.1, great_expectations 1.23.2,
  pandas 2.3.3 (pip first resolved pandas 3.0.6; every requirements file now pins
  `pandas>=2.2,<3` like the siblings), streamlit 1.64.0, scikit-learn 1.9.1.
  `HF_HOME=.hf_cache` (gitignored) holds both models.
- Spike (`scripts/spike_models.py`): MiniLM 2,250 texts/s CPU, 5,321 MPS;
  Chronos-2 224 series x 12 weeks 0.88 s CPU, 0.76 s MPS (decision 7).
- Copied from Churn and adapted: `spend/config.py` (`SPEND_` overrides),
  `scripts/run_cde_local.py` (adds a `categorise` stage and `--stub`, pins
  `TZ=UTC`), the `commit-msg` hook, `.gitignore` (+ `artifacts/`), Dockerfile
  (app only, from Mule), `cdsw-build.sh`, `.env.example`.
- New: `spend/features.py` (column contract), `spend/schema.py` (CAI outputs, no
  reserved words), `spend/storage.py` (parquet + Impala; Decimal -> float;
  5,000-row chunks for `customer_persona`).

### Phase 1: bronze generator

- One customer is one pure-Python simulation (`simulate_unit(idx, seed, until)`):
  profile, products and trips are drawn for the whole world first, then a day-by-day
  loop runs to the as-of date. Every draw for a day depends only on earlier days, so a
  later as-of adds rows and never changes one (tested for 7 units, including idx 150,000).
- 7 hidden archetypes set category mix, channel preferences, spend level, ATM / P2P
  habits and trips; ~1.5% relocate for good while the CRM keeps the old pincode.
  Seasonality: Diwali electronics / apparel, summer and year-end travel, school fees
  in April and June, salary-week spend.
- Tuning: first pass gave 187 events per customer (~37M at 200k, spec 25-30M);
  `PURCHASE_SCALE = 0.68` brings it to ~151.
- Fixes found while testing:
  - 395 UPI payments in the 20k book used a payer VPA the registry did not have yet
    (a second VPA or credit card linked up to 60-90 days after onboarding, so recent
    customers transacted with it before the as-of load listed it). The primary VPA and
    debit card now start on the onboarding date; the second is used only once linked.
    0 unresolvable events in 3,000 simulated customers.
  - VPAs could collide across customers (name + 4 random digits: ~1,500 expected
    collisions at 200k); the suffix is now a base-36 bijection of the unit index.
  - The vowel-drop name variant never fired (lower-case pattern on an upper-case
    name); 153 merchants had a single variant. Every merchant now has 2-5.
  - Card e-commerce at a state utility biller (no head office) raised a KeyError on
    `CITY[None]`; the merchant city falls back to where the customer is.
  - `functools.lru_cache` wrappers cannot be shipped to Spark workers when the job
    module is not importable there (cloudpickle pickles them by reference); replaced
    with a plain-dict `_memo`.
- Spark path: `createDataFrame(rdd)` of nested rows took 280 s at 20k; `mapInArrow`,
  one pass per table, takes 47-50 s (decision 9). Duplicates 0.20% of UPI rows.
- Demo customers are planted purchases (decision 10) and tested: unit 0 travel in the
  4 weeks to 2026-09-25 >= 3x its prior norm; unit 1 all located UPI after 2026-08-24
  in Nagpur (440xxx) with the CRM still in Hyderabad; unit 2 >= INR 50k electronics
  in the 4 weeks to 2025-10-24.
- `pytest -q`: 40 passed.

### Phase 2: DQ bronze + silver

- `build_silver.py`: dedupe (latest ingested wins), CIF resolution (card_hash ->
  card_master -> account; payer VPA -> vpa_registry -> account; NB and CRM carry the
  CIF), one `spend_event` stream with channel, location, `merchant_key` and the
  Friday `week_end`. 20k book: 19,416 customers, 22,987 accounts, 2,801,881 events in 15 s.
- The first silver run put 57% of events on `home_fallback`. Two generator causes:
  utility and EMI purchases were drawn both as random purchases and from the monthly
  bill schedule (billers were 40% of UPI P2M), and every customer paid both bills
  from this bank. Now bills and EMIs come from the schedule only, each customer pays
  utility / phone bills here with 80% (heavy users) or 40% probability, local and chain
  QR codes carry a pincode 95% / 85% of the time, and 72% of UPI P2M goes to local shops.
  Result 48.2%; the rest is structural (decision 4). ~146 events per customer.
- `dq_check.py` copied from Churn with only the constants and the check functions
  replaced: 68 bronze checks (non-empty, keys, dates, batch, duplicates, amounts, MCC /
  entry mode / txn type / biller type sets, 9 orphan checks incl. home pincode, raw
  16-digit card numbers in 8 text columns), 23 silver checks (keys, dedupe ratios,
  unresolved share, channels, tiers, fallback share, events per day, Friday week_end,
  merchant_key presence, reconciliation per source against bronze recomputed
  independently). Gold checks are written against the `spend/features.py` contract and
  verified in Phase 4.
- `--inject-bad-data` (3,000 customers, scratch warehouse): one critical failure,
  `upi_txn.payer_vpa in vpa_registry` at 1.999% orphans; exit 1.
- `pytest -q`: 49 passed (the Spark `merchant_key` equals `spend.categorise.normalise`
  on ~1,000 payee names and variants).

### Phase 3: Categorise

- `spend/categorise.py`: MCC (modal MCC of a card key) -> SEED (exact normalised
  name) -> EMBEDDING (5-NN vote over the seed names) -> FALLBACK (nearest category
  description, else OTHER). `categorise_new` returns map rows with `model_id`,
  `first_run_date` and `run_id`. The map is append-only, so a key keeps its first
  category. The seed holdout (20% of variant names, by hash, never a canonical
  name) and the hidden-MCC holdout (5,000 card keys) are the functions the Phase 5
  evaluate stage gates on.
- First measurement, MiniLM alone: 0.819 on the seed holdout, a fail. A grid over k
  (1, 3, 5, 10) and a category-description prior (0 to 2) topped out at 0.82 on the
  seed holdout and 0.85 on card keys the seed index misses. Most errors are
  spelling-mangled payee names and shared owner names. A TF-IDF over character
  2-4 grams scored 0.93-0.94 on the same splits. Blending the two 50/50 with the
  prior gives 0.926 / 0.934 (decision 11), and the character half is the stub.
- `cai/jobs/categorise.py` (CAI job spend-categorise), in the Churn job shape:
  SPEND_RUN_DATE / SPEND_TRIGGERED_BY, `parse_known_args`, and exit only on
  failure. It reads new keys with `new_merchant_keys()` (Impala LEFT ANTI JOIN
  against the map, or pandas on parquet), appends them, and exits 1 if any key is
  still unmapped.
- Local stage on the 20k book: 21,466 keys in 29 s; 0 of 1,982,830 merchant events
  unmapped; a second run is a no-op. OTHER holds 6.2% of merchant spend.
- `pytest -q`: 60 passed.

### Phase 4: Gold + DQ gold

- `build_gold_features.py` builds a dense CIF x week panel (from the first extract
  week to the as-of week) with 13- and 4-week window sums. It then keeps the
  Friday snapshots from 2025-07-04 plus the as-of date; a mid-week as-of date gets
  a partial last week. Customers are included from their onboarding date. Events
  join the merchant map (broadcast); a merchant event whose key is not in the map
  is UNCATEGORISED. Cohort series are dense (16 cohorts x 14 categories x
  complete weeks, 0 when a week has no spend) and carry the calendar covariates.
  The mix table explodes each event into its 8 dimensions. Values are rounded, so
  a rebuild of the same inputs is bit-identical.
- 20k book: 40-50 s per load. spend_features 1,208,205 rows, cohort 17,248, mix
  37,669. `dq_gold`: 27 checks, 0 failed, including shares summing to 1,
  uncategorised 0.0%, at least 52 weeks for all 224 series, the week vs the same
  week last year within 30%, and the mix reconciling to the cohort series in all 77
  weeks.
- Rerun: 0 rows differ between the two Iceberg snapshots, but the copy-on-write
  MERGE rewrote every file (decision 13).
- First cut of `away_share_4w` counted fallback events as home, which put the
  relocated demo customer at 0.67. Now it is measured on located spend only, plus
  `away_weeks_4w` to tell a move from a trip (decision 12). Adding the column
  meant dropping the local gold tables: MERGE `INSERT *` does not evolve the
  schema, so a column change on the cluster also needs a drop and rebuild before
  the first live load.
- Tests: the gold constants match `spend/features.py`, snapshot dates, and exact
  features for one customer with 6 events (13-week window edge, the four share
  families, uncategorised, salary weeks, trend, located away share and away
  weeks). Also the dense cohort grid over complete weeks only, and the mix
  category totals. `pytest -q`: 64 passed.

### Phase 5: Core ML

- Three stages in `spend/pipeline.py`, handing off through `artifacts/<run_date>/`:
  - `feature_engineering` pins the snapshots of features, cohort and map, reads
    the run's snapshot, the snapshot 4 weeks earlier, cohort weeks up to the
    run date, the calendar, the categoriser inputs and the previous published
    run. It writes `manifest.json` and the inputs.
  - `train_models` fits the personas, runs the categoriser holdouts, the
    backtest and forecast, and the signals, writing outputs and `metrics.json`.
  - `evaluate_models` applies the gate, builds `spend_model_run`, calls the
    tracker hook and writes the tables; `spend_model_run` goes last.
  - A failed gate writes only `spend_model_run` and `spend_backtest`, as
    evidence.
- Measured before building:
  - Chronos-2 vs seasonal naive on the 20k cohort series: 0.151 vs 0.195 WAPE,
    coverage 0.765, about 2-3 s per cut-off on CPU.
  - A single-week trend wrecks the earliest naive cut-off (0.28), which
    became decision 15.
  - KMeans silhouette topped out at 0.149. Clipping at +-3 sd gives 0.166
    with better ARI (decision 14). Stability with warm start or Hungarian
    matching is about 0.96 either way; Hungarian is kept, as the spec asks.
- Signals: the TRAVEL_SURGE norm is the prior 9 weeks (decision 16). RELOCATION
  needs `away_weeks_4w >= 3` (new `min_away_weeks` in the policy), a prior
  away share <= 0.3 and 4 or more transactions. All three planted customers
  fire: unit 0 TRAVEL_SURGE at 88x, unit 1 RELOCATION 100% for 4 of 4 weeks,
  unit 2 FESTIVE_ELECTRONICS INR 85k on 2025-10-24.
- Bug found by the first real two-date run: the 2026-09-18 run saw 0 map keys,
  because the one local categorise run stamped every key 2026-09-25. The
  hidden-MCC holdout was empty and the gate (rightly) failed an unmeasured KPI.
  The holdout now uses the whole pinned map.
- Real models, `data/parquet`, 2026-09-18 then 2026-09-25: both published. On
  2026-09-25 every gate check passes (stability 0.958 vs 2026-09-18), in 35 s.
  Stub run: 13 s, the gate fails on WAPE ratio 1.000 and coverage 0.500 by
  construction.
- Tests: `test_models.py` (scaler, fit, stable IDs across relabelled runs, new
  IDs for extra clusters, keep-k, naive trend and its guard, backtest cut-offs,
  KPIs, each signal rule and its negatives, each gate check failing) and
  `test_pipeline.py` (failed gate keeps only the evidence, two published runs
  chain IDs / stability / flow, reruns replace the day, stages need their
  inputs, run date must be a snapshot, Impala reads pinned with
  FOR SYSTEM_VERSION AS OF). `pytest -q`: 87 passed.

### Phase 6: CAI jobs + endpoint

- Jobs, each a thin wrapper over one `spend.pipeline` stage, in the Churn
  `daily_score.py` shape (`SPEND_RUN_DATE` / `SPEND_TRIGGERED_BY`,
  `parse_known_args`, exit only on failure):
  - `feature_engineering.py`
  - `train_models.py`
  - `evaluate_models.py`, which exits 1 on a failed gate unless
    `--ignore-gate`, and takes `--publish-on-fail` and `--dry-run`.
  - `daily_run.py`, all three stages in-process.
  - `backfill_history.py`, which loads the models once for the last N
    Fridays.

  With no run date, training and evaluation take the folder that feature
  engineering prepared last. The MLflow tracker lives in `spend/tracking.py`,
  shared by evaluation and `daily_run`.
- Real models, `data/parquet`, 2026-09-25, the three jobs one after another:
  - Timing: 1.7 s, 44 s and 0.8 s.
  - KPIs identical to Phase 5, and every gate check passes: 0.926 / 0.934,
    WAPE ratio 0.775, coverage 0.765, silhouette 0.166, stability 0.958.
  - Exit code 0.
- On a scratch copy of the store:
  - The stub run exits 1 (WAPE ratio 1.000, coverage 0.500), and 0 with
    `--ignore-gate`.
  - A real `--dry-run` exits 0 and writes nothing.
  - `backfill_history.py --weeks 3` runs 2026-09-11/18/25 in 90 s. All three
    publish, with stability 0.955 and 0.958 against the previous Friday.
- Endpoint (`spend/scoring.py`, `cai/model/predict.py`): four actions,
  validated like Collections' `validate()`. Unexpected errors come back as
  `{"error": ...}`, never a stack trace. The context is the latest *published*
  run by run date, with its scaler, centroids and pinned snapshot IDs, plus
  MiniLM, Chronos-2 and the seed index, loaded once per replica. Timing on the
  laptop CPU:
  - Context: 17 s.
  - Unit 0 profile: 1.6-2.3 s. He is a Tier-1 traveller with a TRAVEL_SURGE
    signal and INR 49k in Panaji.
  - Forecast: 1-1.9 s.
  - What-if: 0.1-0.2 s. TRAVEL x0 moves him to Tier-1 digital foodie.
  - Categorise: 0.02 s for 6 texts.
- Per-customer forecasts: the weekly P50 of an intermittent series is near 0,
  so the endpoint also returns a quantile-average mean and its 12-week sum
  (decision 17). Adding the 19 extra quantile levels left the cohort backtest
  unchanged.
- The endpoint's nearest-centroid persona agrees with the daily label for 98.6%
  of profiled customers (decision 18). What-if shifts that move people, sampled
  on 3,000 customers:
  - TRAVEL x2 moves 67, mostly into Tier-1 traveller.
  - ELECTRONICS x3 moves 235 into Tier-1 digital gadget buyer.
  - ATM_CASH x0.2 moves 228, mostly out of the cash-first personas.
- Categoriser limitation seen live: "PHONEPE*RAMESHKIRANA" comes out as DINING,
  because the run-together name's nearest seed is "phonepe rameshcafe", while
  "RAMESH KIRANA STORE" comes out as GROCERY. The demo request uses texts that
  were checked with the real model.
- Bug found by the scoring tests: a constant feature's standard deviation is
  about 1e-16, not 0. It escaped the zero-variance guard and was then rounded to
  0 in `scaler_json`, which gave NaN distances. Any scale at or below 1e-6 now
  becomes 1, both when the scaler is fitted and when it is loaded. Real runs
  were unaffected, since no persona feature is constant on the book.
- Tests:
  - `test_scoring.py`: validation messages, context from the published run,
    profile, dense customer series, forecast and totals, what-if mix
    consistency, categorise, never-raise, and the Impala read-back (by run
    date; IDs as strings, Decimal as float).
  - `test_cai_jobs.py`: MLflow tracker, three jobs chained through artifacts
    with env-driven run date and Jupyter `-f` args, default run date, exit
    codes, backfill Fridays, `predict.py`.
  - `pytest -q`: 114 passed.

### Phase 7: Spend Insights Console

- `app/streamlit_app.py` (10 tabs), `app/data.py` (cached gold reads, empty frames
  on a cold start, endpoint requests cached by their JSON), and `app/run.py`
  (the CAI Application launcher, copied from Churn).
- Sidebar: the run date (every run, including gate failures), the gate status
  and published flag, models and device, freshness as the last DQ run per layer,
  and whether Customer 360 goes to the endpoint or runs in-process.
- The tabs read gold and never scan silver:
  - Portfolio, Where and Channels read `spend_mix_weekly`. Where puts a
    caption on the home_fallback share.
  - Personas and Channels read the persona centroids and `persona_flow`
    (Sankey).
  - Forecast reads `spend_forecast`, `spend_backtest` and the cohort series.
  - Opportunities reads `spend_signals`, with filters, reach and a CSV
    download.
  - Data quality reads `dq_results`.
  - Lineage reads `spend_model_run`, with Hue queries for the snapshot and
    time travel.
- Customer 360 and the Categoriser call the scorer: profile, forecast with a fan
  chart and expected 12-week totals, what-if, and categorise.
- `data/parquet`, 20k book, run 2026-09-25:
  - All ten tabs render in 2.9 s with the stubs. With MiniLM and Chronos-2
    in-process, the first render takes 22 s (model load) and is cached after.
  - Portfolio shows INR 162.9 cr over 13 weeks, 488,446 transactions and 68.5%
    digital.
  - Unit 0's expected next 12 weeks: TRAVEL INR 19.8k, DINING INR 4.7k.
  - `python app/run.py` serves, and `/_stcore/health` returns ok.
- Tests (`test_app.py`, AppTest):
  - Every tab renders, including the sidebar DQ state, the failed-check list
    and the Sankey.
  - Customer 360 profile, forecast and what-if; an unknown CIF.
  - The live categoriser.
  - A failed-gate run says so and shows no personas; switching back to the
    earlier run clears the warning.
  - Cold start with no tables at all.
  - Cold start with only `spend_model_run`, where every tab shows its
    "not yet" message.
  - `pytest -q`: 121 passed.

### Phase 8: Orchestration + CI + docs

- `cde/dags/spend_dag.py`, adapted from Churn's DAG:
  - 10 tasks: `generate >> dq_bronze >> silver >> dq_silver >> cai_categorise
    >> gold >> dq_gold >> cai_feature_engineering >> cai_model_training >>
    cai_model_evaluation`.
  - The four `cai_*` tasks share one `trigger_cai_job(as_of, job_var)`. It
    posts `{"SPEND_RUN_DATE": as_of, "SPEND_TRIGGERED_BY": "airflow"}` as the
    run's environment and polls every 30 s, with a 90-minute deadline and
    retries=0.
  - Seven Airflow Variables. Without `SPEND_CAI_HOST` the CAI steps are
    skipped.
  - Daily at 21:00 UTC, `start_date` 27 Sep 21:00, created unpaused like the
    siblings.
- `cde/scripts/`:
  - `deploy_jobs.sh` and `deploy_dag.sh` are Churn's, with Spend's names.
  - `backfill_drill.sh` also starts `spend-categorise` over the API v2
    between silver and gold for each date, using stdlib Python and the four
    values from the environment. `SKIP_CATEGORISE=1` opts out (decision 20).
- CI (`ci.yml`):
  - `test` runs pytest, then generate / dq_bronze / silver / dq_silver at
    3,000 customers, stub categorise, gold / dq_gold / export, the stub daily
    run with `--ignore-gate`, and the DQ gate failing on cue. It uploads the
    parquet book.
  - `train-validate` (needs `test`) installs CPU torch, caches
    `~/.cache/huggingface`, downloads the book and runs the real daily run
    with the gate enforced.
  - The same sequence in scratch folders on the laptop took 174 s end to end.
    Stub run: WAPE ratio 1.000 and coverage 0.384 (both fail, as expected).
    Real run: 2,914 customers in 8 personas, accuracy 0.926 / 0.935, WAPE
    0.271 vs 0.390 naive (ratio 0.696), coverage 0.771, silhouette 0.166,
    214 signals. Gate PASS, exit 0.
- `sql/reports.sql`: 12 reports.
  - Covered: run lineage and KPIs, category mix, channel mix by week, home vs
    away, personas, persona moves, forecast by category, backtest WAPE and
    coverage, signals (summary and top 25), the categoriser's methods and
    newest keys, DQ by layer, and time travel.
  - All 13 SELECTs ran in local Spark SQL over the CI book.
  - Two fixes from that run: `is_home` is an int in silver (`= 1`), and an
    empty first-run `persona_flow` export had no types. The second is a
    scratch artifact; Impala has the DDL.
- Tests:
  - `test_orchestration.py` covers prefixes, deployed jobs pointing at real
    files, the DAG and drill running only deployed jobs, the 10-task chain,
    the CAI task to Variable pairs, `--db-prefix` repeated on every override,
    every triggered job reading `SPEND_RUN_DATE`, the schedule and
    registration names, and the CI shape (train-validate needs test, no
    `--stub` or `--ignore-gate`).
  - `test_reports_sql.py` checks every identifier in every statement: it
    must be a keyword, an alias, or a column of a table the statement reads
    (from `schema.py`, `features.py`, silver's `EVENT_COLUMNS` and dq_check's
    `RESULT_SCHEMA`). A misspelled column fails it.
- Demo texts checked with the real categoriser:
  - SWIGGY*BLR 5521 is FOOD_DELIVERY (0.81) and "ola cabs pvt" is TRAVEL
    (SEED).
  - SHARMA MEDICOS is HEALTH (0.79).
  - TANISHQ JEWELLERS falls back to OTHER, a brand with no type word.
- README and `docs/DEMO_RUNBOOK.md`. Cluster numbers and IDs are left blank
  for Phase 9.
- `pytest -q`: 132 passed.

## Phase 8b: CAI MLOps hardening (2026-09-29)

Ideas taken from the CXR Triage CAI build guide and adapted (PLAN decisions 21-23).

- `tests/test_cai_contract.py`: every script under `cai/` plus `app/run.py`
  follows the CAI job runtime rules. No module-level `__file__` (and an
  `except NameError` fallback), `parse_known_args`, and no `sys.exit` on
  success. A mutation to `sys.exit(main())` makes it fail.
- Feature hash (`spend.features.feature_hash()`, `aa21012976534ed4` at logic
  version 1.0.0):
  - It is written to the manifest, `spend_model_run.feature_hash` and MLflow.
  - Training refuses artifacts that carry another hash.
  - The gate checks it against the code.
  - The endpoint and app refuse a run with a different hash.
- Non-regression against the champion, meaning the published run the candidate
  would replace:
  - 8-Friday backfill with real models on a scratch copy of the 20k book
    (2026-08-07 to 2026-09-25): 235 s, every gate PASS.
  - Accuracy was 0.926 / 0.934 every week. The WAPE ratio was 0.799, 0.801,
    0.783, 0.788, 0.786, 0.791, 0.765, 0.775, so the largest weekly rise was
    +0.010.
  - Silhouette ranged 0.166-0.170 and stability 0.945-0.961.
  - A same-day rerun of 2026-09-25 as a dry run reproduced a WAPE ratio of
    0.775 against the champion's 0.775.
  - Tolerances set from these numbers: accuracy may drop at most 0.01 and the
    WAPE ratio may rise at most 0.03.
- GitHub -> CAI:
  - New `cai/jobs/sync_code.py` (job `spend-sync-code`) and `ci/cai_jobs.py`.
  - `ci/trigger_cai_pipeline.py` uses the standard library only.
  - `cai-pipeline` in `ci.yml` needs train-validate, runs on push only, is in
    concurrency group `spend-analytics-cai`, and is a no-op until `CAI_URL` is
    set.
  - Evaluation reads `SPEND_DRY_RUN` from the environment.
  - Runbook step 10 covers the three secrets.
  - Tested against a fake API v2 (order, per-job environment, gate rejection
    named, a failed job stops the chain, timeout, missing jobs) and a
    throwaway git repo (reset to the pushed commit, untracked `artifacts/`
    kept, a moved branch stops the chain).
- `pytest -q`: 178 passed. Not yet run against the live workbench (Phase 9).

## Phase 9: live on Cloudera (in progress, 2026-09-29)

- CDE (`deploy_jobs.sh`, 6 min): repository `rsingh-spend-anl-pipeline`, python-env
  `rsingh-spend-anl-python-env`, and the four Spark jobs, nothing else under
  `spend-anl`. Nothing of the sibling projects was touched.
- generate-bronze failed twice: run 2375 (200k) and run 2376 (20k).
  - Both wrote the six ref tables and then the driver shut down, with no
    traceback in `cde run logs` (it truncates on this vcluster, as Collections
    recorded).
  - Reproduced on local PySpark 3.5.4 (the cluster's runtime): `mapInArrow`
    checks for pyarrow on the driver and raises ImportError, and the env had
    only Great Expectations.
  - Fixed by pinning `pyarrow==25.0.1` in `cde/resources/requirements.txt`,
    with a test. The env rebuild took about 7.5 min.
- Chain for as-of 2026-09-25 at 200k customers, all verified in Impala rather
  than from logs:

  | Run | Job | Result | Wall |
  |---|---|---|---|
  | 2377 | generate-bronze | succeeded | ~4 min |
  | 2378 | dq-check bronze | succeeded, 68 checks, 0 failed | 131 s |
  | 2379 | build-silver | succeeded | 91 s |
  | 2380 | dq-check silver | succeeded, 23 checks, 0 failed | 134 s |

  - Bronze: crm_customer 194,490; cbs_accounts 228,835; card_master 218,463;
    vpa_registry 261,593.
  - Bronze transactions: upi_txn 16,138,066, card_txn 5,813,837, atm_txn
    4,264,583, nb_txn 1,895,604 (28.1M).
  - Silver: customer 194,076, account 228,835, spend_event 28,056,197.
  - Location sources: home_fallback 48.3%, upi_pincode 25.1%, atm 15.2%,
    card_city 11.4%.
  - 21,551 merchant keys await categorisation.
- Impala from the laptop: `.env` (gitignored) holds `SPEND_IMPALA_USER` /
  `SPEND_IMPALA_PASSWORD`, the same workload credentials the sibling projects
  use against the same warehouse.
- Categorise was the first CDW write, run from the laptop against Impala
  because there's no CAI API key yet (decision 24).
  - The first attempt failed on `CREATE TABLE` because `method` is reserved
    since Impala 3.0, and nothing was written.
  - `ImpalaStorage` now backtick-quotes every identifier it generates.
    `reports.sql` quotes `method`, and a test checks our columns against
    Impala's 409 reserved words.
  - Retry: 21,551 keys in 561 s (EMBEDDING 11,816, SEED 6,796, MCC 2,937,
    FALLBACK 2). Every silver key is mapped, with no duplicates.
- build-gold-features, run 2381: succeeded in 466 s.
  - spend_features has 12,075,228 rows over 65 snapshots, with 194,076
    customers on 2026-09-25.
  - Cohort series: 224 x 77 weeks. spend_mix_weekly: 39,717 rows.
    Uncategorised share 0.0%.
- dq-check gold, run 2387: 27 checks, 0 failed. It waited about 9 min in the
  shared queue, and `cde job run --wait` returned while the run was still
  "starting", so poll `cde run describe` instead.
- Daily run on the 200k book, from the laptop against Impala:
  - Dry run took 10 min; feature engineering's Impala reads were about 9 min
    of that.
  - Results: 193,370 customers profiled in 8 personas, silhouette 0.163, ARI
    vs the hidden archetypes 0.649.
  - Categoriser accuracy 0.925 (seed holdout) / 0.934 (hidden MCC, n=2,937).
  - Forecast: WAPE 0.100 vs 0.114 naive (ratio 0.872), P10-P90 coverage
    0.779, 14,908 signals. Every gate check PASS.
  - The WAPE margin to the 0.90 limit is 0.028, against 0.125 at 20k: larger
    cohorts are smoother, so seasonal naive does better.
- Publish (evaluation from the same artifacts): 18 min in total.
  - Rows: customer_persona 193,370 (about 8 min), persona_profile 8,
    persona_flow 0 (first run), spend_forecast 2,688, spend_backtest 10,752,
    spend_signals 14,908, spend_model_run 1.
- `sql/reports.sql` on live Impala: all 20 statements OK, 6-12 s each.
  Persona moves are empty on the first run.
- CAI project `rsingh-spend-analytics` (`8ze8-2kux-eik9-8pzv`) and its five
  jobs created with `ci/setup_cai.py` (decision 25).
  - The first `spend-sync-code` run (27 s) pulled `5f99510`.
  - The second failed after about 20 s with no traceback, and so did a
    throwaway diagnostic job that ran pip and wrote its output to a project
    file. That file stopped in the middle of the 553 MB `nvidia_cudnn_cu13`
    download: at 1 vCPU / 2 GB, pip is killed while it installs torch.
  - At 2 vCPU / 8 GB the install succeeded in 893 s, and the hash marker
    matches `requirements.txt`. `setup_cai.py` now resizes existing jobs to
    `ci/cai_jobs.py`.
  - API v2 has no job-run log endpoint. Project files are read with
    `POST /files/<path>:download` (a GET returns 404).
- 2026-09-25 as CAI jobs (triggered_by `cai-job`), in order: feature
  engineering 71 s, training 321 s, evaluation 277 s, 11 min in all against
  28 min from the laptop.
  - Run `20260925-9956bba8` replaced the laptop run for the date (one
    `spend_model_run` row, 193,370 `customer_persona` rows).
  - Same KPIs as the laptop run: k=8, silhouette 0.163, ARI 0.649, accuracy
    0.925 / 0.934, WAPE 0.0998 vs 0.1144 (ratio 0.872), coverage 0.779,
    14,908 signals, gate PASS. Feature hash `aa21012976534ed4`, MLflow run
    `wqym-trq3-pxqa-wqw9`.
- Model `spend-scorer` (`30e2f08e-8fcc-4433-b803-cdb7f55e3675`) created by
  `setup_cai.py` with a build that deploys itself.
  - Build 455 s, deployed at 617 s.
  - `SPEND_ENDPOINT_URL` and `SPEND_ENDPOINT_ACCESS_KEY` are set in the
    project environment.
  - `test_endpoint.py` against the deployment, with authentication on (the
    API v2 key is also accepted as the bearer): profile 16.8 s cold, then
    2.4 s; forecast 2.2 s; what-if 1.8 s; categorise 1.2 s.
  - It serves run `20260925-9956bba8`, feature hash `aa21012976534ed4`,
    source impala.
  - The planted customer is Tier-1 traveller with TRAVEL_SURGE. The what-if
    moves him nearest to Tier-1 digital foodie (5.54 vs traveller 5.81).
  - For now `SPEND_ENDPOINT_API_KEY` is the same API v2 key (Ravi's call); a
    separate Model API key would be narrower. Rerunning `setup_cai.py` set it
    and created the app `Spend Insights Console` (`4lrw-tk0m-9lr8-8x8m`,
    subdomain `rsingh-spend-insights`), which reached APPLICATION_RUNNING.
- Airflow: `cde/scripts/set_airflow_variables.py` created the seven
  `SPEND_CAI_*` Variables through the vcluster's Airflow API (Knox token for
  the workload user). The 16 other projects' variables are untouched.
- DAG deploy: `cde job create --schedule-paused` is rejected for Airflow jobs
  ("does not support setting schedule from outside of DAG"), and nothing was
  created.
  - With `catchup=False` and `start_date` 27 Sep, an unpaused registration
    would at once run the latest closed interval.
  - The DAG now sets `is_paused_upon_creation=True` (decision 26).
- After the push of `602e3f8`, `deploy_dag.sh` registered
  `rsingh-spend-anl-orchestration`. The Airflow API shows `is_paused` true
  and 0 DAG runs; the next logical date is 2026-09-27 21:00 UTC, so
  unpausing runs as_of 2026-09-27.
- First DAG run (unpaused 14:52 UTC, run 2390, as_of 2026-09-27): stopped
  in `generate_spend_bronze` (run 2391) by cluster capacity, not by the code.
  - The driver pod waited 17 min (14:55 to 15:12). Two executor pod requests
    were withdrawn as "excess" at 15:12:41.
  - After that, Spark logged "Initial job has not accepted any resources"
    every 15 s for over an hour. No other run on the vcluster was active.
  - Same job size as run 2377, which finished in about 4 min on 25 Sep:
    driver 4 cores / 8 GB, executors 8 cores / 12 GB, 2 minimum / 4 initial
    / 16 maximum. Larger executors would be harder to place, not easier.
  - An Impala `DESCRIBE HISTORY` from the laptop hung for 13 min at the same
    time.
  - Ravi moved the project to another cluster. On this one, at 16:17 UTC,
    runs 2390 and 2391 were killed and the DAG was paused again
    (`is_paused` true), so the nightly 21:00 UTC run does not fire.
- GitHub -> CAI: the secrets `CAI_URL`, `CAI_API_KEY` and `CAI_PROJECT_ID`
  were set with `gh secret set` from `.env` (values never printed).
  - Not exercised yet: the re-run of `cai-pipeline` was held while the DAG's
    CAI tasks could still run, so that sync-code could not reset code under
    them.
  - Chest-X-ray-Triage, set up the same way today, could not connect from
    GitHub's hosted runners to its workbench. Such workbenches are often not
    reachable from the public internet, which calls for a self-hosted runner
    (docs/DEMO_RUNBOOK.md step 10).
  - While the secrets are set, every push to main runs the chain against
    this workbench. If it is unreachable, the `cai-pipeline` check fails at
    the first API call (listing jobs), before any job starts.

### Phase 9b: the federal environment (from 2026-09-29)

- Ravi moved all projects to a new environment. The committed hosts were
  repointed in `523299c`.
  - The `cde` CLI logs in with the workload user and password
    (`auth-pass-file`): the environment is in another CDP account, so the
    old access key fails with "Environment ... not found".
  - `CAI_URL` was deleted from GitHub before that push, so `cai-pipeline`
    skipped.
- CDE: `deploy_jobs.sh` created the repository (cloned from GitHub), the
  python-env (built from PyPI in about 6 min) and four jobs.
- CAI: `setup_cai.py --skip-serving` created the project
  (`gq4g-0gpd-etm4-0j7n`) and five jobs. The model and app wait for a
  published run.
  - `spend-sync-code` installed `requirements.txt` in 751 s, so the
    workbench reaches PyPI.
  - The runtime `python3.11-standard:2026.08.1-b5` exists here as well.
- Airflow: the seven Variables were created. The DAG was registered paused
  (`is_paused` true, 0 runs).
- Bronze, run 1: rejected in 37 s. "queue root.dex-app-bxjjm2cr cannot fit
  application: task group request memory 84 GB, vcore 36.1, pods 5 larger
  than max queue allocation".
  - The vcluster's quota is below the go01 sizing (driver plus 4 initial
    8-core / 12 GB executors).
  - The jobs now use 4-core / 8 GB executors, 1 minimum / 2 initial / 16
    maximum (the new default in `deploy_jobs.sh`).
  - Run 2 was admitted after about 2.5 min and succeeded in about 21 min
    (about 4 min on go01 at the larger size).
- The rest of the 2026-09-28 chain succeeded:
  - dq bronze: 182 s, 68 checks.
  - silver: 153 s.
  - dq silver: 214 s, 23 checks.
  - CAI categorise: 165 s, 21,551 keys.
  - gold: 395 s.
  - dq gold: 152 s, 27 checks.
  - CAI feature engineering: 63 s.
  - All 118 checks passed.
- CAI training at 8 vCPU / 32 GB stayed in ENGINE_SCHEDULING for 20 min: the
  workbench had no node that size free.
  - Stopped and resized to 4 vCPU / 16 GB (now in `ci/cai_jobs.py`). It
    started at once and succeeded in 184 s (321 s at 8 / 32 on go01).
  - Evaluation: 205 s.
- Published run `20260928-d0b1059b` (triggered_by `cai-job`, feature hash
  `aa21012976534ed4`, MLflow `9jep-ssq2-t3wf-w8ql`):
  - 193,456 customers, k=8, silhouette 0.163, ARI 0.635.
  - Accuracy 0.926 / 0.934 (n=2,937).
  - WAPE 0.0998 vs 0.1144 (ratio 0.872), coverage 0.779.
  - 12,518 signals, gate PASS.
  - Gold rows: customer_persona 193,456, spend_forecast 2,688.
- Serving: model `spend-scorer` (`a9f47a25-97e5-4f99-a9f4-c91503d76028`) and
  app `Spend Insights Console` (`801g-3mb1-mub1-c9t7`) created by
  `setup_cai.py`. The endpoint key is the API v2 key, as on go01.
  - Model build 550 s, deployed at 703 s. The app reached APPLICATION_RUNNING
    in 31 s.
  - `test_endpoint.py`: all four actions answer (categorise 0.20 s) and serve
    `20260928-d0b1059b`, hash `aa21012976534ed4`.
  - The planted customer is Tier-1 traveller with TRAVEL_SURGE; the what-if
    moves him to Tier-1 digital foodie.
- The DAG now sets `max_active_runs=1` (`57396ee`): each run regenerates
  bronze and replaces its date's outputs, so a scheduled run must queue
  behind an earlier one, not overlap it.
  - Unpaused at 19:50 UTC. CDE run 17 (as_of 2026-09-27) started at once;
    the 21:00 UTC run (as_of 2026-09-28) queues behind it.
  - generate_spend_bronze 544 s, dq_bronze 324 s.
- GitHub -> CAI on the federal workbench works from GitHub's hosted runners.
  - The three secrets were set while CI for `57396ee` was running, but its
    `cai-pipeline` job still skipped: a run keeps the secrets it started
    with. Re-running that job picked them up.
  - Chain: sync-code (EXPECTED_GIT_SHA 57396ee), feature engineering,
    training and evaluation (dry run) all succeeded. "KPI gate passed for
    commit 57396ee".


## 2026-09-30: MLOps on the federal cluster (PLAN decision 27)

- The DAG's first two scheduled runs (as_of 2026-09-27 and 2026-09-28) both
  succeeded, with 0 failed DQ checks and the gate passed. The 2026-09-28 run
  (`20260928-9b0c34ed`) replaced the manual run of that date.
- AI Registry `model-registry-ml-9fcffe29-d21` was created at 11:43 IST. Before
  that, `GET /api/v2/registry/models` returned HTTP 500.
- Commit `68825eb`:
  - The persona model is logged to MLflow and registered. The DAG gained
    `refresh_endpoint`, and CI rebuilds `spend-scorer` when model code changes.
  - `deploy_dag.sh` updated the job and the schedule stayed enabled. Airflow
    parsed 11 tasks with no import errors.
  - GitHub chain: `model_code_changed=true`, gate passed, `spend-scorer` build
    8 min 0 s, deployed 2 min 48 s later. The old deployment was stopped
    automatically.
  - Evaluation for 2026-09-28 rerun in real mode (306 s) registered
    `spend-persona` version 1, `READY`. The version carries the MLflow run's
    params (run ID, snapshot IDs, git commit) and metrics.
  - The tags passed at creation were not stored. A version PATCH through the
    API v2 did not return within 18 minutes, so the champion is simply the
    highest version.
  - `refresh_endpoint` run for real, outside Airflow: registry version 1 gave
    run `20260928-9b0c34ed`. After the restart, the first correct answer came
    at 560 s.
- Commit `536fcb3`:
  - Float64 signature; registry lookup by highest version; added
    `ci/deploy_registered_model.py`.
  - Evaluation rerun (285 s) registered version 2. The GitHub chain rebuilt
    `spend-scorer` again, and it passed.
  - `deploy_registered_model.py` created the workbench model `spend-persona`
    from the registry. Version 1 build deployed, then version 2 built and
    deployed in 182 s.
  - Calls: version 1 answered HTTP 400 to every input format. A local MLflow
    3.1.4 check shows a float32 tensor signature rejects float64 input, while
    a float64 tensor accepts it.
  - Version 2 times out after 30 s on every call ("context deadline
    exceeded"), including 9 minutes after a restart. The replica logs are only
    in the UI.

## 2026-10-01: Public AI Registry, nightly run with refresh_endpoint

- The private registry was deleted. `model-registry-ml-83cd393d-eba` (internet
  access Public) was Ready at 00:46 IST, and `GET /api/v2/registry/models`
  answered 200 with no models.
- The evaluation rerun for 2026-09-28 (287 s) registered `spend-persona`
  (`ggkt-8lv2-u8hh-i0x0`) version 1, run `20260928-9b0c34ed`.
- The old workbench model `spend-persona` still pointed at the deleted
  registry. The API v2 refuses to delete a model (HTTP 501), and after it was
  deleted in the UI the API still listed it. So the registry model is now
  `spend-persona-registry` (`27b57519-fea0-4288-a7bb-335b8de23888`).
- Version 1 build: the build stayed "pushing" for the script's whole
  45-minute deadline, but its deployment came up. The script now waits on the
  deployment.
- Calls to it (8 persona centroids of 2026-09-29) returned personas 0 to 7:
  4.2 s for the first call, then 0.4 s, in all three MLflow request formats.
  So the private registry caused the timeouts.
- DAG run for 2026-09-29 (scheduled 21:00 UTC): all 11 tasks succeeded.
  - `generate_spend_bronze` 1,107 s; the DQ gates 444, 625 and 264 s; the
    CAI jobs 214, 513, 184 and 303 s.
  - Evaluation registered version 2, run `20260929-d12f93a1`, at 04:57 IST.
  - `refresh_endpoint` (63 s): `spend-scorer` served `20260929-d12f93a1`
    60 s after its restart. Its registry lookup returned nothing 40 s after
    version 2 was created, so it checked the run date instead. The same
    lookup finds version 2 now, and the task now logs why it falls back.
- `deploy_registered_model.py` moved `spend-persona-registry` to version 2
  in 185 s, and it answered personas 0 to 7 (3.1 s, then 0.3 s). A rerun is a
  no-op.
- New DAG task `deploy_registry_model` (12 tasks), beside `refresh_endpoint`.
  Run outside Airflow against the live API:
  - As-of 2026-09-29: the version 2 build exists, deployed, and the check call
    answered in 3 s.
  - As-of 2026-09-30, before tonight's run: no version for that date after
    1 minute (shortened for the test), so it skipped.
  - The first check call used all zeros and got HTTP 400. Requests of only
    whole numbers (0.0 or 1.0) fail; 0.5 or 1.5, or a single fractional value
    in the request, answer. The check uses 0.5s.
- `refresh_endpoint` and the new task both wait up to 5 minutes for the
  night's registry version.

## 2026-10-05: deploy_registry_model fix, CDV dashboard guide

- DAG runs for 2026-09-30 to 2026-10-03: every data, DQ and CAI task and
  `refresh_endpoint` (63 s each night) succeeded, and registry versions 3 to 6
  were registered. Each run was still marked failed:
  - `deploy_registry_model` failed after 3 s with HTTP 400 "Problem with field
    Kernel: value must be in list [python3 python2 r]". It copied the previous
    build's kernel, which the API reports as "Python 3.11".
  - The 2026-10-01 live test missed it: a build of version 2 already existed,
    so no build was created.
  - Fixed (kernel `python3`, tested). Run outside Airflow for 2026-10-03: new
    build of version 6, deployed at 183 s, answered at 188 s.
- `docs/CDV_DASHBOARD.md`: five SQL datasets for the CDV instance
  `IndianBank-Spend-analytics`, each tested on Impala (3 to 5 s):
  `ds_spend_mix` 13,854 rows (26 weeks), `ds_personas` 193,682,
  `ds_signals` 11,271, `ds_model_runs` 7, `ds_dq` 998.
  - Every `dim` of the mix sums to the same INR 3,297 crore, so each visual
    filters one `dim`.
  - Persona change in the 2026-10-03 run: 181,868 stayed, 11,748 moved, 66 new.
  - CDV has no URL in the CDW API, and sign-in is browser SSO, so the
    dashboard is built in the UI from the guide.

## 2026-10-05: CDV dashboard built as code

- With the instance URL and an API key in `.env`, the dashboard is built by
  `dataviz/build_dashboard.py`, the pattern used by the Collections project on
  this instance. The UI guide is replaced.
- `sql/dataviz_views.sql` (run with `scripts/run_impala_sql.py`) creates 7 views in
  `rsingh_spend_anl_report`:
  - `v_spend_mix`, 13,854 rows, 6,944 of them in the last 13 weeks;
  - `v_personas`, 193,682; `v_persona_runs`; `v_signals`; `v_forecast`;
  - `v_model_run`, 7 runs; `v_dq`, 30 days.
- The build created connection `rsingh-spend-anl-impala` (id 5) and the
  shared workspace `rsingh-spend-anl` (id 6: the workload user manages it,
  Everyone views it).
  - It imported 7 datasets, 40 visuals and 1 dashboard, "Spend Analytics - Insights",
    with 6 sheets (Portfolio, Where, Personas, Opportunities, Forecast, Trust),
    then moved the dashboard from the Private workspace into `rsingh-spend-anl`.
  - Re-run: the dashboard is updated in place.
- `--check` (directly on Impala, 69 s) and `--verify` (through the CDV Data API, 52 s):
  all 40 visuals answered.
  - Last 13 weeks: INR 1,609.4 crore, 4.84 M transactions, 68.4% digital.
  - Personas: 193,682 profiled, 11,748 moved.
  - Leads: TRAVEL_SURGE 7,373, FESTIVE_ELECTRONICS 3,845, RELOCATION 53.
  - Run 2026-10-03: accuracy 0.934, silhouette 0.161, WAPE ratio 0.855.
  - Latest DQ gates: 0 failed.
- DQ checks in the 2026-10-03 nightly run: 76 bronze, 23 silver and 28 gold (127).
  The 118 (68/23/27) quoted earlier is from the 20k book.
- The admin API lists dashboards only; a dashboard's visuals move with it.
- The connection caches results for 30 minutes, so a changed view (city tier
  as "Tier N", the gate floors as DOUBLE) shows in CDV after the cache expires.
- `tests/test_dataviz.py`: 8 offline tests. pytest: 210 passed.

## 2026-10-05: manual DAG run confirms the deploy_registry_model fix

- The scheduled run for 2026-10-04 (21:00 UTC) started before the fixed DAG was
  deployed (04:05 UTC), and `deploy_registry_model` failed with the same kernel HTTP 400.
- The Airflow REST API refuses a manual trigger for the workload user (HTTP 403).
  `cde job run --name rsingh-spend-anl-orchestration` started run 342 (as_of 2026-10-04):
  - All 12 tasks succeeded, in 49 min (05:49 to 06:38 UTC).
  - Bronze took 10.8 min; training 5.5 min; evaluation 5.1 min.
  - `refresh_endpoint`: spend-persona version 7 is champion (run 20261004-0e40dba8).
    `spend-scorer` served it after 60 s.
  - `deploy_registry_model`: new build of version 7 into `spend-persona-registry`,
    deployed after 181 s; a row of 0.5s scored persona 5 at 184 s.

## 2026-10-15: scripts/platform.py (stop / start / status), DAG timeouts

- Live inventory (read-only), 08:30-09:00 IST:
  - CAI project `rsingh-spend-analytics` (`gq4g-0gpd-etm4-0j7n`) on `federal-cml-ws`.
    - The app is now named "Spend Analytics Application - Live" (subdomain `spend-analytics`,
      4 vCPU / 8 GB), not "Spend Insights Console" as `ci/setup_cai.py` would create it. It is
      APPLICATION_STOPPED.
    - Models `spend-scorer` (3 deployments) and `spend-persona-registry` (4), all stopped. The
      retired `spend-persona` (linked to the deleted private registry) has 2, also stopped.
    - Five `spend-*` jobs, all manual schedule (Airflow starts them), no active runs.
  - CDE `federal-cde` / `federal-cde-vc`: four Spark jobs and the Airflow job
    `rsingh-spend-anl-orchestration` (`0 21 * * *`), whose schedule was already paused. No
    `rsingh-spend-anl-*` run was running or starting, and nothing was running on the vcluster.
  - DAG runs 594, 599 and 604 (9-11 Oct) each failed after about 1.5 h without starting a Spark
    child run. Run 617 (12 Oct) and its `generate-bronze` child 618 sat "running" for 2.3 days
    until they were killed at 03:24 UTC today, which is the stuck-run case the new timeouts stop.
    The cause of the 9-11 Oct failures is not looked at yet.
  - CDW `federal-impala-1` (Running) is the warehouse in `config/spend.yaml`; the Data
    Visualization instance is `IndianBank-Spend-analytics` (Running, shared with Collections).
  - No NiFi, Kafka, Flink or streaming jobs: those layers are left out.
- `config/platform.json` and `scripts/platform.py`, ported from O-G-Asset-Integrity-Lakehouse
  (not modified):
  - Layers cdw, cde and cai. Stop order cde, cai, cdw: the DAG is paused before CAI stops, so
    it cannot start a CAI job in between. Start order is the reverse, so the DAG is unpaused last.
  - Differences from the source:
    - The CDE start uses `cde job schedule unpause`, because this CLI has no `schedule resume`.
    - Runs and jobs are also filtered client-side with `startswith("rsingh-spend-anl-")`.
    - CAI credentials are read from `.env` itself, not from the shell.
    - The retired `spend-persona` is stopped but never restarted.
- Live checks:
  - `status` and `status --scope platform` read everything above. The CDE VC was AppInstalled,
    the CAI workspace modify:finished and the Impala VW Running.
  - `stop --dry-run`: nothing to stop in either layer.
  - `start --dry-run` would restart `spend-scorer` deployment `13c717b4` and
    `spend-persona-registry` deployment `cc95b200`, start the app and unpause the DAG.
  - `stop --scope platform --dry-run` would suspend the CDE VC, the CAI workspace and the Impala
    VW. Without `--yes-shared` and without `--dry-run`, platform scope refuses.
  - No real stop or start was run.
- DAG: `dagrun_timeout` 6 h, `execution_timeout` 90 min for the Spark tasks (default_args),
  CAI_DEADLINE_MIN + 10 min for the CAI tasks, and 45 min for `refresh_endpoint` and
  `deploy_registry_model`. `max_active_runs=1` was already set. `deploy_dag.sh` now refuses to
  redeploy while the DAG job has a run in "running" or "starting".
- Tests: `tests/test_platform.py` (9) and a DAG bounds check. pytest: 220 passed.
- DAG redeploy after the push of `24a1a1f`: the in-flight check found no run, but
  `cde repository sync` failed with "authentication required: Repository not found".
  - Cause: `partomia/Spend-Analytics` is now private on GitHub, and the CDE repository
    `rsingh-spend-anl-pipeline` has no credential.
  - The DAG job was not updated, so CDE still runs the version without timeouts; its schedule
    stays paused. The Spark jobs keep the last synced copy.
  - `spend-sync-code` on CAI pulls from the same GitHub repo and is likely affected too (not run).
  - Choices: make the repo public again; store a read-only GitHub token as a CDE credential and
    recreate the repository with it; or use a files resource built from `git archive`. Then
    re-run `deploy_dag.sh` before the next `platform.py start`.
- 09:30 IST: the repo is public again (it goes private again this evening).
  - gitleaks over all 38 commits found nothing, and no `.env` secret value appears anywhere in
    the history.
  - `deploy_dag.sh`: no run in flight, the repository synced, and the job was updated. Airflow
    parsed it with no import errors:
    - `is_paused` true, `max_active_runs` 1, `dag_run_timeout` 21,600 s;
    - `execution_timeout` 5,400 s on the 7 Spark tasks, 6,000 s on the 4 CAI tasks, and
      2,700 s on `refresh_endpoint` and `deploy_registry_model`.
  - The Spark jobs and the DAG now run the synced `6c28c18` snapshot, which keeps working while
    the repo is private. Only the next sync needs access.
- Why the nightly runs failed from 5 Oct (Airflow task instances; the dates are interval starts):
  - 2026-10-05 to 10-07: generate, dq and silver succeeded, then `cai_categorise` failed.
    CAI's `spend-categorise` runs were ENGINE_FAILED exactly 60 min after submission on each of
    5-8 Oct. API v2 has no run logs, so the cause has to be read in the CAI UI.
  - 2026-10-08 to 10-10: `generate_spend_bronze` failed with duration 0, so it never ran; each
    DAG run ended after about 1.5 h.
  - 2026-10-11: `generate_spend_bronze` ran for 195,513 s (2.26 days) until it was killed.

## 2026-10-15: spend-categorise failures (5-8 Oct) fixed

- Symptom: every nightly `spend-categorise` run on 5-8 Oct was ENGINE_FAILED exactly 60 min
  after submission.
  - `starting_at` and `running_at` equal `scheduling_at`, and all 120 of the DAG task's polls
    read "scheduling" (Airflow task log), so the engine never started and CAI kept no log.
- Cause: the per-user CAI quota. Every sibling project runs as `rsingh`.
  - The 06:10 UTC run on 5 Oct succeeded. At 12:04 UTC this project's app
    (4 vCPU / 8 GB) started on top of spend-scorer (4 / 16), spend-persona-registry (1 / 2) and
    the Collections, Mule, Churn and CASA apps and models.
  - From that night on, a 4 vCPU / 16 GB job could not be placed. The workbench nodes had room
    (4 x m5.8xlarge, plus a group that scales to 10 x m5.2xlarge).
  - Most of those workloads were stopped on 9 Oct and on 15 Oct; 7 vCPU / 18 GB runs under
    the user now.
- Fix:
  - `spend-categorise` goes from 4 vCPU / 16 GB to 2 / 8 (`ci/cai_jobs.py`, runbook, README).
    The live job was patched through API v2. A night finds 0 new keys (the merchant universe is
    fixed; the whole map, 21,551 keys, is from 2026-09-28), so the run takes seconds.
  - The DAG's CAI trigger now says when a run never left scheduling and points at the quota.
    Before, it only said "ended with status failed".
- Live check: run `qlt55pmrhwl2hher` (SPEND_RUN_DATE 2026-10-07, triggered_by manual) at 2 / 8
  was running within 15 s and succeeded at 30 s. Impala: 0 silver keys unmapped, and the map is
  unchanged.
- `scripts/platform.py` lists CAI job runs newest first (`sort=-created_at`): the API returns
  the oldest first, so a job with more than 20 runs would hide an active one (lesson from
  Collections).
- Before unpausing the DAG: keep this user's CAI apps and models few (spend-scorer at 4 / 16
  plus training at 4 / 16 is already 8 vCPU). The CDE vcluster is still shared: 8-10 Oct
  `generate_spend_bronze` never got an Airflow worker slot (queued timeout).

## 2026-10-15: scripts/platform.py renamed scripts/platform_ctl.py (CI fix)

- CI failed on every push from `24a1a1f` to `a161dad`, in "CDE jobs to silver":
  `module 'platform' has no attribute 'system'`.
  - Cause: `scripts/` is first on `sys.path` for every script run from it, so
    `scripts/run_cde_local.py` imported `scripts/platform.py` as the stdlib `platform`.
  - macOS loads `platform` at start-up, which is why the laptop never showed it. The skill
    already records this (from CXR) and names the script `platform_ctl.py`.
- Renamed to `scripts/platform_ctl.py` and dropped the `sys.path` workaround. New test: no file
  in `scripts/` may be named after a stdlib module. pytest: 221 passed.
- The skill's pending edits from other projects (the rename to `platform_ctl.py` and a merged
  duplicate bullet) were reviewed and look correct; they were left for those projects to commit.

## 2026-11-24: Databricks Free Edition, fed by a push from Cloudera

- Free Edition cannot read the project bucket (no storage credentials or external
  locations for your own S3), so Cloudera now pushes: DAG task `push_databricks` after
  `export_databricks` runs `cde/jobs/push_databricks.py` (CDE job
  `rsingh-spend-anl-push-databricks`, 1 / 2 GB driver, 1-4 executors of 1 / 2 GB plus 2 GB
  overhead). It copies the batches the Volume lacks over the Files API, files then manifest,
  and starts the pipeline `spend-cloudera-scd2` (`02_ingest_scd2.sql`, serverless) and waits.
  Commit `f34fa74`. pytest: 233 passed.
- Workspace `dbc-4fc428bf-54a6`: catalog `workspace`, Volume `spend_landing.cloudera_export`,
  scope `spend_tokens` (enc_key_v1 only), group `spend_pii_readers`. Token: a PAT that expires
  2027-02-22, in the CDE workload credential `rsingh-spend-anl-databricks`.
- CDE reaches the workspace (HTTP 401 without a token from a probe run, 1333).
- Run 1334 (dry run) stopped as intended: the Volume held a laptop test export of batch 1
  (snapshot 3382918986255363505 vs 9123428909333812348 on S3). The Volume was cleared.
- Run 1335 pushed batches 1-13 of all three tables in 7 min (spend_event batch 1: 16 files,
  5.5 GB). A full refresh of the pipeline took under 5 min. Current rows equal the manifests'
  I counts: customer 195,961, account 231,038, spend_event 31,046,359. Every event joins its
  customer on the token; `spend_silver_v.customer` decrypts all 195,961 `cif`s.
- Free Edition: groups are workspace groups, which `is_account_group_member()` does not see,
  so the workspace's `detok()` uses `is_member()`. The repo keeps the account-group check.
- Python logs of a CDE run are only in `cde run logs --id N --download-all` (driver_stdout.log),
  not in `--type driver/stderr`.
- Not yet seen live: the push starting a pipeline update on its own (the next nightly batch).
  Run 1330 (23 Nov) failed: generate_spend_bronze sat in "starting" and was killed twice at
  90 min (no room on the shared vcluster), so no batch 14 yet.

## 2026-11-26: new AI Registry, first nightly push, CAI right-sized to the user quota

- Databricks: DAG run 1346 (as_of 2026-11-24, rerun after the platform upgrade) exported batch 14
  and `push_databricks` (run 1358) uploaded it and started an incremental pipeline update, which
  completed. Current rows equal batch 14's `source_row_count`: customer 196,323, account 231,462,
  spend_event 31,471,437. Runs 1330 and 1336 had failed in `generate_spend_bronze` (vcluster full),
  1339 at `cai_categorise` (CAI host not resolvable during the CAI upgrade).
- New AI Registry `model-registry-ml-00576a42-222` (1.18.0-b19, public), empty. Registered the
  20261113-f39e688c MLflow run as `spend-persona` version 1 (READY in 6 s; the version tags are
  dropped, nothing reads them). Lookup, run_id / run_date params and paging work.
- A model deleted in the UI stays listed by the API with `deletion_status: "pending"` (the
  retired `spend-persona` since October), and its deployments 404. The deploy script, the DAG,
  `platform_ctl.py`, `setup_cai.py` and `trigger_cai_pipeline.py` skip such models. A build of
  the new version on the old `spend-persona-registry` failed (HTTP 500, "failed to get model"):
  it was linked to the deleted registry. `ci/deploy_registered_model.py` created a new
  `spend-persona-registry` (`8e4afb8e`) and deployed version 1 in 142 s; it answers in all three
  MLflow request formats (0.2 s warm).
- Impala: the rebuilt `federal-impala-1` passes `DESCRIBE rsingh_spend_anl_gold.spend_features`;
  the stale Metastore login is gone.
- Run 1346 then failed at `cai_model_training`: the POST timed out at 60 s but created run
  `se1isvrz5lt7k2cf`, which never left scheduling and was ENGINE_FAILED at 60 min. The app had
  failed the same way (09:25-10:25 UTC). Cause: the per-user CAI quota, about 12 vCPU (2 vCPU
  jobs ran at 12 in use; 4 vCPU workloads did not place at 10). The nodes had room.
- Fix:
  - spend-scorer 4 / 16 -> 2 / 8 (new deployment `fdb5bda7` of build d10cff3e), the app 4 / 8 ->
    2 / 8, spend-model-training 4 / 16 -> 2 / 12. The user's total with every app and model up:
    10 vCPU / 36 GB (EV 5 / 18), which leaves 2 vCPU / 12 GB for the nightly jobs, one at a time.
  - CAI 2.1 rejects a job PATCH without `runtime_identifier` (HTTP 500, check constraint
    `engine_or_runtime`); `setup_cai.py` now sends it.
  - DAG: `_start_cai_run` retries the run POST on network errors and 5xx (4 attempts), and
    before each retry follows a run of this job already created with the same environment, so a
    timed-out POST never starts a second run. Status polls survive a failed GET.
  - pytest: 235 passed.
- Follow-up: raise the per-user CAI quota (Site Administration > Quotas); every rsingh project
  shares it, so one more app elsewhere fills it again.

## 2026-12-01: nightly runs 26-30 Nov, app size pinned

- Run 1359 (as_of 2026-11-24, rerun after the CAI fixes): all tasks succeeded; registry version
  2 was registered from inside the CAI training job and deployed by `deploy_registry_model`.
- Nightly: 27 and 30 Nov succeeded (registry versions 3 and 4, both deployed). 26 Nov failed at
  `cai_categorise`, 28 and 29 Nov at `cai_model_training`: each run sat in scheduling for 60
  min (per-user quota). Every push since 26 Nov succeeded; 28-30 Nov each started a Databricks
  pipeline update that completed (26 Nov had no export: gold never ran).
- Cause on 28-29 Nov: the app was back at 4 vCPU / 8 GB. It carried `resource_profile_id` 5,
  and a restart (14:10 UTC 26 Nov, again 1 Dec) took the profile's size over the PATCHed one.
  With the EV apps and model up (5 vCPU) that made 12 of about 12. The app is now
  `resource_profile_id` 0 at 2 / 8 and kept it over two restarts.
- DAG: a run that went scheduling -> failed was reported as "ended with status failed"; the
  `started` flag was set before the terminal checks, so the final poll counted as a start. It
  now names the quota. pytest: 236 passed.

## 2026-12-02: Sub-ledger Phase 0 (foundations), branch `feature/subledger`

- Second product on the same dataset: a deposit and card sub-ledger with settlement
  reconciliation. Spec `docs/SUBLEDGER_SPEC.md` (rev 2, rulings R1-R6), plan as built
  `docs/SUBLEDGER_PLAN.md` (Decisions 1-20). PLAN.md has a "Products" section.
- Built: `config/subledger.yaml`, `gl_chart.yaml` (the spec's chart plus 3900, Decision 9),
  `posting_rules.yaml` (ordered, first match wins, posting and settlement journals);
  `subledger/config.py` (`SUBL_` env overrides, `rules_version` content hash) and
  `subledger/schema.py` (every table, its partitioning and MERGE keys, the source contract).
- Spend change, local only until the Phase 4 rollout (Decision 1): `silver.spend_event` gains
  `payee_vpa`, `card_hash`, `card_type`, appended after the existing columns; export rules
  encrypt / drop / keep. Silver rebuilt from the existing bronze (no regeneration): 2,801,881
  events; `payee_vpa` set on all 1,607,601 UPI events, `card_hash` and `card_type` on all
  581,532 CARD events, NULL elsewhere.
- Tests: contract (silver built from typed empty bronze, plus `card_master` and the ref tables),
  config (every journal balances by construction, every GL exists, every event shape finds a
  rule, rates in 0-1) and truth isolation (repo-wide, by name and by import, with a planted
  violation). pytest: 280 passed.
- Spend's local `daily_run.py --backend parquet` passes its gate (category accuracy seed 0.926,
  mcc 0.934, WAPE ratio 0.775, coverage 0.765), 37 s.
- R2 check: `.github/workflows/ci.yml` runs nothing on a push of a non-main branch; a pull
  request runs `test` and `train-validate` only; a manual dispatch from this branch would sync
  the Spend CAI project to it, so never dispatch from here. The branch is not pushed yet.
- Open: the generator's on-us share (16.7% of P2P end in `@dbnk`) and the NB primary-account
  rule (R4) are checked against data in Phase 1.

## 2026-12-02: Sub-ledger Phase 1 (legs + journal), branch `feature/subledger`

- Built: `subledger/keyed.py` (keyed hashes and RRN / ARN / UTR, Python and Spark agree),
  `simulate.py` (deposit credits, daily accrual, quarterly interest; card statements, interest
  and payments; pure numpy per account in `applyInPandas`, integer paise), `onus.py` (R3, a
  Fenwick tree, first assignment wins), `sources.py`, `posting.py`, `spark_io.py` (pinning
  via `{t}.history`, reads `VERSION AS OF`, Iceberg MERGE with delete-missing), `checks.py`;
  CDE jobs `cde/jobs/subledger/generate_legs.py` and `build_journal.py`; local runner
  `scripts/run_subl_local.py` (stages legs, journal, checks, verify). Plan Decisions 21-25 and
  a revised 16 (accrual legs per product per day).
- Local book as of 2026-09-25: `generate_legs` ~2 min, 1,022,557 legs, 2,522 card accounts,
  33,683 on-us VPAs (none without an eligible account). Journal: 7,840,440 lines in 3,824,438
  journals, 0 suspense lines (every NB event resolved its primary account, R4), DR = CR =
  24,513,766,938.53.
- Checks 1, 3, 4 PASS: every journal balances and the trial balance is zero on all 544 days;
  all 2,801,881 events posted exactly once (amount 9,627,298,080.01 matches silver by
  txn_date); GL 2390 zero on all 543 days it moves.
- Determinism and prefix stability PASS (verify, EXCEPT ALL over Iceberg snapshots, 8 of 8): a
  rerun reproduces every row of card_account, onus_vpa_account, generated_leg and
  journal_line; every row dated on or before 2026-06-29 from an as_of 2026-06-29 run is
  unchanged by the 2026-09-25 run.
- Overdraft incidence 1.89% of account-months (7,428 of 394,024) as of 2026-09-25, 2.15% as of
  2026-06-29 (17.5% before calibration, Decision 22). The formal check 7 lands in Phase 2.
- On-us payee is the payer's own account in 1 of 66,042 on-us payments (Decision 25).
- Clearing GLs (2300-2350) carry large balances and 1100 is net credit (-1.07 bn): expected,
  settlement journals arrive in Phase 3 (Decision 14), so a clearing balance is all unsettled
  items for now.
- `subledger/config.py` falls back to ruamel.yaml (as `export_parquet.py` does) for the CDE env.
- pytest: 303 passed (sub-ledger 67, including an end-to-end synthetic world with checks and
  the prefix property).
- Open for Phase 4: CDE driver memory (local runs use 8g; the plan string is large, tests use
  `localCheckpoint`); incremental writes instead of a full MERGE per run; Ravi's ruling on
  Decision 21 (`atm_id` from `bronze.atm_txn`). Anomaly injection stays in Phase 7.

## 2026-12-02: Sub-ledger Phase 2 (balances + GL), branch `feature/subledger`

- Rulings R7-R11 (Phase 1 review) are in `docs/SUBLEDGER_SPEC.md` and recorded as Decisions 26-30
  in `docs/SUBLEDGER_PLAN.md`.
- Built: `subledger/balances.py` and CDE jobs `build_balances.py` (dense account and card-account
  balances), `gl_rollup.py` (dense trial balance per GL x sub key x branch x product),
  `dq_check_subl.py` (Spend's GX `Check` / `run_checks` imported; results appended to
  `subl_ref.dq_results`; a critical or critical-provisional failure exits 1). `subledger/checks.py`
  is now one small frame plus a bound per check (`evaluate()` runs them without GX in tests).
  Runner stages `balances gl dq`; verify covers the new tables and `atm_custodian`.
- R7: `atm_txn (txn_id, card_hash, atm_id, amount, txn_ts)` and `pincode_geo` are in the source
  contract and pinned. R10: rule lines carry the party whose branch they book in (`branch_of` on
  UPI_ONUS), accrual legs are per product x branch x day, ATM opening and replenishment legs book
  in `subl_ref.atm_custodian`. A withdrawal at an own ATM books its 1300 line in the customer's
  branch (Decision 29), so each branch's trial balance nets to zero.
- `spark_io.write_table` now adds new schema columns (Iceberg ADD COLUMNS) and MERGEs with
  explicit columns and null-safe keys (`generated_leg.branch_code` was added to an existing table).
- All hard checks PASS on the local book as of 2026-09-25 (dq stage 25 s):
  1 journals balance (544 days) and the trial balance is zero each day; branch trial balance zero
  on all 55,488 branch-days; 2 customer balances = control GL on all 2,720 product-days; 3 all
  2,801,881 events posted once; 4 GL 2390 zero bank-wide on 543 days; 5 (pre-settlement form,
  critical-provisional) clearing GLs = cumulative spend_event + generated_leg on all 3,258 GL-days;
  6 every row's arithmetic and continuity (22,987 accounts, 2,522 cards), dense days, a 500-account
  sample recomputed from journal_line (9,073 account-days) and the daily aggregates; 7 overdraft
  1.79%; every one of 423,963 ATM events resolves to exactly one atm_id; 0 suspense lines.
- Overdraft (R11): 1.79% by the new definition (7,428 of 414,632 account-months, from
  account_balance_daily) vs Phase 1's simulation figure 1.89% (7,428 of 394,024). Same negative
  months; the 20,608 extra account-months are the one-day March 2025 months of accounts open at
  opening_date (their opening-balance row). Within 1-4%, no recalibration. By product: SA 1.66%,
  SALARY 1.68%, NRE 3.70% (insufficient_funds_flag), CA 2.24% (overdrawn_flag).
- Reports: 0 lines in HO (every journal has a party, a leg branch or an ATM custodian); the 2390
  inter-branch position is non-zero in all 102 branches as of 2026-09-25 (max |position|
  169,418.26). Custodians: 176 own ATMs held by 34 branches (one per city), none in HO.
- Determinism and prefix stability PASS for all 8 tables (16 of 16 comparisons), incl.
  account_balance_daily, card_account_balance_daily, trial_balance_daily and atm_custodian.
- Row counts (R9). Local, as of 2026-09-25 (544 days): account_balance_daily 11,866,582,
  card_account_balance_daily 1,299,924, trial_balance_daily 2,253,908, journal_line 7,840,440.
  Cluster estimate, not measured (200,000 customers vs 20,000 locally, so 10x accounts; as of
  2026-12-01, 611 days): account_balance_daily ~134M (10 x (11.87M + 22,987 x 67 days)),
  card_account_balance_daily ~15M, journal_line ~88M; trial_balance_daily ~2.5M (bounded by
  102 branches and 248 ATMs, not by customers). Size Phase 4 for ~240M rows written per run
  with a full MERGE; incremental writes would cut that to the new days.
- Open for Phase 3: check 5 becomes balance = open settlement items with the injected open breaks
  as tolerance; insufficient-funds debits on SA/SALARY/NRE as declined or reversed events (with
  reversal entries) are a candidate source of realistic reversal breaks (R11), not built.
- pytest: 308 passed (sub-ledger 72: branch pairing, dense balances, flags, custodian, tampering
  caught by checks 2, 5 and 6, prefix property of the new tables).

## 2026-12-02: Sub-ledger Phase 3 (settlement + reconciliation), branch `feature/subledger`

- Rulings R12-R17 are in `docs/SUBLEDGER_SPEC.md` (R8 superseded) and recorded as Decisions 31-37
  in `docs/SUBLEDGER_PLAN.md` (Decision 27 superseded).
- Built: `subledger/recon.py` (expected settlement per network, ref normalisation, ledger and
  settlement items, rule tiers R1 exact, R2 normalised ref + tolerance, R3 unique attributes,
  R4a many-to-one by batch, R4b one-to-many by ref; break queue with PENDING vs BREAK and ageing),
  CDE jobs `generate_settlement.py` (stl_* files, `settlement_line`, reversal and chargeback legs,
  `break_truth` with `known_on`), `reconcile_rules.py` and `match_candidates.py` (blocking + top-k,
  Jaro-Winkler / Levenshtein features). `build_journal` books one settlement journal per
  (batch, GL); negative amounts flip side; journal_line carries `counterparty`. `recon_match`,
  `break_queue`, `match_candidate`, `match_features` are snapshots partitioned by as_of, kept 35
  days (`spark_io.write_snapshot`); `write_table` takes a `delete_scope` for shared tables.
  `subledger/evaluation.py` writes `artifacts/subledger/recon_evaluation_<as_of>.json`.
- Local book as of 2026-09-25: 3,261,021 settlement lines; injected breaks AMOUNT_MISMATCH 9,436,
  CHARGEBACK 280, DUPLICATE 6,366, MISSING_IN_LEDGER 6,402, MISSING_IN_SETTLEMENT 9,458,
  ONE_TO_MANY 58,769 units, REFERENCE_NOISE 157,938, REVERSAL 7,763, TIMING 47,711. Legs:
  UPI_REVERSAL 5,878, chargebacks 241 debit + 39 credit card. journal_line 8,258,616, 0 suspense.
- Recon groups: R1 2,972,010, R2 83,628, R3 31,439, R4 56,675; 47,680 closed by a later file.
  Queue: 1,598 ledger PENDING, 32,306 ledger BREAK, 34,345 settlement BREAK.
- DQ: all hard checks PASS, including check 5 in its settlement form (6 clearing GLs), branch TB
  (56,031 branch-days) and reversal integrity (6,158 legs). Negative account-months before ->
  after reversals: CA 802 -> 796, NRE 571 -> 571, SA 3,278 -> 3,251, SALARY 2,777 -> 2,743.
- Evaluation (four sections):
  1 close rate 84.83% by count (257,741 of 303,826), 85.04% by amount; linkable breaks only
  92.79%. By type: TIMING 99.76%, ONE_TO_MANY 96.44%, REFERENCE_NOISE 94.67%, CHARGEBACK 100%,
  REVERSAL 50.55% (two-sided all closed; deemed/timeout stay open by design),
  AMOUNT_MISMATCH 0.31%. By file: atm 88.4%, bbps 84.1%, card 76.0%, neft 89.0%, upi 86.6%.
  2 precision: R1, R2, R4 no false matches; R3 142 false of 31,439 (99.55%).
  3 left open as they should be: DUPLICATE 99.92%, MISSING_IN_LEDGER 97.91%,
  MISSING_IN_SETTLEMENT 99.83%, REVERSAL deemed/timeout 100%.
  4 candidate coverage (k=5): 97.78% of 23,110 open true pairs (one-to-many 93.3%).
  Close-rate guard (50-95%) not triggered.
- Misses: rules close almost no AMOUNT_MISMATCH (fee/partial diffs exceed tolerance; left for the
  model), R3 makes 142 false matches, and the queue ageing is mostly 31+ days (ledger 30,209,
  settlement 32,192) because nobody works the queue over 18 months.
- Determinism: verify 34/34 PASS (rerun reproduces every table incl. snapshot as_of partitions;
  prefix rows <= 2026-06-29 unchanged). Run ~20 min; recon 38 s, candidates 17-33 s.
- Phase 4 sizing, per as_of locally: recon_match 3.23M rows / 126 MB, break_queue 68k / 2.3 MB,
  match_candidate and match_features 328k / 7-9 MB. At ~11x cluster scale with 35 retained
  as_of partitions, recon_match is ~1.2B rows / ~48 GB; consider shorter retention or storing
  only non-R1 matches.
- pytest: 314 passed (sub-ledger 78: settlement files and breaks, rules and queue, evaluation
  report, same-as_of snapshot determinism, tampering caught by check 5 and reversal integrity).

## 2026-12-02: Sub-ledger Phase 3.1 (rules precision, reconciliation team, suspense), branch `feature/subledger`

- Rulings R18-R22 are in `docs/SUBLEDGER_SPEC.md` and recorded as Decisions 38-42 in
  `docs/SUBLEDGER_PLAN.md` (Decision 36's retention superseded by 42).
- R18, rules precision. R3 tightened (key gl, network, amount, txn_date, counterparty, batch;
  exactly one open candidate on each side) and measured in auto mode: 207 matches, 172 false
  (16.9% precision). After R2's truncated-reference step only coincidental same-amount
  exceptions are left for it, so R3 is now suggest-only (`recon.r3_mode: suggest`, `auto` kept
  for measurement): its pairs become `match_features.r3_suggested` and rank first among the
  candidates. Before -> after (as of 2026-09-25): R3 31,439 groups / 142 false -> none; R1, R2,
  R4 0 false of 3,235,799 pairs (R2 groups 83,628 -> 121,941); rules close rate 84.83% ->
  87.21% by count, 85.04% -> 87.15% by amount (linkable only 92.79% -> 95.39%). Guard (50-95%)
  not triggered.
- Card files at 76%: the cause was reference noise that truncates the ARN. R2 needs equal
  normalised references, and R3 could not rescue them because the card counterparty never agreed
  between the ledger and settlement sides. Fix (applied, precision stayed 100%): R2 adds a truncated-reference step
  (cleaned line ref, >= 8 chars, a strict prefix of the item's, amount within tolerance, +-3
  days, unique both ways) and the card counterparty is null on both sides. Card 76.0% ->
  88.83% (reference noise 99.12%, one-to-many 98.75%). Other files: atm 88.6%, bbps 84.3%,
  neft 89.0%, upi 86.6%.
- R19, `generate_ops_actions.py` (new stage between settlement and journal) writes
  `subl_gold.ops_resolution` and OPS_* legs, posted through new rules with `gl: CLEARING`
  (4400 income, 5200 charges, 5300 write-offs, 2900 suspense). As of 2026-09-25: 266,904
  actions (CONFIRM_MATCH 193,326, REJECT_CANDIDATE 14,249, ADJUSTMENT 8,646, WRITE_OFF 1,142,
  CHARGEBACK_REQUEST 3,982, RETRIEVAL_REQUEST 20,780, AGED_TRANSFER 24,779); lag 1-10 days,
  skewed short. Recon applies them as tier OPS after R1-R4: 11,821 OPS groups; 94,686 actions
  skipped because the rules had already closed the break (the team is blind to the rules). A
  skipped action that carries a journal (11 adjustments here) applies to its members still
  open, so its journal never dangles.
- Label noise: 261 wrong confirmations of 193,326 (0.56% of the single-pair confirmations,
  0.135% overall; one-to-many confirmations never err). In recon only 1 false OPS pair of
  13,951 applies, because most wrong lines were already closed by the rules.
- R20: labels come from ops_resolution; `generate_ops_actions.py` is a truth reader like the
  other generators; the isolation test proves that a training module reading ops_resolution
  passes and that break_truth stays limited to evaluation and the generators.
- R21: check 5 leaves SUSPENSE items out (each nets to zero with its transfer line); new
  critical check "suspense 2900 = open transferred items, per age bucket and in total" PASS
  (2900 TB -2,853,128.18 = 27,668 items). Close rate with the team: 91.07% by count, 91.80% by
  amount (linkable 99.62%; amount mismatch 0.31% -> 91.39%).
  Queue ageing (BREAK): 0-1 252, 2-3 132, 4-7 173, 8-30 1,262, 31+ 207 (Phase 3: ~62k, mostly
  31+); PENDING 1,598. Suspense ageing: 0-30 1,752 items, 31-90 3,335, 91+ 22,581.
- R22: R1 pairs live once in prefix-stable `recon_match_exact` (2,972,010 rows / 128 MB);
  recon_match holds R2-R4 and OPS per as_of (288,131 rows / 13.2 MB, was 3.23M / 126 MB).
  Snapshots keep the last 7 daily as_of dates plus month-ends. Resize at ~11x: per as_of
  ~165 MB (recon_match 145, break_queue 14, candidates 6); in year one 7 + 12 partitions
  ~3.1 GB, plus recon_match_exact ~1.4 GB for the 18-month book (~1 GB a year more) and
  ops_resolution ~0.13 GB: ~5 GB in total, against ~48 GB for recon_match alone in Phase 3.
- DQ: 30 checks PASS. verify 38/38 PASS (ops_resolution and recon_match_exact prefix-stable on
  action_date / matched_on; reruns reproduce every table and snapshot partition).
- Misses: suspense only grows. 22,581 items are older than 90 days because nothing clears 2900
  (no write-off or escalation policy for aged suspense yet). The team's realised error in
  recon is ~0, not 0.5%, for the reason above. Rules still close almost no amount mismatches
  (0.31%; the team and the model handle those). 2,026 breaks remain open in the queue.
- pytest: 321 passed (sub-ledger 85: reconciliation team, R3 suggest only, exact table,
  tampering caught by the suspense check, truth isolation with ops_resolution).

## 2026-12-03: Sub-ledger Phase 5 (match model, gate, aged suspense, scorer), branch `feature/subledger`

- Rulings R23-R29 are in `docs/SUBLEDGER_SPEC.md` and recorded as Decisions 43-49 in
  `docs/SUBLEDGER_PLAN.md`. Local only: nothing touches CAI.
- Gate (as of 2026-09-25, model `subledger-match` version 1): **PASS on point estimate, Wilson
  LB 0.990 < 0.995; automation 0.8%: under review in 5.1.** Model precision vs truth 1.000
  (0 false of 362 matches, Wilson 95% lower bound 0.9895); rules + model 1.000 (651,536 rule
  pairs in the window); 336 of 40,278 manual confirmations made first (0.83%), median 2 days
  saved; 5,352 test positives (window 2026-06-09 .. 2026-09-25, not widened); feature_hash
  eadc0e59339980a7. The threshold (validation precision vs ops labels >= 99.7%) is 0.99983:
  ops-label precision 0.9971 on validation, 0.9894 on test, while truth precision is 1.000, so
  label noise pushes the threshold far up. Candidate coverage 0.225; model recall 2.7% (amount
  mismatch 18.0%, one-to-many 1.6%, reference noise 1.9%).
- Triage (R26) on the test window: macro F1 0.901 vs truth (MATCH 0.79, WRITE_OFF 0.93, CLAIM
  0.95, CUSTOMER_CREDIT 1.00, ESCALATE 0.83); rules suffice.
- R28 aged suspense: 22,581 items older than 90 days before, 12,223 after, all of them
  escalated (claims 7,455 raised, 5,118 recovered, 2,220 written off; 1,496 recoveries; 1,424
  customer credits; 694 small write-offs). The suspense check passes. Target missed: the 90+
  bucket is escalated only, but not small (duplicates 4,651, missing in ledger 4,738, partial
  amount mismatches 2,118 have no resolution under R28): R33 in 5.1.
- Scorer (R29): `cai/subledger/model/test_endpoint.py --local` answers match, classify_break and
  explain_balance. score as of 2026-09-25: 1,998 breaks scored, 1,675 triaged (ESCALATE 823,
  CLAIM 631, CUSTOMER_CREDIT 115, MATCH 99, WRITE_OFF 7). A rerun of score kept 28 APPROVAL items
  from the earlier score run and reported 0 new matches: score reads its own output (R32 in 5.1).
- Fixes: the test Spark session runs with 4 GB (the 1 GB default ran out of memory in the
  earlier-as_of test, which then overflowed the stack); the five sub-ledger CAI scripts resolve
  the repo root without `__file__` (CAI contract); the local runner clears Spark's cache between
  stages (verify's three pipelines in one session ran out of the 8 GB heap).
- DQ: 30 checks PASS. verify 38/38 PASS (as of 2026-09-25, prefix 2026-06-29; the score stage
  is not in verify yet: R32).
- pytest: 355 passed.

## 2026-12-03: Sub-ledger Phase 5.1 (two-band operating point, gate per band, score determinism, aged suspense II), branch `feature/subledger`

- Rulings R30-R33 are in `docs/SUBLEDGER_SPEC.md` and recorded as Decisions 50-53 in
  `docs/SUBLEDGER_PLAN.md`. Local only: nothing touches CAI. Same model and features as Phase 5
  (feature_hash eadc0e59339980a7); only the operating point, the gate and the scorer changed.
- R30 operating point (validation window 2026-02-24 .. 2026-06-08, 210 grid points, curves in
  `pr_curve.json` / `pr_curve.svg`): noise gap 0.0068 (truth 0.9811 vs ops labels 0.9743 on the
  1,909 labelled matches at the SUGGEST floor), so the AUTO ops target is 0.9882. **AUTO_MATCH
  threshold 0.97876**: 1,899 validation matches, truth precision 0.9995, Wilson LB 0.9970, ops
  precision 0.9920, truth recall 0.640. **SUGGEST threshold 0.81264**: cumulative truth precision
  0.9770 (2,084 matches); the band's own 185 pairs are only 0.746 correct.
- R31 gate (test window 2026-06-09 .. 2026-09-25, 5,352 test positives, not widened): **PASS**,
  registered as `subledger-match` version 3, the champion. AUTO_MATCH 1,999 matches, 1 false
  (a TIMING item), precision 0.9995, Wilson LB 0.9972 (765 needed for an LB of 0.995 at zero
  errors: 1,999 >= 765); rules + AUTO 0.999998 (651,536 rule pairs, 0 false); automation 1,800 of
  40,278 manual confirmations made first (4.5%, Phase 5: 0.83%), median 2 days saved; recall
  15.1% (Phase 5: 2.7%; amount mismatch 97.3%, reference noise 17.6%, one-to-many 11.0%,
  duplicate 0.9%); candidate coverage 0.225 unchanged. Side by side, the Phase 5 rule (ops
  precision >= 0.997, threshold 0.99983) on the same model and window: 362 matches, 0 false,
  Wilson LB 0.9895, 0.83% automation. Version 2 is the same model and numbers, registered by an
  earlier gate run on the same data.
- Miss: the SUGGEST band. Test: 168 matches, 40 false (TIMING 30, missing in settlement 5,
  one-to-many 4, reference noise 1), precision 0.762, Wilson LB 0.692; one-click share 0.3% of
  the manual confirmations, median 3 days saved; recall with SUGGEST 16.1% (+1.0 point). The
  0.97 floor holds only for the cumulative curve, which the AUTO band dominates. Reported, not
  tuned: its pairs are shown for maker-checker and never posted.
- R32 score determinism. Origin of Phase 5's 28 approvals: score_breaks wrote APPROVAL into
  break_queue, and a rerun scored only status BREAK, so those items were never rescored and the
  MERGE kept their old values (0 new matches). score now writes its own as_of snapshots
  `subl_gold.model_match` and `subl_gold.break_triage`, overwritten in full, and reads only
  reconcile_rules' snapshot, the silver lines and the champion. `spark_io.write_table` drops the
  model columns schema.py no longer has. Confirmed on the local tables: break_queue has no
  model columns and no APPROVAL status, recon_match has no MODEL tier. Score as of 2026-09-25
  (v3): 2,026 breaks, 8,695 candidates; AUTO 79 APPROVAL + 3 MATCHED, SUGGEST 3; identical in
  verify's two runs and in the score stage. test_score_is_deterministic passes.
- Triage (R26 with R33's mapping), test window: macro F1 0.889 (Phase 5: 0.901; MATCH 0.79,
  WRITE_OFF 0.93, CLAIM 0.86, CUSTOMER_CREDIT 0.975); rules suffice. As of 2026-09-25: 1,697
  triaged (CLAIM 1,069, CUSTOMER_CREDIT 500, MATCH 121, WRITE_OFF 7, ESCALATE 0, was 823 = 49%:
  duplicate copies now go to CLAIM and missing-in-ledger lines to CUSTOMER_CREDIT); 329 breaks
  got no label because they are younger than triage.after_days (Phase 5: 323 of 1,998).
- R33 aged suspense, as of 2026-09-25: the 90+ bucket holds 1,080 items (Phase 5: 12,223 after R28,
  22,581 before), all escalated and all unresolved amount-mismatch pairs (rounding 396, fee
  netted 320, partial 364, never worked by construction, ops.unresolved_share). Buckets 0-30
  1,752, 31-90 2,060. Actions: CLAIM_RAISED 14,307, CLAIM_RECOVERED 11,116, CLAIM_WRITE_OFF
  2,992, CUSTOMER_POSTING 4,321, OPERATIONAL_LOSS 733 (new GL 5400), FEE_ADJUSTMENT 1,832,
  RECOVERY 1,496, CUSTOMER_CREDIT 1,424, SUSPENSE_WRITE_OFF 694, ESCALATE 1,082. Break rates and
  difficulty are unchanged: generate_settlement only gained a NULL effective_date column. The
  suspense check passes.
- Fix: `test_an_earlier_as_of_gives_the_same_earlier_rows` hung in full GC (4 GB heap held by
  query plans, not data): the R33 resolutions union 16 branches, each carrying the whole decisions
  plan. `resolutions()` now checkpoints its suspense frame before it branches, and
  `generate_ops_actions.cloned_legs` (shared by the job and the test) keeps only the legs a
  missing-in-ledger line clones. Output unchanged; the test takes 39 s.
- DQ: 30 checks PASS. verify 40/40 PASS in 24 min (as of 2026-09-25, prefix 2026-06-29; score
  stage included: model_match and break_triage reproduce on the same as_of).
- pytest: 363 passed (sub-ledger 109: two bands, operating point and noise gap, gate per band
  with "too few", champion thresholds from the version's tags, R33 resolutions through the
  posting rules, score determinism).

## 2026-12-03: Sub-ledger R34-R35 (SUGGEST not released, laptop smoke runs), branch `feature/subledger`

- Phase 5.1 accepted. Rulings R34-R35 are in `docs/SUBLEDGER_SPEC.md` and recorded as Decisions
  54-55 in `docs/SUBLEDGER_PLAN.md`; Phase 5.2 added to the phase table. Local only.
- R34: AUTO_MATCH released, SUGGEST not (band precision 0.762 against 0.97).
  `model.operating_point.suggest_released: false`: score_breaks writes SUGGEST pairs to
  model_match as REVIEW_RANKED with no proposed adjustment; predict.py (`subledger/scoring.py`)
  answers REVIEW_RANKED for them, ranked by score; the gate's INFO line says "not released". The
  break queue's view of model output is model_match (Decision 52: break_queue carries none).
  Phase 5.2 (global one-to-one assignment, settlement-lag and competing-candidate features, the
  TIMING false matches) runs on CAI after the cutover.
- R35: `scripts/run_subl_local.py --sample` (default 0.10) reads the customers with
  sha256(seed, 'sample', cif) < 0.10 with their accounts, events, cards and ATM transactions
  (`spark_io.sample` inside read_sources), and writes `<prefix>_subl_*_smoke`,
  `artifacts/subledger_smoke` and the `subledger_smoke` experiment; a smoke gate never registers;
  score uses the full book's champion. verify needs `--smoke` or `--full`.
- verify --smoke (as of 2026-09-25, prefix 2026-06-29): 40/40 PASS in 8 min (full: 24 min);
  the sample is ~9.9% of the book (321,461 of 3,261,021 settlement lines, 206 of 2,026 breaks
  scored). Fixed Spark overhead keeps it above the hoped-for "few minutes". No SUGGEST pair fell
  in the sample, so REVIEW_RANKED is covered by unit tests there.
- verify --full (as of 2026-09-25, prefix 2026-06-29, sample 1, driver 12g): 40/40 PASS,
  0 FAIL, in 1692 s (28 min): 23 rerun-reproduces checks and 17 prefix-unchanged checks.
- pytest: 366 passed (REVIEW_RANKED decision and release switch, smoke names, whole-customer
  sample).

## 2026-12-04: Sub-ledger Phase 4a (cluster readiness, R1 runbook), branch `feature/subledger`

- Rulings R36-R39 are in `docs/SUBLEDGER_SPEC.md` and recorded as Decisions 56-60 in
  `docs/SUBLEDGER_PLAN.md`. Cluster work ran 04:07-05:21 UTC (window 04:00-13:00), scope
  project only.
- **A, read-only checks.**
  - Workloads: app running (2 vCPU / 8 GB), spend-scorer (build d10cff3e) and
    spend-persona-registry (b593a66c) deployed, schedule `rsingh-spend-anl-orchestration`
    (21:00 UTC) active, last run #1434 succeeded 21:00-21:37.
  - CDE: Spark 3.5.4, Iceberg 1.5.2 (`1.5.2.1.26.732.1000`, driver log of run 1437), runtime
    7.3.2.0-957, vcluster quota 100 CPU / 300 GiB (107 / 323 GiB requested at the time). Last 5
    nights per task: generate-bronze 5.8-7.9 min, dq-check ~3.0-3.5 min (x3), build-silver
    2.0-2.7, gold 3.2-3.7, export 2.5-2.7, push 3.6-4.3; DAG 37-39 min (28-29 Nov failed on the
    CAI quota, fixed 1 Dec). Silver is final at ~21:17 UTC.
  - Iceberg on silver.spend_event, account, customer and bronze.upi_txn, card_master, atm_txn:
    47 snapshots each back to 2026-09-29 (65.4 days), one current ancestor (nightly
    createOrReplace), no `history.expire.*` property, merge-on-read write modes, no job of the
    92 on the vcluster runs maintenance. `FOR SYSTEM_VERSION AS OF` the oldest spend_event
    snapshot read 28,170,594 rows and a full `sum(amount)` (2.2 s).
  - Scale (Impala counts vs the local book): spend_event 31,861,818 / 2,801,881 = 11.37x;
    upi_txn and atm_txn 11.38x; account, customer, card_master 10.1x; ref tables 1x. Customers
    196,513 vs 19,400 and days 611 vs 543: 11.4x = 10.1x customers x 1.125x days.
  - Export: spend_event at batch 22 (incremental, to snapshot 5344091594154111214, 77,022 rows,
    13.9 MB); push 3.8 min; Databricks incremental updates 1.0-1.3 min, the one full refresh
    (24 Nov) 4.4 min. Resync with the three columns: ~31.9M rows, ~6.8 GB.
  - CAI: API v2 GETs work (project gq4g-0gpd-etm4-0j7n); 130 runtimes listed (Spend uses
    pbj-jupyterlab-python3.11 2026.08.1-b5); `SPEND_ENDPOINT_API_KEY` equals the API v2 key
    (hash compared, R37); both models auth-enabled. No POST made.
  - Git: `ci.yml` triggers on push to main only (plus PRs, manual); the only workflow; no
    webhooks or rulesets.
- **B, sub-ledger-only writes** (dry run before each).
  - B1: `feature/subledger` pushed at cf4c372; no workflow run started.
  - B2: `rsingh_spend_anl_subl_{bronze,silver,gold,ref}` created (Impala), in the external
    tablespace beside Spend's databases.
  - B3, scratch test in subl_ref (`scripts/subl_iceberg_scratch.py` via `cde spark submit`, runs
    1443-1446, max 4 executors of 2 cores; `scripts/subl_iceberg_scratch_impala.py`): two 10M-row
    tables, merge-on-read and copy-on-write, one MERGE (2% updates, 0.5% deletes, 1% inserts over
    30 day partitions). Impala equals Spark in both modes after the MERGE and after maintenance
    (10,050,000 rows, sum 5,025,121,000.00, 200,000 updated): Impala reads Iceberg delete files.
    MERGE warm: MOR 6.5 s (4 data + 6 delete files), COW 8.4 s (all 30 files rewritten); cold
    13.4 / 9.8 s. Impala scan 1.4-2.9 s in both modes (noise). rewrite_data_files,
    rewrite_position_delete_files and expire_snapshots all work on 1.5.2 (MOR 28.5 s, COW 10.6 s;
    each back to 30 files, 0 delete files, 1 snapshot). Both tables dropped with PURGE; subl_ref
    empty; no CDE job or resource left. Default: copy-on-write; merge-on-read for journal_line,
    both balance tables, settlement_line, generated_leg and the stl_* files (Decision 60,
    `schema.MERGE_ON_READ`, set by `spark_io.write_table` at create).
  - B4: CDE repository `rsingh-spend-anl-subl-pipeline` on `feature/subledger` (ready; it has
    `subledger/`, which main lacks). No jobs.
  - B5: `docs/SUBLEDGER_SIZING.md`. Local full book (local[12], 12g): legs 122 s, settlement
    229, ops 33, journal 50, balances 24, gl 12, recon 81, candidates 10, dq 29 (590 s, 30/30
    PASS). Cluster estimate on executors capped at 8 x 4 cores: ~61 min at 10.1x, ~68 min at
    today's 11.4x, inside 90 min (half of 01:00-04:00 UTC, R39). Bottleneck generate_settlement
    (~20 min). The full-history rebuild passes 90 min in about a year: incremental writes in 4b.
  - R36: `spark_io.check_pins` (pre-flight, called by read_sources before any read; the 4b DAG's
    first task) exits naming each missing `table@snapshot` and the 7-day rule.
- **C, R1 runbook** (written, not executed).
  - The R1 change is three Spend files, all from 3d8b89a and unchanged since: build_silver.py,
    config/export.yaml, tests/test_cde_jobs.py. Branch `r1-silver-columns` (f9d61e5) = main
    1fdf8be + those files (path-limited cherry-pick; 3d8b89a also holds sub-ledger code). Local
    only, not pushed. Spend's suite on it: 236 passed (main's count: R1 extends an existing test).
  - `docs/R1_ROLLOUT_RUNBOOK.md`: pre-checks, 10 steps with command, expected output, time and
    go/no-go, and rollback. Found while writing it: `spend.start_batch` is one value for all
    three tables, so the export runs `--resync` (all three at batch N), not the spend_event-only
    resync the rules_hash change would make; `config/` is model code in CI, so the merge also
    rebuilds and redeploys spend-scorer; the push of a resync fails on purpose even with
    `--no-trigger`; main's cai-pipeline failed on a CAI read timeout on 1 Dec (manual
    sync-code fallback in the runbook). Volume 5.82 GB now, ~12.7 GB after the resync.
- pytest (feature/subledger): 369 passed (pin pre-flight, write mode per table).

## 2026-12-04: R1 rollout (silver.spend_event gains payee_vpa, card_hash, card_type), live

- Session `docs/sessions/R1_SESSION.md`, runbook `docs/R1_ROLLOUT_RUNBOOK.md`. Cluster work ran
  06:22-09:05 UTC (window 04:00-13:00), scope project only. Every go/no-go passed except the
  first spend-scorer redeploy (below).
- **Pre-checks** (06:22-06:30): no active CDE runs, last orchestration run #1434 succeeded;
  export at batch 22 for all three tables (run 1441); Volume 5.82 GB in 81 files; Databricks
  token works; `origin/main` still 1fdf8be, `r1-silver-columns` one commit ahead; Spend suite
  236 passed. `feature/subledger` was already pushed at 7b9c23a (no push needed; `ci.yml` runs on
  main, PRs and manual only).
- **Merge**: `r1-silver-columns` pushed (it was local only), [PR #1](https://github.com/partomia/Spend-Analytics/pull/1),
  checks green, merged 06:36 as 21b55ff.
- **Steps, time against the runbook estimate:**

| Step | Result | Took | Runbook |
|---|---|---|---|
| PR checks + merge | test, train-validate green | ~8 min | ~2 min + CI |
| CAI sync_code (CI) | `spend-sync-code` succeeded at 21b55ff519cf, 06:46 | <1 min | 1-2 min |
| CDE repository sync | signature 21b55ff; `build_silver.py` identical to main | <1 min | ~1 min |
| Silver full refresh | build-silver 1447, dq-check silver 1448 (as_of 2026-12-02) succeeded | 5.1 + 3.4 min | 3-5 + ~3 min |
| New columns (Impala) | UPI_P2M 13,777,855 and UPI_P2P 4,518,813 all with payee_vpa; CARD 6,616,134 all with card_hash and card_type; ATM, NB all NULL; total 31,861,818 (= 3 Dec) | <1 min | ~1 min |
| Export | dry run 1449, then `--resync` 1450: batch 23 for all three; spend_event 31,861,818 rows, 16 files, 6,779.9 MB | 2.8 + 3.2 min | ~1 + 8-9 min |
| Push | dry run 1451; `--no-trigger` 1452: 18 files, then the resync hold naming the three batch 23s | 2.2 + 5.1 min | 4-9 min |
| `spend.start_batch` | 1 -> 23, `spend.root` unchanged | <1 min | ~1 min |
| Databricks full refresh | update bc58efba COMPLETED 07:19:49 | 5.6 min | 4.4-6 min |
| Rows vs manifests | 196,635 / 231,815 / 31,861,818 = batch 23 `source_row_count`; payee_vpa 18,296,668 (UPI), card_type 6,616,134 (CARD) | <1 min | ~2 min |
| spend-scorer redeploy | see below | 33 min (2nd attempt) | ~10 min |

- Data rollout hands-on 06:28-07:21 (~53 min against 75-100). The export took 3.2 min, not the
  8-9 the 5.5 GB batch 1 took on 4 Nov.
- **spend-scorer.** Main's `cai-pipeline` (run 47282649044) failed at 06:47 on a CAI API read
  timeout while starting feature engineering, after sync-code had succeeded (same failure as
  1 Dec). That run (`17l94777gasv3rqq`) sat in ENGINE_SCHEDULING until CAI failed it at about
  07:46 (per-user quota). Rerun of the failed job at 08:27: sync-code, feature engineering,
  training and evaluation 08:28-08:32, "KPI gate passed for commit 21b55ff"; build 14299519
  08:32-08:37; deployment 08:37-09:03 (25 min). The old deployment stops before the new one is
  up: the endpoint answered 403 in that window. After: `spend-scorer` deployed (build 14299519),
  `cai/model/test_endpoint.py` passes, the app answers HTTP 200 (Streamlit).
- **Volume.** Batches 1-22 are superseded (the pipeline reads `_batch >= 23`): 5.82 GB in 66
  files (spend_event 5.79 GB, of which batch 1 5.48 GB; account 25.4 MB; customer 11.3 MB).
  Batch 23 is 6.82 GB. Deletion waits for approval; the manifests stay.
- **feature/subledger**: main merged in (no rebase, no force push); the three R1 files were
  already identical, no conflict. Runbook fixed from the rollout: `cde repository download`
  takes `--repository-path`; `hash` is reserved in Impala (alias `chash`); step 9 notes that
  `card_hash` is dropped by the export, so Databricks has no such column; step 10 says merge, not
  rebase. pytest: 369 passed.
- **Tonight.** The DAG mounts `rsingh-spend-anl-pipeline` (21b55ff), schedule active at 21:00
  UTC. An export dry run without `--resync` (run 1453) found every table already exported in
  batch 23 ("nothing to do"): rules_hash matches, so tonight's export should be an incremental
  batch 24.
- **Tomorrow, first task:** check the 4 Dec nightly run: `platform_ctl.py status` green, the
  export log shows batch 24 **incremental** for all three tables (no resync), the push starts a
  normal pipeline update that completes, and `spend.start_batch` is still 23.
- Follow-ups: the Volume cleanup (approval pending); the CAI job environment holds plaintext
  workload and endpoint credentials, which were printed during the session: rotate them; raise
  the per-user CAI quota (still the cause of runs stuck in scheduling).

## 2026-12-04: Sub-ledger Phase 4b (first cluster run, DAG scheduled), branch `feature/subledger`

Session `docs/sessions/PHASE4B_SESSION.md`, cluster work 09:30-11:30 UTC.

- **Deploy.** Repository `rsingh-spend-anl-subl-pipeline` (feature/subledger), python env
  `rsingh-spend-anl-subl-python-env` (Spend's requirements plus
  `cde/resources/subledger_requirements.txt`; Spend's env untouched), ten jobs
  `rsingh-spend-anl-subl-*` from `cde/scripts/deploy_subl_jobs.sh` (dry run, then real):
  4c/16g driver and executors, dynamic allocation 1/2/8, `--db-prefix rsingh_spend_anl`, no
  schedules. New `check_pins` job (R36 pre-flight, writes nothing).
- **Stage order (R40).** legs -> settlement -> ops -> journal -> balances / gl -> reconcile ->
  match-candidates -> dq: settlement and ops create legs the journal posts. The session listed
  journal, balances and gl before settlement; the run, the DAG, the spec, the plan (Decision 61)
  and the session file now use the dependency order.
- **First full-volume run** (as_of 2026-12-02, full history from Apr 2025, run
  subl-20261202-238b0608, CDE runs 1454-1464), minutes against the SUBLEDGER_SIZING estimate:

| Stage | Measured | Estimate |
|---|---:|---:|
| check-pins | 2.9 | 2 |
| legs | 7.9 | 12.8 |
| settlement | 16.2 | 22.7 |
| ops | 4.0 | 4.6 |
| journal | 3.6 | 6.1 |
| balances (gl 1.4 in parallel) | 3.25 | 3.7 |
| reconcile | 6.85 | 9.0 |
| match-candidates | 2.5 | 2.4 |
| dq | 3.8 | 4.2 |
| **Critical path** | **51.0** | **~68** |

  At most 8 executors x 4 cores; no spill, OOM or failed task; peak task memory 1.5 GB. Rows
  11.0-11.9x local for customer-driven tables (scale 11.4x); generated_leg 9.8x and
  trial_balance_daily 2.4x, both explained in `docs/SUBLEDGER_SIZING.md`. About 12 GB on
  storage. 90.5M journal lines, debits = credits.
- **Fix (1 of 2 for reconcile).** Run 1461 failed: `F.substring` with a Column length is Spark 4
  only (laptop 4.0.1, cluster 3.5.4). `Column.substr` in b66f439; rerun 1462 succeeded.
- **dq: 29 of 30 PASS; check 5 FAILS** (clearing GL = open items + matched differences) on 2320
  (+2,392.71) and 2340 (-5,200.00); the other four clearing GLs tie to the cent. The
  differences are three team transfer lines (OPS_AGED_TRANSFER) left on the clearing GL while
  their item was closed by someone else:
  - 2320, items P|C1523791924#2 (864.29) and P|C1942508957#2 (1,528.42): MISSING_IN_SETTLEMENT
    in the answer key, transferred to 2900 after 30 days, then matched by R2 (truncated
    reference, amount within 0.01). The first transfer line was
    then recovered out of 2900 (CLAIM_RECOVERED), the second still sits in 2900.
  - 2340, settlement line Ldda33d3925e64a595f2bb25: the ops generator used the same line for a
    CONFIRM_MATCH (REFERENCE_NOISE) and as the duplicate copy of a DUPLICATE break (transfer,
    claim, recovery). The match wins the line, and the transfer line stays on the clearing GL.
  Check 5 sets suspense items aside as netting to zero with their item, which these do not.
  Not fixed: it needs a ruling (break_queue treatment of such a line, check 5's form, or the
  generator's twin choice), not a code tweak. Locally (1/11 the volume) no such case occurs.
- **Impala (CDW), each query 1.4-5.6 s.** Trial balance nets to zero on all 612 days and all
  63,035 branch-days (103 branches). break_queue at as_of: BREAK 24,206 (0-1 6,487; 2-3 1,120;
  4-7 1,574; 8-30 12,648; 31+ 2,377), PENDING 24,149, SUSPENSE 52,671. Suspense 2900: TB
  -1,760,273.09 = the SUSPENSE items by bucket (0-30, 31-90, 91+). Three accounts (the busiest,
  the most overdrawn, a typical one): first opening + journal = closing, difference 0.00.
- **KPIs vs local** (`scripts/subl_kpi_report.py`, read-only; on the cluster a temporary job
  rsingh-spend-anl-subl-kpi-report, deleted after): close rate 0.8689 vs 0.8721 (-0.32 pp; by
  amount -0.99 pp); precision 1.0 vs 1.0 (90 false of 36.9M pairs: OPS 50, R2 40); overdrawn
  account-days 0.060% vs 0.067%, insufficient funds 0.503% vs 0.535%; account-months 0.166% /
  1.461% vs 0.191% / 1.586%. Suspense 91+ share 24.66% vs 22.08% (+2.58 pp): escalated items stay
  in 2900, so 91+ is a stock that grows with customers x (days - ~120): 10.1 x 491/423 = 11.7x
  expected, 12.0x measured; the 0-30 and 31-90 buckets are flows (10.1x, 10.7x). Not tuned.
- **DAG.** `cde/dags/subledger_dag.py` (dag_id subledger_pipeline): 01:00 UTC daily, as_of =
  run date - 2 days, ExternalTaskSensor on Spend's dq_silver for as_of, check-pins, the stages
  in R40 order, dq gates the end, no CAI tasks. Job rsingh-spend-anl-subl-orchestration created
  paused, then unpaused on "go schedule"; no run started (the first interval closes 2026-12-05
  01:00, as_of 2026-12-03).
- **platform_ctl.** `--project spend|subledger` (`config/platform.json` "projects"); Spend's CDE
  prefix excludes `rsingh-spend-anl-subl-`, so neither project acts on the other's workloads.
  `status` tested for both; the Cursor rule covers both.
- **Sizing.** Measured times and the Phase 4c incremental-writes design (settlement first)
  in `docs/SUBLEDGER_SIZING.md`: full rebuild ~74 min in 12 months, incremental ~22-23 min.
- **Metrics.** The Spark history server is behind Knox SAML SSO (no CLI access); the event logs
  via `cde run logs --type driver/event` are complete once a run has ended for a minute or two
  (the "partial" logs were read too early).
- Next: a ruling on check 5 (above); the first scheduled run's checks, prefix stability and
  runtime (`docs/sessions/R1_FOLLOWUP_SESSION.md`, step 3); Phase 4c incremental writes.

## 2026-12-04: Spend app out of memory on "Reading gold tables" ([PR #2](https://github.com/partomia/Spend-Analytics/pull/2), main 41a855c)

- **Symptom.** "Spend Analytics Application - Live" restarted while showing "Reading gold
  tables..." ("Connection failed with status 503", 404 during the restart). CAI: last dashboard
  exit code 137, `k8s_reason: OOMKilled`, application 2 vCPU / 8 GB.
- **Cause.** `app/data.py` `for_run()` read each per-run gold table whole and filtered by
  run_date in pandas. customer_persona holds every run: 6,816,107 rows over 35 run dates.
  Read whole from the laptop through Impala: 619 s, 7.81 GB peak RSS.
- **Fix.** `for_run()` passes the run date to `storage.read(where_run_date=...)`; cached per
  (table, run_date). Two regression tests in `tests/test_app.py`: the Impala SQL carries
  `WHERE run_date = DATE '...'`, and every tab renders on a store that records any unfiltered
  read of a per-run table (both fail on the old code). CI green; merged; CAI sync-code at 12:20,
  training and evaluation succeeded (no scorer rebuild: no model code changed); app restarted
  12:22 UTC.
- **After.** HTTP 200; past "Reading gold tables" in 10.9 s (headless Chromium through a local
  proxy that adds the API key, since the app's WebSocket needs it); Customer 360 loads
  C00016807 ("Tier-1 traveller", answered by: endpoint), no connection error. CAI's API reports
  no application memory (only the 8 GB limit and the OOMKilled reason, which is gone); the same
  code run locally against Impala, through the same pages, peaked at 1.06 GB RSS with the scorer
  in-process (the CAI app calls the endpoint instead).
- **Audit of the app's reads** (rows today; growth):

| Table | Rows | Grows | Read |
|---|---:|---|---|
| customer_persona | 6,816,107 | ~196k a night | one run date (fixed) |
| spend_signals | 515,357 | ~14k a night | one run date (fixed) |
| spend_backtest | 376,320 | ~10.8k a night | one run date (fixed) |
| spend_forecast | 94,080 | ~2.7k a night | one run date (fixed) |
| persona_flow | 1,952 | ~57 a night | one run date (fixed) |
| persona_profile | 280 | 8 a night | one run date (fixed) |
| spend_model_run | 35 | 1 a night | whole: the run-date selector lists every run |
| dq_results | 5,806 | ~130 a night | whole: the DQ tab shows every pipeline run (a few MB a year) |
| spend_mix_weekly, spend_cohort_weekly | 44,535 / 19,264 | weekly | whole: the charts use the history |
| merchant_category_map, pincode_geo | 21,551 / 170 | slowly / static | whole |

- **Retention (proposal, a later Spend change, not in PR #2).** The per-run gold tables have no
  retention: customer_persona alone adds ~196k rows a night, ~71M a year, and every run since
  the start is kept. Proposal: keep the last 35 daily runs plus every month-end run (the same
  shape as R22 for the sub-ledger snapshots) for customer_persona, spend_signals,
  spend_forecast, spend_backtest, persona_flow and persona_profile, deleted by run_date at the
  end of the nightly DAG, then Iceberg expire_snapshots keeping at least 7 days (the sub-ledger
  pins Spend snapshots, R36). spend_model_run and dq_results keep everything (small).
- **platform_ctl.** `POST /applications/{id}:restart` returns 404 without a JSON body and 200
  with `{}`; `platform_ctl start` sends none, so its application restart likely fails the same
  way. To fix with the retention change.
- feature/subledger has main merged in (79961d3); pytest 382 passed. The sub-ledger CDE
  repository stays at c16441f (freeze until the 2026-12-05 01:00 UTC run).

## 2026-12-05: R1 follow-up (nightly check, Volume cleanup, first scheduled sub-ledger run, registry, PR #3)

Session `docs/sessions/R1_FOLLOWUP_SESSION.md` (steps 4 and 5 added today), cluster work
05:39-06:15 UTC, scope project only.

- **Spend nightly run #1466 (2026-12-04 21:00-21:40, as_of 2026-12-03): failed on its last task,
  `deploy_registry_model`.** Every Spark task and CAI job succeeded. The export wrote batch 24
  **incremental** for all three tables (customer I 45, account I 52, spend_event I 94,932; U = D
  = 0; no resync); the push started pipeline update 17ffd2d2, which COMPLETED;
  `spend.start_batch` is still 23; Databricks current rows 196,680 / 231,867 / 31,956,750 =
  batch 24's `source_row_count`. `refresh_endpoint` restarted spend-scorer (build 14299519),
  which serves run 20261203-36d94542; `cai/model/test_endpoint.py` passes its 4 requests; the
  app answers HTTP 200.
- **Waiver.** Step 1 required every task green, so it was a NO-GO and the session stopped. The
  registry failure is waived for the R1 gate (user decision): the cleanup check protects the
  data path (export, push, Databricks, scorer, app), and all of it was GO. The persona registry
  endpoint is not on that path.
- **Volume cleanup (step 2).** Deleted data/000001-000022 of customer, account and spend_event:
  66 folders, 5.82 GB, 05:45-05:49, no failure. Kept data/000023-000024 and all 72 manifests.
  Volume data 12.65 GB before, 6.83 GB after. Pipeline update cb412a46 (not a full refresh)
  COMPLETED 05:50; rows still equal the manifests.
- **First scheduled sub-ledger run (step 3), CDE run 1475 (2026-12-05 01:00-02:00, as_of
  2026-12-03, on c16441f).** Every stage before dq succeeded (runs 1476-1484).
  - dq: 29 of 30 PASS, check 5 the only failure, 2 of 6 clearing GLs: +2,392.71 on 2320 and
    -5,200.00 on 2340, 0.00 on 2300, 2310, 2330 and 2350, the same as the manual run (as_of
    2026-12-02), recomputed in Impala from the check's own form. The cause is the same three
    transfer lines: the two R2-matched items on 2320 (864.29 and 1,528.42) and the OPS-matched
    settlement line on 2340 (5,200.00). Fixes are R41-R43 (`docs/sessions/PHASE4C_SESSION.md`).
  - Prefix stability: the 2026-12-04 build's snapshots vs the current tables, accounts with
    `fnv_hash(account_id) % 50 = 0`, rows dated < 2026-12-02, hash over every column except
    run_id: generated_leg 225,074 rows, journal_line 856,322, account_balance_daily 2,665,186;
    counts and hash sums equal, 0 differing rows in a full outer join on the key. History is
    unchanged.
  - Runtime, minutes, against the manual run:

| Stage | 2026-12-05 (DAG) | 2026-12-04 (manual) |
|---|---:|---:|
| check-pins | 2.9 | 2.9 |
| legs | 8.8 | 7.9 |
| settlement | 18.0 | 16.2 |
| ops | 4.4 | 4.0 |
| journal | 4.6 | 3.6 |
| balances (gl 1.9 in parallel) | 4.2 | 3.25 |
| reconcile | 8.3 | 6.85 |
| match-candidates | 2.9 | 2.5 |
| dq | 3.8 | 3.8 |
| **check-pins start to dq end** | **60.0** | **51.0 (sum)** |

    The DAG run took 60.7 min in total, of which the sensor and first scheduling took 0.5 min.
    Each stage took 0-1.8 min longer than in the manual run, with no single outlier. This is
    within budget, and the Phase 4c incremental writes address it. The freeze ended here.
- **Registry (spend-persona-registry v8).** The DAG built version 8 (build 1a0b43bf) at 21:37:02.
  Its deployment f99b8107 was pending, then deploying after 90 s, then failed after 211 s. CAI had
  already stopped v7's deployment at 21:37:59, so the endpoint was down until this morning.
  - Not quota or resources: this user had 4 vCPU and 16 GB in use at 21:37-21:40 (the app and
    spend-scorer) and still did this morning, against a default user quota of 100 vCPU and
    500 GiB (`/api/v2/usage`, `/api/v2/default-quota/user`).
  - Not the model: v8 is READY in the registry with the same feature hash as v5-v7, and its build
    has the same runtime, file and function as v7's.
  - The usage record has no message, no OOM and k8s exit code 0. The CAI API v2 has no build or
    replica log endpoint, and the v1 model API refuses the v2 key (401), so the exact reason
    cannot be read outside the UI. The evidence points to a transient failure of the replica's
    start.
  - Fix: one retry (dry run first), a new deployment 7e26604d on the same v8 build (1 vCPU, 2 GB,
    1 replica) at 05:51, deployed in 60 s. The endpoint answers HTTP 200 (a row of 0.5s is
    persona 5). v7 was not needed; the failed deployment f99b8107 is kept for diagnosis.
  - Follow-up (suggestion): since CAI stops the old deployment before the new one is up, a failed
    nightly deployment leaves no endpoint. `deploy_registry_model` could redeploy the last good
    build when the new one fails.
- **PR #3 (platform_ctl restart fix), merged 05:53 as 85ad5d5.** PR checks were green. The 404 is
  probably caused by the missing `Content-Type: application/json` header rather than the missing
  body: the DAG's `refresh_endpoint` sends the header with no body, and its restart works. The fix
  sends `json={}`, which sets both (PR description updated). The push to main ran `cai-pipeline`
  (`scripts/` and `tests/` are not model code, so there was no scorer build). spend-sync-code
  succeeded at 85ad5d5b1855 and feature engineering succeeded. Then the POST that started
  training hit the known CAI API read timeout (as on 2026-12-01 and 2026-12-04): the job failed,
  and the training run it had created (9lrv58qmj3hjeijr) sat in ENGINE_SCHEDULING. Per the
  runbook this is not a no-go once sync-code has succeeded. At 06:10 the training run was still
  in scheduling. It is a dry run with no evaluation or deploy behind it, so it was left to run
  or to be failed by CAI, and main's `cai-pipeline` was not rerun (a rerun would queue another
  run behind it). Main's CI is red on that job only.
- **feature/subledger.** main merged in (02878c7, no rebase). The `platform_ctl.py` conflict keeps
  both sides: `{}` on the `:restart` calls, non-2xx raised as an error, the `restart` action and
  `--project spend|subledger`. `restart --only cai --project subledger` makes no CAI call and says
  "no CAI project yet, so no apps or models" (new test; checked live with and without
  `--dry-run`). `tests/test_platform.py` 15 passed; full suite 385 passed. The sub-ledger CDE
  repository is still at c16441f (no sync needed: the Phase 4c session syncs it with the
  R41-R43 fixes).
- Next: `docs/sessions/PHASE4C_SESSION.md` (R41-R43, versioned rebuild, incremental writes); the
  Spend per-run gold retention; rotate the CAI credentials; find what keeps CAI runs in
  ENGINE_SCHEDULING (not the user quota: 100 vCPU, ~5 in use).

## 2026-12-05: Sub-ledger Phase 4c steps 1-2 (R41-R43, versioned rebuild), branch `feature/subledger`

Session `docs/sessions/PHASE4C_SESSION.md`, cluster work 08:20-11:30 UTC, scope project only.
Step 4 of the session (platform_ctl restart) was already done in PR #3 (85ad5d5).

- **Step 1, R41-R43 (275950d).** Design notes in `docs/SUBLEDGER_PLAN.md` Decision 63.
  - R41: the truncated-reference step needs the same txn_date and, for cards, the same network;
    amounts within 0.01; unique both ways within +/-1 day (`recon.prefix_unique_days`). Neither
    a longer prefix (card lines carry 10 characters, 7 fixed) nor the same batch (TIMING lines
    settle in a later batch) was usable.
  - **R41 is in sample.** The date and network rule was chosen against break_truth on the
    2026-12-03 cluster book (876,480 true pairs, all the same date; 37 false, other date or
    network), so its 0 false matches on that book are in sample. The out-of-sample result is
    R2's false matches on each night's new pairs only (`scripts/subl_r2_oos.py`), for the
    DAG runs with as_of 2026-12-04, -05 and -06. The rule is not adjusted on the same data
    again without saying so.
  - R42: `open_copy` never takes another item's truth line; duplicates of one group of
    identical lines take distinct copies.
  - R43: `suspense_lifecycle` (earliest closing event wins; TRANSFER_BACK, posting rule
    OPS_TRANSFER_BACK, DR clearing / CR 2900, on the closing date; later suspense actions void);
    the recon voids a transferred-back transfer.
  - Fixture `tests/subledger/test_check5_cases.py`: the 2320 x2 and 2340 x1 cases fail check 5
    with the 4b rules (+2,392.71, -5,200.00, the cluster's numbers) and pass with the fixes; R43
    transferred-then-confirmed passes between the transfer and the match and after it;
    `test_jobs.two_roles` asserts R42 on the test world. Full suite 392 passed; `verify
    --smoke` all PASS.
- **Step 2, generator_version.** `generator.version` "2" in `config/subledger.yaml`, written to
  `subl_ref.source_snapshot.generator_version` (new column, NULL for older runs). Version 2 is a
  deliberate change of generated history (R42, R43), so it resets the prefix-stability baseline.
- **Step 2, manual full rebuild** (as_of 2026-12-03, run subl-20261203-82ba6051, DAG paused
  08:20, subl repository synced to 3e0f893, CDE runs 1486-1495):

| Stage | Run | Minutes | 4b |
|---|---|---:|---:|
| check-pins | 1486 | 2.7 | 2.9 |
| legs | 1487 | 7.6 | 7.9 |
| settlement | 1488 | 16.5 | 16.2 |
| ops | 1489 | 4.4 | 4.0 |
| journal | 1490 | 6.2 | 3.6 |
| balances (gl 2.0 in parallel) | 1492 | 4.75 | 3.25 |
| reconcile | 1493 | 7.8 | 6.85 |
| match-candidates | 1494 | 2.9 | 2.5 |
| dq | 1495 | 4.45 | 3.8 |
| **Sum** | | **57.3** | **51.0** |

  - Journal 6.2 vs 3.6 min: from 09:03 to 09:07 the driver kept asking for 7 more executors
    ("desired total 8") while the MERGE into journal_line (90.8M lines) ran: the shared vcluster
    did not grant them, so it ran on few executors. Not tuned.
  - Wall clock 74 min, of which ~17 min were gaps: an agent script started each stage after
    its 4-minute poll (see the process rule below).
  - **dq 30 of 30 PASS** (pipeline run manual-4c-202612050820). Check 5 recomputed in Impala:
    0.00 on 2300, 2310, 2320, 2330, 2340 and 2350.
  - **R43's TRANSFER_BACK path did not happen on the cluster book:** 285,463 AGED_TRANSFER, 0
    TRANSFER_BACK, because R42 prevents the collision. It is covered only by the fixture tests.
  - **KPIs** (`scripts/subl_kpi_report.py` as the temporary job rsingh-spend-anl-subl-kpi-report,
    run 1496, deleted after):

| KPI | 4c (as_of 2026-12-03) | 4b (as_of 2026-12-02) |
|---|---:|---:|
| Rules close rate, count | 0.8691 (2,949,840 of 3,394,291) | 0.8689 |
| Rules close rate, amount | 0.8616 | not recorded on the cluster |
| Close rate, linkable only | 0.9525 (amount 0.9350) | |
| Precision | 1.0: 50 false of 36,983,567 | 1.0: 90 false of 36.9M |
| False by tier | OPS 50, R1 0, R2 0, R4 0 | OPS 50, R2 40 |
| R2 pairs | 1,390,095 (truncated step 877,067) | (truncated step 876,517) |
| Suspense 91+ share | 24.54% (13,047 items) | 24.66% |
| Overdrawn / insufficient, account-days | 0.059% / 0.502% | 0.060% / 0.503% |

    The OPS false pairs are the team's deliberate wrong confirmations (ops.error_rate). The
    two as_of dates differ by one day.
  - **New prefix-stability baseline** (generator_version 2): generated_leg snapshot
    3606271429139820993, journal_line 6518091383268680253, account_balance_daily
    7076178398810462888 (all 2026-12-05). The next nights' runs are checked against these with
    the R1 follow-up method (2% account sample, rows dated before the earlier as_of).
  - DAG unpaused at 11:13 UTC (catchup=False; no run started). Next run 2026-12-06 01:00 UTC,
    as_of 2026-12-04, still full rebuild (step 3 not started), the first out-of-sample R2 night.
- **Process rules** (`.cursor/rules/`):
  - `test-exit-codes.mdc`: test and verify commands report their own exit code (`set -o
    pipefail`, or the code saved before grep). Two runs killed today had shown "success" through
    a pipe.
  - `cluster-runs-no-agent-watch.mdc`: an agent cannot watch anything after its turn ends. The
    rebuild ended at 09:38 and its results were first read at 11:07, because the agent had
    promised 4-minute checks and then ended its turn. Multi-stage cluster runs go through a
    manual DAG trigger (`cde job run --name rsingh-spend-anl-subl-orchestration --config-json
    '{"as_of": ...}'`), not an agent polling script; no "check every N minutes" across turns.
- **Housekeeping.** Training run 9lrv58qmj3hjeijr auto-failed; main's cai-pipeline was rerun
  once (run 47486107953, attempt 2, 08:06): sync-code, feature engineering and training
  succeeded, then the POST that starts evaluation timed out on read again (08:12), and the
  evaluation run it had created went from ENGINE_SCHEDULING to ENGINE_FAILED. Not retried;
  main's CI stays red on that job.
- **Backlog.**
  - Small Spend PR: in `ci/trigger_cai_pipeline.py`, raise the read timeout of the POST that
    starts a CAI job and, on a timeout, look up whether the job run was created before
    retrying (an idempotent retry). Not now.
  - Earlier items: Spend per-run gold retention; rotate the CAI credentials;
    `deploy_registry_model` redeploys the last good build on failure.
- Next: step 3 (incremental writes) tomorrow in the window; report R2's out-of-sample false
  matches and prefix stability for the 2026-12-06 run.

## 2026-12-06: Sub-ledger Phase 4c step 3 (incremental settlement), Spend PR #4, branch `feature/subledger`

Cluster work 05:26-06:40 UTC, scope project only.

- **First scheduled run on generator_version 2** (CDE run 1502, 2026-12-06 01:00-01:56, as_of
  2026-12-04): all 10 stages succeeded, 56.6 min (4b's DAG run: 60.7).
  - dq 30 of 30 (`scheduled__2026-12-05T01:00:00+00:00`); check 5 recomputed in Impala 0.00 on
    all six clearing GLs.
  - Prefix stability against the version 2 baseline (2% account sample, rows dated before
    2026-12-03, hash over every column except run_id): generated_leg 229,360 rows, journal_line
    3,120,209, account_balance_daily 2,669,826; counts and hash sums equal, 0 differing rows.
  - **R41 out of sample, night 1** (`scripts/subl_r2_oos.py --as-of 2026-12-04`): 4,728 new R2
    pairs (1,945 normalised, 2,783 truncated reference), **0 false**. Same result after the
    validation rerun below. Nights 2 and 3: as_of 2026-12-05 and -06.
- **Spend [PR #4](https://github.com/partomia/Spend-Analytics/pull/4), merged 04:54 as 87a3836.**
  `ci/trigger_cai_pipeline.py`: read timeout 60 to 180 s; a start request that times out is
  retried only after the job's latest runs show none created since the first attempt with the
  same overrides; a lookup that times out stops the check rather than risk a second run.
  6 stub-API tests (23 in the file, 246 in Spend's suite). Spend CDE repository synced to 87a3836
  (main-merge rule). Main CI green, cai-pipeline included (sync-code, feature engineering,
  training, evaluation, KPI gate passed); no start request timed out this time, so the retry
  path was not exercised live.
- **Step 3, incremental generate-settlement (0413573).** `subledger/incremental.py`:
  - window `settlement_window_days()` = chargeback_days_max + chargeback_recovery_days_max +
    timing_lag_days_max + 1 = 75 days (a recovery line is at most 71 days after its item);
  - high-water mark = the earliest of the stage's tables' latest dates (settle_date, known_on,
    value_date of its own leg types), so a missed night or a half-written run recomputes from
    where the tables really end;
  - write: `DELETE ... WHERE date > mark` then an append, both pruned by the month partitions;
  - `--mode auto|full|incremental`; auto is full when `incremental.enabled` is off, on the as_of's
    `full_rebuild_weekday` (Sunday), on a first run, a table ahead of the as_of, or a new
    generator.version. The DAG passes `--mode {{ params.mode or 'auto' }}` to settlement only.
  - Tests: mode choice (7), the window, the DAG argument, and on the synthetic world the
    incremental build's rows equal the full build's 1 and 25 days back (chargebacks across the
    window's start). Full suite 404 passed (`test_truth_isolation` now lists
    `scripts/subl_r2_oos.py` as an answer-key reader, missed yesterday).
  - Local equivalence (sample book, `run_subl_local.py verify-incremental --smoke`): full as of
    2026-09-24 then incremental as of 2026-09-25 equals a full rebuild on all 8 tables (0 rows
    either way); the same with a 4-day gap (full as of 2026-09-21). `verify --smoke` all PASS
    with auto mode.
  - Cluster: subl repository synced to 0413573 and the DAG updated. Settlement rolled back with
    one full run as of 2026-12-03 (CDE run 1513, 19.8 min), then a manual DAG trigger as of
    2026-12-04 (run 1514, 05:49-06:34): settlement took the incremental path (rows after
    2026-12-03) and every table matched last night's full rebuild row for row: settlement_line
    37,163,372, stl_npci_upi 23,130,031, stl_card_network 6,837,302, stl_atm_switch 1,149,329,
    stl_bbps 2,112,699, stl_neft_inward 3,934,011, break_truth 4,401,329, settlement legs 68,895
    (counts, hash sums, 0 differing rows on the key). dq 30 of 30, check 5 0.00 on six GLs.

| Stage | 1514 (incremental settlement) | 1502 (full) |
|---|---:|---:|
| check-pins | 1.1 | 3.05 |
| legs | 6.5 | 7.8 |
| settlement | **5.1** | 15.2 |
| ops | 4.5 | 4.2 |
| journal | 4.4 | 4.2 |
| balances (gl in parallel) | 5.0 | 4.2 |
| reconcile | 7.8 | 7.25 |
| match-candidates | 3.5 | 3.2 |
| dq | 4.6 | 4.8 |
| **DAG run** | **~45** | 56.6 |

  The design expects ~3.3 min for settlement; 5.1 includes the fixed start-up and reading the
  high-water marks. The whole run is ~45 min against the design's ~22, because only settlement
  is incremental so far.
- DAG live in incremental mode: tonight (as_of 2026-12-05) settlement runs incrementally from
  2026-12-04. The weekly full rebuild follows the DAG run date, not the as_of (Phase 5b step 0):
  `--run-date` (the scheduled run's day, today for a manual trigger) on `full_rebuild_weekday`
  Sunday. The first one is the run on Sunday 2026-12-13 01:00 UTC (as_of 2026-12-11).
- Next: the other stages of the design (legs, ops, journal, balances / gl, recon) one at a time,
  each proven the same way; R41 out-of-sample nights 2 and 3.

## 2026-12-06: Sub-ledger Phase 5b steps 1-2 (CAI project rsingh-subledger), branch `feature/subledger`

- Step 1: `ci/setup_cai.py --profile spend|subledger`, per-project config in `ci/cai_profiles.py`.
  The spend plan is unchanged (a test pins the old hard-coded values; the live dry run is
  byte-identical to the pre-profile script). subledger: project rsingh-subledger
  (gi8v-5se0-5rv5-j6ds) on feature/subledger, jobs subl-sync-code, then subl-feature-engineering
  -> subl-model-training -> subl-model-evaluation -> subl-register-champion through CAI job
  dependencies, the Spark 3.5.4 add-on (spark354-26.1-h2) on the Spark jobs, model
  subledger-scorer (step 3), no application. Its own API v2 key (R37, comment "rsingh-subledger
  (R37)", in .env as SUBL_CAI_API_KEY); Impala as the same workload user (SUBL_IMPALA_*).
- On CAI the jobs read the Iceberg tables through the Hive metastore (`subledger/cai_spark.py`)
  and write their log to `artifacts/subledger/logs/` in the project (the console log is not
  readable with an API v2 key). A job run takes no arguments: SUBL_AS_OF / SUBL_RUN_ID in the
  project environment pin the run (2026-12-04, subl-20261204-529cc1df).
- Registration: the CAI Registry registers only runs of CAI's own experiment tracking, so
  `subl-register-champion` copies the gated champion from the in-project file store into a run
  of the CAI experiment `subledger` and registers it as `subledger-match` (cmlapi
  create_registered_model, as spend/registry.py does).
- A CAI job PATCH replaces the runtime add-ons: a resize dropped the Spark add-on once (that run
  was stopped while scheduling); setup_cai now sends the add-ons with a resize.
- Feature engineering, first run on the cluster book (08:08, 2 vCPU / 16 GB driver, 8 executors of
  2 vCPU / 8 GB): failed after 19.9 min, one executor OOMKilled, no outputs written. Fix attempt 1:
  executors 12 GB + 2 GB overhead, 800 shuffle partitions, driver JVM 12 GB in a 24 GB engine.
  Attempt 1 (run 5qpowvztd4gtx1z5, 09:04:32, scheduled in 0.5 min) failed after 19.4 min, no
  OOMKilled pod this time, no outputs, and an empty job log (no Python traceback: the driver was
  killed, not raised). Both failures end at ~20 min (1213 s, 1191 s); the job has no timeout
  (timeout 0). The cause is not visible over the API v2 (the engine console log needs the UI or a
  legacy key). Training, evaluation and registration never ran. Cluster work stopped at 11:16 UTC:
  the redesign below cannot be built, tested and run through the chain before 12:45.
- For the platform admin: engines stuck in ENGINE_SCHEDULING with the user quota almost empty.
  subl-sync-code run bx60uqv6wiq8ug92 created 08:33:00 UTC, still scheduling at 08:53 (20.1 min),
  stopped at 09:04. Usage meanwhile 4 vCPU / 16 GB of 100 vCPU / 500 GiB (about 4%: the Spend app
  and the run). Today's other runs scheduled in 0.2-0.3 min (07:48, 08:07, 08:08, 08:29, 08:31);
  the next one (09:04:32) in 0.5 min.

### Design debt (Phase 5b): the sub-ledger CAI jobs collect onto the driver

- Feature engineering collects every candidate pair onto the driver (`toPandas` of all pairs and
  breaks into one parquet file): ~0.47M pairs locally, ~5M at the cluster's 11x, and it grows
  with the book. It does not scale.
- Training should read only the labelled pairs (the ops_resolution label) in the training
  windows, not every pair.
- Scoring should run per partition (mapInPandas or similar) with the champion broadcast, writing
  back to gold, with nothing collected to the driver.
- Rule for today: if feature engineering fix attempt 1 fails with memory errors again, attempt 2
  is this redesign, not more memory.

### Attempt 2: the R44 redesign (local only; not on the cluster yet)

- Cause of the ~20 min kill: unknown (engine log not readable with the API key).
- R44 / Decision 64 recorded in the spec and plan. Built and tested locally:
  - CDE stage build-training-set (`cde/jobs/subledger/build_training_set.py`,
    `subledger/training_set.py`) after match-candidates, before dq-check (DAG: 13 tasks; deploy
    script and the local runner's `trainset` stage). It writes two gold as_of snapshots:
    match_training_set and match_scoring_set. The split comes from per-day labelled and
    positive counts (`match_model.split_counts`): only those counts reach the driver.
  - The CAI jobs are pandas only: train_models, evaluate_models and score_breaks read the two
    tables through `subledger/gold_reader.py` (Impala on CAI, Spark SQL locally: the same SQL),
    each table pinned to one Iceberg snapshot per run (the ids go into train.json, gate.json and
    subl_model_run.source_snapshot_json). Evaluation reads the answer key through
    `subledger/evaluation_pd.py` (break_truth joined to the ledger items in SQL; the KPIs in
    pandas). Scoring writes model_match and break_triage back to gold. The feature-engineering
    job, `subledger/cai_spark.py` and the Spark add-on are gone; the CAI chain is training ->
    evaluation -> registration. Pyspark-free modules for what the jobs share:
    feature_names, recon_names, evaluation_core.
  - Retention, as in R22: both tables keep the last 7 as_of dates plus month-ends, through one
    predicate the Spark and the pandas writers share (`gold_reader.retention_predicate`).
- Two design changes against the first draft of R44:
  - the validate and test windows keep every candidate, labelled or not (the gate decides
    one-to-one over all of them, as Phase 5.1 did, so the KPIs stay comparable); only the train
    window is cut to its labelled pairs;
  - the triage rows live inside the two tables (row_kind BREAK), not in tables of their own.
- Tests on the synthetic world: the training set equals the old path (pairs, the 19 features,
  labels, split and windows, breaks, raw references); the pandas gate equals the Spark gate
  (labels, operating point, every test-window KPI), running the SQL the cluster runs; the
  scoring set's candidates equal the old scorer's, and scoring is deterministic; train and gate
  run end to end on the training set; point-in-time and truth isolation still pass.
- Not synced to the subl CDE repository: tonight's 01:00 UTC run uses the code already there.
  Tomorrow: checks 0.1 / 0.2, then Phase 4e (a cluster dev environment,
  docs/sessions/PHASE4E_SESSION.md), R44 proven in dev, promoted to prod subl, then the CAI chain.

## 2026-12-07: Sub-ledger checks 0.1 / 0.2 GO; R44 build-training-set fails on the cluster book, branch `feature/subledger`

Cluster work from 04:14 UTC, scope project only. Phase 4e (dev environment) parked
(`docs/sessions/PHASE4E_SESSION.md`); standing rule `.cursor/rules/same-day-cluster-run.mdc`: every
pushed change gets a cluster run the same day, smallest unit first (one stage, then the chain).

- **Check 0.1, first nightly incremental settlement** (CDE run 1534, 2026-12-07 01:00-01:47 UTC, as_of
  2026-12-05, run subl-20261205-47675aba, repository at ca3ed16): all 10 stages succeeded, 47.3 min
  (settlement 4.8 min, incremental, rows after 2026-12-04).
  - dq 30 of 30 (`scheduled__2026-12-06T01:00:00+00:00`); check 5 recomputed in Impala 0.00 on all
    six clearing GLs.
  - Prefix stability against the version 2 baseline (2% account sample, rows dated before
    2026-12-03): generated_leg 229,360, journal_line 3,120,209, account_balance_daily 2,669,826;
    counts and hash sums equal, 0 differing rows.
  - Incremental vs full: one full generate-settlement as of 2026-12-05 (CDE run 1545, 04:17-04:37,
    20.2 min) compared with the night's incremental snapshots, every column but run_id: settlement_line
    37,261,710, stl_npci_upi 23,191,705, stl_card_network 6,850,810, stl_atm_switch 1,151,839, stl_bbps
    2,129,500, stl_neft_inward 3,937,856, break_truth 4,412,081, settlement legs 69,100; counts, hash
    sums equal, 0 differing rows on all 8. **PASS by log lines; exit code not captured** (the shell
    running the comparison was interrupted after the script had written all 8 PASS lines; not rerun).
- **Check 0.2, R41 out of sample, night 2** (`scripts/subl_r2_oos.py --as-of 2026-12-05`, exit 0):
  3,863 new R2 pairs (1,506 normalised, 2,357 truncated reference), **0 false**.
- **R44 to prod subl: NO-GO on the cluster.**
  - Subl repository synced to af4c211; only the new job rsingh-spend-anl-subl-build-training-set
    created (the other ten jobs and the python env were unchanged); DAG updated (build-training-set
    after match-candidates, before dq-check).
  - Run 1546 (as_of 2026-12-05) failed in 2 min: `ModuleNotFoundError: sklearn`. training_set imports
    match_model for split_counts, and the subl CDE python env has no scikit-learn. Fix 06a67c3:
    match_model imports sklearn inside train(); `tests/subledger/test_cde_imports.py` imports every
    sub-ledger CDE job with the packages the CDE env lacks blocked. Full suite 430 passed. Repository
    synced to 06a67c3.
  - Run 1547 (05:27-05:47) failed after 20.0 min: executor 5 was OOMKilled (exit 137) at 05:46 in
    stage 80, its local-checkpoint blocks went with it, and the next stage aborted with "Checkpoint
    block rdd_27_29 not found". 8 executors (4 cores / 16 GB) were granted; this was memory, not
    queueing. match_training_set and match_scoring_set were not written, so the CAI chain did not run.
    Not resubmitted.
  - Tonight's 01:00 UTC DAG run includes build-training-set before dq-check and is expected to fail
    there, so dq-check would not run (open decision; see the report of the day).
- **Housekeeping (no cluster runs).**
  - `cde/scripts/deploy_subl_jobs.sh` creates or updates only what changed: the repository is synced
    when behind its branch, requirements.txt uploaded when it differs, a job created when missing or
    recreated when its spec differs (`cde/scripts/job_spec_diff.py`, tests in
    `tests/subledger/test_job_spec_diff.py`). The dry run lists created / updated / unchanged; today's
    dry run: 13 unchanged (repository, python env, 11 jobs).
  - CAI leftovers from before R44: `setup_cai` now removes add-ons a job has beyond its profile's (CAI's
    own hadoop-cli add-on aside) and deletes a profile's `retired_jobs`. Dry run first, then applied to
    rsingh-subledger: Spark add-on removed from subl-model-evaluation, subl-feature-engineering deleted;
    a second dry run shows no change. The spend dry run shows no change.
- **R44 retry: two more attempts, both failed; build-training-set stays out of the DAG.**
  - DAG without build-training-set (db2baaf, the 10-stage graph of ca3ed16) deployed 06:14 UTC, so
    tonight's 01:00 run does not include it. The job stays deployed, run by hand only.
  - Own sizing for build-training-set: 12 executors x 1 core, 20g + 4g overhead, 800 shuffle
    partitions, AQE with skew join (deploy_subl_jobs.sh `TRAINSET_RESOURCES`; job recreated 06:17).
  - Run 1548 (06:18-06:43, 25.6 min, repository at db2baaf, old day-by-day pool): executors 9 and 3
    OOMKilled (exit 137) at 06:43, then "Checkpoint block rdd_56_2 not found". Skewed: stage 49,
    63 tasks, duration median 3.2 s / max 235.5 s, peak execution memory 487 MB / 19.7 GB, spill
    0 / 4.9 GB; stage 42 the same shape (3.6 s / 189 s, 474 MB / 18.2 GB). Peak executor heap 18.1 GB.
  - 15b1960: the pool is one row per item with its open span (avail..open_end) and the blocking joins
    test the break's day against the span; the amount block joins on the exact txn date.
    `test_candidates_equal_the_day_by_day_pool` checks the candidates and features equal the old
    pool's. Full suite 434 passed. Impala estimate on the cluster book (as_of 2026-12-05): 12.6M pool
    rows (ledger 12.3M, settlement 0.3M) against 23.5M for the day-by-day pool, so the ~727M of run
    1547 was not the pool itself.
  - Run 1549 (07:06-07:28, 22.3 min, repository at 15b1960, last attempt of the day): the skew is
    gone, the memory is not. Heaviest stage 43 (67 tasks, 8.9 min): duration median 70.0 s / max
    110.7 s, peak execution memory 11.8 / 14.2 GB, spill 157 / 364 MB, shuffle read 60 / 61 MB; stage
    36 (64 tasks) 27.0 / 43.7 s, 4.7 / 5.7 GB. Peak executor heap 19.1 GB of 20g. It failed on disk,
    not heap: at 07:27:53 the node of executor 5 ran low on ephemeral storage (9.4 GB free against a
    10.7 GB eviction threshold) and Kubernetes evicted it (exit 137). Its local-checkpoint blocks
    went with it, and stage 44 aborted with "Checkpoint block rdd_27_34 not found".
  - match_training_set and match_scoring_set not written; the CAI chain not run. Not resubmitted.
  - Next: a 60 MB shuffle read growing to ~12 GB of execution memory per task points at the blocking
    joins (the amount block spreads each break over 3 buckets x 15 days) rather than the pool. Count the
    blocked pairs per block in Impala before the next run. Replace localCheckpoint with checkpoints to
    the warehouse or plain table writes, so a lost executor costs a retry, not the run.
- **R45 attempt 3: month-chunked backfill passes on the cluster; the 6-month lookback fails the local gate.**
  - Blocking counts (Impala, as_of 2026-12-05): the amount block over the whole history (~723M pairs,
    settlement breaks) made the ~12 GB per task, not the blocking itself, which is match-candidates'.
    R45 (37c1e25): point-in-time rows in match_training_set by break_month, one month per run
    (`--break-month`) or the nightly days after the latest; labels in match_training_labelled;
    `training.lookback_months` 6; intermediates in gold scratch tables, no localCheckpoint.
  - Run 1550 (2026-12, 08:09-08:19, 9.3 min, 12 x 2 cores, 20g + 4g): 94,782 rows, 18,971 breaks.
  - DAG `subledger_trainset_backfill` (job rsingh-spend-anl-subl-trainset-backfill, no schedule), run
    1551 for as_of 2026-12-05, 08:21-09:02, every month succeeded, no lost executors, no spill:

    | month | run | runtime | rows | breaks | peak heap / exec GiB | stage 1 (129 tasks) dur median / max |
    |---|---|---|---|---|---|---|
    | 2026-06 | 1552 | 6.4 min | 306,622 | 61,422 | 16.7 / 4.1 | 5.7 / 40.4 s |
    | 2026-07 | 1553 | 6.3 min | 310,671 | 62,243 | 16.9 / 3.4 | 10.4 / 36.6 s |
    | 2026-08 | 1554 | 6.7 min | 315,585 | 63,226 | 17.2 / 4.8 | 6.5 / 39.7 s |
    | 2026-09 | 1555 | 6.4 min | 310,565 | 62,210 | 17.6 / 4.4 | 10.6 / 33.4 s |
    | 2026-10 | 1556 | 6.3 min | 326,920 | 65,509 | 16.5 / 3.3 | 6.5 / 40.8 s |
    | 2026-11 | 1557 | 6.7 min | 325,532 | 65,215 | 13.0 / 1.1 | 6.3 / 41.1 s |

    Peak task execution memory 676 MB (stage 82, shuffle read 56 / 61 MB) against 11.8-19.7 GB in runs
    1548/1549. match_training_set: 7 partitions, 1,990,677 rows, all row_ids distinct, no tmp_ tables.
  - Local gate, sample book as of 2026-09-25 (book starts 2025-04):
    - full history (17 months) with the R45 code: identical to Phase 5.1 (PASS; AUTO_MATCH 1,999
      matches, 1 false, precision 0.9995, Wilson LB 0.9972, automation 0.0447, combined 0.999998,
      triage F1 0.890). The redesign is equivalent.
    - 6 months: FAIL. Windows are cut from the lookback, so the test window is 2026-08-11..09-25
      (2,078 test positives against 5,352) and validation has at most 715 matches at truth precision
      0.995, short of the 765 a zero-false Wilson LB needs: AUTO_MATCH 0 matches, automation 0,
      combined 1.000, triage F1 0.902.
  - Stopped before steps c-e (scoring set, DAG, CAI chain): the 6-month gate does not hold. The nightly
    DAG still runs without build-training-set; its DAG edit is not committed.
  - Decision (Ravi, 09:10 UTC): lookback stays 6 months; the gate is judged on the cluster book. The
    sample book's 6-month FAIL is a sample-size limit (715 < 765 validation matches for a zero-false
    Wilson bound), not a model result (SPEC R45, PLAN Decision 65).
- **Step c: incremental build-training-set for as_of 2026-12-05 (repository at 37c1e25).**
  - To give the nightly mode a night to append, run 1558 (09:13-09:22, 9.3 min) re-backfilled 2026-12
    with --as-of 2026-12-04 (Impala cannot DELETE from a copy-on-write Iceberg table). 2026-12-05 rows
    were hashed first (19,090 rows).
  - Run 1559 (nightly mode, 09:23-09:31, 8.6 min; peak heap 15.3 GiB, execution 1.1 GiB, no lost
    executors, heaviest stage 129 tasks 6.6 / 42.5 s): appended 2026-12-05, 19,090 rows with the same
    row hash as the backfill's. Run id subl-20261205-47675aba. Lookback 2026-06-01..2026-12-05,
    split train_end 2026-09-18, val_end 2026-10-30, 20,120 test positives.
    - match_training_labelled: 1,505,146 rows (PAIR train 589,199 / validate 401,891 / test 428,132,
      BREAK test 85,924).
    - match_scoring_set: 133,648 rows (PAIR 117,356 over 23,499 breaks, BREAK 16,292) against the
      ~105k expected; match_candidate for the night has 123,112 pairs.
  - Run 1560 (the same command again, 09:34-09:42, 7.3 min): appended nothing (2026-12-05 present);
    row hashes of match_training_set (12-05, 2026-12, all), match_training_labelled and
    match_scoring_set identical to run 1559's. No tmp_ tables left.
  - Finding: point-in-time rows depend slightly on the building run's as_of. 2026-12-01..04 built
    with as_of 2026-12-04 against 2026-12-05 (Iceberg time travel): 75,562 rows common, 410 only
    in the 12-04 build (177 breaks), 130 only in the 12-05 build; on the common rows only
    candidate_rank differs (256 rows). 0 differences on 12-01, 1.4% of rows on 12-04: later
    arrivals and rule matches dated on or before the score date. Rows written nightly carry the
    knowledge of that night; backfilled months (and Phase 5.1's one-shot build) carry the
    knowledge of the backfill's as_of. Not a truth leak; recorded, not changed.
- **Step d: build-training-set back in the nightly DAG** (e8aa9b4, incremental mode, after
  match_candidates, before dq_check; full suite 437 passed). Dry run, then deployed 09:53 UTC:
  rsingh-spend-anl-subl-pipeline at e8aa9b4, subledger_pipeline 13 tasks, schedule enabled (01:00 UTC).
- **Step e: CAI chain.** Project env pinned to SUBL_AS_OF 2026-12-05, SUBL_RUN_ID
  subl-20261205-47675aba. subl-sync-code jmp1r88nxlq6f3fp 09:44:52, scheduled 0.3 min, ran 0.1 min.
  subl-model-training 36w8vxbr3zd5p5m6 created 09:52:00 (the POST timed out after 60 s; one run,
  not resubmitted).
  - For the platform admin: still ENGINE_SCHEDULING at 10:17 (25.9 min). Live rsingh usage meanwhile
    5 vCPU / 18 GB running (Spend app 2/8, spend-scorer 2/8, spend-persona-registry 1/2), plus this
    run (2/16) and cxr-05-nightly-worklist (created 10:00, 2/8) both scheduling. Workspace
    federal-cml-ws: mlcpu-38b5 4 of max 8 m5.8xlarge, mlcpu-d697 1 of max 10 m5.2xlarge: no
    scale-up. Same symptom as 2026-12-06 08:33.
  - 36w8vxbr3zd5p5m6 ENGINE_FAILED at 10:52 after 60 min in scheduling, never ran (failed cluster run 1
    of 2); cxr-05-nightly-worklist (10:00) failed the same way. Resubmitted once on Ravi's "continue":
    hrs2lxokj4eth5fn 12:07:08, scheduled 0.3 min, ran 1.2 min, succeeded.
  - subl-model-evaluation f593konz9hpigq1k (12:09:15, 2 vCPU / 24 GB): scheduled 0.2 min, ran 4.2 min.
    **Gate PASS on the cluster book with the 6-month lookback** (subl_model_run 2026-12-05,
    subl-20261205-47675aba, test window 2026-10-31..2026-12-05, 20,120 test positives):

    | KPI | Phase 5.1 (sample book) | cluster, 6 months |
    |---|---|---|
    | AUTO_MATCH threshold | 0.979 | 0.917 (noise gap 0.005) |
    | AUTO_MATCH matches / false | 1,999 / 1 | 7,935 / 5 (ONE_TO_MANY 2, TIMING 3) |
    | AUTO_MATCH precision (Wilson LB) | 0.9995 (0.9972) | 0.9994 (0.9985) |
    | combined rules + AUTO_MATCH | 0.999998 | 0.999998 |
    | automation AUTO_MATCH / SUGGEST | 0.0447 / 0.0031 | 0.0461 / 0.0027 |
    | SUGGEST (REVIEW_RANKED, R34) | 168, precision 0.762 | 752, precision 0.654 |
    | triage macro F1 | 0.890 | 0.837 (< 0.85: classifier due, R26) |
    | candidate coverage | 0.225 | 0.246 |
    | recall AUTO / with SUGGEST | 0.151 / 0.161 | 0.137 / 0.145 |

    Gaps over 1 pp, explained (not tuned):
    - SUGGEST precision -10.8 pp: not gated, never posted. Its validation threshold is lower (0.608
      against 0.813); 179 of its 260 false pairs are TIMING breaks, which have no true pair in the
      candidates (2 of 37,709), so any SUGGEST pair on them is false.
    - Triage F1 -5.2 pp: rules-based triage, independent of the lookback. Every label but
      CUSTOMER_CREDIT drops (MATCH 0.790 -> 0.729, WRITE_OFF 0.933 -> 0.826, CLAIM 0.860 -> 0.815);
      the cluster book's test breaks hold more MATCH (40% against 37%) and ONE_TO_MANY.
    - Coverage +2.0 pp, recall -1.4 pp: book mix. ONE_TO_MANY is 17% of the true pairs on the cluster
      (63% in candidates, AUTO recall 4.1%) against 7.5% on the sample book (94%, 11.0%).
    Snapshot ids: match_training_labelled 1426785767722807100 (training and evaluation),
    journal_line 1964299249303302462, settlement_line 4799480258759866540, break_truth
    1497351248754246435, recon_match 324835253255874883, recon_match_exact 3977921802797990539,
    ops_resolution 7278621369244695297. Local champion: file-store version 1, MLflow run
    60aac1bf55c14859963188ee55779881.
  - subl-register-champion quxm0dq5qmb2rxo1 (12:13:44): scheduled 0.2 min, ENGINE_FAILED after 0.3 min
    (failed cluster run 2 of 2: stopped, not rerun). Nothing registered (CAI Registry has no
    subledger-match). Cause unknown: its project log has 91 bytes (the header) and the API v2 key
    can list but not download project files (HTTP 404 on :download); the engine console log needs
    the UI. Step 3 (subledger-scorer) not started.
- **Registration made observable (2b2f7f0; full suite 446 passed).** No console log was available for
  quxm0dq5qmb2rxo1. `subledger/job_log.run` is now the CAI jobs' entry point: unbuffered stdout,
  faulthandler to stdout, and a top-level handler that prints the traceback and records it in
  `subl_ref.job_errors` through Impala (created 12:28 UTC). Registration moved to
  `subledger/cai_registry.py` with a pre-flight (on CAI, cmlapi importable, CAI tracking URI not the file
  store, registry and experiment names set) that fails fast with the problems named;
  `subl-model-evaluation --register` (or SUBL_EVAL_REGISTER=1) registers in the same process on a PASS;
  the standalone subl-register-champion stays.
  - subl-sync-code 02xypsgocdh15h7z (12:30:05, to bring the project to 2b2f7f0): still
    ENGINE_SCHEDULING at 13:07 (37 min). Not resubmitted; the approved registration run waits for it.
  - For the platform admin, the quota is not the cause: Site Administration shows the default user quota
    100 vCPU / 500 GB (no custom quotas) and rsingh at 5 vCPU / 17 GB reserved, 0 jobs running.
    Workspace federal-cml-ws reports healthy; mlcpu-38b5 4 of max 8 m5.8xlarge, mlcpu-d697 1 of max 10
    m5.2xlarge, no scale-up. Stalls today: 08:33 (sync, stopped at 20 min, 2026-12-06), 09:52
    (training, ENGINE_FAILED at 60 min), 10:00 (cxr-05-nightly-worklist, the same), 12:30 (sync);
    meanwhile 09:44, 12:07, 12:09 and 12:13 scheduled in 0.2-0.3 min. Intermittent, across projects:
    the engine pods' Pending events in the workspace's Kubernetes would show why.
  - Ravi's go at 13:16: 02xypsgocdh15h7z stopped (ENGINE_STOPPING until its 60-min limit, ENGINE_STOPPED
    13:32; a 13:17 submit was ENGINE_SKIPPED behind it). Fresh sync g7hk30ck7ndo9gmx (13:32:16): engine
    in 0.2 min, ENGINE_SUCCEEDED in 0.1 min; project files match 2b2f7f0, pins 2026-12-05 /
    subl-20261205-47675aba.
  - subl-register-champion omdvftstsu13axfs (13:33:03, the approved third run): the start POST timed out
    at 60 s but created the run; ENGINE_SCHEDULING for 60 min, ENGINE_FAILED 14:33 without an engine.
    `rsingh_spend_anl_subl_ref.job_errors` has 0 rows: the job never ran. Nothing registered; not
    resubmitted today. Every 60-min stall today began with a start POST that timed out; the quick
    POSTs (12:07, 13:32) got engines in seconds: the workspace control plane, not the job's resources.
  - Next (2026-12-08, after the 01:00 UTC run's checks): register through
    `subl-model-evaluation --register` instead of the standalone job (one engine fewer), then step 3.

## 2026-12-08: Sub-ledger checks night 3 GO; champion registered; Phase 5b steps 4-5; subledger-scorer not up, branch `feature/subledger`

Cluster work from 02:29 UTC, scope project only. The session dropped mid-morning; its state was read back
before anything else was changed.

- **Checks, first nightly run with build-training-set** (CDE run 1570, 2026-12-08 01:00-01:55 UTC, 55.2 min,
  as_of 2026-12-06, run subl-20261206-951d0f7a; build-training-set run 1580 7.4 min, before dq-check 1581):
  - dq 30 of 30 (`scheduled__2026-12-07T01:00:00+00:00`); check 5 recomputed 0.0 on all six clearing GLs.
  - Prefix stability against the version 2 baseline (2% accounts, rows before 2026-12-03): generated_leg
    229,360, journal_line 3,120,209, account_balance_daily 2,669,826; counts and hash sums equal, 0 differing.
  - match_training_set appended 19,124 rows, all score_date 2026-12-06; 0 old rows changed or lost, 0
    duplicate keys. match_training_labelled 1,515,317 rows, match_scoring_set 133,446 (as_of 2026-12-06).
  - R41 out of sample, night 3 (`scripts/subl_r2_oos.py --as-of 2026-12-06`): 3,834 new R2 pairs (1,481
    normalised, 2,353 truncated reference), **0 false**.
- **Registration (Phase 5b step 2.4).** subl-model-evaluation 7xhzfa9rk2jrdzze (02:40, ran 4.1 min) failed on
  `UnboundLocalError` (mlflow shadowed, fixed in bd43d9c); mdtpobnjjruqq84g (02:54, scheduled 0.2 min, ran
  4.6 min) passed the gate and registered **subledger-match version 1** (02:59:09, READY): CAI MLflow run
  7gzt-9aie-31kh-yum2, params local_run_id 60aac1bf55c14859963188ee55779881, as_of 2026-12-05, auto
  threshold 0.917.
- **Steps 4-5 (d620df5, dab3698).** The subl DAG gets four non-blocking CAI tasks after dq_check (cai_sync,
  cai_retrain on Sundays, cai_score, cai_deploy); 16 tasks. Deployed 04:42 UTC with the repository at dab3698.
  `platform_ctl.py --project subledger` covers the CAI project (status, stop / start of subledger-scorer).
  - **Ruling (Ravi, 2026-12-08):** the CAI tasks are disarmed by the missing Variable SUBL_CAI_ENABLED
    instead of pausing the DAG; the 11 nightly stages keep their schedule. `set_airflow_variables.py
    --profile subledger --enable-cai` is the "go schedule" step, after the scorer is live and its contract
    test passes. The other eight SUBL_CAI_* Variables are set.
  - Full suite 490 passed (exit 0, 9.3 min). a23ef5b: DAG docstring only.
  - Cluster run of the 16-task DAG: manual trigger, CDE run 1582 (`cde-job-run-1582`, as_of 2026-12-06,
    05:55-06:50 UTC, 54.7 min): the sensor and 11 stages succeeded on the first try; cai_sync, cai_retrain,
    cai_score and cai_deploy **skipped** (not failed); dq 30 of 30.
  - The rerun changed nothing (row hashes over every column but run_id against the 01:00 run's snapshots):
    match_training_set 2,010,081 rows, no snapshot written, 2026-12-06 still 19,124 rows, 0 duplicates;
    journal_line 91,511,358 rows (1 new snapshot), settlement_line 37,359,979 (2 new snapshots); counts,
    distinct rows and hash sums equal.
- **Step 3, subledger-scorer: not up.**
  - Builds b8064bdb (03:33), dfb5e293 (03:58) and 4b45d0f5 (04:06) from the laptop never came up (stopped);
    7558182d (04:12) stayed "deploying" for 94 min, its replica restarting on "no champion in the file
    store" (782 rows in subl_ref.job_errors, 03:59-05:44): a build's git snapshot leaves out the gitignored
    mlruns/ (fixed in 8063209, the champion exported into the build). Stopped 05:46 with platform_ctl
    (`--only cai`, so the CDE schedule stayed on).
  - Project files confirmed at dab3698 by size against git (every file changed since 608485d); no sync.
  - Own Model API key (R37): CreateV2Key, audience Application (this workspace has only API and
    Application; the API-only key gets HTTP 403 from the model), comment "rsingh-subledger model (R37)",
    expires 2027-12-08; in .env as SUBL_ENDPOINT_API_KEY.
  - subl-deploy-scorer k6i6188bfav6rccc (05:48, scheduled 0.2 min): build e28c32ec built in 43 s, deployment
    3385588e **failed** at 05:52 with nothing in job_errors from the replica (it died before predict.py's
    handler). No earlier good build, so no fallback; not rerun.
  - Not reproduced locally: a git snapshot with an exported champion, a clean Python 3.11 venv with
    cdsw-build.sh's install, and a venv seeded with the runtime's packages (ML Runtimes 2026.08.1, Python
    3.11.15 JupyterLab Standard: numpy 1.26.4, pandas 2.2.3, cloudpickle 3.1.0; no pyarrow, scikit-learn,
    scipy) then cdsw-build.sh: both import predict.py, load the champion and answer `match`; peak RSS
    0.2 GB, 7 s. Every import the build does not install (cml, mlflow, pyspark, ruamel, torch,
    sentence_transformers) is guarded or lazy and off the replica's path.
  - One-off CAI job subl-scorer-smoke (to3cez026oyud0kb, 06:16-06:20, deleted with its file): inconclusive
    (PYTHONNOUSERSITE hid the user site the runtime's pip installs into). It showed the runtime's own
    packages require numpy<2 (langchain-aws), while the build pins numpy 2.4.6 from the champion. The
    04:12 build, whose replicas reached Python, kept the runtime's numpy 1.26.4.
  - Training environment of v1 (project ~/.local over the runtime): numpy 2.4.6, scikit-learn 1.9.1, scipy
    1.17.1, pyarrow 26.0.1, joblib 1.6.0, threadpoolctl 3.8.0; pandas 2.2.3 and cloudpickle 3.1.0 from the
    runtime. The MLflow run records scikit-learn 1.9.1, Python 3.11.15, cloudpickle serialization.
  - **Open decision:** the v1 champion cannot be served on numpy 1.26.4: its pickle (written under numpy
    2.x) fails to load with `ModuleNotFoundError: No module named 'numpy._core.numeric'` (numpy 1.26.4,
    scikit-learn 1.9.1, cloudpickle 3.1.0). Serving that matches training needs numpy 2.4.6; keeping the
    runtime's numpy 1.26.4 needs a champion trained under it (training pinned to the runtime's versions,
    retrain, gate, register v2).

## 2026-12-08 (cont.): R46, subledger-match v2 trained under the runtime, subledger-scorer up, branch `feature/subledger`

- **R46 (c7a7c6a, cff28dd, 6780e1c; SPEC R46, PLAN Decision 66).** The sub-ledger trains and serves under
  the CAI runtime's own packages.
  - `ci/cai_runtime_constraints.txt`: pip freeze of runtime 2026.08.1-b5's system site (200 packages, numpy
    1.26.4, pandas 2.2.3, cloudpickle 3.1.0), generated by `ci/gen_runtime_constraints.py` in the image.
    `ci/subledger_resolved.txt`: what `requirements-subledger.txt` adds under it: pyarrow 25.0.1, scipy
    1.17.1, scikit-learn 1.9.1, joblib 1.6.0, narwhals 2.30.0, threadpoolctl 3.8.0, none a runtime package.
  - subl-sync-code (project env `PIP_CONSTRAINT`, `SYNC_REQUIREMENTS`) removes user-site copies of runtime
    packages, installs under the constraints, verifies; every sub-ledger CAI job checks the same first. The
    scorer build (`cdsw-build.sh`) installs under the constraints, pins the champion's non-runtime versions
    and verifies. The champion records its training versions (param `packages`); the scorer refuses a
    numpy-major mismatch before unpickling. Spend's project, requirements.txt and build unchanged (setup
    dry run identical).
  - `subl_model_run.train_numpy, train_pandas, train_scikit_learn, train_scipy, train_cloudpickle,
    train_python` (cff28dd): the evaluated run's recorded versions; ImpalaGold.ensure adds columns an
    existing table lacks.
  - pyarrow<26 (6780e1c): pyarrow 26 needs numpy >= 2 at import without declaring it, so pip resolved it
    and subl-model-evaluation 5kjlocgpxgpujavp failed writing triage.parquet ("pyarrow requires NumPy 2.0
    or newer, found 1.26.4", reproduced in the image). The generator now installs the resolution in the
    image and imports every added module plus a parquet round trip before writing the resolved file.
  - Suite 502 / 504 / 504 passed (exit 0) at the three commits.
- **Bootstrap by hand, once:** the project's `cai/jobs/sync_code.py` predated R46 (it would have reset the
  code and installed nothing), so the committed c7a7c6a file was uploaded into the project with the files
  API (5,385 bytes, sizes equal) before sync run 0oiad04gq13mka18. The next sync from git overwrote it with
  the same committed file; no hand-placed file remains.
- **CAI runs (all one submit each, safe starter):**
  - sync 0oiad04gq13mka18 07:21-07:22 (c7a7c6a): removed numpy 2.4.6, typing_extensions, idna, anyio and
    click from ~/.local; afterwards no runtime package is shadowed (61 dists left: the six added packages
    and Spend's leftovers: torch, transformers, streamlit, CUDA wheels).
  - training z7o9iegm240ki97m 07:22-07:24 (run 06d3cdfa04a8), then evaluation: the submit at 07:25:01
    **timed out** (60 s read); the lookup found j8kt85rwaaochuo8, which stayed ENGINE_SCHEDULING and ended
    ENGINE_FAILED at 08:25:09 without an engine (kernel empty, starting/running stamps = creation): the
    control-plane pattern again (a 4th day). Not resubmitted while it was scheduling.
  - sync ppcavhrw3u6tnfxh 09:53 (cff28dd); evaluation 5kjlocgpxgpujavp 09:54-09:55 FAILED (pyarrow, above).
  - sync j896ep2klwpz34rb 10:10-10:11 (6780e1c, pyarrow 25.0.1 installed); training 5ofz15gls3bybic8
    10:11-10:12 (run 151848a3040c, retrained because 06d3cdfa recorded pyarrow 26.0.1, which the build
    would have pinned against pyarrow<26); evaluation pvywyou6jfe54k4z 10:13-10:18 SUCCEEDED, registered.
- **Gate as_of 2026-12-06: PASS**, subledger-match **v2** in the CAI Registry (READY 10:17:54, local run
  151848a3, in-project MLflow version 4). Through Impala (`subl_model_run`): train_numpy 1.26.4,
  train_pandas 2.2.3, train_scikit_learn 1.9.1, train_scipy 1.17.1, train_cloudpickle 3.1.0, train_python
  3.11.15.

  | KPI | v1 (as_of 12-05, numpy 2.4.6) | v2 (as_of 12-06, numpy 1.26.4) |
  |---|---|---|
  | AUTO_MATCH threshold | 0.917 | 0.909 |
  | AUTO_MATCH matches / false | 7,935 / 5 | 7,752 / 5 |
  | precision / Wilson LB | 0.99937 / 0.99853 | 0.99936 / 0.99849 |
  | combined precision | 0.999998 | 0.999998 |
  | automation share | 0.0461 | 0.0455 |
  | SUGGEST matches / precision | 752 / 0.654 | 855 / 0.669 |
  | triage macro F1 | 0.837 | 0.830 |
  | candidate coverage | 0.246 | 0.248 |

  Only SUGGEST precision moves by more than 1 pp (+1.5 pp). The two runs differ in as_of (the windows move a
  day) and in the training engine, so the move is not attributable to either alone; with 855 SUGGEST matches
  the standard error of that precision is about 1.6 pp, so +1.5 pp is within one. SUGGEST is not gated.
- **subledger-scorer: up.** subl-deploy-scorer k243pj0r7fwi9z5l 10:19-10:20 ended ENGINE_TIMEDOUT after
  50 s running, but its build 0fc26e7f ("subledger-match v2 (local run 151848a3040c)") built and
  deployment a817ecca (SUBL_SCORER_REGISTRY_VERSION 2, SUBL_SCORER_LOCAL_RUN_ID 151848a3...) was deployed
  at 10:21. Not resubmitted. The build's `ci.runtime_constraints verify` passed (the build fails
  otherwise), so the serving engine has the runtime's numpy 1.26.4; the replica itself does not report its
  numpy version.
- **Live contract test (`test_endpoint.py --remote`): FAIL, exit 1, on the auto-pair pick only.**
  match (open break L001893facee6c4520193a8e: top-3, NO_MATCH, threshold 0.90917 = v2's), classify_break
  (L000a8c48fb6f5b8bf10ac9e: CLAIM, age 239 days) and explain_balance (CA0279058464, 2026-12-06: ties,
  OPS_CUSTOMER_CREDIT 588.14) answered in shape in 1.0-3.0 s. The auto-pair check found 0 clean
  candidates: match_scoring_set as_of 2026-12-06 has 116,938 pairs, 2,233 with the same normalised
  reference and none of those within 0.01 in amount (the rules close those before scoring). The pick needs
  another definition on the cluster book; not changed or rerun today.
- SUBL_CAI_ENABLED stays unset (waits for "go schedule").

### Contract test: auto-match checks rebuilt; live rerun FAIL on one invariant (no "go schedule")

- `cai/subledger/model/test_endpoint.py`: the clean-candidate auto-pair pick (impossible on the cluster
  book: the rules close same-reference same-amount pairs before scoring) is replaced by:
  - top_pair: the open pair the live scorer rates highest among the 25 breaks whose pairs look closest
    (R3-suggested, same reference, smallest amount difference); the answer's threshold, SUGGEST threshold
    and model version must be the registered champion's (latest gate-passed row of subl_model_run), and
    every candidate's decision the band its score falls in. Which band is not asserted.
  - identical_pair: a real open ledger item with a copy of itself as its settlement counterpart (every
    compared field equal, features.py's definitions) must be AUTO-matched; changed_pair: the same with the
    settlement amount 10% higher must not be, and the answer must flag the amount difference.
  - Unit tests on canned answers: `tests/subledger/test_endpoint_contract.py`. Suite 508 passed (exit 0).
- Live rerun 10:38 UTC (deployment a817ecca, v2), as_of 2026-12-06; items picked in 32.1 s. Latencies:
  open_break 0.62 s; the 25-break ranking 11.2 s (0.45 s per call); top_pair 0.34 s; identical_pair
  0.30 s; changed_pair 0.44 s; classify_break 0.61 s; explain_balance 0.64 s.
  - open_break: shape, champion thresholds (0.90917 / 0.60883) and model version 4, bands agree: PASS.
  - top_pair: L499463b121d19dd89213817, score 0.999383, MATCH, consistent with the thresholds: PASS.
  - identical_pair: MATCH, score 0.999364: PASS.
  - changed_pair: NO_MATCH, score 0.566 (not AUTO: PASS), but **the answer names no amount difference:
    FAIL**. A pair-mode answer carries proposed_gl / proposed_amount only for MATCH_WITH_EXCEPTION or a
    released SUGGEST; a NO_MATCH (or REVIEW_RANKED) answer has no amount field at all.
  - classify_break (CLAIM) and explain_balance (ties): PASS.
  - Exit 1, so **SUBL_CAI_ENABLED stays unset**: no "go schedule". Fixing it is a scorer change (the pair
    answer to carry its amount_diff and an amount-difference flag whatever the band), then one deploy and
    the rerun; waiting for approval.
- **For the next deploy (Phase 5.2, not done now):**
  - a "runtime" block in every scorer answer: registered model name and version, numpy, scikit-learn, so
    serving versions are checked directly (today only indirectly: the build's runtime-package check);
  - subl-deploy-scorer (k243pj0r7fwi9z5l) ended ENGINE_TIMEDOUT after 50 s while its deployment completed
    at 10:21: the job is to submit the build, poll until the deployment is deployed or failed, exit with
    that result, and get a job timeout that covers the build.

### "go schedule"; scorer answers carry the amount difference and a runtime block; one deploy; contract PASS

- **go schedule (approved by Ravi, 16:19 IST):** Airflow Variable SUBL_CAI_ENABLED = "true" (about 10:50
  UTC). `subledger_pipeline`: unpaused, 16 tasks, next run 2026-12-09T01:00Z. The four CAI tasks (cai_sync,
  cai_retrain on Sundays, cai_score, cai_deploy) run after dq_check; any error alerts and skips the task, so
  the CDE result is not affected.
- **Scorer change (ce0de10):**
  - every match answer (pair mode, item mode, each candidate and the top level) carries amount_diff,
    amount_diff_pct and amount_mismatch (|amount_diff| above the matching tolerance), whatever the band,
    NO_MATCH included;
  - every answer (errors included) carries `runtime`: model (subledger-match), registry_version (from
    SUBL_SCORER_REGISTRY_VERSION), model_version (MLflow), local_run_id, numpy, scikit_learn, python;
  - the contract test now checks both: changed_pair must answer amount_mismatch = true, identical_pair
    false, and every answer's runtime must name the champion and the runtime's numpy
    (`ci/runtime_constraints`);
  - tests: `tests/subledger/test_scorer_answers.py` (3), `test_jobs.py` (the gold and Spark scorers still
    agree, the served-only fields aside), the contract and deploy tests.
- **subl-deploy-scorer:** builds with auto-deploy and waits for the deployment to be deployed or failed (25
  min), then for the last-good fallback (15 min), and exits with that result (rc 1 raises, so the run
  fails). `--rebuild` (job env SUBL_DEPLOY_REBUILD=1) builds the registered version even when it is already
  serving (a scorer code change); the nightly cai_deploy is unchanged (`--refresh`: restart when the
  version serves). Job timeout 45 min (40 min of waiting, under the DAG's 50 min limit; a test holds the
  three in order). Set on the cluster by a targeted PATCH (runtime, timeout 45, kill_on_timeout), not a
  `setup_cai` apply: `setup_cai` now sends only the timeout when that is the only change.
- **Resource-group drift, not reverted:** between 09:42 and 10:48 UTC someone else changed five subl jobs
  (sync-code, training, register-champion, deploy-scorer, score-breaks) to 4 vCPU / 8 GB in resource group 3
  ("Second Resource Group", m5.8xlarge, autoscale 4-8); evaluation stays 2 / 24 GB in group 0. The profile
  still says the old sizes, so a full `setup_cai --profile subledger` apply would revert them: do not run one
  until the profile is aligned (needs Ravi's decision). Why k243pj0r7fwi9z5l timed out at 50 s with job
  timeout 0 (no job_errors row) is still unexplained.
- **Same-day cluster runs:**
  - subl-sync-code kloxr4airy5erqwg (EXPECTED_GIT_SHA ce0de10): ENGINE_SUCCEEDED 11:06:03-11:06:08 UTC;
    scorer.py, deploy_subl_scorer.py, model_deploy.py, deploy_scorer.py, test_endpoint.py match git by size.
  - subl-deploy-scorer ryqe9wzcxs6l7cfo (SUBL_DEPLOY_REBUILD=1): ENGINE_SUCCEEDED 11:07:01-11:09:05 UTC
    (2 min 4 s; the job now outlives the build). New build 7919f375, deployment d4bc859e **deployed**
    (v2, local run 151848a3); a817ecca stopped at 11:08:09. The new deployment came up, so **the last-good
    fallback was not exercised**: its first real test is still to come (unit-tested only).
  - Live contract test 11:09-11:10 UTC on d4bc859e: **PASS all actions** (exit 0, 6 requests, 44.3 s; items
    picked in 29.6 s). Latencies: open_break 0.69 s; the 25-break ranking 10.0 s (0.40 s per call);
    top_pair 0.38 s (L499463b121d19dd89213817, MATCH 0.999383); identical_pair 0.23 s (MATCH 0.999364,
    amount_mismatch false); changed_pair 0.23 s (NO_MATCH 0.566, amount_diff -310.00, amount_diff_pct
    -0.1, **amount_mismatch true**); classify_break 1.11 s; explain_balance 2.04 s. Every answer:
    runtime model subledger-match, registry_version 2, model_version 4, **numpy 1.26.4**, scikit-learn
    1.9.1, python 3.11.15.
- **Tomorrow's first check, the 2026-12-09 01:00 UTC run:** the 11 stages and dq_check, then each CAI
  task: cai_sync; cai_retrain skipped (not Sunday); cai_score wrote model_match and break_triage for as_of
  2026-12-07 (or a logged skip or failure if CAI stalled, with the CDE result unaffected); cai_deploy
  (restart of d4bc859e).

### cai_deploy deploys only a new champion; resource groups in code (R47); fallback test planned

- **cai_deploy conditional (e9c9d8c):** subl-deploy-scorer compares the registered champion with the one
  the serving deployment names (its environment's SUBL_SCORER_LOCAL_RUN_ID / SUBL_SCORER_REGISTRY_VERSION).
  The same: it logs "champion unchanged, no deploy" and succeeds, with no build and no restart. A newer
  version: built and deployed with the last-good fallback. SUBL_DEPLOY_RESTART=1 restarts the serving
  version, SUBL_DEPLOY_REBUILD=1 rebuilds it. This replaces the nightly restart, which supersedes the
  "cai_deploy (restart of d4bc859e)" check above. The replica keeps the as_of it loaded at start-up
  (scorer.load), so **the endpoint answers for as_of 2026-12-06 until the next champion deploy or a
  SUBL_DEPLOY_RESTART=1 run**; the nightly batch scoring (cai_score) is not affected.
  - Tests: both paths (unchanged: no write call, the deployment kept; a new version: one build, served),
    and the job's switches. The only DAG change is the cai_deploy line of the module docstring.
- **Resource groups (R47, Decision 67):** the default resource group's nodes stall (60 min in
  ENGINE_SCHEDULING at ~5% quota); Second Resource Group schedules in seconds. Ravi moved the jobs on
  2026-12-08, deliberately. `ci/cai_profiles.py` now carries each job's size and `resource_group_id`, as
  on the cluster; `setup_cai` checks a job's group when the profile names one and moves it back if it
  differs (on create, and in a PATCH with the size).

  | Workload | Size | Resource group |
  |---|---|---|
  | subl-sync-code, subl-model-training, subl-score-breaks, subl-deploy-scorer, subl-register-champion | 4 vCPU / 8 GB | 3, Second Resource Group (m5.8xlarge, autoscale 4-8) |
  | subl-model-evaluation | 2 vCPU / 24 GB | 0, default |
  | subledger-scorer model and deployment d4bc859e | 2 vCPU / 8 GB | 0, default |

  - `setup_cai --profile subledger --dry-run`: every job "exists", project environment up to date: no
    changes (exit 0). `--profile spend --dry-run`: identical to before. Spend's jobs stay on the default
    group; moving them, the evaluation job or the scorer deployment is Ravi's decision.
  - Not exercised on the cluster: a PATCH carrying resource_group_id (no job needed one).
- **Tests:** full suite 519 passed, 5 warnings in 540.38 s (exit 0).
- **Cluster, same day:**
  - DAG: `deploy_subl_dag.sh` (dry run, then real, exit 0) at 11:30 UTC; repository
    rsingh-spend-anl-subl-pipeline at e9c9d8c; Airflow parsed it at 11:30:47, its source has the new
    text, unpaused, 16 tasks, SUBL_CAI_ENABLED "true", next run created after 2026-12-09T01:00Z.
  - CAI project: subl-sync-code owu76cftptgj8gus (EXPECTED_GIT_SHA e9c9d8c) ENGINE_SUCCEEDED
    11:31:48-11:31:53; deploy_subl_scorer.py, deploy_scorer.py, cai_profiles.py, setup_cai.py match git
    by size.
  - subl-deploy-scorer qhur39gdp1ukma1f (no env, the nightly path): submitted 11:32:12, running
    11:32:31 (19 s scheduling in Second Resource Group), ENGINE_SUCCEEDED 11:32:35 (4 s). No new build;
    d4bc859e still deployed with the same environment. The job's log file
    (subl-deploy-scorer-20261208T113231.log) is listed but the API key cannot download it (404), so the
    "champion unchanged, no deploy" line itself is read in the CAI UI.
- **Planned, not run:** a controlled fallback test (a build that fails at import through
  SUBL_SCORER_FAIL_IMPORT=1; the fallback must bring the last good build back; the endpoint's downtime
  measured), in `docs/sessions/PHASE5_2_SESSION.md`. Untested so far: the fallback on the cluster.
- **Tomorrow's first check (after 02:15 UTC), the 2026-12-09 01:00 UTC run:**
  - the 11 CDE stages succeeded and dq_check passed 30/30;
  - cai_sync succeeded; cai_retrain skipped (not Sunday);
  - cai_score wrote model_match and break_triage for as_of 2026-12-07 (row counts, the AUTO / SUGGEST /
    NO_MATCH split), or a logged skip or failure with the CDE result unaffected;
  - cai_deploy succeeded in seconds with no new build and d4bc859e unchanged ("champion unchanged, no
    deploy" in the job's log);
  - one live match call answers on d4bc859e;
  - any CAI submit that timed out, and each CAI task's scheduling time.

## 2026-12-09: Sub-ledger night 4 GO; R48 coded but its deploy failed (fallback restored v2); evaluation in Second Resource Group, branch `feature/subledger`

- **The 2026-12-09 01:00 UTC run (as_of 2026-12-07, run subl-20261207-51d2084f): GO.**
  - CDE: orchestration 1628 succeeded, 01:00:01-01:56 (56.0 min); the 11 stages succeeded: check-pins
    0.9 min, generate-legs 7.1, generate-settlement 4.6, generate-ops-actions 4.5, build-journal 4.5,
    build-balances 4.3, gl-rollup 2.0, reconcile 7.6, match-candidates 3.1, build-training-set 8.8,
    dq-check 5.0.
  - dq: 23 critical + 1 warning checks pass, 6 reports recorded (dq run 01:52:29).
  - CAI: cai_sync adkhu2yj6ib3dgsh succeeded (scheduled 0.3 min, ran 0.1); cai_retrain skipped (not
    Sunday); cai_score kkgbeup6rjbpatah (scheduled 0.3 min) ended **ENGINE_TIMEDOUT after 38 s with job
    timeout 0**, yet wrote its outputs; cai_deploy iyrovn3uhic33cr1 succeeded (scheduled 0.2 min, ran
    0.1): no build, d4bc859e unchanged. No CAI submit timed out.
  - Scored for as_of 2026-12-07: model_match 1,573 rows (AUTO_MATCH 1,300: 90 MATCHED, 1,210 APPROVAL;
    SUGGEST 273 REVIEW_RANKED); of 16,822 breaks, 15,249 NO_MATCH. break_triage 9,000 rows (CLAIM 5,561,
    CUSTOMER_CREDIT 2,417, MATCH 940, WRITE_OFF 82).
  - One live match call answered on d4bc859e with as_of 2026-12-06: the replica kept the as_of it
    loaded, a day behind the night's run (the reason for R48).
  - Open: why score's run reads ENGINE_TIMEDOUT with timeout 0 (as k243pj0r7fwi9z5l did on 12-08). No
    change.
- **R48, endpoint data freshness (spec R48, Decision 68):** `scorer.Freshness` re-reads the latest
  dq-passed as_of at most every `endpoint.refresh_ttl_s` (600 s; SUBL_ENDPOINT_REFRESH_TTL_S) and switches
  in-process with the model still loaded; a failed refresh keeps the current as_of and logs it;
  `runtime.as_of` in every answer, checked by the contract test. The live read of the latest dq-passed
  as_of returned 2026-12-07 (about 8.5 s from the laptop; the full start-up path 14 s).
- **Deploy stall fallback:** `model_deploy.wait(stall_s=...)`: a new deployment "deploying" for 8 min
  (SUBL_DEPLOY_STALL_MIN, `--stall-min`; the clock starts at the first "deploying") is stopped and the
  last good build redeployed, not at the 25-min deadline. PHASE5_2_SESSION.md updated to match.
- **subl-model-evaluation moved to Second Resource Group (Ravi's go):** group 3 nodes are m5.8xlarge,
  32 vCPU / 128 GiB, autoscale 4-8, so 2 vCPU / 24 GB fits; no resize. `setup_cai --profile subledger
  --dry-run --skip-serving`: one change ("would move to resource group 3"), then applied; on the cluster
  evaluation is 2 vCPU / 24 GB in rg 3, the other five jobs unchanged, the scorer deployment in rg 0.
- **Docs:** SUBLEDGER_MODEL.md cites R48; v2 numbers from subl_gold.subl_model_run run
  subl-20261206-951d0f7a (one-click share 0.0031, recall 0.134 / 0.143, noise gap 0.0047, test window
  2026-11-02 to 2026-12-06 / 20,096). start-stop-project.mdc names the CAI project rsingh-subledger.
- **Tests:** full suite 531 passed, 5 warnings in 711.50 s (exit 0). Commit e208f72.
- **Cluster, same day:**
  - CDE repository rsingh-spend-anl-subl-pipeline synced at 05:25 UTC, signature e208f72.
  - CAI project: subl-sync-code wpeb6nzuhhrdgfc1 (EXPECTED_GIT_SHA e208f72) ENGINE_SUCCEEDED
    05:25:15-05:25:36; the 8 changed files match git by size.
  - **subl-deploy-scorer 0y5u4udftb3olv4d (SUBL_DEPLOY_REBUILD=1): ENGINE_FAILED, NO-GO for R48.**
    Submitted 05:26:42, ran 05:27:04-05:31:06. Build 02c968fc built in 39 s; its deployment c5a16880
    **failed** at 05:30:02 (2 min 43 s after creation), with nothing in job_errors from the replica (it
    died before predict.py's handler, like 3385588e on 12-08). CAI stopped d4bc859e at 05:27:59 when
    c5a16880 started. **The fallback worked, unattended:** a new deployment 0f5d94d6 of the last good
    build 7919f375 (v2, same environment) was created at 05:30:20 and deployed by 05:31:19. Endpoint down
    about 3.3 min (05:27:59 to about 05:31:19). The failure came as "failed", not as a stall, so the new
    8-minute rule did not fire.
  - The endpoint after the fallback: one match call answered (registry_version 2, numpy 1.26.4, as_of
    2026-12-07 because the replica just restarted; no runtime.as_of, old code).
  - **Not run:** the live contract test with runtime.as_of = 2026-12-07 (the serving code has no
    runtime.as_of). Not reproduced locally: the same start-up path on live Impala works.
  - Replica and job logs cannot be read with the API key (job log download 404).
- **Security:** a check script printed CAI job-run environments into the agent's tool output on this day,
  including the Impala password, the endpoint API key and an access key. The script now prints named
  variables only. Rotating SUBL_IMPALA_PASSWORD, SUBL_ENDPOINT_API_KEY and the model access key is Ravi's
  decision.
- **Pending (Ravi's go):** find why c5a16880 failed (the replica's log in the CAI UI, or a one-off CAI
  job running predict.py's start-up under the runtime), then one more SUBL_DEPLOY_REBUILD=1 deploy
  (about 3 min of downtime if it fails again) and the live contract test.

## 2026-12-09 (cont.): R48 amended (start-up without Impala) and live; contract test PASS, branch `feature/subledger`

- **Replica log of c5a16880:** not checked (the API key cannot read it; not read in the CAI UI either).
- **Design change (Ravi), spec R48 amendment, Decision 68:**
  - `scorer.serve`: the replica loads the champion and serves the as_of its bundle records
    (`serving_as_of`, which subl-deploy-scorer reads before the build, bounded at 60 s), else the gate as_of.
    No Impala call at start-up.
  - `Freshness`: a background thread refreshes once after start-up, then every 600 s, each time on its own
    Impala connection; the connect and each query are bounded at 20 s (`endpoint.connect_timeout_s`,
    `endpoint.query_timeout_s`). impyla's HTTP transport connects lazily, so for an unreachable host the
    first query's bound is the one that fires (checked: logged at 7.9 s with a 5 s bound). A failure keeps
    the as_of and goes to stdout and stderr.
  - `predict.py`: a start-up error goes to stdout and stderr, then to job_errors (bounded at 20 s).
  - Laptop check on live Impala: serving after 2.8 s on the local champion's as_of, switched to 2026-12-07 in
    the background at 16 s; with an unroutable host, serving after 0.1 s.
- **Tests:** unreachable Impala serves within 5 s, the background switch, the query and connect timeouts,
  stderr logging, the loop's TTL, the bundle's serving_as_of. Full suite 538 passed, 5 warnings in 634.98 s
  (exit 0). Commit 9d4e3ff.
- **Cluster:**
  - CDE repository rsingh-spend-anl-subl-pipeline synced at 06:01 UTC, signature 9d4e3ff.
  - subl-sync-code 5xs1lwmrw19y6uc9 (EXPECTED_GIT_SHA 9d4e3ff) ENGINE_SUCCEEDED 06:01:38-06:01:57; the 5
    changed files match git by size.
  - **subl-deploy-scorer 5z8byqefrq7hegsy (SUBL_DEPLOY_REBUILD=1): ENGINE_SUCCEEDED**, 06:02:16-06:05:14
    (3.1 min, scheduled 0.3 min). Build a5a8312e, deployment **cd2b07d8 deployed** (v2, created 06:02:52);
    0f5d94d6 stopped at 06:04:29. The gap was at most about 45 s (not probed). No job_errors since 06:00.
  - One match call: runtime.as_of 2026-12-07, registry_version 2, numpy 1.26.4.
  - **Live contract test** (`test_endpoint.py --remote`): **PASS all actions (6 requests, 57.9 s)**, exit 0,
    runtime.as_of 2026-12-07 (the latest dq-passed as_of).
- **cai_score's ENGINE_TIMEDOUT (kkgbeup6rjbpatah, 38 s, all output written): still unexplained.** Its job
  settings match the other subl jobs: timeout "0" (minutes; no limit) and kill_on_timeout true for all of
  them; subl-deploy-scorer alone has timeout 45 (minutes). Sizes and resource profile differ only for
  evaluation (2 vCPU / 24 GB, profile 0, against 4 / 8, profile 7). The run's own record differs:
  exit_code -1 with an empty Kubernetes reason, where the successful runs show 0 / "Completed". Nothing
  changed.
- **PHASE5_2_SESSION.md:** fallback on the "failed" path proven live today (3.3 min of downtime); the
  "stuck deploying" path (the 8-minute stall rule) is still to test.
- Tonight's run (2026-12-10 01:00 UTC) is the first nightly on R48: cai_deploy should log "champion
  unchanged, no deploy", and cd2b07d8 should switch to as_of 2026-12-08 in the background within 10 min
  of the run's dq passing.

## 2026-12-09 (cont.): Phase 6 step 1, the Sub-ledger Reconciliation Cockpit built and run locally against live Impala, branch `feature/subledger`

- **Code:** `app/subledger/` (new; Spend's app unchanged): `queries.py` (every read filtered on its
  partition column and limited or aggregated; a pool of 6 Impala connections, a page's statements side
  by side), `scorer_client.py` (match, classify_break, explain_balance, runtime; 15 s timeout, "scorer
  unavailable" on any failure), `cockpit.py` (six pages, sidebar navigation so only the visited page
  runs; cache per query, as_of and filters, TTL 300 s, scorer answers 60 s), `run.py` (CAI launcher,
  port CDSW_APP_PORT, default 8091). WIP commit ef748db pushed first.
- **Metric names:** "Ledger lines closed by rules" (Overview: 96.9% by count, 96,991 of 100,050, 96.7%
  by amount on 2026-12-07) is not "Breaks closed by rules (evaluation)" (about 87%, KPI report, scored
  against the ground truth, not in any gold table; the health page names it without a value). Both
  definitions are in the cockpit and in SUBLEDGER_README.md.
- **Tests:** `tests/subledger/test_cockpit.py`, 23 tests: every page renders against a Spark stub, a
  guard fails any read of a growing table without its filter column or without LIMIT/aggregate, the
  endpoint down on every page, the header (as_of, "23 critical + 1 warning pass, 6 reports", model
  version). Full suite 561 passed, 5 warnings in 684.61 s (exit 0); the first run failed truth
  isolation on the word break_truth in a label, reworded.
- **Live, as_of 2026-12-07 (read-only, live scorer answering):**
  - AppTest, one fresh process per page, cold / warm: Overview 4.76 / 0.09 s, Break queue 3.65 / 0.04,
    Break detail 6.65 / 0.07, Trial balance 5.47 / 0.03, Account explainer 5.52 / 0.03, Model and data
    health 3.17 / 0.08. Peak RSS 164-196 MB.
  - `app/subledger/run.py`: HTTP 200 (and /_stcore/health 200) 1-2 s after start. Headless Chrome over
    CDP on a fresh server: first load 5.58 s, then each page 1.5-6.0 s, no errors; server RSS peak 193 MB.
  - Header: as_of 2026-12-07 | 23 critical + 1 warning pass, 6 reports | subledger-match registry v2
    (model version 4). Trial balance nets to zero on all 103 branches; every nightly stage has output.
- **Step 2 (CAI application) waits for Ravi's go.**

## 2026-12-09 (cont.): Phase 6 steps 1b and 2, the cockpit on CAI, branch `feature/subledger`

- **Step 1b** (945cecb): two more pages, Geography (open breaks by city on map tiles, else on latitude
  and longitude axes; ATM cash on GL 1300) and Data sources and lineage (pinned Spend snapshots, stages,
  gold tables, CAI jobs, model and endpoint as a graph). The header names the model as the CAI Registry
  does, "subledger-match v2"; the MLflow model version moved to the health page. 4 more tests.
- **Step 2** (8c89c82): the application in the subledger profile (`ci/cai_profiles.py`): "Sub-ledger
  Reconciliation Cockpit", subdomain rsingh-subledger-cockpit, `app/subledger/run.py`, 2 vCPU / 8 GB,
  Second Resource Group. `run.py` installs `requirements-subledger-app.txt` (Streamlit 1.64.0) under the
  runtime constraints once per change (R46). Dry runs: subledger "would create" 1 application, Spend
  unchanged.
- **The interrupted session, reconstructed** (its /tmp logs and the CAI usage records; UTC):
  - 08:54 subl-sync-code failed on a stale `.git/index.lock` in the project; the lock was deleted (no run
    active) and the rerun at 08:56 succeeded (project at 8c89c82).
  - 08:57 `setup_cai --profile subledger`: the POST timed out on the client after 60 s, but CAI created
    the application (o841-z596-ena0-4ndk). Its first start (2 vCPU) failed.
  - 09:28-09:39: four more starts failed (k8s exit code 1, not OOM), at 4 vCPU; 09:42:57 the start that
    runs now. The resize to 4 vCPU and these restarts are in no log of the session: not explained.
  - The full suite had run at 14:21 IST (571 passed, 802.82 s), before 8c89c82; the local server on
    port 8091 was still running.
- **Checks on the CAI app** (as_of 2026-12-07; headless Chrome with the Model API key as the
  Authorization header, page and WebSocket): HTTP 200 (302 to the CAI login without the key), first page
  2.28 s; all eight pages render, 0.5-4.6 s each, no traceback, no Impala error, scorer up. Header
  "As of 2026-12-07 | DQ 23 critical + 1 warning pass, 6 reports | Serving model subledger-match v2".
  - Drill-downs: `classify_break` answered (Break detail: CLAIM, raise a claim against the network);
    `explain_balance` answered (Account explainer: ties, 103,836.28 + 2,236.08 = 106,072.36); `match`
    answered with no candidates for the default break (615 days old).
  - Geography: the server reaches basemaps.cartocdn.com, the browser loaded 8 tile resources and the map
    drew; the fallback (no base map) renders on latitude and longitude axes (2 Vega charts).
  - Container memory: not measured. The CAI API v2 reports only the 8 GB limit and the OOM flag
    (`/api/v2/usage`: running, oom_killed false); the v1 engine API refuses the v2 key (401). Local
    proxy, the same code through all eight pages against live Impala: 176-199 MB peak RSS.
  - Project files equal 8c89c82 (sizes of every file the last three commits changed), so no sync or
    restart was needed.
- **platform_ctl** covers the app (`config/platform.json` subledger `cai_apps`): status lists it
  (APPLICATION_RUNNING, 4 vCPU / 8 GB); stop dry run: pause the subl schedule, stop the application,
  stop subledger-scorer deployment cd2b07d8; start dry run: nothing to start; restart dry run: only the
  cockpit. Test: the sub-ledger restart posts only the cockpit's `:restart`, never Spend's app.
- Local server on 8091 stopped (SIGKILL after SIGTERM did not end it in 7 s); port free.
- Docs: SUBLEDGER_README.md "Reconciliation cockpit" section with four screenshots from the CAI app.
- Full suite: 571 passed, 5 warnings in 791.45 s (exit 0).
- **Open for Ravi:** the app runs at 4 vCPU while the profile says 2 (who resized it, and should the
  profile follow?); the cause of the five failed starts.

## 2026-12-09 (cont.): cockpit profile at 4 vCPU; break queue default and memory readout prepared (d8512bc), branch `feature/subledger`

- **Profile:** `ci/cai_profiles.py` sets the application to 4 vCPU / 8 GB, as on the cluster (Ravi).
  `setup_cai` dry runs: subledger "exists", no change; Spend unchanged. `setup_cai` does not compare an
  existing application's size; the cluster reports 4 vCPU / 8 GB (API and `platform_ctl status`).
- **The five failed starts, unexplained:** 08:57 UTC at 2 vCPU, then 09:28, 09:34, 09:39:26 and 09:39:55
  at 4 vCPU, each k8s exit code 1, not OOM; the start at 09:42:57 runs. Likely cause: files still
  arriving with the 08:56 subl-sync-code run (code, requirements-subledger-app.txt and the Streamlit
  install by `run.py`) when the starts ran. Not proven: the CAI API v2 has no application log.
- **Prepared for the next planned restart, not deployed** (the restart waits for Ravi's go):
  - Break queue: the default view is the items aged 0-30 days with candidate pairs in that as_of's
    match_scoring_set (an EXISTS filtered on as_of), newest first; "All, oldest first" shows every item.
    Live Impala, as_of 2026-12-07: 23,477 of 25,778 open breaks, 2.02 s; the first item has 5 pairs.
  - Health page, "App container memory": in use, peak and limit from the cgroup files (v2
    `memory.current` / `memory.max` / `memory.peak`, else v1), and this process's RSS and peak from
    `/proc/self/status`. Standard library only (`app/subledger/memory.py`); on a laptop it says there is
    no cgroup.
  - Tests: the default view (only the item with pairs, newest first, the EXISTS and age filter in SQL,
    no unfiltered read), "All" (oldest first), the memory readout on the page, cgroup v2 / v1 / none.
    Cockpit and CI tests 62 passed; full suite 574 passed, 5 warnings in 735.57 s (exit 0).
- **Untested on the cluster:** d8512bc runs on CAI only after subl-sync-code and an app restart
  (`platform_ctl.py restart --only cai --project subledger`, dry run first). Then check: the break queue
  default, "All", and the memory readout after visiting every page.

## 2026-12-09 (cont.): cockpit restarted on d8512bc (Ravi's go), checks PASS, branch `feature/subledger`

- **Sync:** subl-sync-code run dzruidavjangz6g6, 10:42:27-10:42:57 UTC, succeeded; the project's files
  equal bbd1453 (d8512bc plus the log commit; sizes of the changed files, `app/subledger/memory.py`
  included).
- **Restart:** `platform_ctl.py restart --only cai --project subledger`, dry run (only the cockpit), then
  for real at 10:43:20 UTC: starting 10:43:32, running 10:43:44, first try (usage record: 4 vCPU / 8 GB,
  k8s exit code 0, no OOM). No revert needed.
- **Checks on CAI** (as_of 2026-12-07, headless Chrome with the Model API key):
  - HTTP 200 (0.26 s), /_stcore/health 200; first page loaded in 5.44 s (cold, just after the restart).
  - Break queue opens on "Aged 0-30 days with candidates, newest first": 23,477 items, page 1 of 235,
    the first break's candidates scored by the scorer (match threshold 0.909, suggest 0.609, model
    version 4). "All, oldest first": 25,778 items, page 1 of 258. Both equal the live Impala counts.
  - All eight pages render (0.7-1.9 s after the first), no traceback, no Impala error, scorer up;
    classify_break (CLAIM) and explain_balance (ties) answer; map tiles load and the lat/lon fallback
    renders.
  - Health page, "App container memory" (cgroup v2), after every page was visited: in use 517 MB,
    **peak 518 MB**, limit 7,565 MB (the cgroup limit of the 8 GB application); the Streamlit process
    293 MB RSS (peak 293 MB). Peak = 7% of the limit.

## 2026-12-09 (cont.): Phase 6b, the knowledge hub and the ML demo notebook in the repo, branch `feature/subledger`

Session file `docs/sessions/PHASE6B_SESSION.md`. No job code changed; no CDE repository sync.

- **Step 1, knowledge hub** (`docs/hub/index.html`, Ravi's file `Spend_Analytics_Subledger_Hub.html`
  renamed with `git mv`; commit 2ffb476). Targeted text replacements only, each count asserted; the
  scripts, styles and embedded images are byte-for-byte unchanged (script-block hashes equal before and
  after). Changes:

  | Where | Old | New | Source |
  |---|---|---|---|
  | "Numbers and decisions", Coverage row | 0.248 / share of residual breaks auto-matched | 0.248 / share of the test window's true pairs that are among the candidates at all: the ceiling on recall | SUBLEDGER_MODEL.md section 2 (coverage 0.246 v1, 0.248 v2) |
  | test count, 8 visible places | 561 | 574 | this log, 2026-12-09 cockpit 4 vCPU entry: "full suite 574 passed, 5 warnings in 735.57 s" |
  | suite runtime, 2 places | 684 s | 736 s | the same line |
  | Phase 6 status | step 1 done, CAI app in progress | steps 1-2 done, live on CAI (9 Dec) | this log, 2026-12-09 Phase 6 steps 1b and 2, and the restart entry |
  | Phase 6 caveat (sources panel) | step 2 described as in progress | "Phase 6 step 2 (the cockpit as a CAI application) went live later on 9 Dec." | the same entries |

  Left as they were: "561 tests at Phase 6" twice inside a script block (scripts stay byte-for-byte), the
  historical "final 561-pass run", and the sources line naming commit 8c89c82. Headless Chrome: loaded in
  5.1 s, 0 console errors, 0 exceptions, 0 warnings, 31 views; external requests only to Google Fonts.
  `docs/hub/README.md` added from the session template.
- **Step 2, `notebooks/subledger_ml_demo.ipynb`**, sections 0-10 as the session file lists, each a
  what / why / how cell, code calling the production modules (`app/subledger/queries.py` and
  `scorer_client.py`, `subledger.gold_reader`, `match_model`, `feature_names`, `gate`, the CAI jobs'
  `train_models.counts` / `split` and `evaluate_models.scored_sets` / `triaged`), and its outputs.
  Read-only, every query filtered by the as_of; nothing is written (the jobs' `run()` is not called).
  - **Executed** with `jupyter nbconvert --to notebook --execute --inplace` against live Impala and the
    live `subledger-scorer`, 12:05-12:09 UTC: exit 0, **252 s** wall (the notebook's own timer 247 s);
    section 7 alone about 180 s (the answer-key read, scoring 840k pairs, 219 thresholds). Committed with
    its outputs.
  - **Kernel:** a venv built outside the repo (`~/.venvs/subledger-cai`) from `requirements-subledger.txt`
    under `ci/cai_runtime_constraints.txt`, so section 0's check passes against the champion's `train_*`
    columns: numpy 1.26.4, pandas 2.2.3, scikit-learn 1.9.1, scipy 1.17.1, cloudpickle 3.1.0, Python 3.11
    (3.11.16 here, 3.11.15 on CAI; compared on major.minor). `evaluate_models` imports `cai_registry`,
    which imports mlflow: mlflow-skinny 3.18.0 copied in with `--no-deps` (the constraints do not pin
    mlflow, and pip's resolver backtracked for over 15 minutes), plus typing_extensions 4.16.0 for
    pydantic. Neither changes a training library.
  - **Results, as_of 2026-12-07** (the latest dq-passed as_of): dq 23 critical + 1 warning pass, 6
    reports; 110,563 of 110,563 journals balance; 103 of 103 branches net to zero. Ledger lines closed by
    rules 96.94% (96,991 of 100,050). R3 flagged 198 of 117,365 candidate pairs. 25,778 open breaks,
    23,510 with candidates. Labels: 894,662 implicit negatives; of the team's 53,115 rejections only 28
    name a pair among the top-5 candidates. Notebook model (fitted on this as_of's train window, 600,818
    pairs): AUTO_MATCH 0.89070, SUGGEST 0.60093, noise gap 0.00441; gate PASS on 2026-11-03 to 2026-12-07,
    7,882 AUTO_MATCH matches, 16 false, precision 0.998, Wilson LB 0.997, coverage 0.249. Scorer: match
    (MATCH_WITH_EXCEPTION, score 0.998) and classify_break (MATCH) for a 3-day card break,
    explain_balance (ties) for an account, runtime registry version 2 / MLflow version 4.
  - **Truth isolation:** `tests/subledger/test_truth_isolation.py` now scans `notebooks/*.ipynb` cell by
    cell. Only code cells under a heading containing "evaluation only" may name an answer key or import,
    directly or through repo modules, a module that reads one. A planted notebook proves it catches a
    name, a direct import and an indirect one, and that a sub-heading does not end the section. The demo
    has exactly one such section (7), and that section reads the answer key, so the scan is not vacuous.
  - `requirements-dev.txt`: nbconvert, ipykernel, matplotlib (the CAI runtime already ships them; no CAI
    or CDE requirements file changed).
- **Finding: a retrain is not reproducible.** `HistGradientBoostingClassifier` bins each feature from a
  200,000-row sample drawn by row position, and `train_models` reads the train window from Impala with no
  ORDER BY. Two notebook runs on the same 600,818 rows chose AUTO_MATCH 0.87669 and 0.87330 and made 12
  and 31 false test matches; the first passed the gate, the second failed it (Wilson LB 0.994 < 0.995).
  Direct check: two fits on the same order give identical scores; a shuffled copy gives different bin
  thresholds and moves 33,426 pairs' scores by more than 0.01 (up to 0.78). The notebook now sorts by
  `pair_id` before `match_model.train` and repeats exactly (two runs: 0.89070 both, PASS both).
  SUBLEDGER_MODEL.md section 6's claim "the same training rows always give the same model" is corrected
  and the issue is added to its limitations. **Not fixed in production:** sorting in `match_model.train` or
  `train_models` changes the training job and needs its own cluster run (subl-model-training, then
  subl-model-evaluation); for Ravi to decide. The served champion (v2 / MLflow 4) is unaffected.
- **Step 3, links:** `docs/SUBLEDGER_README.md` "Learning and demo material" (the hub, the notebook, the
  cockpit, the talk track: ask Ravi); root `README.md` Products, one line to the hub;
  `docs/SUBLEDGER_MODEL.md` notebook links under section 6 (Algorithm) and section 8 (Thresholds).
- **Tests:** full suite 576 passed, 5 warnings in 777.67 s (exit 0; the two new notebook tests included).
- **Pushed** 2ffb476 and a64e717. **CAI sync:** subl-sync-code run elh3fw7cs8hdpvzu, 12:40:13 UTC, about
  25 s, ENGINE_SUCCEEDED; the project's `notebooks/subledger_ml_demo.ipynb` (244,917 bytes),
  `test_truth_isolation.py`, `PROJECT_LOG.md` and `SUBLEDGER_MODEL.md` equal a64e717 by size. The notebook
  has not yet been run inside a CAI session; it is built to (the project's environment and the runtime's
  packages).

## 2026-12-09 (cont.): R49, reproducible retraining and a row-order stability gate; the retrain did not run, branch `feature/subledger`

- **Recorded first:** R49 in SUBLEDGER_SPEC.md, Decision 69 in SUBLEDGER_PLAN.md.
- **Deterministic input (8c0de25):** `Gold.read(..., order=)`; `train_models.train_rows` reads the train
  window with `ORDER BY pair_id`; `match_model.fit` sorts by `pair_id` again and calls `match_model.train`
  (the fit on the order given). `evaluate_models.pair_rows` reads the validate / test pairs `ORDER BY
  pair_id` and the breaks `ORDER BY break_side, item_id`. Unit test `test_fit_is_independent_of_row_order`
  (250,000 rows, over the classifier's 200,000-row binning sample): `fit` on two orders gives a max
  absolute prediction difference of 0; the control, `train` on the shuffled order, differs.
- **Stability check:** `evaluate_models.assess` (the operating point, bands, KPIs and `gate.evaluate`,
  shared by the model and the refits and by the notebook) and `evaluate_models.stability` (refits on the
  training rows in `model.stability_seeds` [1-5] permutations of pair_id order, each assessed the same
  way). `gate.with_stability`: PASS needs the deterministic run and >= `gate.stability_min_passes` (4) of
  5; not measured is a FAIL. subl_model_run gains `stability_runs`, `stability_passed_runs`,
  `stability_{auto_threshold,matches,false_matches,precision,wilson_lb}_{min,median,max}`,
  `stability_duration_s` and `stability_json` (added by ALTER TABLE ADD COLUMNS on the next write).
- **Time:** measured read-only on the laptop against Impala (as_of 2026-12-07, `stability()` called
  directly, nothing written): 459 s for the 5 refits (84-95 s each). 5 of 5 passed: AUTO threshold
  0.8598 / 0.8832 / 0.8929 (min / median / max), matches 7,755 / 7,868 / 7,938, false matches 13 / 16 /
  23, precision 0.99703 / 0.99796 / 0.99836, Wilson LB 0.99555 / 0.99669 / 0.99720. On CAI (2 vCPU) the
  time is not measured yet.
- **Tests:** full suite 578 passed, 5 warnings in 728.46 s (exit 0), after updating
  `test_impala_writes_add_the_columns_a_table_lacks` to take the table's last two columns from the schema.
- **Pushed** 8c0de25. **CAI sync:** subl-sync-code rifanqumiraeo5i0 (13:28:44 UTC) ended ENGINE_TIMEDOUT
  after 3 s of running, with the old files still in the project; resubmitted once as pb8nzlp73mcbwf9y
  (13:29:32, scheduled 0.2 min, ran 5 s), ENGINE_SUCCEEDED; the seven changed files equal 8c0de25 by size.
- **Retrain: not done.** subl-model-training u4ux0z57fgurco11 (created 13:30:14, scheduled 0.2 min)
  ended ENGINE_TIMEDOUT after 32 s of running; resubmitted once as ybx2sd5cb2iq3led (13:31:34, scheduled
  0.3 min), ENGINE_TIMEDOUT after 9 s. Neither wrote a model folder (only 2026-12-05 and 2026-12-06 exist)
  or a row in subl_ref.job_errors (no Python exception: the engine was ended from outside); each left a
  1.5 KB project log (`artifacts/subledger/logs/subl-model-training-20261209T1330*.log`,
  `...T133153.log`), which the API v2 key cannot download. The job settings are unchanged (timeout 0,
  4 vCPU / 8 GB, profile 7, last updated 2026-12-08); the last training runs (2026-12-08 07:22 and
  10:11) succeeded in 1.3 min. Stopped there: subl-model-evaluation was not run, nothing was registered,
  **v2 (MLflow 4) keeps serving**, and tonight's DAG does not retrain (Wednesday; retraining is Sunday) or
  redeploy (no champion change). Same family as the unexplained ENGINE_TIMEDOUT of k243pj0r7fwi9z5l
  (12-08) and kkgbeup6rjbpatah, but here the job did not finish its work.
- **Untested on the cluster:** 8c0de25 (the training read, `fit`, the stability check and its columns).
  Needed, first in the next window, and for Ravi to decide after the ENGINE_TIMEDOUT is understood (the
  run's console log in the CAI UI is the first place to look): subl-model-training, then
  subl-model-evaluation with SUBL_EVAL_REGISTER=1, once; report its stability_duration_s against the
  ~10 min budget.
- **Docs:** SUBLEDGER_MODEL.md: section 4, only 28 of 53,115 rejections name a scored candidate, so almost
  all negatives are implicit; section 6, the reproducibility fix; section 9, the stability rule and table
  row; section 10, the retrain not done and the laptop stability band; the row-order item removed from
  section 11. Notebook: section 6 uses `train_rows` and `match_model.fit`, section 7 `evaluate_models.assess`,
  and a new cell shows the stability recorded in subl_model_run (none yet). Re-executed on the laptop
  (4.4 min, exit 0), repeating the earlier run exactly: AUTO 0.89070, 7,882 matches / 16 false, PASS.
  The hub is unchanged (no v3).
