# Build plan — Sub-ledger and settlement reconciliation on the Spend dataset

A retail deposit and card **sub-ledger** with **settlement reconciliation**, built as a second
product on the banking dataset of Spend Analytics. Every Spend event (card, UPI, net banking,
ATM) is posted to a customer account and a GL through configured posting rules; the credits a
bank also sees (salary, inward transfers, interest, fees, card statements and payments) are
generated deterministically; five settlement files arrive from the outside world with injected
breaks; a rules engine and an ML match scorer reconcile them, and the residue is a break queue
with ageing.

Spend stays exactly as it is and keeps running daily. The full spec, with the reasoning for
every table, is `docs/SUBLEDGER_SPEC.md` (the source of truth; re-read it at the start of each
phase). This file is the plan as built: what we chose where the spec left room, and why.

## Naming

| Item | Name |
|---|---|
| Databases | `rsingh_spend_anl_subl_{bronze,silver,gold,ref}` (prefix on the database only, as in Spend) |
| Python package | `subledger/`; env vars `SUBL_<SECTION>_<KEY>`; config `config/subledger.yaml`, `config/gl_chart.yaml`, `config/posting_rules.yaml` |
| CDE jobs | `rsingh-spend-anl-subl-{generate-legs,generate-settlement,build-journal,build-balances,gl-rollup,reconcile,match-candidates,dq-check}` (same CDE repository resource as Spend) |
| DAG | job `rsingh-spend-anl-subl-orchestration`, dag_id `subledger_pipeline` |
| CAI | project `rsingh-subledger`; jobs `subl-feature-engineering`, `subl-model-training`, `subl-model-evaluation`; model `subledger-scorer`; app `Sub-ledger Reconciliation Cockpit`; MLflow experiment `subledger`; registry model `subledger-match` |
| Branch | `feature/subledger` until the Phase 4 rollout (Decision 2) |

Nothing here touches Mule, Churn, Collections or CASA: every resource name carries `subl` /
`subledger`, and the only Spend change is the three additive silver columns of Phase 0.

## Repo layout (new paths only)

```
subledger/                 config, schema (Phase 0); posting, balances, recon, features, models, gate,
                           scoring, storage glue (later phases)
cde/jobs/subledger/        generate_legs, generate_settlement, build_journal, build_balances,
                           gl_rollup, reconcile_rules, match_candidates, dq_check_subl
cde/dags/subledger_dag.py
cai/subledger/jobs/        feature_engineering, train_models, evaluate_models
cai/subledger/model/       predict.py
app/subledger/             Streamlit cockpit
config/subledger.yaml, config/posting_rules.yaml, config/gl_chart.yaml
tests/subledger/
```

## Source contract (read-only, pinned to an Iceberg snapshot per run)

| Spend table | Columns the sub-ledger depends on |
|---|---|
| `silver.spend_event` | `event_id, source, cif, account_id, txn_ts, txn_date, amount, channel, merchant_key, mcc, payee_vpa, card_hash, card_type` |
| `silver.account` | `account_id, cif, product, branch_code, opened_on, status` |
| `silver.customer` | `cif, segment, home_city_code, onboarded_on` |
| `bronze.card_master` | `card_hash, account_id, card_type, network, issued_on, status` (deduped with `build_silver.dedupe()`, imported) |
| `bronze.atm_txn` | `txn_id, card_hash, atm_id, amount, txn_ts` (silver drops `atm_id`; R7, Decision 26) |
| `ref.atm_location`, `ref.pincode_geo`, `ref.calendar_weekly`, `ref.mcc_category` | see `subledger/schema.py` `SOURCE_CONTRACT` (pincode_geo: ATM custodian city, Decision 29) |

`tests/subledger/test_contract.py` builds Spend's silver from empty bronze frames typed exactly
as the generator writes them and checks every name and type, so a Spend change that breaks the
sub-ledger fails CI. Every run records the snapshot ids it read in `subl_ref.source_snapshot`.

Facts of the local book (20k customers, as of 2026-09-25) the design handles:

- 2,801,881 events: UPI 1,607,601, CARD 581,532, ATM 423,963, NB 188,785. Every amount > 0.
- All 188,785 NB events have `account_id` NULL (Decision 4). No event has a NULL `cif`.
- 16.7% of UPI P2P payees end in `@dbnk`; no P2M payee does; no P2P payee is in
  `vpa_registry` (Decision 3).
- Credit cards carry the primary deposit account's `account_id`, which is SA or NRE (Decision 6).

## GL chart, posting rules, datamart

- GL chart: `config/gl_chart.yaml` (the spec's chart plus 3900, Decision 9). Flags drive the
  DQ checks: `control_for` (check 2), `clearing` (check 5), `net_zero_daily` (check 4).
- Posting rules: `config/posting_rules.yaml`, one rule per event_type, first match wins. Each
  rule has a `posting` journal and, for channels that settle, a `settlement` journal. Amounts
  are linear combinations of the event's components (amount, interchange, gst), so
  `tests/subledger/test_config.py` proves every journal balances before any data is posted.
- Datamart: every table, its columns and Impala types, its partitioning and the natural keys
  its writes MERGE on are in `subledger/schema.py` (`TABLES`, `PARTITION`, `MERGE_KEYS`).

| Layer | Tables |
|---|---|
| `subl_ref` | `gl_chart`, `posting_rules`, `card_account`, `onus_vpa_account`, `break_truth`, `anomaly_truth`, `dq_results`, `source_snapshot` |
| `subl_bronze` | `generated_leg`, `stl_npci_upi`, `stl_card_network`, `stl_atm_switch`, `stl_bbps`, `stl_neft_inward` |
| `subl_silver` | `journal_line` (month of posting_date), `account_balance_daily`, `card_account_balance_daily`, `settlement_line` |
| `subl_gold` | `trial_balance_daily`, `recon_match`, `break_queue`, `match_candidate`, `match_features`, `posting_anomaly_score`, `cash_forecast`, `subl_model_run` |

Generator, settlement and break rates, recon windows, DQ tolerances and gate thresholds are all
in `config/subledger.yaml`; the spec's defaults are used unchanged.

## Hard DQ checks (Great Expectations, `subl_ref.dq_results`, block the DAG)

1. Every `journal_id` balances; the trial balance nets to zero each day.
2. Σ customer balances per product = the product's control GL, each day.
3. Every `spend_event` is posted exactly once across all runs (count and amount by txn_date).
4. GL 2390 is zero at the end of every day.
5. Each clearing GL's end-of-day balance = the sum of its open breaks.
6. `account_balance_daily` = opening + cumulative journal (sample and aggregate).
7. Overdraft incidence within `dq.overdraft_min` .. `dq.overdraft_max`.

Plus a reported count of lines posted to suspense because their party did not resolve
(Decision 12; expected 0).

## ML and gate (Phase 5, CAI project `rsingh-subledger`)

| Model | Method | Gate (`config/subledger.yaml` `gate`) |
|---|---|---|
| Match scorer | sklearn `HistGradientBoostingClassifier` over candidate pairs | auto-match precision ≥ 0.995 at the chosen threshold; closes more breaks than rules alone |
| Break triage | match outcome + rules; a classifier only if macro F1 < 0.85 | macro F1 vs `break_truth` |
| Posting anomaly | IsolationForest on journal-line and account-day features | precision@100 (threshold provisional, Decision 19) |
| Cash forecast | Chronos-2 via `spend/forecast.py`: GL 1100 position, ATM cash per `atm_id` | WAPE ≤ 0.9 × seasonal-naive, as Spend |

Endpoint `subledger-scorer`: `match`, `classify_break`, `explain_balance`.

## Orchestration (Phase 4)

DAG `subledger_pipeline` on the same vcluster, started by a sensor on a new Spend silver
snapshot (or a trigger at the end of Spend's DAG), never a clock time, to stay clear of Churn
(22:00 UTC): check_pins -> generate_legs (pins the sources) -> generate_settlement ->
generate_ops_actions -> build_journal -> build_balances ∥ gl_rollup -> reconcile_rules ->
match_candidates -> dq (check 5 needs the recon, Decision 36; the order is R40, Decision 61) -> CAI feature ->
train -> evaluate (gate) -> register -> endpoint refresh. A sub-ledger failure never affects Spend.

## Phases

| Phase | Scope | Done when |
|---|---|---|
| **0 Foundations** | this plan; the three configs; `subledger/config.py`, `schema.py`; the additive silver columns in `build_silver.py` and `export.yaml`; contract, config and truth-isolation tests; PLAN.md "Products" | all tests green; silver rebuilt locally with the new columns; Spend's local daily run passes its gate |
| **1 Legs + journal** | `generate_legs`, `build_journal`, a `run_cde_local.py`-style runner | checks 1, 3, 4 pass locally; two runs give the same output; adding a day changes no earlier row |
| **2 Balances + GL** | `build_balances`, `gl_rollup`, `dq_check_subl` | all 7 checks pass; overdraft rate reported |
| **3 Settlement + rules recon** | `generate_settlement` with breaks and truth, `reconcile_rules` R1–R4, `break_queue`, `match_candidate` + features | rules-only close rate and per-break-type recall reported |
| **4 CDE deploy + DAG** | deploy scripts, DAG with snapshot sensor, the Decision 1 rollout (scheduled with Ravi) | one green DAG run on the cluster, row counts logged |
| **5 CAI project + ML** | `ci/setup_cai.py --profile spend\|subledger`; jobs, MLflow, gate, registry, `subledger-scorer` | gate decisions logged with real KPIs; endpoint answers all three actions |
| **5.2 SUGGEST band + triage** (CAI, after the cutover) | no SUGGEST for breaks younger than their file's max settlement lag ("awaiting settlement" in triage); the triage classifier (R26, F1 0.837 < 0.85 on the cluster book); global one-to-one assignment, settlement-lag and competing-candidate features, TIMING false matches (Decision 54; SPEC R34) | SUGGEST band precision ≥ 0.97 on the test window, then it is released; triage macro F1 ≥ 0.85 |
| **6 Cockpit app** | recon summary, break queue with ageing, trial balance, GL -> journal -> event drill-down, balance explainer | runs locally on parquet and on CAI |
| **7 Hardening** | anomaly + forecast models, CI for both suites, `platform_ctl.py --project subledger` + Cursor rule, `docs/SUBLEDGER_RUNBOOK.md`, optional Databricks export of gold | CI green, runbook demo done end to end |

## How we work

PLAN.md's "How we work" applies, plus the spec's ground rules: one phase per session; the full
test suite green after every phase; no cloud action, deploy, schedule unpause or CAI project
without asking in that session (always `--dry-run` first); never regenerate Spend's data;
deterministic and prefix-stable generation; answer keys never become features; measured KPIs
only, misses included, and the generator is never tuned to make a model pass.

## Decisions

1. **The export change rolls out once, in Phase 4, with Ravi's approval (R1).** Adding
   `payee_vpa` (encrypt), `card_hash` (drop) and `card_type` (keep) to the `spend_event` rules
   changes the export's `rules_hash`. The next export then writes a resync batch of the full
   table (~31.5M rows), and `push_databricks` refuses to push until `spend.start_batch` is set
   and the Databricks pipeline is fully refreshed; the SCD2 table gains `payee_vpa` and
   `card_type`. Phase 0 is therefore local only. The rollout checklist, one scheduled step:
   - [ ] 1. Deploy (`cde repository sync` via the deploy scripts; merge `feature/subledger` to main).
   - [ ] 2. Spend silver full refresh on the cluster (`rsingh-spend-anl-build-silver`), then `dq_silver`.
   - [ ] 3. Export: the resync batch of `spend_event` (and its manifest).
   - [ ] 4. Set the Databricks pipeline's `spend.start_batch` to the resync batch.
   - [ ] 5. Databricks full refresh of the pipeline.
   - [ ] 6. Verify the Databricks row counts equal the resync manifests' `source_row_count`.
2. **Work stays on `feature/subledger`; main is a deploy (R2).** `cai/jobs/sync_code.py` resets
   the Spend CAI project to `origin/main` and the CDE repository syncs from main, so nothing
   merges to main before the Phase 4 rollout. Checked `.github/workflows/ci.yml` (2026-12-02):
   it triggers on pushes to `main`, on pull requests and on manual dispatch. A push of
   `feature/subledger` starts no workflow. A pull request runs `test` and `train-validate`
   (GitHub runners only; `cai-pipeline` is skipped for `pull_request`). A **manual dispatch
   on this branch would run `cai-pipeline`**, which syncs the Spend CAI project to the
   branch's commit and runs the CAI jobs: never dispatch it from this branch.
3. **On-us UPI P2P: payee handle `@dbnk`, payee account assigned deterministically (R3).**
   The generator invents P2P payees, so none are in `vpa_registry`. A P2P whose `payee_vpa`
   ends in `generator.onus_handle` is on-us (16.7% of P2P locally; no P2M payee uses it). Its
   payee account is chosen by `hash(seed, payee_vpa)` over the deposit accounts (SA, SALARY,
   CA, NRE) that are ACTIVE, opened on or before the txn_date and not the payer's, ordered by
   account_id. The first assignment wins and is persisted in `subl_ref.onus_vpa_account`, so
   a VPA keeps its account as new accounts open (prefix-stable). The payee's credit is a
   journal line on that account, and GL 2390 nets to zero inside each journal (check 4).
4. **Net banking posts to the customer's primary deposit account (R4).** Silver NB events have
   no `account_id`. The account is the customer's deposit account with the earliest
   `opened_on` among those opened on or before the txn_date, ties broken by account_id. Silver
   is unchanged. An NB event with no eligible account posts its customer line to suspense
   2900 and DQ counts it (expected 0).
5. **Card network and issued_on come from `bronze.card_master`, read-only and pinned (R5).**
   No fourth silver column: card_master is master data Spend never modelled in silver. It is
   deduped with `build_silver.dedupe()` (imported) and is in the contract test.
6. **Credit-card spend posts to a card account, never to the deposit account (R6).**
   `card_account_id = 'CC' + card_hash[:16]`, one per CREDIT card in card_master, kept in
   `subl_ref.card_account` with its primary deposit account (SA or NRE), network, issued_on,
   limit and statement day. Card payments debit that primary deposit account.
7. **Generated rows are keyed hashes, not a random stream.** Every generated value is drawn
   from `sha256(seed | stream | key | date)` (`generator.seed` 20261202, distinct from Spend's
   20250401), with key = account_id, card_account_id, atm_id or event_id. No draw depends on
   another account or on later days, so day D+1 never changes day ≤ D, and a rerun reproduces
   every row. External references (RRN, ARN, UTR) are derived from `event_id` the same way.
8. **Money is DECIMAL(18,2), balances are signed DR positive.** Spend's DOUBLE amounts are
   rounded to paise on the way in. Checks 1, 2, 5 and 6 compare sums over ~100M lines, which
   floating point cannot do exactly; one sign convention makes the trial balance sum to zero.
9. **GL 3900 "Opening balance migration contra" (EQUITY) is added to the chart.** Opening
   deposit, card and ATM cash balances (posted at the end of `generator.opening_date`,
   2025-03-31) need a contra account; booking them against 1100 would distort the settlement
   position the cash forecast models.
10. **ATMs: off-us by ATM, own-bank cash is replenished.** `atm_location` has no owner, so an
    ATM is off-us when `hash(seed, atm_id)` falls in `generator.atm_offus_share` (35%), the
    same for all its withdrawals. Own-bank ATMs hold cash in 1300 per atm_id: an opening
    balance plus `ATM_REPLENISH` from 1100 every `atm_replenish_days`, so 1300 does not run
    negative and the ATM cash-demand forecast has a real series.
11. **Card annual fees split by card type.** The spec books "card annual fee" as Dr deposit.
    That fits a debit card (fee from the linked deposit account, `DEBIT_CARD_ANNUAL_FEE`); a
    credit card's fee is billed to the card account (`CREDIT_CARD_ANNUAL_FEE`, Dr 1200), as
    issuers do. Both credit 4210 and GST 2500 (18%), on the issued_on anniversary.
12. **A party that does not resolve posts to suspense 2900** (`posting_rules.unresolved_gl`):
    a card unknown to card_master, an unknown payer VPA, an NB event without an eligible
    account. The journal still balances, the event is still posted once (check 3), and DQ
    reports the count. Locally no event has a NULL cif.
13. **Posting rules are ordered, first match wins, and versioned.** Specific rules come first
    (`CARD_CREDIT` before the `CARD_DEBIT` catch-all, `UPI_ONUS` before `UPI_OUTWARD`); a test
    checks every channel / card type / on-us / off-us shape finds a rule. `onus` and
    `atm_offus` are derived match keys computed by `build_journal`. A content hash of the
    chart and rules (`rules_version`) is stamped on every journal line.
14. **Posting and settlement are separate journals.** The customer side books when the event
    happens; the settlement leg books when the settlement file says the money moved. A
    clearing GL's balance is then exactly the unsettled items, which is what check 5 compares
    with the open breaks.
15. **GL 2350 is NEFT inward clearing for salary and every other inward NEFT** (one clearing
    account per rail, as in the spec's 2300 / 2310 for UPI).
16. **GL-only lines carry no account.** Interest accrual (5100 / 2200) is computed per account
    per day, but `generated_leg` holds one `ACR|product|branch|date` leg per product, branch and
    day (revised in Phase 1, branch added in Phase 2 by R10: per-account daily rows would be
    ~12M legs that carry nothing the GL needs; the
    per-account daily accruals stay in the simulation's month rows for Phase 2 to reuse).
    Customer balances move only when interest is credited quarterly. Customer-side lines carry
    `account_id` or `card_account_id`.
17. **Spend source tables are `src_*` keys in `config/subledger.yaml`**, separate from the
    sub-ledger's own tables (`source_snapshot` is ours). A test checks no `src_*` table lives
    in a `subl` database and no own table lives outside one.
18. **`tests/__init__.py` and `tests/subledger/__init__.py` were added.** pytest's default
    import mode refuses two test files with the same basename (`tests/test_config.py`,
    `tests/subledger/test_config.py`); as packages they are `tests.test_config` and
    `tests.subledger.test_config`. Spend's tests already import `tests.conftest` and
    `tests.test_pipeline`, which keep working.
19. **Gate thresholds are the spec's; the anomaly gate is provisional.** Precision@100 ≥ 0.5
    is a placeholder until Phase 7 measures the anomaly model; it will be set from measured
    numbers and written down here, never the other way round.
20. **Truth isolation is checked over the whole repo, by name and by import.** Only
    `subledger/evaluation.py`, the two writers (`generate_legs` for anomaly_truth,
    `generate_settlement` for break_truth) and `cai/subledger/jobs/evaluate_models.py` may
    name the answer keys (`subledger/schema.py` defines them). Any feature, training,
    scoring, match or recon module that names them, or imports a reader directly or through
    other repo modules, fails `tests/subledger/test_truth_isolation.py`; a planted violation
    shows the checker works.
21. **`atm_id` comes from `bronze.atm_txn`** (ruled in R7, Decision 26; closed, R23–R29 review). Silver `spend_event`
    has no `atm_id`, but off-us routing (Decision 10), ATM fees and ATM cash legs need it.
22. **Deposit calibration: mean-reverting credits.** Spend's events are debits only, so
    `generate_legs` invents the inflows. Opening balance = `opening_months_of_spend` (2.5) ×
    the account's spend level over its first `calibration_days` (30; product fallback when it
    has none). Each month's credit = max(`credit_floor` × base, base × (1 + margin) +
    `credit_reversion` × (buffer − balance)), base = trailing 30-day debits; paid as SALARY on
    a salary-week date or NEFT + up to 4 inward UPI. Without reversion the overdraft rate was
    17.5%; with it 1.9% (the sweep is in the config comments). The floor keeps salaries from
    being skipped when an account is above its buffer. The first leg date is
    `history_start + calibration_days − 1`, so no leg uses data after its own date.
23. **Card accounts and their cycle.** `card_account_id = 'CC' + card_hash[:16]`; limit =
    `card_limit_base[segment]` × (0.5 + u), rounded to 5,000; opening utilisation ≤ 30%;
    statement day from the card hash. Interest = revolving × APR / 12 on the statement;
    payment (full or minimum, floor 200) from the primary deposit account within the due days.
24. **Leg ids are readable and stable:** `OD|aid`, `OC|cid`, `NFT0|aid` (funding for accounts
    opened after the opening date), `SAL|aid|YYYY-MM`, `NFT|...`, `UPI|...|i`, `INT|aid|date`,
    `CIN|...`, `CPY|cid|stmt`, `ACR|product|date`, plus fee and ATM legs. A leg id never depends
    on `as_of`, which is what makes later runs prefix-stable.
25. **Own-bank ATM cash: opening float, replenished every `atm_replenish_days` (3)** by the
    amount withdrawn, from 1100. On-us P2P can, rarely, land on the payer's own account (R3
    excludes the payer only at first assignment): 1 of 66,042 on-us payments on the local
    book, accepted.
26. **atm_id from `bronze.atm_txn` (R7).** Read-only, pinned in `subl_ref.source_snapshot`,
    deduped with build_silver's `dedupe()` (imported), joined on `event_id = txn_id`; the
    contract covers `atm_txn (txn_id, card_hash, atm_id, amount, txn_ts)`. DQ, critical: every
    ATM event resolves to exactly one atm_id (none unresolved, none with two).
27. *(Superseded in Phase 3 by Decision 32 / R13.)* **Check 5 against an independent source
    until settlement exists (R8).** Each clearing GL's
    cumulative balance per day (trial_balance_daily) must equal the cumulative signed sum of
    the matching rows of `silver.spend_event` and `generated_leg`, mapped to clearing GLs in
    `dq_check_subl.py` from channel and leg type, never from journal_line or the posting
    rules: 2300 UPI outward (UPI not on-us P2P), 2310 inward UPI legs, 2320 card events, 2330
    off-us ATM events, 2340 NB events, 2350 salary and NEFT inward legs. Severity
    `critical-provisional` (blocking). The check name says which form ran ("pre-settlement");
    Phase 3 replaces it with balance = open settlement items, tolerance = the injected open
    breaks from break_truth.
28. **Dense daily balances (R9).** `account_balance_daily`: one row per deposit account per day
    from max(opened_on, opening_date) to as_of; `card_account_balance_daily`: per card account
    from max(issued_on, opening_date). Partitioned by month, MERGE on (id, balance_date).
    Account balances are in the customer's sign (deposit: CR − DR, a negative balance is
    money owed to the bank; card: DR − CR, the amount owed); the GL tables stay DR positive
    (Decision 8), so check 2 compares Σ deposit balances with −(control GL). The card table
    carries the latest statement on or before the day: statement_balance (the closing balance
    on the statement date), min_due (the generator's rule) and due_date (+ card_due_days).
    `trial_balance_daily` is dense too, per (GL, sub key, branch, product) from the first day
    the combination moves. Local and expected cluster row counts are in PROJECT_LOG.
29. **Branches per leg (R10).** A GL-only rule line books in the branch of the party line it
    pairs with: the journal's only party line, or the line named by `branch_of` in
    `posting_rules.yaml` when a journal has two parties (UPI_ONUS: 2390 CR in the payer's
    branch, 2390 DR in the payee's). A withdrawal at an own-bank ATM therefore books its 1300
    line in the customer's branch (so each branch's trial balance nets to zero); the custodian
    branch applies to the ATM's own journals (opening cash, replenishment), carried as
    `generated_leg.branch_code`. Interest accrual legs are per product × branch × day
    (`ACR|product|branch|date`) in the account's branch. The custodian
    (`subl_ref.atm_custodian`) is the lowest branch_code among the branches of the ATM's city,
    the city coming from `atm_location.pincode` → `ref.pincode_geo.city_code` as in Spend's
    build_silver, a branch's city being its account holders' most common home_city_code. Only
    branches with an account opened by opening_date count, so the custodian never changes as
    the book grows (prefix-stable). Anything else without a branch (a journal with no party and
    no leg branch, an unresolved party) books in `HO`; HO lines are reported by event_type and
    the per-branch 2390 position is reported, not failed. DQ, critical: each branch's trial
    balance nets to zero every day.
30. **Overdraft rate and flags (R11).** Rate = account-months (months with at least one row)
    with at least one negative closing balance / account-months, from account_balance_daily,
    hard check 7 against `dq.overdraft_min .. overdraft_max` (tolerance untouched). Flags:
    `overdrawn_flag` for products in `generator.od_facility_products` (CA), else
    `insufficient_funds_flag`; both reported by product. Phase 1's simulation figure is
    reported next to it. Open for Phase 3: insufficient-funds debits as declined or reversed
    events, a source of realistic reversal breaks.
31. **One settlement journal per batch (R12).** `build_journal` posts each (batch_id, clearing
    GL) of settlement_line as journal `S|<batch_id>|<gl>` with the settlement lines of the
    file's rule (UPI outward → UPI_OUTWARD, UPI inward → UPI_INWARD, card → CARD_DEBIT, ATM →
    ATM_OFFUS, BBPS → NB_BILLPAY, NEFT → NEFT_INWARD), amounts = the batch's signed totals
    (card: Dr 2320 gross per network, Cr 1100 net, Cr 4100 interchange). Duplicates,
    missing-in-ledger lines and chargeback recoveries are inside the totals. A negative total
    swaps the line's side. The journals have no party, so they book in HO (central
    operations); each branch still balances. settlement_line carries batch_id for the drill-down
    journal → settlement lines → recon_match.
32. **Check 5, settlement form (R13).** At as_of, per clearing GL: trial-balance closing =
    sign × (Σ open ledger items − Σ open settlement items + Σ matched differences), all signed
    in the settlement direction (+ = what the file should carry: an outward debit, an inward
    credit; sign −1 for the outward GLs 2300/2320/2330/2340, +1 for the inward 2310/2350).
    Open items come from break_queue (pending and break) and the differences from recon_match;
    nothing reads break_truth. Critical. Replaces the pre-settlement form (Decision 27).
33. **Expected settlement time; pending vs break (R14).** `subledger/recon.py` computes each
    item's expected settlement (date, cycle, batch_id) from its txn_ts, shared by the generator
    and the recon: UPI the next of 10 daily cycles (the last cycle rolls to the next day's
    first), card / ATM / BBPS T+1, NEFT the next of 48 half-hourly batches. An unmatched ledger
    item is PENDING while expected settlement > as_of, else a BREAK aged from its expected
    settlement date; an unmatched settlement line is a BREAK aged from its settle_date.
    Buckets 0-1, 2-3, 4-7, 8-30, 31+ days. "Auto-closed by a later file" = a matched ledger
    item whose settlement line arrived after its expected date. Pending items are reported by
    file.
34. **Reversal and chargeback legs (R15).** `generate_settlement` writes them to generated_leg
    with `orig_event_id` (generate_legs and generate_settlement each delete only their own leg
    types). UPI reversals (UPI outward only): the reversal is dated T+0 or T+1; half are
    two-sided (ledger UPI_REVERSAL leg + NPCI REVERSAL record, possibly another cycle), a
    quarter deemed (NPCI record only: the customer was not refunded), a quarter timeout
    (ledger leg only: NPCI shows the original as settled). Chargebacks (card only) 20-60 days
    after the original: CHARGEBACK_DEBIT_CARD or _CREDIT_CARD credits the customer, and the
    network recovery record arrives in a card batch 1-11 days later. DQ, critical: each such
    leg points to exactly one posted original of the right source (UPI / CARD) dated no later,
    and no original has more than one. The report gives the negative-balance rates by product
    before and after these legs.
35. **Insufficient-funds reversals deferred (R16).** Open item, two-pass design: pass 1 builds
    balances without reversals and picks SA/SALARY/NRE debits that took a balance negative;
    pass 2 writes their reversal legs and settlement records. Balances then depend on
    reversals that depend on balances, so it needs its own fixed point and prefix proof.
36. **Prefix stability, snapshots, retention (R17).** Prefix-stable: stl_*, settlement_line,
    settlement journals, break_truth, reversal and chargeback legs. `stl_line_id` is an opaque
    keyed hash of (file, item, k), not a line position, so a truth row can name a line that
    settles after it; `break_truth.known_on` (the first day the break exists) orders the truth
    rows for the prefix comparison. recon_match (now partitioned by as_of), break_queue,
    match_candidate and match_features are snapshots per as_of: rerunning an as_of replaces
    only that partition, and the jobs drop partitions older than `recon.retain_as_of_days`
    (35; superseded by Decision 42: 7 daily as_of dates plus month-ends, R1 pairs stored once). DAG order: ... gl_rollup → reconcile_rules → match_candidates → dq → evaluation,
    because check 5 needs the recon outputs.
37. **Settlement generator and rules engine (Phase 3 design).** Each ledger item (the clearing
    line of an original posting) draws one break type from a keyed hash over the spec's rates,
    applied to its eligible population (reversal: UPI outward; chargeback: card): timing (T+2
    or T+3), missing in settlement, duplicate (the line twice), amount mismatch (rounding,
    fee netted or partial), one-to-many (items sharing an expected batch and counterparty are
    combined into one line; a lone item is split into 2-3 lines), and independently reference
    noise (5%: zero-stripped, truncated or lower-cased reference) and missing in ledger (0.2%:
    a settlement-only clone with a fresh reference, same amount, counterparty and batch). The
    rules match within a clearing GL, in tiers on what is still open: R1 exact ext_ref +
    amount + txn_date; R2 normalised reference (upper, alphanumerics, leading zeros stripped,
    last 10 characters) + amount within ±`date_window_days`; R3 (tightened and made suggest-only
    by Decision 38) amount + txn_date + network + counterparty unique on both sides (UPI payee VPA, card none, ATM atm_id, BBPS biller,
    inward: the account); R4 sum-match: open items of one expected batch and counterparty
    against one line, or several lines of one normalised reference against one item. Truth
    rows exist only for breaks; the evaluation counts a match of two items with no truth row
    and the identical ext_ref as correct (a clean item settles as an exact copy).
38. **Rules precision (R18).** R3's key is (clearing GL, file, expected batch = the line's
    batch_id (so the cycle for UPI and NEFT, the network-day for cards), txn_date, network,
    amount, counterparty), and a pair is kept only when each side has exactly one open
    candidate. The Phase 3 baseline showed R3's false matches are structural: 141 of 142 are
    already in the same batch, and the line is nearly always a missing-in-ledger clone (fresh
    reference, same amount, counterparty and batch as a real item whose own line was grouped,
    missing or mismatched). Attributes alone cannot tell such a pair from a true one, so
    `recon.r3_mode` is `suggest`: R3 pairs are not auto-matched but flagged on the candidate
    (`match_features.r3_suggested`) for the model and the ops team; `auto` restores the
    Phase 3 behaviour. R2 also matches a truncated reference: the line's cleaned reference
    (upper case, alphanumerics) of at least `recon.prefix_min_length` characters is a strict
    prefix of the item's, with equal amounts within `date_window_days`, unique in both
    directions. Card lines carry no counterparty in the recon (the card file has none;
    settlement_line's merchant key is not used), as on the ledger side.
39. **Simulated operations team (R19).** `generate_ops_actions` (generator, runs after
    generate_settlement and before build_journal) reads break_truth and settlement_line and
    writes subl_gold.ops_resolution and the OPS_* legs of generated_leg; parameters in config
    `ops`. A break is worked from its opened date (the line's settle_date, or the expected
    settlement of a ledger-only item) after a keyed lag of `ops.lag_days` (per break type,
    skewed short). The team works only breaks the rules cannot close by construction:
    amount mismatches beyond `recon.amount_tolerance`, reference noise whose normalised
    reference differs, every one-to-many unit, and the single-sided breaks (missing in
    settlement or ledger, the duplicate copy the rules leave open, deemed and timeout
    reversals). Timing, chargebacks and two-sided reversals close by the later file.
    - Amount mismatch: confirm the pair and post an adjustment of the difference (rounding and
      netted fees to 4400 income or 5200 charges by sign; a partial settlement, unexplained, to
      2900); `ops.unresolved_share` of them are never resolved and age out.
    - Reference noise and one-to-many: confirm the true pairs; `ops.reject_share` also reject
      a neighbouring candidate (a negative label).
    - Single-sided: at most `ops.writeoff_threshold` written off (5300); else a chargeback
      request (card) or retrieval request, no journal.
    - Unresolved after `ops.aged_transfer_days` (30): an aged-item transfer journal per item,
      clearing GL to 2900, ext_ref = the item id.
    - `ops.error_rate` of the amount-mismatch and reference-noise confirmations name the line
      of the previous break of the same GL and opened date (a ring, complete once the day has
      passed, so prefix-stable): wrong pairs, the label noise.
    Journals use one posting rule per action with `gl: CLEARING` (the leg's `clearing_gl`)
    and book in head office. The recon applies ops actions dated <= as_of as tier OPS after
    R1–R4, only when every item of the action is still open: confirmations and adjustments
    and write-offs become OPS groups in recon_match (difference 0 unless the team erred), a
    transferred item leaves the clearing with its transfer line and sits in break_queue with
    status SUSPENSE. An action whose items the rules already matched is skipped and counted,
    unless it carries a journal: the journal is booked whatever the rules did, so its line and
    the members still open and not taken form the group (a transfer whose item was taken leaves
    its line in suspense). The books, check 5 and the suspense check then hold by construction.
    ops_resolution carries the team's view (action, reason, pair ids, journal), never a
    break_id; it is prefix-stable on action_date.
40. **Labels (R20).** Training and feature modules may read ops_resolution; only evaluation and
    the generators (generate_settlement, generate_legs, generate_ops_actions) may name
    break_truth or anomaly_truth (tests/subledger/test_truth_isolation.py).
41. **Check 5 and suspense (R21).** Check 5: clearing TB at as_of = sign × (open ledger − open
    settlement + matched differences), with SUSPENSE items out of the open sums (an item and
    its transfer line net to zero on the clearing GL). New critical check: per suspense age
    bucket (`recon.suspense_buckets`, 0-30 / 31-90 / 91+ days since the transfer) the 2900
    lines of the OPS journals = the SUSPENSE items' suspense_amount in break_queue, and the
    2900 trial balance at as_of = their total. Suspense lines of unresolved parties are counted
    separately (event types other than OPS_*).
42. **Snapshot sizing (R22).** R1 pairs go to recon_match_exact (no as_of, partitioned by
    month(matched_on), prefix-stable: a pair depends only on items and lines dated <= its
    matched_on), written with delete scope matched_on <= as_of. recon_match keeps R2–R4 and
    OPS (later the model) per as_of. Snapshots keep the last `recon.retain_daily_as_of` (7)
    as_of dates and every month-end as_of (`recon.retain_month_ends`); partitions newer than
    the run's as_of are never dropped. DAG: generate_legs → generate_settlement →
    generate_ops_actions → build_journal → build_balances → gl_rollup → reconcile_rules →
    match_candidates → dq → evaluation.
43. **Aged suspense (R28).** generate_ops_actions resolves the items in 2900 by break type, all
    dated from the transfer and keyed per item (prefix-stable), parameters in config `ops`:
    - from `suspense_review_days` (60, plus a keyed lag of `suspense_review_lag_days`) after
      the transfer: a missing-in-settlement item gets CLAIM_RAISED, then after
      `claim_outcome_days` CLAIM_RECOVERED (`claim_recovered_share`, contra 1100: the network
      pays into the settlement account) or CLAIM_WRITE_OFF (5300); a timed-out reversal (the
      ledger credited the customer, NPCI never reversed) gets RECOVERY (contra 1100); a deemed
      reversal (NPCI reversed, the ledger never did) gets CUSTOMER_CREDIT (contra the
      customer's deposit account: party customer, the original event's account from the pinned
      spend_event); any other item with |amount| <= `writeoff_threshold` gets SUSPENSE_WRITE_OFF
      (5300);
    - everything else gets ESCALATE (no journal) at `escalate_days` (90) after the transfer: it
      stays in 2900 and break_queue carries `escalated_on`.
    Each resolution journal is CR 2900 c / DR contra c (c = the item's balance in 2900, a
    negative c flips the sides), ext_ref = the transferred item's id. A resolution names the
    suspense item it clears (the item or line; for a partial-settlement adjustment, the team's
    own journal line). In recon a resolved SUSPENSE item leaves break_queue (it already netted to
    zero on the clearing GL). The suspense check groups the 2900 lines by the item they belong
    to (ext_ref) and ages them from the item's first 2900 line, so a resolved item nets to zero
    in its bucket. The evaluation report breaks the 2900 items down by break type and age.
44. **Match model (R23).** `subledger/features.py` builds point-in-time candidates and features:
    - A break item is a clearing item (a ledger item on a clearing GL that is not the team's
      own line, or a settlement line) whose break date (ledger: expected settlement; line: its
      settle_date) passes without a rule match dated on or before it. Its scoring date = its
      break date.
    - The candidate pool on day d: items of the other side available by d (ledger posting_date,
      line settle_date <= d), not rule-matched by d (matched_on <= d in recon_match_exact or
      the latest recon_match), not taken by a team action dated before d, and within
      `model.pool_horizon_days` (30) of its txn date. Blocking, ranking and features are
      match_candidates' (same GL and sign, window, amount bucket, reference or batch; the shared
      helpers moved to features.py); plus the candidate's rank and the break's candidate count,
      the days the candidate has been open, the amount's size, and R3's suggestion as a flag
      (key equal, unique both ways among the day's break candidates), never an override. Nothing
      dated after d is read: tests/subledger/test_jobs.py::test_point_in_time alters, then
      removes, every ledger, settlement, team and rule-match row dated after the scoring date
      and requires the same candidates and features (and checks the alteration does reach later
      breaks).
    - `subledger/labels.py`: positive = a CONFIRM_MATCH pair; negative = a REJECT_CANDIDATE pair,
      or another candidate of an item (on either side) the team confirmed with a different
      counterpart; everything else unlabelled and excluded.
    - `subledger/match_model.py`: consecutive windows of scoring date: train, validate, test
      (`model.split`, by labelled-pair count; the test window starts early enough for
      `gate.min_test_positives` positives). HistGradientBoostingClassifier; threshold = the
      lowest score whose validation precision against ops labels is >= `model.ops_precision_min`
      (0.997). Model matches: day by day, best score first, a pair at or above the threshold is
      kept when its break, ledger item and line are all still free (one-to-one; a greedy form
      of mutual best).
    - Jobs: cai/subledger/jobs/feature_engineering.py, train_models.py, evaluate_models.py
      (gate; the only CAI job that reads break_truth), score_breaks.py (applies the champion
      to the as_of queue: R25, R26).
45. **Gate (R24).** `subledger/gate.py` (the PASS/FAIL line format of spend/gate.py), KPIs from
    `subledger/evaluation.model_kpis` on the test window: model precision vs truth >=
    `gate.auto_match_precision_min` (0.995) with the Wilson 95% lower bound and the false
    matches; rules (R1–R4 pairs matched in the window) plus model precision >=
    `gate.combined_precision_min` (0.995); automation share (the team's CONFIRM_MATCH pairs
    dated in the window that the model matched on an earlier break date) > 0 and the median days
    saved (action_date - break date) > 0; the test window has >= `gate.min_test_positives`
    (1,000) ops positives, else it is widened before gating (still short: FAIL); the run's
    feature_hash equals the code's. Reported (INFO): triage macro F1, candidate coverage, recall
    per break type and file, precision vs ops labels on validate and test. A FAIL registers
    nothing: the previous champion stays.
46. **Matched with exception (R25).** score_breaks writes clean model matches as tier MODEL in
    recon_match (the as_of snapshot) and drops their items from break_queue; a model match whose
    amount difference exceeds `recon.amount_tolerance` stays in break_queue with status APPROVAL,
    the counterpart, the score and a proposed adjustment (proposed_gl 5200 if the difference is a
    charge, 4400 if income, by R19's sign rule; proposed_amount). Both sides of the pair carry it.
    Nothing is posted. Check 5 holds: APPROVAL items are open items. reconcile_rules rebuilds the
    as_of snapshot without MODEL rows, so score_breaks runs after it each day; the breaks left
    at least `triage.after_days` old get `triage_action`.
47. **Break triage (R26).** `subledger/triage.py`, rules on observable data on the triage date
    (break date + `triage.after_days`): a candidate scoring >= `triage.match_score` → MATCH;
    else |amount| <= writeoff_threshold → WRITE_OFF; a ledger item → CLAIM (missing in
    settlement; a timed-out reversal's recovery is a claim on the network); a settlement
    reversal line → CUSTOMER_CREDIT; another settlement line → ESCALATE. The truth label
    (evaluation only) maps the break types the same way (linkable types → MATCH). Macro F1 vs
    truth on the test window; a classifier on ops_resolution only if < `gate.triage_macro_f1_min`.
48. **Tracking and registry (R27).** MLflow, local file store `mlruns/subledger` (gitignored;
    MLflow 3's file store refuses a run path with a folder named `artifacts` above it)
    (mlflow-skinny installed in the local venv only; CAI has mlflow pre-installed, so
    requirements.txt is unchanged and the tests skip what needs mlflow when it is absent),
    experiment `subledger`; params, KPIs, gate detail and the sklearn model. Registry: the MLflow
    model registry on the same file store, model `subledger-match`; a PASS registers a version
    and the highest version is the champion. subl_gold.subl_model_run: one row per gate run,
    with the registry versions, the test window and its KPIs (additive columns).
49. **Endpoint (R29).** cai/subledger/model/predict.py → `subledger/scoring.py`: `match`,
    `classify_break`, `explain_balance` over a context (the champion model and the as_of
    tables). Local contract: cai/subledger/model/test_endpoint.py --local, and a pytest over
    the synthetic world (test_jobs.py::test_model_gate_and_scorer). Local stages:
    scripts/run_subl_local.py features train gate score (after recon, before dq).
50. **Operating point: two bands (R30, supersedes Decision 44's threshold rule).** train_models
    fits and scores; it no longer picks a threshold (no answer key there). evaluate_models picks
    the operating point in `subledger/evaluation.operating_point` on the validation window:
    - for a grid of thresholds (`model.operating_point.grid` ranks of the matches at the lowest
      score, linear and geometric towards the top, about 210 points), the one-to-one matches
      (`match_model.decide`) and their precision against the ops labels (labelled matches only)
      and against the truth (all matches, with the Wilson 95% lower bound), and recall against the
      window's true pairs: the precision-recall curves, in `pr_curve.json` and `pr_curve.svg` of the
      model folder (an SVG drawn by `evaluation.pr_curve_svg`: matplotlib is not installed);
    - the noise gap = truth precision − ops precision of the same labelled matches, at the SUGGEST
      floor (the widest band, so the most pairs);
    - AUTO_MATCH = the lowest threshold whose ops precision ≥
      `model.operating_point.auto_precision` (0.995) − gap, truth precision ≥ 0.995 and Wilson LB ≥
      0.995; none qualifies: no AUTO band (reported, not relaxed);
    - SUGGEST = the lowest threshold whose truth precision ≥ `suggest_truth_precision` (0.97),
      below AUTO_MATCH: the curve's (cumulative) precision; the band's own precision (the pairs
      `match_model.decide_bands` puts between the two thresholds) is reported beside it.
    The two thresholds are the model's metadata: model.pkl, the MLflow run's params, the registered
    version's tags (the champion's thresholds come from them), subl_model_run (`suggest_threshold`, `noise_gap`; `match_threshold` is AUTO_MATCH);
    score_breaks reads them from the champion. `model.ops_precision_min` is gone.
51. **Gate per band (R31).** On the test window, at the validation's thresholds: AUTO_MATCH
    precision vs truth ≥ `gate.auto_match_precision_min` (0.995) and its Wilson LB ≥
    `gate.auto_match_wilson_lb_min` (0.995); fewer AUTO matches than a zero-error Wilson LB of 0.995
    needs (~765) FAIL with "too few", the window is not widened; rules + AUTO precision ≥ 0.995; the
    AUTO automation share and median days saved > 0. Reported (INFO): the SUGGEST band's precision,
    one-click share and days saved, recall per break type and file, coverage, triage macro F1, and
    the Phase 5 operating point (ops precision ≥ 0.997 on validation) on the same model and window
    next to 5.1's.
52. **Score stage determinism (R32).** score_breaks writes its own as_of snapshots, overwritten in
    full: `subl_gold.model_match` (one row per model pair: band AUTO_MATCH or SUGGEST, status
    MATCHED for a clean AUTO match, APPROVAL for an AUTO match with an amount difference (R25),
    SUGGESTED for the SUGGEST band; score, proposed_gl, proposed_amount) and
    `subl_gold.break_triage` (one row per BREAK at least triage.after_days old). It reads only
    reconcile_rules' as_of snapshot, the silver lines and the champion; recon_match and break_queue
    are reconcile_rules' alone again (no MODEL tier, no APPROVAL status; the Phase 5 model columns
    leave break_queue: `spark_io.write_table` now drops a column schema.py no longer has, so no
    row keeps its old values), and reconcile_rules reads neither model table. verify's same-as_of check
    includes both tables (verify runs score after candidates), and
    test_jobs.py::test_score_is_deterministic scores, rescores and compares row for row. The 28
    Phase 5 approvals came from score reading its own earlier output: see the PROJECT_LOG.
53. **Aged-suspense resolutions, second set (R33).** generate_ops_actions, keyed per item as R28,
    from the review date (parameters in config `ops`):
    - DUPLICATE: CLAIM_RAISED, then after `duplicate_recovery_days` CLAIM_RECOVERED (1100), or
      CLAIM_WRITE_OFF (5300) for `duplicate_rejected_share`;
    - MISSING_IN_LEDGER: CUSTOMER_POSTING, the missing entry on the customer's account (the cloned
      event's: its deposit account, a net-banking event's primary deposit account on the txn date,
      a credit card's card account via OPS_CARD_POSTING / 1200, or an inflow leg's own account),
      booked on the action date with the event's original value date
      (generated_leg.effective_date → journal_line.value_date); an
      outward debit (the customer is debited) is unrecoverable for `mil_unrecoverable_share` and
      goes to OPERATIONAL_LOSS (new GL 5400) instead;
    - AMOUNT_MISMATCH partial (the team's adjustment line in 2900): FEE_ADJUSTMENT books the
      explained part, the network fee `settlement.mismatch_fee_pct` of the ledger amount capped at
      the difference, to 5200 / 4400 by R19's sign rule; the rest is claimed (CLAIM_RAISED, then
      CLAIM_RECOVERED or CLAIM_WRITE_OFF as for missing in settlement), both on the claim's
      outcome day (the suspense DQ check nets an item's 2900 lines per day).
    ESCALATE is left for the unresolved amount-mismatch pairs (ops.unresolved_share, never worked
    by construction) and items without a customer account. Triage (R26) and its truth mapping
    follow: a duplicate copy (a settlement line with an identical twin) → CLAIM, any other
    non-reversal settlement line → CUSTOMER_CREDIT (post to the customer).
54. **Release: AUTO_MATCH yes, SUGGEST no (R34).** Phase 5.1's SUGGEST band was 0.762 precise on
    the test window against 0.97, so `model.operating_point.suggest_released` is false: score_breaks
    writes the band's pairs to model_match with status REVIEW_RANKED (the break-queue view; since
    Decision 52 break_queue itself carries no model output) and no proposed adjustment, and
    predict.py's `match` answers REVIEW_RANKED for them, ranked by score, with no one-click
    approval. The gate reports the band as "not released". Phase 5.2 (on CAI, after the cluster
    cutover) flips the switch only when the band passes: each settlement line matched at most once
    across all items (a global assignment instead of the day-by-day greedy one), settlement-lag and
    competing-candidate features, and the TIMING false matches (30 of the 40) as its target.
55. **Laptop: unit tests and smoke runs (R35).** `scripts/run_subl_local.py --sample` (default
    0.10) reads the customers with sha256(seed, 'sample', cif) < the fraction, their accounts and
    events, the cards of those accounts and the ATM transactions of those events
    (`spark_io.sample`, inside read_sources, so every job sees the same sample; reference tables
    whole). A sample writes its own `<prefix>_subl_<layer>_smoke` databases,
    `artifacts/subledger_smoke` and MLflow experiment `subledger_smoke`, never the full book's; it
    reads the full book's champion for scoring, and its gate never registers a model. `verify
    --smoke` runs on the sample after each fix; `verify --full` (the full book) runs once before a
    commit, and mostly on the cluster from Phase 4. The cluster jobs never set a sample.
56. **Pinned snapshots must survive 7 days (R36).** Phase 4a found Spend has never expired a
    snapshot: 47 per table back to 2026-09-29, no `history.expire.*` property, no job of the 92 on
    the vcluster runs maintenance, and a `FOR SYSTEM_VERSION AS OF` read of the 65-day-old
    snapshot scanned all 28.2M rows. If Spend ever adds expire_snapshots, its retention must keep
    at least 7 days (`spark_io.PIN_RETENTION_DAYS`). `spark_io.check_pins` is the pre-flight:
    read_sources calls it before any read, and the 4b DAG runs it as its first task; a missing
    pin exits with the table, the snapshot id and the 7-day rule, and the fix (rerun generate_legs
    for that as_of). Spend's tables are not changed.
57. **Own CAI keys (R37).** Spend's Model API key (`SPEND_ENDPOINT_API_KEY` in the project
    environment) is the same value as its API v2 key. The rsingh-subledger CAI project (5b) gets
    its own API v2 key and Model API key, so either project can rotate alone.
58. **R1 rollout figures (R38).** The resync of silver.spend_event with the three new columns is
    about 31.9M rows and 6.8 GB (177 bytes per row today, plus about 1.1 GB of payee_vpa tokens;
    265,509 distinct payee VPAs, too many for Parquet's dictionary). Export about 8-9 min (batch 1,
    5.5 GB: 7.3 min), push about 4-9 min, Databricks full refresh 4.4 min (the only one so far).
    `docs/R1_ROLLOUT_RUNBOOK.md` has them, the Volume free-space check, and the rule that all three
    tables get a resync batch together (`spend.start_batch` is one value for all three).
59. **Schedule: a snapshot sensor, not before 01:00 UTC (R39).** The sub-ledger DAG waits for
    Spend's silver for run_date with its DQ passed (dq_silver's rows in `<prefix>_ref.dq_results`
    for the run, and the silver snapshot newer than the pin of the previous run) and starts no
    earlier than 01:00 UTC. It must finish by 04:00 UTC and is sized to use at most half of that
    window at 10.1x (`docs/SUBLEDGER_SIZING.md`: about 61 min at 10.1x and 68 min at today's
    11.4x on executors capped at 8 x 4 cores; bottleneck generate_settlement, ~20 min; the
    full-history rebuild passes 90 min in about a year unless writes become incremental). Neighbours seen on the vcluster: CXR 01:30 and
    the MCC live stream 03:30 daily (they share the 100-CPU quota), CASA-ALB 06:00 on the 1st.
60. **Iceberg write modes (Phase 4a, B3).** Measured on the cluster with two 10M-row scratch tables
    (30 day partitions; one MERGE of 2% updates, 0.5% deletes and 1% inserts spread over every
    day), Spark 3.5.4, Iceberg 1.5.2, CDW Impala:
    - Impala reads Iceberg v2 position deletes correctly: after the MERGE, count, sum(amount),
      distinct accounts and updated rows equal Spark's in both modes (10,050,000 rows), and again
      after maintenance.
    - MERGE, run second (warm): merge-on-read 6.5 s, writing 4 data and 6 delete files;
      copy-on-write 8.4 s, rewriting all 30 files (every partition touched). Run first: 13.4 s and
      9.8 s, mostly warm-up.
    - Impala full scan: 1.4-2.9 s in both modes, within noise at 6 delete files.
    - Maintenance (rewrite_data_files, rewrite_position_delete_files, expire_snapshots): merge-on-
      read 28.5 s, back to 30 data files and 0 delete files; copy-on-write 10.6 s. All three
      procedures work on 1.5.2.
    Default: copy-on-write (gold and ref: small, what Impala, CDV and the app read, no delete files
    to merge at read time). Merge-on-read (`schema.MERGE_ON_READ`) for the high-volume tables whose
    daily MERGE touches a small share of rows: journal_line, account_balance_daily,
    card_account_balance_daily, settlement_line, generated_leg and the five stl_* files. Their
    write cost then scales with the rows changed, not the partitions touched; the price is a
    weekly rewrite_position_delete_files + rewrite_data_files, then expire_snapshots keeping at
    least 7 days (the same floor as Decision 56). `spark_io.write_table` sets the three
    `write.*.mode` properties when it creates a table.

61. **Stage order (R40).** legs → settlement → ops → journal → balances ∥ gl → reconcile →
    match-candidates → dq, the order of Decision 42. generate_settlement and generate_ops_actions
    create the settlement and OPS_* legs that build_journal posts, so the journal comes after
    them. The Phase 4b session listed journal, balances and gl before settlement; the first
    cluster run (2026-12-04) and `cde/dags/subledger_dag.py` use the dependency order, and the
    spec and session file now match it.
62. **Check 5 finding, freeze and fixes (R41-R43).** On the first cluster run check 5 failed on
    2320 (+2,392.71) and 2340 (-5,200.00): team transfer lines (OPS_AGED_TRANSFER) stay on the
    clearing GL when the transferred item is closed elsewhere (twice by R2 on card items the
    answer key calls missing in settlement; once because the ops generator used one BBPS line
    for both a CONFIRM_MATCH and a DUPLICATE copy). Check 5 is not changed. The fixes: R2 makes
    zero false matches at full volume, or its truncated-reference step becomes suggest-only
    (R41); one role per line in generate_ops_actions (R42); a transferred item closed later gets
    a TRANSFER_BACK from 2900 on the match date, and the ops actions on it dated after the match
    are void (R43). They land in Phase 4c (`docs/sessions/PHASE4C_SESSION.md`) after the clean
    prefix-stability test: no code change or repository sync before the 2026-12-05 01:00 UTC
    run, whose dq must fail on check 5 only, by the same three lines.
63. **R41-R43 as built (Phase 4c).**
    - R41: the truncated-reference step needs the same txn_date and, for cards, the same network,
      amounts within 0.01, and uniqueness both ways among the prefix candidates within
      `recon.prefix_unique_days` (1). A card line carries 10 characters, 7 of them fixed, so a
      longer prefix would drop all 159,572 true card matches. The batch is not required either: a
      TIMING line settles in a later batch than its item expects (13,455 true truncated pairs).
      On the 2026-12-03 book every one of the 876,480 true pairs had the same txn_date; the 37
      false ones had another date (33) or another network (4).
    - R42: `open_copy` never takes a line that a truth row of another item names, and the
      duplicates of one group of identical lines take distinct copies. The item's own line stays
      a candidate, because the duplicate copies that line.
    - R43: `suspense_lifecycle` in generate_ops_actions applies the earliest closing event by a
      team action (confirmation, adjustment or write-off). If the item was closed on or before the
      transfer, there is no transfer. If it was closed after the transfer, a TRANSFER_BACK
      (OPS_TRANSFER_BACK: DR clearing, CR 2900) is posted on the closing date, and the suspense
      actions from that date on are void. If it was resolved first, the later closing actions are
      void. In the recon, a transfer with a TRANSFER_BACK dated on or before as_of is void, and
      its line and the back line leave the queue together.
    - Not covered: closures by the rules, because after R41 only a false match can close a
      transferred item, and check 5 flags that. The model does not close items in the recon.
    - The tests are in `tests/subledger/test_check5_cases.py`: the three cluster cases fail with
      the 4b rules (+2,392.71 and -5,200.00) and pass with these fixes. The transferred-then-
      confirmed case passes between the transfer and the match, and again after the match.
      `test_jobs.two_roles` asserts R42 on the test world.
64. **Training and scoring sets in CDE, pandas-only CAI jobs (R44, Phase 5b).** CAI's feature
    engineering collected every candidate pair onto a Spark driver on CAI and failed twice at ~20
    min on the cluster book. The CDE stage `build_training_set` (after match_candidates, before
    dq) writes two gold tables, one as_of snapshot each:
    - `match_training_set`: `row_kind` PAIR rows with the pair columns, the FEATURES, the team's
      label, the window (train / validate / test, match_model.split on per-day labelled counts)
      and both sides' raw references; the train window keeps only labelled pairs, the validate
      and test windows keep every candidate. `row_kind` BREAK rows: the test window's breaks
      with their triage inputs (amount, record type, twin, open at the triage date).
    - `match_scoring_set`: PAIR rows for the candidates of the as_of breaks (score date as_of)
      and BREAK rows for the breaks at least triage.after_days old.
    The CAI jobs read them through Impala (`subledger/gold_reader.py`; locally through Spark).
    evaluate_models computes the R30 operating point and the R31 KPIs in pandas
    (`subledger/evaluation_pd.py`), with the answer key from Impala (break_truth joined to the
    ledger items in SQL). score_breaks scores the scoring set and writes model_match and
    break_triage through Impala. Tests: the training set's features equal features.build's on
    the sample book; evaluation_pd's KPIs equal evaluation.model_kpis's.
    Two choices beyond the first draft of R44: the validate and test windows keep every candidate,
    labelled or not (the gate decides one-to-one over all of them, as Phase 5.1 did, so the KPIs
    stay comparable); and the triage rows live inside the two tables as `row_kind` BREAK rows,
    not in tables of their own. The split's column is `split_window` (`window` is reserved in
    Spark SQL). Retention (R22): both tables keep the last recon.retain_daily_as_of (7) as_of
    dates plus every month-end; spark_io.write_snapshot and gold_reader.Gold.write_snapshot share
    gold_reader.retention_predicate (tests/subledger/test_retention.py). At about 3.5M rows per
    as_of on the cluster book, that bounds match_training_set to roughly 8 to 10 partitions.
65. **Incremental, month-chunked training set from a bounded history (R45, Phase 5b).** The
    one-shot build of R44 failed on the cluster book (CDE runs 1546-1549: OOM, then an eviction
    for node disk; each lost executor took its localCheckpoint blocks). Impala counts on the book
    (`scripts/subl_blocking_counts.py`): 723M amount-block pairs over 20 months, the same shape per
    break as one night of match-candidates. So the blocking stays and the volume is cut:
    - `training.lookback_months` (6) bounds the history.
    - `match_training_set`: point-in-time PAIR rows, partitioned by `break_month`, no labels.
      `build_training_set --break-month YYYY-MM` backfills one month per CDE run (a small manual
      DAG, `cde/dags/subledger_trainset_backfill_dag.py`, runs the months in sequence); the nightly
      run (no `--break-month`) appends the score dates after the table's latest, up to as_of.
    - `match_training_labelled` (R44's match_training_set): the as_of snapshot the CAI jobs read,
      labels, windows and BREAK rows as of as_of, rebuilt nightly from match_training_set.
    - Intermediates that must survive a lost executor go to gold scratch tables, never
      localCheckpoint.
    Tests: backfill months plus incremental nights equal the one-shot build (row hashes); the
    point-in-time and truth-isolation tests stay green.
    Gate (decided 2026-12-07): the lookback stays 6 months and the gate is judged on the cluster
    book. With the full history the R45 code reproduces Phase 5.1 on the sample book exactly; with
    6 months the sample book FAILs, a sample-size limit and not a model result: the windows are cut
    from the lookback, so validation holds at most 715 matches at truth precision 0.995, short of
    the 765 a zero-false Wilson bound of 0.995 needs. The cluster book has ~11x the matches per
    month. If the cluster gate fails at 6 months, the next step is 9 months (3 more backfill
    months), on approval.
66. **Train and serve under the CAI runtime's packages (R46, Phase 5b).** The v1 champion was
    pickled under numpy 2.4.6 (the project's `~/.local`, from Spend's requirements.txt) and the
    scorer's build has the runtime's numpy 1.26.4, so deployment 3385588e failed. The fix is the
    runtime's own versions everywhere in rsingh-subledger: `ci/cai_runtime_constraints.txt` (the
    image's pip freeze, `ci/gen_runtime_constraints.py`) constrains subl-sync-code's install of
    `requirements-subledger.txt` and the model build; sync removes user-site copies of runtime
    packages first; the champion records its training versions; the scorer refuses a numpy-major
    mismatch. The champion is retrained under the runtime and registered as v2. Spend unchanged.
67. **Sub-ledger CAI jobs in Second Resource Group; deploy only a new champion (R47, Phase 5b).** The
    default resource group's nodes stall (60 min in ENGINE_SCHEDULING at ~5% quota); Second Resource
    Group schedules in seconds. Ravi moved five sub-ledger jobs there at 4 vCPU / 8 GB on 2026-12-08;
    `ci/cai_profiles.py` records each job's size and `resource_group_id` as the cluster has them
    (subl-model-evaluation stays 2 / 24 GB on the default group, and so does the subledger-scorer
    deployment). Spend's jobs stay on the default group. The nightly cai_deploy builds and deploys only
    when the registered champion differs from the one serving, else logs "champion unchanged, no
    deploy"; the replica keeps the as_of it loaded until the next deploy or a SUBL_DEPLOY_RESTART=1 run
    (superseded by Decision 68).
68. **The scorer follows the latest dq-passed as_of (R48, Phase 5b).** `scorer.Freshness` wraps the
    loaded context: on a request at least `endpoint.refresh_ttl_s` (600 s) after its last check, it
    reads the latest as_of of `subl_ref.source_snapshot` whose run's latest dq run passed every
    blocking check, and when that differs from the served as_of and `match_scoring_set` has rows for
    it, re-pins a copy of the gold reader and swaps in a context for it, the champion unchanged. A
    failure keeps the current context and is logged. `runtime.as_of` names the as_of of every answer;
    the contract test checks it against the latest dq-passed as_of. Amended the same day: start-up makes
    no Impala call (the bundle's serving_as_of), the refresh runs in a background thread with 20 s bounds
    on the connect and each query, and errors also go to stdout and stderr. The same day: subl-deploy-scorer
    falls back when the new deployment stays "deploying" for 8 min (`SUBL_DEPLOY_STALL_MIN`), not at the
    25-min deadline; subl-model-evaluation moves to Second Resource Group at 2 vCPU / 24 GB (Ravi), the
    subledger-scorer deployment stays on the default group.
69. **Reproducible retraining and a row-order stability gate (R49, Phase 5b).** A retrain depended on
    the order Impala returned the train window in (the classifier's bins come from a row sample drawn by
    position): two fits of the same rows passed and failed the gate. The training and evaluation reads
    now ORDER BY pair_id and `match_model.fit` sorts by pair_id before fitting, so a retrain repeats.
    `evaluate_models` also refits on 5 seeded permutations of the same rows, chooses each operating point
    the same way and gates each on the test window; PASS needs the deterministic model to pass and at
    least 4 of the 5 permuted runs (`gate.stability_min_passes`). The per-run numbers and their min /
    median / max go to `subl_model_run`.
