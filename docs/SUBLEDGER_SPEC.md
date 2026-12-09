# Sub-ledger & Reconciliation spec — Spend-Analytics banking dataset

> Lives in the repo at `docs/SUBLEDGER_SPEC.md`. This file is the source of truth: re-read it from
> disk at the start of every phase and after any context compaction. Do not rely on chat history.
> Rev 2 (2026-12-02): adds the Phase 0 review rulings (section "Rulings R1–R6") and folds them into
> the source contract, posting rules and Phase 0 scope.

---

## Role and context

You are extending the repo `partomia/Spend-Analytics` with a second product on the same banking
dataset: a **retail deposit and card sub-ledger with settlement reconciliation**. Spend Analytics
stays exactly as it is and keeps running daily. The sub-ledger is a parallel product:

- **Same repo, same lake prefix** (`rsingh_spend_anl`), with its own datamart:
  `rsingh_spend_anl_subl_{bronze,silver,gold,ref}`.
- **Reads Spend only.** It reads `rsingh_spend_anl_silver.{customer,account,spend_event}` and
  `rsingh_spend_anl_ref.{atm_location,calendar_weekly,mcc_category}` read-only, pinned to an
  Iceberg snapshot id. It never writes to a Spend database.
- **Separate CAI project** `rsingh-subledger` (cloned from this same repo), a separate CDE DAG,
  a separate model endpoint and a separate Streamlit app.

Before writing anything, read: `PLAN.md`, `docs/PROJECT_LOG.md`, `docs/HOW_IT_WORKS.md`,
`.cursor/rules/*.mdc`, `config/spend.yaml`, `config/export.yaml`, `spend/config.py`,
`spend/storage.py`, `spend/gate.py`, `cde/jobs/build_silver.py`,
`cde/jobs/generate_spend_bronze.py` (its seeding and prefix-stable history), `cde/jobs/dq_check.py`,
`cde/dags/spend_dag.py`, `ci/setup_cai.py`, `scripts/platform_ctl.py`, `scripts/run_cde_local.py`.
Copy their conventions (module layout, config loading, env-var overrides, Spark job CLI,
GX checks, MLflow, KPI gate, parquet backend for local runs). Do not invent new patterns
where one already exists.

## Ground rules (apply in every phase)

1. **Do not break Spend.** The full existing test suite must pass after every phase. The only
   permitted change to Spend's behaviour is the additive silver column change in Phase 0.
2. **Do not touch sibling projects** (Mule, Churn, Collections, CASA): no databases, CDE
   resources or CAI projects outside `rsingh_spend_anl_subl_*`, `rsingh-spend-anl-subl-*`,
   `rsingh-subledger`, `subledger-*`.
3. **No cloud actions without asking.** Do not deploy CDE jobs, unpause schedules, create
   CAI projects or call `platform_ctl.py start/stop` unless I say so in that session. Always
   offer `--dry-run` first.
4. **Do not regenerate Spend's data** (`run_cde_local.py generate`) unless I ask. Rebuilding
   silver locally from existing bronze parquet is allowed.
5. **Deterministic and prefix-stable.** Every generated row is a pure function of
   `(seed, account_id or event_id, date)`. Running for day D+1 never changes rows for day ≤ D.
   Writes are idempotent MERGEs on natural keys.
6. **The answer keys never become features.** `subl_ref.break_truth` and `subl_ref.anomaly_truth`
   are read only by evaluation code. Add a test that fails if any feature or training module
   imports or queries them.
7. **One phase per session.** At the end: run the tests, append a dated entry to
   `docs/PROJECT_LOG.md` (what was built, decisions, measured numbers, open issues), propose a
   commit message, and stop. Do not start the next phase.
8. **Be honest about results.** Report actual measured KPIs, including misses. Never tune the
   generator to make a model pass.

---

## Project plan (write this to `docs/SUBLEDGER_PLAN.md` in Phase 0, refining as needed)

### Naming

| Item | Name |
|---|---|
| Databases | `rsingh_spend_anl_subl_{bronze,silver,gold,ref}` (prefix on the database only, as in Spend) |
| Python package | `subledger/`; env vars `SUBL_<SECTION>_<KEY>`; config `config/subledger.yaml` |
| CDE jobs | `rsingh-spend-anl-subl-{generate-legs,generate-settlement,build-journal,build-balances,gl-rollup,reconcile,match-candidates,dq-check}` (same CDE repository resource as Spend) |
| DAG | job `rsingh-spend-anl-subl-orchestration`, dag_id `subledger_pipeline` |
| CAI | project `rsingh-subledger`; jobs `subl-feature-engineering`, `subl-model-training`, `subl-model-evaluation`; model `subledger-scorer`; app `Sub-ledger Reconciliation Cockpit`; MLflow experiment `subledger` |

### Repo layout (new paths only)

```
subledger/                 config, schema, posting, balances, recon, features, models, gate, scoring, storage glue
cde/jobs/subledger/        generate_legs, generate_settlement, build_journal, build_balances,
                           gl_rollup, reconcile_rules, match_candidates, dq_check_subl
cde/dags/subledger_dag.py
cai/subledger/jobs/        feature_engineering, train_models, evaluate_models
cai/subledger/model/       predict.py
app/subledger/             Streamlit cockpit
config/subledger.yaml, config/posting_rules.yaml, config/gl_chart.yaml
tests/subledger/
```

### Source contract (from Spend)

`silver.spend_event` gets three **additive** columns in Phase 0:
`payee_vpa` (UPI only), `card_hash` and `card_type` (CARD only); NULL elsewhere.
The sub-ledger depends on: `event_id, source, cif, account_id, txn_ts, txn_date, amount, channel,
merchant_key, mcc, payee_vpa, card_hash, card_type`. `tests/subledger/test_contract.py` pins these
names and types so a Spend change that breaks the sub-ledger fails CI.

One bronze table is also in the contract, read-only and pinned: `rsingh_spend_anl_bronze.card_master`
(`card_hash, account_id, card_type, network, issued_on, status`). It is master data, not events.
It is deduped with the same `dedupe()` logic `build_silver.py` uses (import it, don't copy it), and
gives the card network (settlement routing) and `issued_on` (annual-fee anniversary). See R5.

Known source facts the design must handle:
- Every spend event is a debit (`amount > 0`, outflow). All credits are generated here.
- Credit cards in `card_master` carry the **primary savings account's** `account_id`. The sub-ledger
  creates a card account per credit card (`card_account_id = 'CC' + card_hash[:16]`) and posts
  credit-card spend there, never to the savings account.

### GL chart (`config/gl_chart.yaml`, indicative, refine in Phase 0)

| GL | Name | Type |
|---|---|---|
| 1100 | Settlement account with RBI | Asset |
| 1200 | Credit-card receivables (control) | Asset |
| 1300 | ATM cash (per atm_id) | Asset |
| 2100 / 2110 / 2120 / 2130 | SA / SALARY / CA / NRE deposits (control) | Liability |
| 2200 | Interest payable on deposits | Liability |
| 2300 | UPI outward clearing | Liability |
| 2310 | UPI inward clearing | Liability |
| 2320 | Card network clearing (per network) | Liability |
| 2330 | ATM switch (NFS) clearing | Liability |
| 2340 | BBPS / biller clearing | Liability |
| 2350 | NEFT inward clearing (salary) | Liability |
| 2390 | On-us transfer clearing (must net to zero daily) | Liability |
| 2500 | GST payable | Liability |
| 2900 | Suspense | Liability |
| 4100 / 4200 / 4210 / 4300 | Interchange / ATM fee / card annual fee / card interest income | Income |
| 5100 | Interest expense on deposits | Expense |

### Posting rules (`config/posting_rules.yaml`, one rule per event_type)

| Event | Posting (Dr / Cr) | Settlement leg |
|---|---|---|
| Debit-card POS/ECOM | Dr customer deposit / Cr 2320 | Dr 2320 / Cr 1100 (net of interchange) + Cr 4100 |
| Credit-card POS/ECOM | Dr card account (1200) / Cr 2320 | same as above |
| UPI P2M, P2P off-us | Dr deposit / Cr 2300 | Dr 2300 / Cr 1100 per NPCI cycle |
| UPI P2P on-us (payee handle `@dbnk`, see R3) | Dr payer deposit / Cr 2390; Dr 2390 / Cr payee deposit (payee account assigned deterministically) | none |
| UPI P2P inward (generated) | Dr 2310 / Cr deposit | Dr 1100 / Cr 2310 |
| ATM own-bank | Dr deposit / Cr 1300[atm_id] | none (EJ cash count) |
| ATM off-us (share set in config) | Dr deposit / Cr 2330 | Dr 2330 / Cr 1100 |
| Net-banking bill pay (account from R4) | Dr deposit / Cr 2340 | Dr 2340 / Cr 1100 |
| Salary (generated) | Dr 2350 / Cr deposit | Dr 1100 / Cr 2350 |
| Interest accrual (daily) | Dr 5100 / Cr 2200 | Quarterly credit: Dr 2200 / Cr deposit |
| ATM fee beyond free limit; card annual fee | Dr deposit / Cr 4200 or 4210 + Cr 2500 (18% GST) | none |
| Card statement interest | Dr 1200 / Cr 4300 | none |
| Card payment from savings | Dr deposit / Cr 1200 | none |

Each event gives one `journal_id` with ≥2 balanced lines. Customer-side lines carry
`account_id` (or `card_account_id`), which is what makes this a sub-ledger.

### Datamart

| Layer | Tables |
|---|---|
| `subl_ref` | `gl_chart`, `posting_rules`, `card_account`, `break_truth`, `anomaly_truth`, `dq_results`, `source_snapshot` (which Spend snapshot each run read) |
| `subl_bronze` | `generated_leg` (salary, inward P2P, fees, interest, card statements and payments, opening balances), `stl_npci_upi`, `stl_card_network`, `stl_atm_switch`, `stl_bbps`, `stl_neft_inward` (settlement files as the outside world sends them, breaks included) |
| `subl_silver` | `journal_line` (partitioned by month of posting_date), `account_balance_daily`, `settlement_line` (normalised across files), `card_account_balance_daily` |
| `subl_gold` | `trial_balance_daily` (GL × branch × product), `recon_match`, `break_queue` (with ageing), `match_candidate` + `match_features`, `posting_anomaly_score`, `cash_forecast`, `subl_model_run` |

### Generator rules

- **Opening balance and credits are calibrated to the Spend spend level** of each account, so
  monthly overdraft incidence lands at the configured target (default 2%, tolerance 1–4%).
  This is checked in DQ.
- **Salary** on SALARY accounts follows `calendar_weekly` salary weeks. Other accounts get inward
  P2P and NEFT credits.
- **Savings interest** is accrued daily on the end-of-day balance (rate in config) and credited
  quarterly.
- **Credit-card cycle:** monthly statement, due date, then full or partial payment from savings
  (split in config). Interest is charged on the revolving balance.
- **External references** are deterministic from `event_id`: RRN for UPI and ATM, ARN for card,
  UTR for NEFT and net banking. The sub-ledger stores `ext_ref`.

### Settlement and injected breaks (rates in config, ground truth in `break_truth`)

| Break | Default rate | Notes |
|---|---|---|
| Timing (T+2/T+3) | 1.5% | settles in a later cycle or day |
| Missing in settlement | 0.3% | posted, never settled |
| Missing in ledger | 0.2% | settled, never posted (settlement-only row) |
| Duplicate | 0.2% | same txn twice in the file |
| Amount mismatch | 0.3% | rounding, fee netted, partial |
| Reversal | 0.5% | UPI timeout/deemed reversal, possibly in another cycle |
| Chargeback | 0.05% | card only, weeks later |
| One-to-many batch | 2% | one settlement line covers several ledger lines (or the reverse) |
| Reference noise | 5% | truncated or zero-stripped RRN/ARN, case changes, which still match on business meaning |

Breaks must be hard enough that rules alone do not close them all, so the model has real work.
Report the rules-only close rate as the baseline.

### Reconciliation

1. **Rules engine (CDE, Spark), in tiers:**
   - R1: exact `ext_ref` + amount + date.
   - R2: normalised ref + amount within a ±N-day window.
   - R3: unique amount + date + channel + account.
   - R4: one-to-many sum-match within a settlement batch.
   
   Everything left goes to `break_queue` and `match_candidate`.
2. **Candidates and features (CDE):** top-k candidates per open item. Features: amount diff
   (absolute and %), time diff, ref similarity (Jaro-Winkler / edit distance on normalised ref),
   channel, network, cycle, counterparty match, batch membership.

### ML (CAI project `rsingh-subledger`, same patterns as Spend)

| Model | Method | KPI / gate |
|---|---|---|
| Match scorer | gradient boosting over candidate pairs (use what is already in requirements, e.g. sklearn `HistGradientBoostingClassifier`; add a dependency only with a PLAN decision) | auto-match precision ≥ 99.5% at the chosen threshold vs `break_truth`; must beat the rules-only baseline on the share of breaks closed |
| Break triage | taken from the match outcome plus simple rules (no candidate → missing, date gap → timing, same ref twice → duplicate, …); a separate classifier only if macro F1 < 0.85 | macro F1 vs `break_truth` |
| Posting anomaly | IsolationForest on journal-line and account-day features (fee spikes, suspense build-up, unusual counterparty GL) | precision@k vs `anomaly_truth` |
| Cash forecast | Chronos-2 via `spend/forecast.py`: settlement account (1100) daily position; ATM cash demand per atm_id | WAPE beats seasonal-naive (same gate logic as Spend) |

Endpoint `subledger-scorer` actions: `match`, `classify_break`, `explain_balance` (balance on a
date = opening + journal lines, with source events).

### Hard DQ checks (Great Expectations, results to `subl_ref.dq_results`, block the DAG)

1. Every `journal_id` balances (Σ Dr = Σ Cr). The trial balance nets to zero each day.
2. The sub-ledger ties to the GL control: Σ account balances per product equals the control GL
   balance each day.
3. Every `spend_event` is posted exactly once, across all runs (count and amount by txn_date).
4. GL 2390 (on-us clearing) is zero at end of every day.
5. Each clearing GL's end-of-day balance equals the sum of its open breaks (unexplained residual = 0).
6. `account_balance_daily` = opening + cumulative journal, for a sample of accounts and in aggregate.
7. Overdraft incidence is within the configured tolerance.

### Orchestration

Separate DAG `subledger_pipeline` on the same CDE vcluster. It starts from a **sensor on a new
Spend silver snapshot** (or a trigger at the end of Spend's DAG), not a clock time, to stay
clear of Churn (22:00 UTC).

Tasks (in dependency order, R40):
1. snapshot sensor, then the pin pre-flight (check_pins, R36)
2. generate_legs (pins the sources)
3. generate_settlement
4. generate_ops_actions
5. build_journal
6. build_balances ∥ gl_rollup
7. reconcile_rules
8. match_candidates
9. dq (hard checks, gates the end)
10. CAI feature → train → evaluate (gate) → register
11. endpoint refresh

A sub-ledger failure never affects Spend.

### Phases

| Phase | Scope | Done when |
|---|---|---|
| **0 Foundations** | `docs/SUBLEDGER_PLAN.md`; `config/subledger.yaml`, `gl_chart.yaml`, `posting_rules.yaml`; `subledger/config.py` + `schema.py`; additive silver columns in `cde/jobs/build_silver.py` **and** `config/export.yaml` (payee_vpa: encrypt, card_hash: drop, card_type: keep), because export is deny-by-default and would otherwise fail; contract test; truth-isolation test; PLAN.md "Products" section pointing to the sub-ledger | all tests green, silver rebuilt locally from existing bronze parquet with the new columns, Spend's local `daily_run.py --backend parquet` still passes its gate |
| **1 Legs + journal** | `generate_legs` (card accounts, calibrated opening balances and credits, interest, fees, card cycle), `build_journal` from posting rules; runs locally on parquet via a `run_cde_local.py`-style runner | checks 1, 3 and 4 pass locally; same output from two runs; adding a day changes no earlier rows |
| **2 Balances + GL** | `build_balances`, `gl_rollup`, `dq_check_subl` with all hard checks | all 7 checks pass; overdraft rate reported |
| **3 Settlement + rules recon** | `generate_settlement` with breaks and truth, `reconcile_rules` R1–R4, `break_queue`, `match_candidate` + features | rules-only close rate and per-break-type recall reported vs truth |
| **4 CDE deploy + DAG** | deploy scripts (`rsingh-spend-anl-subl-*`), DAG with snapshot sensor, Spend silver full refresh on cluster (scheduled with me) | one green DAG run on the cluster, row counts logged |
| **5 CAI project + ML** | `ci/setup_cai.py` refactored to `--profile spend\|subledger` (no copy-paste; Spend behaviour unchanged); jobs, MLflow, KPI gate, registry, `subledger-scorer` | gate decisions logged with real KPIs; endpoint answers all three actions |
| **6 Cockpit app** | Streamlit: recon summary, break queue with ageing, trial balance, drill-down from GL line → journal → source event, account balance explainer | runs locally on parquet and on CAI |
| **7 Hardening** | anomaly + forecast models, CI jobs for subledger (both suites on every PR), `platform_ctl.py --project subledger` + Cursor rule update, `docs/SUBLEDGER_RUNBOOK.md`, optional Databricks export of gold | CI green, runbook demo done end to end |

### Rulings R1–R6 (Phase 0 review, 2026-12-02). Record each as a numbered Decision in SUBLEDGER_PLAN.md

- **R1 — Rolling out the export change.** Agreed: any change to the `spend_event` rules in
  `config/export.yaml` changes `rules_hash`, which forces a ~31.5M-row resync and blocks
  `push_databricks` until `spend.start_batch` is set and the Databricks pipeline is fully refreshed.
  Phase 0 is local only. The cluster rollout is **one scheduled step in Phase 4, with my approval**:
  1. deploy;
  2. Spend silver full refresh;
  3. resync export batch;
  4. set `start_batch`;
  5. Databricks full refresh;
  6. verify that row counts equal the manifests.
  
  Write this as a checklist in `docs/SUBLEDGER_PLAN.md`.
- **R2 — Branch, not main.** `cai/jobs/sync_code.py` resets the CAI project to `origin/main`, and
  the CDE repository syncs from it, so main is effectively a deploy. All sub-ledger work goes on the
  branch `feature/subledger`. Local commits are fine. Pushing that branch is fine *after* you
  confirm that `.github/workflows/ci.yml` runs no deploy or CAI trigger for non-main branches; if it
  does, ask first. Merging to main happens only with the Phase 4 rollout.
- **R3 — On-us P2P.** Agreed that on-us = payee handle `@dbnk` (vpa_registry has no P2P payees,
  because the generator invents them). But don't leave the other side in clearing: that would stop
  GL 2390 netting to zero and make DQ check 4 meaningless. Instead **assign a payee account
  deterministically**: `hash(seed, payee_vpa)` over the bank's deposit accounts (SA/SALARY/CA/NRE,
  status ACTIVE, `opened_on ≤ txn_date`, excluding the payer's own accounts), ordered by account_id.
  Rules:
  - the same VPA always maps to the same account once assigned;
  - persist the mapping in `subl_ref.onus_vpa_account` (first assignment wins) so it stays
    prefix-stable as new accounts open;
  - the payee's credit leg is a journal line on that account, so it shows up in their balance and
    statement.
- **R4 — Net banking has no account_id.** Agreed: map each NB event to the customer's primary
  deposit account, meaning the earliest `opened_on` among accounts with `opened_on ≤ txn_date`,
  ties broken by account_id. Silver stays unchanged. Count events that have no eligible account;
  they go to suspense 2900 and DQ reports them (expected 0).
- **R5 — Card network and issued_on.** Don't add a fourth silver column. Read
  `bronze.card_master` read-only and pinned, as in the source contract above, for network and
  issued_on. This keeps the Spend change at three columns, and card_master is master data that
  Spend never modelled in silver.
- **R6 — Credit-card accounts.** Also confirmed: the primary deposit account can be SA or NRE.
  Credit-card spend still goes to `card_account_id`, never to that deposit account. The card
  payment leg debits the same primary deposit account.

### Rulings R7–R11 (Phase 1 review, 2026-12-02). Recorded as Decisions 26–30 in SUBLEDGER_PLAN.md

- **R7 — atm_id (1A).** atm_id comes from `bronze.atm_txn`, read-only, pinned in
  `subl_ref.source_snapshot` like card_master. Dedupe it with build_silver's `dedupe()` (import
  it, don't copy it). Join on `event_id = txn_id`. `atm_txn (txn_id, card_hash, atm_id, amount,
  txn_ts)` is in `test_contract.py`. DQ: every ATM event resolves to exactly one atm_id (count of
  unresolved events = 0, critical).
- **R8 — Check 5 before settlement (2A, modified).** *Superseded in Phase 3 by R13 (the
  settlement form below); kept for the record.* Build check 5 now, against an independent
  source so it isn't true by definition. Until settlement exists, each clearing GL's cumulative
  balance per day must equal the cumulative sum of the matching spend_event amounts (plus
  generated legs) by channel, computed straight from `silver.spend_event` and `generated_leg`,
  not from journal_line. Severity for now: "critical-provisional". In Phase 3 it becomes
  balance = open settlement items, with the sum of injected open breaks from break_truth as the
  tolerance. Log which form ran.
- **R9 — Dense daily balances (3A).** One row per account per day, from each account's
  opened_on (no rows before it), partitioned by month, written with MERGE on
  `(account_id, balance_date)`. Record the local row counts and the expected cluster counts
  (about 10x; estimated from the full book as accounts × days) in PROJECT_LOG, to size Phase 4
  compute before the rollout.
- **R10 — Branches per leg (4A, refined).**
  - Each GL-side line takes the branch of the customer line it pairs with in the posting rule.
    On-us P2P across branches books 2390 in the payer's branch and in the payee's branch.
    Bank-wide, 2390 nets to zero (check 4, unchanged); per branch, the 2390 balance is the
    inter-branch position: report it, don't fail on it.
  - Interest accrual is per account, so it takes the account's branch (branch P&L), not HO.
  - ATM cash (1300) takes a custodian branch per atm_id: the lowest branch_code in the ATM's
    city from atm_location, mapped deterministically and stored in `subl_ref.atm_custodian`;
    HO only if the city has no branch.
  - Only journals with no customer side and no ATM go to HO. Report HO line counts by event_type.
  - New DQ check: each branch's trial balance nets to zero every day (critical).
- **R11 — Overdraft rate (5A + realism).** The rate is the share of account-months (months the
  account was open) with at least one negative closing balance, from `account_balance_daily`.
  - First recompute Phase 1's 1.89% with this definition and report both numbers. If the new
    number falls outside 1–4%, recalibrate the opening-balance and credit model in
    `config/subledger.yaml`, log the change, and do not touch the tolerance.
  - Realism: an Indian CBS declines an SA/SALARY/NRE debit with insufficient funds; only CA (and
    charges such as fees or GST) can genuinely push a balance negative. Keep the flag but name it
    `insufficient_funds_flag` for SA/SALARY/NRE and `overdrawn_flag` for CA, and report them
    separately by product. Open item for Phase 3: turning insufficient-funds debits into
    declined or reversed events (with their reversal entries) is a candidate source of realistic
    reversal breaks. Not built now.
- **Phase 2 done-when:** all 7 hard checks plus the branch trial-balance check pass locally, both
  overdraft numbers are reported, the rerun and prefix-stability checks pass for
  account_balance_daily, card_account_balance_daily and trial_balance_daily, and all tests are
  green; then the PROJECT_LOG entry and a commit on feature/subledger.

### Rulings R12–R17 (Phase 2 review, 2026-12-02). Recorded as Decisions 31–36 in SUBLEDGER_PLAN.md

- **R12 — Settlement journals per batch (1A).** One settlement journal per file batch or cycle
  (batch_id).
  - Card network: Dr 2320 gross, Cr 1100 net, Cr 4100 interchange, all in the same journal.
  - Settlement lines with no ledger match (missing-in-ledger, duplicates) are still inside the
    batch total, so they show in the clearing balance. Intended: that is the break.
  - settlement_line keeps line-level detail and carries batch_id, so a settlement journal
    drills down to its lines and then to recon_match.
- **R13 — Check 5, settlement form (2A).** Clearing balance = open ledger items − open
  settlement items, computed from recon outputs; no truth is read. Replaces R8's Phase 3 form
  (R8 marked superseded, not deleted). The comparison with break_truth goes only in the
  evaluation report. Decision 20 (truth isolation) is unchanged.
- **R14 — Pending vs break (3A, modified).** A 3-day grace would keep timing breaks (T+2/T+3)
  out of the queue. Instead:
  - each file has an expected settlement lag in config: UPI the next cycle (same day); card,
    ATM and BBPS T+1; NEFT the next batch;
  - "pending" = still before its expected settlement time; "break" = past it and unmatched;
  - break_queue ageing buckets: 0–1, 2–3, 4–7, 8–30, 30+ days;
  - report "breaks auto-closed by a later file" (timing breaks matched once they settled) as a
    metric; short ageing is the signal triage uses in Phase 5;
  - report pending items separately, by file, as of the as_of date.
- **R15 — Reversal and chargeback legs (4A).** They go to generated_leg (UPI_REVERSAL,
  CHARGEBACK_*) with truth rows in break_truth.
  - Each leg carries orig_event_id.
  - Check 3 counts only original postings. Reversal and chargeback legs are checked separately:
    each points to exactly one posted original, and no original is reversed more than once
    (critical).
  - Chargebacks are card-only: the customer is credited on the chargeback date, and the network
    recovery line comes in a later card settlement batch.
  - Re-report the overdraft / insufficient-funds rates by product before and after reversals.
- **R16 — Insufficient-funds reversals deferred (5A).** Reversals are drawn deterministically at
  0.5% of UPI outward events. The two-pass design is an open item in the plan.
- **R17 — Prefix stability and retention (6A + retention).**
  - Prefix-stable: the stl_* files, settlement_line, settlement journals, break_truth, and the
    reversal and chargeback legs.
  - recon_match, break_queue and match_candidate are snapshots partitioned by as_of, and
    deterministic: the same as_of always produces the same output.
  - `recon.retain_as_of_days` (default 35): older as_of partitions are dropped by the job (on
    the cluster, followed by Iceberg expire_snapshots). Locally, report the size per as_of
    partition to size Phase 4.
- **Evaluation report** (reads break_truth; the only module allowed to):
  1. rules-only close rate, by count and by amount, overall and per break type and file;
  2. rules precision: false matches vs truth, per tier R1–R4 (R3 is the likeliest to give false
     positives; report it plainly);
  3. recall per break type, and how many still sit in break_queue by ageing bucket;
  4. coverage of the candidate set: the share of open truth items whose true counterpart is in
     the top-k (the ceiling for the Phase 5 model), with the k used.
- **Close-rate guard** (triggers review, not a target): if the rules close more than 95% of
  injected breaks, or fewer than 50%, stop and report before committing. Do not tune break
  difficulty or rates in either case.
- **Phase 3 done-when:** all checks pass, including check 5 in its settlement form, the
  branch trial-balance check and the reversal-integrity check; the evaluation report has all
  four sections; rerun and prefix-stability checks pass on the prefix-stable tables; same-as_of
  determinism passes on the snapshot tables; tests are green; then the PROJECT_LOG entry and a
  commit on feature/subledger.

### Rulings R18–R22 (Phase 3 review, 2026-12-02). Recorded as Decisions 38–42 in SUBLEDGER_PLAN.md

Phase 3.1 is a short fix-up session: local only, no push, stop at the commit. Phase 4 (cluster)
stays deferred; Phases 5 and 6 run locally first.

- **R18 — Rules tiers close to 100% precise.** 99.5% is the model's target, not the rules'.
  - Tighten R3: the match must be unique in both directions (the ledger item has exactly one
    candidate and the settlement item has exactly one candidate), on the same day, within the
    same file and cycle or batch. Whatever R3 can no longer auto-match goes to match_candidate
    for the model.
  - Report R3's precision and the overall close rate before and after. Target: zero false
    matches across R1–R4.
  - If R3 can't get there without collapsing its recall, report that and propose making R3
    "suggest only" instead of guessing.
- **R19 — Simulated operations team** (generator side, new job generate_ops_actions,
  prefix-stable). Each break past its expected settlement time is worked by a simulated
  reconciliation team, deterministic per item. All parameters go in config:
  - most breaks are resolved within 1–10 days, with a lag distribution per break type;
  - resolution types: confirm a match (with pair ids), reject a candidate, adjustment journal
    (an amount difference goes to fee income or charges, or to suspense if it can't be
    explained), raise a chargeback or retrieval request, or a write-off below a small
    threshold (the threshold is in config);
  - items still unresolved after 30 days are moved by a dated "aged-item transfer" journal
    from the clearing GL to 2900 Suspense, with item-level references kept;
  - an ops error rate of about 0.5% (wrong confirmations) is in config, so the labels are
    realistic and not identical to the truth.
  - Write subl_gold.ops_resolution with these decisions, and post their journals through the
    normal posting rules. ops_resolution is generated from break_truth, so it is generator
    output, like the settlement files.
- **R20 — Training labels come only from ops_resolution, never from break_truth.** The
  truth-isolation test is updated: training and feature modules may read ops_resolution and
  must still never read break_truth. Evaluation reads break_truth only.
- **R21 — Check 5 and suspense.** Clearing balance = open ledger items − open settlement
  items, not counting items transferred to suspense. New check (critical): the 2900 balance
  equals the sum of open transferred items, by age bucket. break_queue now ages over a
  realistic range. Report the new ageing profile and the suspense ageing (0–30, 31–90, 90+).
- **R22 — Size the recon snapshots.** recon.retain_as_of keeps the last 7 daily as_of dates
  plus month-end dates (instead of 35 days). R1 exact matches don't change between dates, so
  they are stored once in a prefix-stable recon_match_exact table; only R2–R4 and model (and
  ops) matches are stored per as_of. Re-estimate the cluster size and report it.
- **Card files.** Diagnose why the card files close at 76% (interchange netting? batch
  one-to-many? chargebacks?). Report the cause and a proposed rule fix; apply it only if it
  keeps precision at 100%.
- **Phase 3.1 done-when:** R1–R4 make zero false matches (or the R3 "suggest only" proposal is
  reported); all checks pass, including the new suspense check; ageing and suspense profiles
  are reported; ops_resolution is prefix-stable; truth isolation still holds; tests are green;
  then a PROJECT_LOG entry and a commit. Stop.

### Rulings R23–R29 (Phase 3.1 review, 2026-12-02). Recorded as Decisions 43–49 in SUBLEDGER_PLAN.md

Phase 5 (ML) runs locally only: nothing touches CAI (no `setup_cai.py` change, no project, no
deployment), no push, stop at the commit. Decision 21 (atm_id from bronze.atm_txn) was ruled as
R7 and is closed. Posting anomaly and cash forecast stay in Phase 7.

- **R28 Aged suspense (step 0).** First, in the evaluation report only, the 2900 items by break
  type and age (from break_truth). Then, in generate_ops_actions (prefix-stable, parameters in
  config), items in suspense are resolved by break type before they pass 90 days:
  missing-in-settlement → a claim is raised, then recovered or written off; a deemed or
  timed-out reversal → customer credit or recovery; amounts under the write-off threshold →
  write-off to 5300. Anything left is flagged as escalated: it stays in 2900 with an escalation
  date. Every resolution posts through the posting rules. Report the suspense ageing before and
  after; the suspense check must still pass. Target: a small 90+ bucket of escalated items only,
  without tuning break rates.
- **R23 Match model.** Purpose: close residual breaks automatically before the ops team does.
  Evaluated against the fixed record of what ops did: model matches never change
  generate_ops_actions or ops_resolution (no feedback loop).
  - Point-in-time: each open item is scored as of the day it first became a break, with
    features from data available on that day only. A test fails if any feature reads
    ops_resolution or settlement rows dated after the scoring date.
  - Labels from ops_resolution only: positive = a pair ops confirmed; negative = a candidate ops
    rejected, or another candidate of an item ops matched to a different counterpart. Items moved
    to suspense or still open are unlabelled and excluded, not negatives.
  - Split by time: train / validate / test on consecutive windows of break dates.
  - Model: sklearn HistGradientBoostingClassifier. R3 suggestions stay a feature (rank-1 flag),
    not an override.
  - Threshold chosen on the validation set: precision against ops labels ≥ 99.7%.
- **R24 Gate** (test window; the evaluation code reads break_truth):
  - model precision vs truth ≥ 99.5%, reported with the Wilson 95% lower bound and the count of
    false matches;
  - combined precision of rules plus model ≥ 99.5%;
  - automation value: the share of the ops team's manual confirmations the model would have made
    first, and the median days-to-close saved, both > 0;
  - reported alongside: candidate coverage (the ceiling), recall per break type and per file.
  - Fewer than 1,000 positives in the test window: say so and widen it rather than gate on noise.
    A FAIL keeps the previous champion. Thresholds are not loosened.
- **R25 Matched with exception.** A model match with an amount difference becomes "matched with
  exception" with a proposed adjustment (GL and amount). It is never posted automatically; it
  goes to an approval list in break_queue.
- **R26 Break triage.** Rule-based, from the match outcome, ageing and candidate patterns; its
  action labels line up with R28's resolutions (claim, write-off, customer credit, escalate,
  match). Macro F1 measured against break_truth; a classifier trained on ops_resolution only if
  macro F1 < 0.85.
- **R27 Tracking and registry.** MLflow with a local file store, experiment "subledger"; gate
  logic reused from spend/gate.py; registry on the local backend, like spend/registry.py.
  subl_gold.subl_model_run records each run with its PASS/FAIL detail.
- **R29 Endpoint.** cai/subledger/model/predict.py with three actions: `match` (score a pair, or
  the top-k for an open item, with the threshold decision), `classify_break` (triage label and
  suggested action), `explain_balance` (opening balance + journal lines + source events + ops
  adjustments, for an account on a date). A local contract test covers all three, like
  cai/model/test_endpoint.py.
- **Phase 5 done-when:** step 0's suspense profile is reported and the checks pass; the gate
  decision is logged with real numbers (precision against ops labels and against truth, the
  Wilson lower bound, the automation value); the point-in-time and truth-isolation tests pass;
  predict.py answers all three actions locally; the full suite is green; verify passes. Then a
  PROJECT_LOG entry and a commit on feature/subledger. Stop.

### Rulings R30–R33 (Phase 5 review, 2026-12-03). Recorded as Decisions 50–53 in SUBLEDGER_PLAN.md

Phase 5 is committed as it stands; its gate is recorded as "PASS on point estimate, Wilson LB
0.990 < 0.995; automation 0.8%: under review in 5.1". Phase 5.1 is a fix-up with the same rules:
local only, no push, stop at the commit.

- **R30 Operating point** (supersedes R23's 99.7% threshold rule). Label noise (about 0.56% wrong
  confirmations) makes precision against ops labels understate the true precision, so a 99.7%
  target against ops labels forces the threshold far too high.
  - The evaluation report plots the precision-recall curve on the validation window against both
    ops_resolution and break_truth, and reports the measured gap between the two.
  - Two bands:
    - AUTO_MATCH: the threshold where precision against ops labels is at least (0.995 − the
      measured noise gap), as long as validation precision against truth is ≥ 0.995 and its
      Wilson LB ≥ 0.995.
    - SUGGEST: below AUTO_MATCH, down to the threshold where precision against truth is at least
      0.97. Shown for one-click approval, with maker-checker; never posted automatically.
  - Choosing the threshold reads break_truth, so it lives in evaluation code. The chosen
    thresholds go to config / model metadata. Training code still never reads break_truth.
- **R31 Gate** (test window):
  - AUTO_MATCH precision against truth ≥ 0.995, with Wilson LB ≥ 0.995 (too few matches for that:
    report it; the window is not widened to pass);
  - combined precision of rules plus model ≥ 0.995;
  - automation value per band: the share of manual ops confirmations auto-matched, the share
    that become one-click, and the median days saved for each;
  - recall per break type and file; candidate coverage.
  - The Phase 5 and 5.1 operating points are reported side by side. No threshold is loosened.
- **R32 Score stage determinism.** The score output for an as_of depends only on the inputs as of
  that date, never on earlier score runs. Approvals and model matches are partitioned by as_of and
  overwritten in full. The recon for an as_of never reads model matches from a run for the same or
  a later as_of. verify's same-as_of check covers the score stage tables, and a test scores,
  rescores and compares row for row. The origin of Phase 5's 28 stale approvals is explained and
  their removal confirmed.
- **R33 Resolutions for aged suspense**, in generate_ops_actions with parameters in config:
  - DUPLICATE: a claim with the network or NPCI, then recovered (lag in config); a small share is
    rejected and written off.
  - MISSING_IN_LEDGER: the missing entry is posted with its original value date to the customer
    account. An outward debit the bank cannot recover from the customer is written off as an
    operational loss (new GL 5400).
  - AMOUNT_MISMATCH partial: the explained difference is booked as a fee or charge adjustment; the
    unexplained difference is claimed from the network.
  - Every resolution posts through the posting rules; ESCALATE is only for what is left. Suspense
    ageing is reported before and after; the target is a 90+ bucket shrunk to a small escalated
    tail. Break rates and difficulty stay unchanged.
- Also reported: triage macro F1 against truth and why 323 of the 1,998 open breaks got no triage
  label; why ESCALATE was 49% of triage (after R33 it should mostly move to CLAIM or
  CUSTOMER_CREDIT).
- **Phase 5.1 done-when:** R30–R33 applied and reported with real numbers; verify passes,
  including the score stage; all checks and tests are green; then a PROJECT_LOG entry and a
  commit. Stop.

### Rulings R34–R35 (Phase 5.1 acceptance, 2026-12-03). Recorded as Decisions 54–55 in SUBLEDGER_PLAN.md

Phase 5.1 is accepted (verify 40/40, gate PASS).

- **R34 Release.** AUTO_MATCH is released. SUGGEST is not released: its band precision on the
  test window was 0.762 against a 0.97 target. Until Phase 5.2, predict.py and the break-queue
  view show SUGGEST candidates as REVIEW_RANKED: a ranked list for review, with no one-click
  approval. Phase 5.2 scope: allow each settlement line only one match across all items (global
  assignment); add settlement-lag and competing-candidate features; target the TIMING false
  matches. 5.2 runs on CAI after the cluster cutover.
  - Phase 5.2 scope as of 2026-12-07 (after the first cluster gate, 6-month lookback: SUGGEST 752
    matches at precision 0.654, 179 of its 260 false pairs on TIMING breaks; triage macro F1 0.837):
    1. Suppress SUGGEST for a break younger than its file's maximum settlement lag (its true
       line may not have arrived yet); triage labels such a break "awaiting settlement" instead
       of offering a candidate.
    2. The triage classifier on ops_resolution (R26), now due: rules-based triage F1 0.837 < 0.85.
    3. The earlier items: global one-to-one assignment (each settlement line matched once across
       all items), settlement-lag and competing-candidate features, the TIMING false matches.
- **R35 Laptop scope.** The laptop is for unit tests and a smoke run only.
  scripts/run_subl_local.py gets `--sample` (default 0.10 of customers, deterministic by cif
  hash). verify splits into `verify --smoke` (the sample, a few minutes, run after each fix) and
  `verify --full` (once before a commit, and from now on mostly on the cluster).

### Rulings R36–R39 (Phase 4a, cluster readiness, 2026-12-04). Recorded as Decisions 56–60 in SUBLEDGER_PLAN.md

- **R36 Snapshot retention.** Spend has never expired a snapshot (47 per table, 65 days). That is
  good for pinning but unbounded. The sub-ledger assumes a pinned Spend snapshot survives at least
  7 days. If Spend ever adds expire_snapshots, its retention must be at least 7 days. The
  sub-ledger DAG gets a pre-flight check that fails fast, with a clear message, when a pinned
  snapshot no longer exists. Spend's tables are not changed.
- **R37 Keys.** Spend's Model API key and API v2 key are the same value. Not blocking. The
  rsingh-subledger CAI project gets its own keys in 5b, so either project can rotate alone.
- **R38 R1 size.** R1 is small: a resync of about 6.8 GB, a 3.8 min push and a 4.4 min Databricks
  full refresh. The runbook carries these figures and checks the Databricks Volume's free space
  before the resync (Free Edition).
- **R39 Schedule.** The sub-ledger DAG waits on a snapshot sensor (Spend silver for run_date
  exists and its DQ passed) and does not start before 01:00 UTC (06:30 IST): after Collections
  (00:30 UTC, about 21 min) and well before CASA (06:00 UTC on the 1st). Size the jobs to finish
  within 01:00–04:00 UTC, with headroom (at most 50% of the window at 10.1x). If they cannot fit
  in 90 minutes, report the bottleneck stage rather than propose another slot.
- **R40 Stage order.** legs → settlement → ops → journal → balances ∥ gl → reconcile →
  match-candidates → dq. generate_settlement and generate_ops_actions create legs (settlement and
  OPS_*) that build_journal must post, so the journal cannot come before them. The DAG, the
  manual runs and the session files follow this order.
- **R41 R2 makes zero false matches at full volume** (R18 applies at every scale). At 11x
  volume R2's truncated-reference step made 40 false matches. Tighten the rule, for example a
  longer minimum prefix; the same file and the same cycle or batch; amount within 0.01;
  uniqueness in both directions within +/-1 day. Tune the rule, never the break rates; measure
  against break_truth on the cluster book. If R2 cannot reach 0 false matches without collapsing
  its recall, the truncated-reference step becomes suggest-only (like R3), with its recall
  reported before and after.
- **R42 Ops generator: one role per line.** generate_ops_actions never gives the same settlement
  line or ledger item two roles (for example a CONFIRM_MATCH target and a DUPLICATE copy). It
  tracks the lines already assigned while generating, so the choice stays deterministic. A test
  fails if any line or item has two roles.
- **R43 Suspense lifecycle.** When an item moved to 2900 is later closed by a match (rules, model
  or ops): post a TRANSFER_BACK journal from 2900 to the clearing GL, dated on the match date;
  void the ops actions on that item dated after the match (claims, recoveries, write-offs) and
  post no journals for them; ops actions dated before the match stay. The earliest closing event
  wins, deterministically. Check 5 and the suspense check stay unchanged. A test builds this case
  (transferred, then matched) and requires both checks to pass.
- **Check 5 on the first cluster run, and the freeze before the first scheduled run.** Check 5
  failed on 2320 (+2,392.71) and 2340 (-5,200.00): three team transfer lines left on the clearing
  GL after R2 or another team action closed the transferred item (R41-R43 fix the causes; check 5
  is not changed). No code change and no repository sync of `rsingh-spend-anl-subl-pipeline`
  before the 01:00 UTC run of 2026-12-05: that run, on the code of the 2026-12-04 manual build,
  is the clean prefix-stability test. Its dq is expected to fail on check 5 only, on 2320 and
  2340 by the same three lines; any other failure is a NO-GO. R41-R43 are implemented on
  2026-12-05 in `docs/sessions/PHASE4C_SESSION.md`.
- **Write modes (B3).** Test both Iceberg MERGE modes on the cluster (MERGE from CDE, read from
  Impala, maintenance, read again) and pick the default per table with evidence.

### Ruling R44 (Phase 5b, 2026-12-06). Recorded as Decision 64 in SUBLEDGER_PLAN.md

- **R44 Training and scoring sets are built in CDE; the CAI jobs are pandas only.** The first
  CAI feature engineering run on the cluster book (Spark on CAI, every candidate pair collected
  onto the driver) failed twice at ~20 min. That design does not scale with the book.
  - A new CDE stage, build-training-set, runs after match-candidates (R40 order: ... →
    match-candidates → build-training-set → dq). It builds the point-in-time candidates and
    features of subledger/features.py, attaches the team's labels (ops_resolution), splits the
    break dates into train / validate / test windows (match_model.split, from per-day counts),
    and writes:
    - subl_gold.match_training_set: the labelled pairs of the train window (training reads only
      these), and every candidate pair of the validate and test windows' breaks, labelled or not
      (evaluation decides one-to-one over all of them, as Phase 5.1 did, so its KPIs stay
      comparable), plus one row per test-window break for triage and coverage;
    - subl_gold.match_scoring_set: the candidates of the as_of breaks with their features,
      scored as of as_of, plus one row per break for triage.
    Both carry each side's raw external reference, which evaluation's clean-pair rule needs. No
    answer key is read (ground rule 6): the labels are the team's record only.
  - The CAI jobs read these tables through Impala into pandas; no Spark on CAI. Training and
    evaluation read match_training_set; evaluation reads the answer key through Impala, joined
    server-side to the ledger items. Scoring reads match_scoring_set and writes model_match and
    break_triage back to gold. CAI's feature engineering job is retired.
  - Tests: the point-in-time test and the truth-isolation test still pass; the new path's
    features equal the old path's on the sample book, and evaluation's KPIs from the new path
    equal the Spark path's.
  - Retention, as in R22: match_training_set and match_scoring_set keep the last 7 as_of dates
    plus every month-end; older partitions are dropped by the run that writes a new as_of
    (Iceberg expire_snapshots then frees the files).

### Ruling R45 (Phase 5b, 2026-12-07). Recorded as Decision 65 in SUBLEDGER_PLAN.md

- **R45 The training set is built incrementally, in month chunks, from a bounded history.**
  R44's one-shot build failed four times on the cluster book (CDE runs 1546-1549): every break
  since the start of the book in one Spark job, with lost executors taking their localCheckpoint
  blocks with them.
  - Blocking: build-training-set keeps match-candidates' blocking (same GL and sign with amounts
    within one log-bucket and txn dates within the window, or the same normalised reference, or
    the same batch and counterparty), plus the point-in-time test that the candidate is open on
    the break's day. Counted in Impala on the cluster book, as_of 2026-12-05
    (`scripts/subl_blocking_counts.py`): the amount block gives 723M pairs over 1.23M breaks of
    20 months (ledger breaks median 195 / p99 821 / max 1,037 per break; settlement breaks
    1,048 / 8,043 / 9,000); reference 0.2M, batch 3.4M. One night of match-candidates gives the
    same shape per item (ledger 136 / 729 / 953, settlement lines 202 / 6,854 / 8,536; 8.9M amount
    pairs). The blocking is not the cause; the volume is: 30-45M amount pairs per break month.
  - History: training.lookback_months (default 6) bounds it. The training rows are the breaks
    from the first day of the month lookback_months before as_of's month up to as_of.
  - match_training_set holds the point-in-time rows only: every candidate of every break with its
    features and both sides' raw references, no label. Partitioned by break_month (yyyy-MM of the
    score date), merge key (break_month, row_id). A row depends only on data dated on or before
    its score date, so it is written once:
    - backfill: `--break-month YYYY-MM`, one month per CDE run, overwrites that month's rows;
      a failure costs one month;
    - nightly (incremental): the score dates after the table's latest, up to as_of, overwrite
      those dates' rows. A missed night is caught up by the next.
  - match_training_labelled is what training and evaluation read (R44's match_training_set,
    same columns): an as_of snapshot of the lookback's rows with the team's labels as of as_of,
    the train / validate / test windows, the train window's labelled pairs only, and the test
    window's BREAK rows. It is rebuilt each night from match_training_set (no blocking).
    Retention as R22.
  - match_scoring_set: unchanged (the as_of breaks, score date as_of).
  - No localCheckpoint: an intermediate that must survive a lost executor is written to a gold
    scratch table (`tmp_trainset_*`, dropped at the end of the run).
  - Tests: a chunked backfill plus incremental nights equals the one-shot build on the sample
    book, row hash for row hash; the point-in-time and truth-isolation tests still pass. The gate
    is reported locally with the 6-month lookback against the full history.
  - Gate at 6 months (2026-12-07): judged on the cluster book, not the sample book. The sample
    book cannot carry the zero-false Wilson bound at 6 months: the windows are cut from the
    lookback, and validation has at most 715 matches at truth precision 0.995 against the 765 a
    Wilson lower bound of 0.995 needs, so AUTO_MATCH gets no threshold. That FAIL is a sample-size
    limit, logged as such; with the full history (17 months) the same code reproduces Phase 5.1's
    KPIs exactly. The cluster book has ~11x the matches per month. If the cluster gate fails at
    6 months, the lookback goes to 9 (3 more backfill months), on approval.

### Ruling R46 (Phase 5b, 2026-12-08). Recorded as Decision 66 in SUBLEDGER_PLAN.md

- **R46 The sub-ledger trains and serves under the CAI runtime's own packages.** subledger-scorer
  deployment 3385588e failed: the v1 champion was pickled under numpy 2.4.6 from the project's
  `~/.local` (installed by Spend's requirements.txt), and the model build's engine has the
  runtime's numpy 1.26.4, which cannot load a numpy-2 pickle.
  - `ci/cai_runtime_constraints.txt` pins every package runtime 2026.08.1-b5 ships. It is the
    image's pip freeze, generated by `ci/gen_runtime_constraints.py`, never hand-written.
  - Every pip install in rsingh-subledger uses it: subl-sync-code (project env `PIP_CONSTRAINT`,
    `SYNC_REQUIREMENTS=requirements-subledger.txt`) and the model build (`cdsw-build.sh`). pip adds
    only what the runtime lacks; the set is in `ci/subledger_resolved.txt` (scikit-learn, scipy,
    pyarrow, joblib, threadpoolctl, narwhals), and a test proves it changes no runtime package.
  - subl-sync-code first removes the user-site copies of runtime packages (`ci/runtime_constraints.py
    clean`), then installs, then verifies; every sub-ledger CAI job checks the same before it runs.
  - The champion records the training engine's package versions (MLflow param `packages`), the
    bundle carries them, the build installs the non-runtime ones at those versions and refuses a
    clash with a runtime pin. The scorer refuses a champion whose numpy major differs from the
    serving engine's, before unpickling.
  - Spend's project, requirements.txt and build are unchanged.

### Ruling R47 (Phase 5b, 2026-12-08). Recorded as Decision 67 in SUBLEDGER_PLAN.md

- **R47 The sub-ledger's CAI jobs run in Second Resource Group.** The default resource group's nodes
  stall (60 min in ENGINE_SCHEDULING at ~5% quota); Second Resource Group schedules in seconds. Ravi
  moved the jobs on 2026-12-08, deliberately, to get past the scheduling stalls; `ci/cai_profiles.py`
  now carries each job's size and `resource_group_id`, matching the cluster:
  - subl-sync-code, subl-model-training, subl-score-breaks, subl-deploy-scorer and
    subl-register-champion: 4 vCPU / 8 GB in Second Resource Group (id 3, m5.8xlarge, autoscale 4-8);
  - subl-model-evaluation: 2 vCPU / 24 GB in the default group (id 0); moved to Second Resource Group
    at the same size on 2026-12-09, Ravi's go (its nodes have 32 vCPU / 128 GiB);
  - the subledger-scorer model and its deployment: the default group (0), 2 vCPU / 8 GB.
  `setup_cai --profile subledger` checks a job's group only when the profile names one, and moves a job
  back to it. Moving the evaluation job or the scorer deployment is Ravi's decision. Spend's jobs stay
  on the default group; their stalls are logged and moving them is Ravi's decision.
- The nightly cai_deploy builds only a new champion: when the deployment's environment already names
  the registered version, it logs "champion unchanged, no deploy" and succeeds, without a restart. The
  replica keeps the as_of it loaded; `SUBL_DEPLOY_RESTART=1` restarts it onto the newest as_of
  (superseded by R48: the replica now follows the as_of itself).

### Ruling R48 (Phase 5b, 2026-12-09). Recorded as Decision 68 in SUBLEDGER_PLAN.md

- **R48 Endpoint data freshness.** On 2026-12-09 the live scorer still answered for as_of 2026-12-06
  while the night's run had published 2026-12-07: with deploys only on a new champion (R47), a replica
  served the as_of it loaded at start-up for as long as the champion stayed the same.
  - The scorer re-reads the latest dq-passed as_of at most every `endpoint.refresh_ttl_s` seconds
    (default 600; `SUBL_ENDPOINT_REFRESH_TTL_S`), checked on the next request. The latest dq-passed
    as_of is the latest as_of in `subl_ref.source_snapshot` whose run's latest dq run (in
    `subl_ref.dq_results`) passed every blocking check (critical and critical-provisional).
  - It switches to a newer as_of in-process, only when `match_scoring_set` has rows for it: every table
    is re-pinned to its current snapshot, and the model stays loaded (no restart, no rebuild).
  - A failed refresh (a query error, or no scoring rows for the new as_of) keeps the current as_of and
    logs the reason; the next check is one TTL later.
  - Every answer's runtime block carries the as_of it used (`runtime.as_of`), and the live contract test
    checks it equals the latest dq-passed as_of.
  - Unit tests: a switch to a newer as_of, a failed refresh, and the TTL.
  - `SUBL_DEPLOY_RESTART=1` stays available but is no longer needed for freshness.
  - **Amended 2026-12-09 (Ravi), after the first R48 build's deployment failed at start-up:** start-up
    never queries Impala. The replica loads the model and serves the as_of the bundle records
    (`serving_as_of`, the latest dq-passed as_of subl-deploy-scorer read before the build), else the
    champion's gate as_of. The first refresh runs in a background thread after start-up, then every TTL
    (no request triggers one). A refresh opens its own Impala connection; the connect and each query are
    bounded (`endpoint.connect_timeout_s`, `endpoint.query_timeout_s`, 20 s each; impyla's HTTP transport
    connects lazily, so the first query's bound covers an unreachable host). A failed or timed-out refresh
    keeps the current as_of. Errors go to stdout and stderr as well as job_errors (an Impala failure cannot
    record itself through Impala). Unit tests: start-up with Impala unreachable serves within 5 s; the
    background refresh switches the as_of later; the timeout paths.
- **Deploy fallback on a stall (2026-12-09).** subl-deploy-scorer treats a new deployment still
  "deploying" with no healthy replica after 8 minutes as failed: it stops it and redeploys the last good
  build then, not at NEW_DEADLINE_S (25 min), which stays as the outer limit. The 8 minutes start when the
  deployment first reads "deploying" (the build does not count); `SUBL_DEPLOY_STALL_MIN` or `--stall-min`
  changes it. On 2026-12-08 deployment 7558182d stayed "deploying" for 94 min with its replica restarting.
- **R49 Reproducible retraining, and a row-order stability gate (2026-12-09, Ravi).** The ML demo
  notebook found that a retrain depends on the order of its rows: `HistGradientBoostingClassifier` bins
  each feature from a 200,000-row sample drawn by row position, and `train_models` read the train window
  from Impala with no ORDER BY. On the 2026-12-07 training set two fits on the same 600,818 rows chose
  AUTO_MATCH 0.877 and 0.873 and made 12 and 31 false test matches; the first passed the gate, the second
  failed it (Wilson lower bound 0.994).
  - **Deterministic input.** `train_models` and `evaluate_models` read `match_training_labelled` with
    ORDER BY pair_id, and the rows are sorted by pair_id in pandas before the fit (`match_model.fit`). A
    unit test fits the same rows in two different orders and requires identical predictions (maximum
    absolute difference 0).
  - **Stability check.** `evaluate_models` refits the model on the same training rows in 5 fixed
    permuted orders (seeds 1-5, permutations of the pair_id-sorted rows), chooses each run's operating
    point the same way on the validation window, and checks each on the test window. It reports per run
    the AUTO_MATCH threshold, matches, false matches, precision and Wilson lower bound, then the min /
    median / max across runs, and writes them to `subl_model_run`.
  - **Gate rule.** PASS needs the deterministic model to pass AND at least 4 of the 5 permuted runs to
    pass (`gate.stability_min_passes`). The check must not add more than about 10 minutes to
    subl-model-evaluation.
  - Retrain and gate once after the fix. A PASS registers a new champion (v3) and the night's cai_deploy
    deploys it (a deploy on a champion change, about 45 s of endpoint gap); a FAIL keeps v2 serving.
    Nothing is retuned either way.

### Volume notes

About 31.5M events give roughly 70–100M journal lines and about 120M account-day balances.
All heavy work (journal, balances, candidates, features) runs in CDE Spark. CAI reads only gold
feature tables and samples. Partition silver and gold by month. Prefer MERGE on
`(journal_id, line_no)`.

---

## Your task in this session: Phase 0 only

0. Create and switch to branch `feature/subledger` (R2). This spec is already at
   `docs/SUBLEDGER_SPEC.md`; commit it first, so it survives any context compaction.
1. Conventions and conflicts: **already done and ruled on (R1–R6)**. Don't repeat the review;
   apply the rulings.
2. Write `docs/SUBLEDGER_PLAN.md` from the plan above, adjusted to what you found. Record
   decisions as numbered "Decisions" the way PLAN.md does.
3. Add `config/subledger.yaml` (databases, tables, seed, rates, tolerances, gate thresholds),
   `config/gl_chart.yaml`, `config/posting_rules.yaml`.
4. Add `subledger/__init__.py`, `subledger/config.py` (same loader pattern as `spend/config.py`,
   `SUBL_` env prefix), `subledger/schema.py` (column lists and types for every subl table).
5. Change `cde/jobs/build_silver.py` to add `payee_vpa`, `card_hash`, `card_type` to
   `spend_event`, and update `config/export.yaml` in the same change. Update any Spend schema
   lists and tests that enumerate silver columns.
6. Tests in `tests/subledger/`:
   - `test_contract.py`: required spend_event columns and types.
   - `test_config.py`: posting rules balance by construction, every GL referenced exists in
     the chart, rates are within 0–1.
   - `test_truth_isolation.py`.
7. Rebuild silver locally from existing bronze parquet (no regeneration), run the full pytest
   suite, and run Spend's local `daily_run.py --backend parquet` to confirm its gate still passes.
8. Append the Phase 0 entry to `docs/PROJECT_LOG.md`, commit on `feature/subledger` (no push
   until the R2 check is reported), and stop.

Additions to the Phase 0 tables and config from the rulings: `subl_ref.onus_vpa_account` (R3), and
`card_master` in the contract test with its columns and types (R5). Also add a config key for the
on-us handle (`onus_handle: "@dbnk"`), because the generator could change it later.
