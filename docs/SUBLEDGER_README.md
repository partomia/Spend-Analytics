# Sub-ledger and settlement reconciliation

A retail **deposit and card sub-ledger with settlement reconciliation**, built as a second product on
the synthetic banking data of Spend Analytics.

Every Spend event (card, UPI, net banking, ATM) is posted to a customer account and a GL through
configured posting rules. The other entries a bank books (salary and inward transfers, interest,
fees, card statements and payments) are generated deterministically. Five settlement files arrive
from the outside world (NPCI UPI, card networks, the ATM switch, BBPS, NEFT inward) with injected
breaks. A rules engine and an ML match model reconcile them, a simulated reconciliation team works
the rest, and what is left is a break queue with ageing and suspense.

It shares Spend's lake prefix (`rsingh_spend_anl`) but writes only its own databases,
`rsingh_spend_anl_subl_{bronze,silver,gold,ref}`. It reads Spend's silver and reference tables
read-only, pinned to one Iceberg snapshot per run (`subl_ref.source_snapshot`). Spend is unchanged
apart from three additive silver columns (`payee_vpa`, `card_hash`, `card_type`) and keeps running
on its own schedule; a sub-ledger failure never affects it.

Synthetic data only: the generator also writes the answer keys (`break_truth`, `anomaly_truth`),
which only evaluation may read.

## Architecture

```mermaid
flowchart LR
  S[Spend silver<br/>spend_event, account, customer<br/>+ bronze card_master, atm_txn<br/>pinned snapshot] --> W

  subgraph CDE["CDE Spark: DAG subledger_pipeline, 01:00 UTC"]
    W[wait_spend_silver<br/>sensor] --> P[check_pins]
    P --> L[generate_legs]
    L --> ST[generate_settlement<br/>5 files + breaks]
    ST --> O[generate_ops_actions<br/>simulated team]
    O --> J[build_journal]
    J --> B[build_balances]
    J --> G[gl_rollup]
    B --> R[reconcile<br/>rules R1-R4]
    G --> R
    R --> M[match_candidates]
    M --> T[build_training_set<br/>incremental]
    T --> Q[dq_check<br/>30 results]
  end

  subgraph CAI["CAI project rsingh-subledger (non-blocking)"]
    Q --> CS[cai_sync]
    CS --> TR[training<br/>Sundays]
    TR --> EV[evaluation + gate<br/>registers on PASS]
    CS --> SC[cai_score<br/>model_match, break_triage]
    EV --> SC
    SC --> DP[cai_deploy<br/>only a new champion]
  end

  DP --> E[subledger-scorer<br/>match, classify_break,<br/>explain_balance]
```

**Schedule.** `subledger_pipeline` (CDE job `rsingh-spend-anl-subl-orchestration`) runs daily at
01:00 UTC (06:30 IST), after Spend's nightly run and Collections, before CXR and the MCC stream need
the quota (R39). A scheduled run processes as_of = run date - 2 days: the 01:00 run on D+2 processes
day D, whose silver Spend built at 21:00 on D+1. The sensor waits for Spend's `dq_silver` task for
that day.

- 16 tasks: the sensor, `check_pins`, nine build stages, `dq_check`, then four CAI tasks.
- One run at a time (`max_active_runs=1`); the run's limit is 3 hours. Recent full runs took about 55
  minutes (CDE runs 1570 and 1582: 55.2 and 54.7 min).
- The CDE stages and `dq_check` decide the run's state. A failed check fails the run.
- The four CAI tasks are **non-blocking**: a failure or a stall alerts (`SUBL_CAI_ALERT`) and skips
  the task, so the CDE result stands. They are off unless the Airflow Variable `SUBL_CAI_ENABLED` is
  `"true"` (set on 2026-12-08).
  - `cai_sync`: syncs the CAI project to `feature/subledger`.
  - `cai_retrain`: Sundays only (the full-rebuild night). Trains, then evaluates, gates and registers
    a passing model as the champion.
  - `cai_score`: scores the as_of's breaks with the champion.
  - `cai_deploy`: builds and deploys only when the champion changed.
- Settlement is written incrementally; Sunday's run rebuilds in full (`incremental` in
  `config/subledger.yaml`).

The match model, its training and its gate are described in [SUBLEDGER_MODEL.md](SUBLEDGER_MODEL.md).

## Tables by layer

All tables are Iceberg, defined in `subledger/schema.py` (columns, types, partitions, merge keys).
Names below are without the `rsingh_spend_anl_` prefix.

**`subl_ref`**: reference data, truth and run records

| Table | Contents |
|---|---|
| `gl_chart` | the GL chart (`config/gl_chart.yaml`), with the flags the DQ checks use |
| `posting_rules` | the posting rules (`config/posting_rules.yaml`), one per event type |
| `card_account` | one card account per credit card, with its primary deposit account, network, limit and statement day |
| `onus_vpa_account` | the deposit account each on-us UPI payee handle (`@dbnk`) maps to, fixed at first use |
| `atm_custodian` | the custodian branch of each ATM |
| `break_truth` | answer key: every injected break and its type (evaluation only) |
| `anomaly_truth` | answer key: injected posting anomalies (for the planned anomaly model) |
| `dq_results` | every DQ check and report result, per run |
| `source_snapshot` | the Spend snapshot ids each run read |
| `job_errors` | tracebacks of failed sub-ledger CAI jobs |

**`subl_bronze`**: generated inputs

| Table | Contents |
|---|---|
| `generated_leg` | the generated entries that are not Spend events: salary, inward transfers, interest, fees, card statements and payments, reversals, chargebacks, settlement and team legs |
| `stl_npci_upi` | NPCI UPI settlement file |
| `stl_card_network` | card network settlement file, per network |
| `stl_atm_switch` | ATM switch (off-us ATM) settlement file |
| `stl_bbps` | BBPS bill-payment settlement file |
| `stl_neft_inward` | NEFT inward settlement file |

**`subl_silver`**: the books

| Table | Contents |
|---|---|
| `journal_line` | every double-entry journal line, partitioned by month of posting date |
| `account_balance_daily` | end-of-day balance per deposit account and day |
| `card_account_balance_daily` | end-of-day balance per card account and day |
| `settlement_line` | the five settlement files in one shape |

**`subl_gold`**: reconciliation, model and reporting

| Table | Contents |
|---|---|
| `trial_balance_daily` | trial balance per GL, branch and day |
| `recon_match_exact` | exact rule (R1) matches, stored once |
| `recon_match` | rule matches R2-R4 per as_of snapshot |
| `break_queue` | open items per as_of: breaks, pending items and suspense, with ageing buckets |
| `ops_resolution` | the simulated reconciliation team's actions (confirmations, rejections, transfers, claims, write-offs); the model's labels |
| `match_candidate` | the night's top candidates per open break |
| `match_features` | the night's candidate features |
| `match_training_set` | point-in-time candidate rows for training, by break month (no labels) |
| `match_training_labelled` | the as_of snapshot that training and evaluation read: labels, train / validate / test windows |
| `match_scoring_set` | the as_of's breaks and candidates for nightly scoring |
| `model_match` | the champion's matches per as_of: MATCHED, APPROVAL (amount difference) or REVIEW_RANKED |
| `break_triage` | triage label per break three days after it opened |
| `subl_model_run` | one row per model evaluation: gate PASS / FAIL, KPIs, snapshot ids, library versions |
| `posting_anomaly_score` | reserved for the planned anomaly model (not built) |
| `cash_forecast` | reserved for the planned cash forecast (not built) |

## Two rules metrics

Two different numbers measure the matching rules. Keep the names apart:

- **Ledger lines closed by rules**: the share of the ledger lines due on the as_of that the matching
  rules (R1 exact, R2, R4) closed that day: closed / (closed + ledger breaks opened that day), from the
  recon outputs. About 97% (96.9% on 2026-12-07); the cockpit's Overview shows it.
- **Breaks closed by rules (evaluation)**: the share of the injected breaks that the rules closed,
  scored against the generator's ground truth (`break_truth`) in the evaluation / KPI report. About 87%
  (86.89% in the last cluster KPI report). No gold table stores it and the cockpit never reads
  `break_truth`, so the cockpit names it but shows no value.

## Data-quality checks

`dq_check` (`cde/jobs/subledger/dq_check_subl.py`, checks in `subledger/checks.py`) validates each run
with Great Expectations and appends every result to `subl_ref.dq_results`. A run reports **30
results**: 24 checks (23 critical, which fail the run, and 1 warning) and 6 informational reports.

The seven numbered checks are the accounting invariants:

| # | Check | What it proves |
|---|---|---|
| 1 | every journal balances; the trial balance nets to zero each day (bank-wide and per branch) | the books are double-entry: no line was posted without its other side |
| 2 | customer balances = the product's control GL, per product and day | the sub-ledger (accounts) and the general ledger agree |
| 3 | every Spend event is posted exactly once: count and amount by transaction date, no duplicates | nothing from the source was dropped or posted twice |
| 4 | inter-branch GL 2390 is zero at the end of every day, bank-wide | on-us transfers between branches net out |
| 5 | each clearing GL at as_of = open ledger items - open settlement items + matched differences (suspense aside) | the clearing balances are exactly explained by the reconciliation's open items |
| 6 | balances = opening + cumulative journal: every row's arithmetic and continuity, one row per day, 500 accounts recomputed from journal lines, the daily aggregate (deposit and card tables) | the balance tables are derived correctly from the journal |
| 7 | overdraft incidence (account-months with a negative balance) between 1% and 4% | the generated cash flows are realistic |

The other checks:

- suspense GL 2900 = the open items transferred to suspense, per age bucket and in total;
- every reversal or chargeback undoes exactly one posted original, and no original twice;
- every ATM event resolves to exactly one `atm_id`;
- lines posted to suspense because their party did not resolve (the warning; expected 0).

The reports (recorded, never failed): lines in the head-office branch by event type, inter-branch
positions per branch, overdraft by product, overdraft before reversals, pending items by file, and
the form of check 5.

## Reconciliation cockpit

A Streamlit application over the gold tables (CDW Impala, read-only) and `subledger-scorer`
(`app/subledger/`, Phase 6). The header shows the as_of displayed (default: the latest as_of whose run
passed every blocking dq check), its dq status and the serving model, e.g. `subledger-match v2`.

| Page | What it shows |
|---|---|
| Overview | ledger lines closed by rules (count and amount), AUTO_MATCH and SUGGEST counts, breaks by file and ageing, suspense (2900) ageing, a 30-as_of trend |
| Break queue | by default the items aged 0-30 days that have candidates, newest first ("All, oldest first" shows every item); filters by status, file, triage action, ageing and amount band; the top candidates of one break from the scorer (`match`) |
| Break detail | ledger and settlement sides, candidates, the triage label, the scorer's suggested action (`classify_break`) and the ops history |
| Trial balance | by GL, branch and product, the net-to-zero check per branch, drill from a GL line to its journal lines and the source event |
| Account explainer | `explain_balance` for an account and date: opening + journal lines = closing, with a tick when it ties |
| Geography | open breaks by city (map tiles from basemaps.cartocdn.com, else latitude and longitude axes) and ATM cash (GL 1300) |
| Data sources and lineage | the Spend snapshots the run pinned, the stages, gold tables, CAI jobs, model and endpoint as a graph |
| Model and data health | the champion and its gate, nightly stage outputs, dq results, the endpoint's runtime block, the app container's memory (cgroup files) |

AUTO_MATCH is shown as auto-closed, SUGGEST as REVIEW_RANKED (R34): there is no approval action. If the
scorer does not answer within 15 s, every page still renders from the gold tables and says "scorer
unavailable". Every read is filtered on its as_of or run date and limited or aggregated; a test fails
any unfiltered read of a growing table.

**On CAI.** Project `rsingh-subledger` > Applications > "Sub-ledger Reconciliation Cockpit", 4 vCPU /
8 GB on the Second Resource Group, at <https://rsingh-subledger-cockpit.federal-cml.federal.dp5i-5vkq.cloudera.site>
(CAI login). A script or headless browser authenticates with the project's Model API key
(`SUBL_ENDPOINT_API_KEY`) as `Authorization: Bearer`, on the page and its WebSocket. The app is created
by `ci/setup_cai.py --profile subledger` (it never creates a second one), restarted with
`platform_ctl.py restart --only cai --project subledger`, and runs the code the last `subl-sync-code`
run put in the project. On 2026-12-09 (as_of 2026-12-07) the first page loaded in 2.3 s and each page
in 0.5-4.6 s.

**Locally**, against live Impala (credentials from `.env`): `.venv/bin/python app/subledger/run.py`,
then <http://127.0.0.1:8091>. Peak server RSS through all eight pages: about 200 MB.

![Overview](img/subledger_cockpit/overview.jpg)
![Break queue](img/subledger_cockpit/break_queue.jpg)
![Geography](img/subledger_cockpit/geography.jpg)
![Data sources and lineage](img/subledger_cockpit/lineage.jpg)

## How to run it

**Cluster window.** Manual cluster work (CDE or CAI runs, repository syncs, deploys) only between
02:15 and 19:45 UTC, and not 05:45-06:45 UTC on the 1st of the month. 19:45-02:15 UTC belongs to the
nightly runs, this DAG included. Do not start anything that would still be running at 19:45 UTC
(`.cursor/rules/cluster-window.mdc`).

**Start, stop, status.** `scripts/platform_ctl.py` with `--project subledger` touches only the
sub-ledger: the `rsingh-spend-anl-subl-*` Airflow schedule and CDE runs, the cockpit application, the
`subledger-scorer` deployment and active `subl-*` CAI job runs. It never touches Spend.

```bash
.venv/bin/python scripts/platform_ctl.py status --project subledger
.venv/bin/python scripts/platform_ctl.py stop --project subledger --dry-run   # then without --dry-run
.venv/bin/python scripts/platform_ctl.py start --project subledger --dry-run  # then without --dry-run
```

`--only cde` or `--only cai` limits the layers. Starting CDE unpauses the schedule, which runs the
latest interval at once.

**Manual trigger.** A full chain (all stages, dq, and the CAI tasks) runs through the DAG, so Airflow
runs the stages back to back with its own retries. The Airflow REST API refuses manual triggers for
the workload user, so trigger the orchestration job:

```bash
cde job run --name rsingh-spend-anl-subl-orchestration --config-json '{"as_of": "2026-12-06"}'
```

Optional params: `"mode": "full"` forces a full settlement rebuild; `"retrain": "yes"` or `"no"`
overrides the Sunday retraining. An empty as_of means two days ago. One run at a time.

A single stage can be rerun on its own as its CDE job, `rsingh-spend-anl-subl-<stage>`. The jobs and
the DAG are deployed with `cde/scripts/deploy_subl_jobs.sh` and `cde/scripts/deploy_subl_dag.sh`
(dry run first); the CDE repository `rsingh-spend-anl-subl-pipeline` tracks `feature/subledger`. The
CAI project is set up with `ci/setup_cai.py --profile subledger`.

**Locally** (unit tests and smoke runs only, R35):

```bash
.venv/bin/python -m pytest tests/subledger -q
.venv/bin/python scripts/run_subl_local.py verify --smoke --as-of 2026-09-25 --prefix-as-of 2026-06-29   # 10% customer sample
```

## Learning and demo material

- [hub/index.html](hub/index.html): the knowledge hub, one self-contained page (open it in a browser, no
  server) that explains the repo end to end, layer by layer, with an interview track. For learning and
  interview prep; how it is kept current is in [hub/README.md](hub/README.md).
- [../notebooks/subledger_ml_demo.ipynb](../notebooks/subledger_ml_demo.ipynb): the ML walkthrough for
  data-science audiences, committed with its outputs. It calls the production modules against live Impala
  (read-only, every query filtered by the as_of) and runs in about 4.5 minutes, in a CAI session of
  `rsingh-subledger` or locally with the champion's library versions (`-c ci/cai_runtime_constraints.txt`).
  Only its section 7, marked "evaluation only", reads the answer key; `tests/subledger/test_truth_isolation.py`
  checks that.
- The reconciliation cockpit (section above): the live demo.
- The talk track is kept outside the repo; ask Ravi for the link.

## Documents

- [SUBLEDGER_SPEC.md](SUBLEDGER_SPEC.md): the specification and every ruling (R1-R47), the source of truth.
- [SUBLEDGER_PLAN.md](SUBLEDGER_PLAN.md): the plan as built, the phase table and the numbered Decisions.
- [SUBLEDGER_SIZING.md](SUBLEDGER_SIZING.md): CDE job sizing, measured runtimes, the incremental-writes design.
- [SUBLEDGER_MODEL.md](SUBLEDGER_MODEL.md): the match model's card (features, training, thresholds, gate, results, limitations).
- [PROJECT_LOG.md](PROJECT_LOG.md): what was run, when, and the measured results.
- Session files, one per cluster phase, in [sessions/](sessions/):
  - [PHASE4B_SESSION.md](sessions/PHASE4B_SESSION.md): the first full-volume CDE run;
  - [PHASE4C_SESSION.md](sessions/PHASE4C_SESSION.md): check 5 fixes, versioned rebuild, incremental writes;
  - [PHASE4E_SESSION.md](sessions/PHASE4E_SESSION.md): a cluster dev environment (parked);
  - [PHASE5B_SESSION.md](sessions/PHASE5B_SESSION.md): the CAI project, jobs and scorer;
  - [PHASE5_2_SESSION.md](sessions/PHASE5_2_SESSION.md): the scorer's controlled fallback test;
  - [PHASE6_SESSION.md](sessions/PHASE6_SESSION.md): the reconciliation cockpit on CAI;
  - [R1_SESSION.md](sessions/R1_SESSION.md) and [R1_FOLLOWUP_SESSION.md](sessions/R1_FOLLOWUP_SESSION.md): the Spend silver change the sub-ledger needed.
