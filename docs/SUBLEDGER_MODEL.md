# Sub-ledger match model: model card

The registered model `subledger-match`, served by the CAI model `subledger-scorer`. It scores a
reconciliation break against its candidate counterparts and decides which pairs to match.

Current champion: **subledger-match v2** in the CAI Registry (in-project MLflow version 4, local run
151848a3040c, gate as_of 2026-12-06), served by build a5a8312e, deployment cd2b07d8 (2026-12-09, R48).

The detail behind every section is in [SUBLEDGER_SPEC.md](SUBLEDGER_SPEC.md) (rulings R20, R23, R30,
R31, R45, R46, R47, R48) and [SUBLEDGER_PLAN.md](SUBLEDGER_PLAN.md) (Decisions 44, 45, 50). Every number
below is from [PROJECT_LOG.md](PROJECT_LOG.md) or the gate output it records. The product overview is
[SUBLEDGER_README.md](SUBLEDGER_README.md).

Code: `subledger/features.py` (candidates and features), `subledger/labels.py`,
`subledger/match_model.py` (split, fit, decide), `subledger/evaluation_core.py` (operating point),
`subledger/gate.py`, `cai/subledger/jobs/{train_models,evaluate_models,score_breaks}.py`. Settings:
`config/subledger.yaml` sections `recon`, `model`, `training`, `gate`, `triage`.

## 1. Intended use

The rules engine (tiers R1-R4) closes most settlement items. What it leaves open by an item's
expected settlement date is a **break**. The model's job is to close those residual breaks before the
reconciliation team does, by finding the right counterpart on the other side (a ledger item for a
settlement line, or the reverse).

Its matches fall in two bands:

- **AUTO_MATCH**: matched automatically. When the amounts agree within `recon.amount_tolerance`
  (0.01 rupees) the pair is MATCHED. When they differ it is "matched with exception" (R25): status
  APPROVAL, with a proposed adjustment (GL 5200 charges for a positive ledger minus settlement
  difference, GL 4400 income for a negative one) that a person approves. Nothing is posted to the
  ledger without that approval.
- **SUGGEST**: review only. Its pairs are written as REVIEW_RANKED, a list ranked by score with no
  one-click approval and no proposed adjustment (R34, `model.operating_point.suggest_released:
  false`), until Phase 5.2 brings the band's precision to 0.97.

Out of scope:

- Many-to-one matching. The model pairs one ledger item with one settlement line; a ledger item that
  settles as several lines (ONE_TO_MANY) is matched at most to one of them.
- Breaks with no counterpart at all (missing in settlement, missing in ledger, duplicates). These go
  to triage (rules, section 11), not to the model.
- Posting anything. Model output never changes `ops_resolution` or the team's simulated actions (no
  feedback loop, R23).
- Real bank data. The book is synthetic (section 11).

## 2. Candidates

A break is scored on its **scoring date**, the day it became a break (a ledger item's expected
settlement date, a settlement line's settle date). Its candidates are the other side's items open on
that day: arrived by then, not rule-matched by then, not taken by a team action dated before it, and
no more than `model.pool_horizon_days` (30) past their transaction date.

**Blocking.** A candidate must have the same GL code as the break, and meet one of:

- same sign, an amount in the same or an adjacent log bucket (base `recon.candidate_amount_base`,
  1.5), and a transaction date within `recon.candidate_window_days` (7) of the break's;
- the same normalised reference (upper case, alphanumerics only, leading zeros stripped, last
  `recon.ref_norm_length` (10) characters), not empty;
- same sign, the same expected batch and the same counterparty.

**Ranking.** The candidates are ordered by a hand-written cost, lowest first, and the top
`recon.top_k` (5) per break are kept:

```text
cost = (0 if R3 suggests the pair else 2,000,000)
     + (0 if same normalised reference else 1,000,000)
     + (0 if same batch and counterparty else 500,000)
     + 1,000 x |ledger amount - settlement amount| / max(|ledger amount|, 1)
     + |settlement txn date - ledger txn date| in days
```

Ties are broken by the candidate's id, so the order is deterministic.

**Coverage.** Candidate coverage is the share of the test window's true pairs that are among the
candidates at all. A pair that is not there cannot be matched, so coverage is the ceiling on the
model's recall. On the cluster book it is **0.246** (v1) and **0.248** (v2). TIMING breaks are
almost never covered: their true settlement line arrives after the scoring date, so it is not yet in
the pool (2 of 37,709 TIMING true pairs were in the candidates in the v1 run).

## 3. Features

19 features per (break, candidate) pair, defined in `subledger/features.py` and listed in
`subledger/feature_names.py`. "Ledger" and "settlement" mean the pair's two sides, whichever one is
the break.

| Feature | Definition | Type | Why it helps |
|---|---|---|---|
| `amount_diff` | ledger amount - settlement amount | float | a true pair usually has the same amount; the sign separates fees netted from partial settlements |
| `amount_diff_pct` | amount_diff / max(abs(ledger amount), 0.01) | float | the same difference matters more on a small amount |
| `abs_amount_diff_pct` | abs(amount_diff_pct) | float | size of the mismatch regardless of direction |
| `day_diff` | settlement txn date - ledger txn date, in days | int | true pairs carry the same transaction date or a short lag |
| `ref_jaro_winkler` | Jaro-Winkler similarity of the cleaned references (upper-case alphanumerics) | float 0-1 | catches references with typos, padding or truncation |
| `ref_edit_distance` | Levenshtein distance of the cleaned references | int | the same, as a count of edits |
| `same_ref_norm` | 1 if the normalised references are equal and not empty | 0/1 | the strongest single identity signal |
| `same_channel` | 1 if both sides have the same channel | 0/1 | a UPI item does not settle on a card file |
| `same_network` | 1 if both sides have the same card network | 0/1 | card lines settle per network |
| `same_cycle` | 1 if the settlement cycle equals the ledger item's expected cycle | 0/1 | UPI settles in a known cycle |
| `counterparty_match` | 1 if both sides name the same counterparty | 0/1 | the same merchant, biller or bank |
| `in_same_batch` | 1 if the settlement batch equals the ledger item's expected batch | 0/1 | NEFT and card items settle in a predictable batch |
| `batch_size` | lines in the settlement line's batch (0 when none) | int | a large batch makes a batch-only match weaker |
| `r3_suggested` | 1 if rule R3's key (GL, network, amount, txn date, counterparty, batch) is equal and unique both ways among the day's break candidates | 0/1 | R3's suggestion as evidence, never an override (R23) |
| `candidate_rank` | the candidate's rank under the ranking cost (1-5) | int | the hand-written cost already orders candidates well |
| `n_candidates` | the break's number of candidates (1-5) | int | a break with one candidate is less ambiguous |
| `days_open` | scoring date - the candidate's arrival date, in days | int | an item open for long is less likely to be a fresh counterpart |
| `log_amount` | log10(max(abs(ledger amount), 1)) | float | lets the trees treat small and large items differently |
| `break_is_ledger` | 1 if the break is the ledger item, 0 if the settlement line | 0/1 | the two directions have different break mixes |

The feature definition is fingerprinted: `feature_hash()` hashes the feature version (`pit-1`), the
names and the settings that change the candidates (`top_k`, `candidate_window_days`,
`candidate_amount_base`, `pool_horizon_days`). The gate fails a model whose hash differs from the
code's, and the scorer scores nothing with a champion whose hash differs.

**Point-in-time.** A break is scored as of its scoring date with only what was known that day:
ledger lines posted by then, settlement lines settled by then, rule matches dated by then, team
actions dated before then. Nothing dated later enters its candidates or features, so the model is
trained on what it will actually see when it scores.

`tests/subledger/test_jobs.py::test_point_in_time` enforces it. For two busy scoring days D it builds
the features three ways:

- from the full data;
- with every settlement, ledger, team and rule-match row dated after D altered (amounts tripled,
  references reversed, dates and ids changed);
- with every row dated after D removed (the data as it stood on D).

The rows for day D must be identical in all three. It also checks that breaks scored later do see
the alteration, so the test is not passing vacuously.

## 4. Labels

Labels come from the reconciliation team's record, `subl_gold.ops_resolution` (`subledger/labels.py`):

| Label | When |
|---|---|
| 1 | the team confirmed the pair (CONFIRM_MATCH) |
| 0 | the team rejected the pair (REJECT_CANDIDATE), or confirmed either side with a different counterpart (an implicit negative) |
| none | everything else: items moved to suspense, written off or still open |

Unlabelled pairs teach nothing about matching and are left out of training and out of the
label-based precision; they are not treated as negatives.

Almost all negatives are implicit: only 28 of the team's 53,115 rejections name a candidate the model
scores, so the 0 labels are nearly all the other candidates of a break the team confirmed.

The team is simulated (`generate_ops_actions`) and makes mistakes on purpose: `ops.error_rate`
(0.005) of its confirmations name the wrong pair, so the labels are realistic rather than identical
to the truth. R30 measures the resulting noise at about 0.56% wrong confirmations.

**Why not the truth (R20).** The generator also writes the answer key, `subl_ref.break_truth`. A real
bank has no answer key, only its team's record, so a model trained on the truth would learn
something it could never learn in production. Training and feature code may read `ops_resolution`
and must never read `break_truth`; only evaluation reads it. `tests/subledger/test_truth_isolation.py`
checks this over the whole repo, by name and by import.

## 5. Training data

**Lookback (R45).** Training uses the breaks scored from the first day of the month
`training.lookback_months` (6) before the as_of's month, up to the as_of. For as_of 2026-12-05 that
was 2026-06-01 to 2026-12-05.

**Incremental build.** The CDE stage `build-training-set` (`cde/jobs/subledger/build_training_set.py`,
`subledger/training_set.py`) writes:

- `subl_gold.match_training_set`: every candidate of every break with its features, no label,
  partitioned by break month. A row depends only on data dated on or before its scoring date, so it
  is written once.
  - Nightly, the stage appends the scoring dates after the table's latest (19,124 rows for 2026-12-06).
  - A history is backfilled one month per CDE run (`--break-month YYYY-MM`, DAG
    `subledger_trainset_backfill`); a failure costs one month. The six months 2026-06 to 2026-11
    took 6.3-6.7 min each (CDE runs 1552-1557).
- `subl_gold.match_training_labelled`: what training and evaluation read. An as_of snapshot of the
  lookback's rows with the team's labels as of that day, the windows assigned, the train window cut
  to its labelled pairs, plus one row per test-window break for triage. Rebuilt each night.
- `subl_gold.match_scoring_set`: the as_of's breaks and their candidates, which the nightly scoring
  reads.

**Split.** The labelled pairs are cut into three consecutive windows of scoring dates, by labelled-pair
share: 60% train, 20% validate, 20% test (`model.split`). Splitting by time, not at random, means the
model is always tested on breaks later than anything it learned from.

If the test window holds fewer than `gate.min_test_positives` (1,000) team-confirmed pairs, the
validation window's end moves earlier, day by day, until it does. The gate reports when the window
was widened.

For as_of 2026-12-05 (v1): train to 2026-09-18, validate to 2026-10-30, test 2026-10-31 to 2026-12-05
with 20,120 test positives, not widened. `match_training_labelled` held 1,505,146 rows: train 589,199
pairs, validate 401,891, test 428,132, and 85,924 test-window break rows. For as_of 2026-12-06 (v2) it
held 1,515,317 rows.

Training reads the train window's labelled pairs only. Validation and test keep every candidate,
labelled or not, because the operating point and the gate decide one-to-one over all of them.

## 6. Algorithm

scikit-learn's `HistGradientBoostingClassifier`, a gradient-boosted decision tree ensemble.

In plain words: the model starts from the overall share of positive labels. It then fits 300 small
decision trees one after another. Each new tree is fitted to the gradient of the log-loss of the
current ensemble, that is, to the direction that most reduces the errors the trees so far still make
on the training pairs. Each tree's output is scaled by the learning rate, 0.1, before it is added,
so no single tree dominates. The sum of the trees passes through a logistic function to give a
score between 0 and 1. "Histogram" means each feature is first bucketed into at most 255 bins, which
makes finding the splits fast.

**What is learned:** the trees. Their split features, split thresholds and leaf values are fitted
from the training pairs. These are the model's weights.

**What is fixed:** the hyperparameters (how many trees, how big, how fast to learn). They are set
before training and never adjusted by data (section 7).

**What is chosen from data after training:** the two decision thresholds (section 8).

**Reproducible retraining (R49).** The fit is deterministic: `random_state=0`, no early stopping, and a
fixed row order. The order matters because the classifier computes each feature's bins from a
200,000-row sample drawn by row position: before R49, `train_models` read its rows from Impala in no
fixed order. On the 2026-12-07 training set (600,818 rows), two fits on the same rows in different
orders moved 33,426 pairs' scores by more than 0.01 (up to 0.78), and two notebook runs on that set
chose AUTO_MATCH thresholds of 0.877 and 0.873, with 12 and 31 false test matches: one passed the gate
and the other failed it. Now the read has `ORDER BY pair_id`, and `match_model.fit` sorts by `pair_id`
again before fitting (`match_model.train` is the fit on the order given). A unit test checks that the
same rows in two orders give identical predictions, and that the unsorted fit does differ. Section 9
gates on how much the result moves when the order changes.

**From scores to matches** (`match_model.decide`). Scores alone can match one item twice. Day by day,
the pairs at or above a threshold are taken in score order, best first, and a pair is kept only if
its break, its ledger item and its settlement line are all still free. The result is one-to-one.

The fit with live outputs (the time split, the effective hyperparameters read from the fitted object,
permutation importance): [notebooks/subledger_ml_demo.ipynb](../notebooks/subledger_ml_demo.ipynb),
section 6.

## 7. Hyperparameters

Every effective value of the fitted model (scikit-learn 1.9.1, the version of v1 and v2):

| Hyperparameter | Value | Source |
|---|---|---|
| `max_iter` (boosting rounds, one tree each) | 300 | `config/subledger.yaml` `model.max_iter` |
| `learning_rate` | 0.1 | `config/subledger.yaml` `model.learning_rate` |
| `early_stopping` | False | code (`match_model.train`) |
| `random_state` | 0 | code (`match_model.train`) |
| `loss` | log_loss | scikit-learn default |
| `max_leaf_nodes` (leaves per tree) | 31 | scikit-learn default |
| `max_depth` | None (no limit; the leaf count bounds the tree) | scikit-learn default |
| `min_samples_leaf` | 20 | scikit-learn default |
| `l2_regularization` | 0.0 | scikit-learn default |
| `max_bins` | 255 | scikit-learn default |
| `max_features` (share of features per split) | 1.0 | scikit-learn default |
| `class_weight` | None (no reweighting of positives) | scikit-learn default |
| `categorical_features` | from_dtype (all 19 features are cast to float, so none) | scikit-learn default |
| `monotonic_cst`, `interaction_cst` | None | scikit-learn default |
| `validation_fraction`, `n_iter_no_change`, `tol`, `scoring` | 0.1, 10, 1e-07, loss (unused without early stopping) | scikit-learn default |

`model.max_iter` and `model.learning_rate` can be overridden with `SUBL_MODEL_MAX_ITER` and
`SUBL_MODEL_LEARNING_RATE`; both are logged as MLflow params with each training run.

**No tuning was done.** There was no grid search, random search, Optuna or cross-validation, and the
validation window is used only to choose thresholds, never hyperparameters. The reason: the gate
passes with margin on the defaults. On the cluster book the AUTO_MATCH Wilson lower bound is 0.99849
(v2) against a 0.995 floor, and precision is 0.99936. The model's weak spots (section 11) come from
what is in the candidates and from the matching step, which tuning cannot fix.

Hyperparameter tuning is a candidate for Phase 5.2. It is not in that phase's scope yet; if it is
added, tuning must use the train and validation windows only, never the test window.

## 8. Thresholds (the operating point, R30)

`evaluate_models` chooses two thresholds on the **validation** window
(`evaluation_core.operating_point`), after training and before the gate:

1. **The curve.** About 210 thresholds (`model.operating_point.grid`: 120 linear plus 120 geometric
   ranks of the matched scores, duplicates removed). At each one it runs `decide` and measures
   precision against the team's labels (on the labelled matches), precision against the answer key
   (on all matches, with its Wilson 95% lower bound) and recall. The curves are written to
   `pr_curve.json` and `pr_curve.svg` in the model folder.
2. **The noise gap.** The answer key's precision minus the labels' precision on the same labelled
   matches, measured at the SUGGEST floor (the widest band, so the most pairs). Because about 0.56%
   of the team's confirmations are wrong, the labels make the model look worse than it is; the gap
   says by how much. It was 0.005 in the v1 run.
3. **AUTO_MATCH** = the lowest threshold where label precision >= 0.995 - noise gap, answer-key
   precision >= 0.995, and the answer key's Wilson 95% lower bound >= 0.995. If no threshold
   qualifies there is no AUTO band; the target is not relaxed.
4. **SUGGEST** = the lowest threshold below AUTO_MATCH where the cumulative answer-key precision is
   >= `suggest_truth_precision` (0.97).

The thresholds are stored with the model: in `model.pkl`, in the MLflow run's params and on the
registered version's tags. The scorer reads them from there. For v2: AUTO_MATCH 0.90917, SUGGEST
0.60883.

**The Wilson bound and the 765 matches.** Precision measured on a few matches is uncertain: 100 out of
100 correct does not prove 99.5%. The Wilson score interval's lower bound is the precision the data
supports with 95% confidence. With zero false matches it reaches 0.995 only from **765** matches
(764 correct of 764 gives 0.994997, 765 of 765 gives 0.995004; `evaluation_core._lb_n`). A window with
fewer matches cannot pass, however clean. That is why a 6-month lookback failed on the 10% laptop
sample (at most 715 validation matches at truth precision 0.995) and passes on the cluster book,
which has about 11 times the matches per month (R45).

**In production there is no answer key.** Steps 3 and 4 read `break_truth`, which only exists because
the generator writes it. A real deployment would replace it like this (a design, not built):

- choose thresholds on the team's labels, as the Phase 5 rule did (label precision only);
- estimate the noise gap with a **QA audit sample**: a second reviewer independently re-checks a
  random sample of the team's confirmations and rejections, and the measured error rate is the gap;
- set the AUTO_MATCH label target to 0.995 minus that audited gap, with the Wilson bound computed on
  the audited sample, and repeat the audit when the team, the files or the model change.

The operating point with live outputs (the precision-recall curve, both thresholds, the noise gap, the
Wilson bound and the gate table, computed through `evaluate_models`' code path):
[notebooks/subledger_ml_demo.ipynb](../notebooks/subledger_ml_demo.ipynb), section 7.

## 9. The gate (R31) and registration

`subledger/gate.py` checks the **test** window (dates after validation, never used for any choice).
Every check must pass:

| Check | Requirement |
|---|---|
| operating point | an AUTO_MATCH threshold was found on validation |
| precision | AUTO_MATCH precision against the answer key >= 0.995 (false matches shown) |
| lower bound | its Wilson 95% lower bound >= 0.995; with fewer matches than that bound needs (765), a FAIL that says so |
| combined | rules (R1-R4) plus AUTO_MATCH precision >= 0.995 |
| automation | share of the team's manual confirmations AUTO_MATCH made first > 0, and median days saved > 0 |
| positives | the test window holds >= 1,000 team-confirmed pairs |
| feature_hash | the run's feature definition equals the code's |
| stability (R49) | at least 4 of 5 refits on permuted row orders pass the checks above |

**Stability (R49).** The sorted order is one order among many, so a pass should not depend on it.
`evaluate_models.stability` refits the model on the same training rows in five fixed permutations of
`pair_id` order (seeds 1-5, `model.stability_seeds`), chooses each refit's operating point on
validation the same way, and runs the checks above on the test window. PASS needs the deterministic
run to pass and at least `gate.stability_min_passes` (4) of the 5 refits to pass. Each refit's AUTO
threshold, matches, false matches, precision and Wilson lower bound go to `subl_model_run`
(`stability_json`), with the min / median / max across refits in `stability_*` columns and the time
taken in `stability_duration_s`.

Reported, not gated: the SUGGEST band, the noise gap, candidate coverage, recall per break type and
per file, triage macro F1 (below 0.85 a triage classifier is due, R26; not a FAIL) and the old Phase 5
rule on the same model. A KPI that could not be measured fails its check.

- **PASS:** the run's model is registered in the in-project MLflow registry as the new champion, and
  (`--register`, or `SUBL_EVAL_REGISTER=1` as the DAG sets it) copied into the CAI Registry as
  `subledger-match`. A smoke run (sample below 1) never registers.
- **FAIL:** nothing is registered; the previous champion stays and keeps scoring. Thresholds are
  never loosened to pass.

Either way one row goes to `subl_gold.subl_model_run` with the PASS / FAIL lines, the KPIs, the
snapshot ids read and the training library versions, and `gate.json` is written to the model folder.

## 10. Results

Gate on the cluster book, 6-month lookback, both PASS (PROJECT_LOG 2026-12-07 and 2026-12-08):

| KPI | v1 (as_of 2026-12-05) | v2 (as_of 2026-12-06, champion) |
|---|---|---|
| AUTO_MATCH threshold | 0.917 | 0.909 (0.90917) |
| AUTO_MATCH matches / false | 7,935 / 5 (ONE_TO_MANY 2, TIMING 3) | 7,752 / 5 |
| AUTO_MATCH precision / Wilson LB | 0.99937 / 0.99853 | 0.99936 / 0.99849 |
| combined rules + AUTO_MATCH precision | 0.999998 | 0.999998 |
| automation, AUTO_MATCH (share of manual confirmations made first) | 0.0461 | 0.0455 |
| automation, SUGGEST (one-click share) | 0.0027 | 0.0031 |
| SUGGEST matches / precision | 752 / 0.654 | 855 / 0.669 |
| triage macro F1 | 0.837 | 0.830 |
| candidate coverage | 0.246 | 0.248 |
| recall AUTO_MATCH / with SUGGEST | 0.137 / 0.145 | 0.134 / 0.143 |
| noise gap | 0.0046 | 0.0047 |
| test window / positives | 2026-10-31 to 2026-12-05 / 20,120 | 2026-11-02 to 2026-12-06 / 20,096 |

Source: `subl_gold.subl_model_run`, runs `subl-20261205-47675aba` (v1: model_version 3, MLflow run
60aac1bf) and `subl-20261206-951d0f7a` (v2: model_version 4, MLflow run 151848a3),
both gate_passed; the one-click share, recall and noise gap from their `kpis_json` (`one_click_share`,
`model_recall`, `recall_with_suggest`, `noise_gap`).

Only SUGGEST precision moves by more than 1 percentage point between the two (+1.5 pp). The runs
differ in as_of (the windows move a day) and in the training environment, so the move is not
attributable to either alone; with 855 SUGGEST matches its standard error is about 1.6 pp, so the move
is within one standard error.

**The R49 retrain (2026-12-09): not done; v2 keeps serving.** After the reproducibility fix was synced
to the CAI project, `subl-model-training` was submitted twice. CAI ended both runs as ENGINE_TIMEDOUT
after 32 s and 9 s, with no model written and no Python error recorded (the job timeout is 0, meaning
none), so there is no v3 and no cluster gate result yet (PROJECT_LOG 2026-12-09). The
stability check was measured read-only on the laptop against the 2026-12-07 training set and its
test window (2026-11-03 to 2026-12-07), not on the cluster. All 5 permuted refits passed; min / median /
max:

| Across the 5 permuted refits | min | median | max |
|---|---|---|---|
| AUTO_MATCH threshold | 0.8598 | 0.8832 | 0.8929 |
| AUTO_MATCH matches | 7,755 | 7,868 | 7,938 |
| false matches | 13 | 16 | 23 |
| precision | 0.99703 | 0.99796 | 0.99836 |
| Wilson LB | 0.99555 | 0.99669 | 0.99720 |

The refits took 459 s together on the laptop (84 to 95 s each). The deterministic notebook fit on
the same set chose 0.89070 and made 16 false matches out of 7,882.

For reference, on the 10% laptop sample with full history (Phase 5.1, champion version 3 of the local
registry): AUTO_MATCH 1,999 matches, 1 false, precision 0.9995, Wilson LB 0.9972; SUGGEST 168 matches,
precision 0.762.

**Library versions recorded with the champion** (R46; MLflow param `packages`, and
`subl_model_run.train_*`):

| | v1 | v2 |
|---|---|---|
| numpy | 2.4.6 | 1.26.4 |
| pandas | 2.2.3 | 2.2.3 |
| scikit-learn | 1.9.1 | 1.9.1 |
| scipy | 1.17.1 | 1.17.1 |
| cloudpickle | 3.1.0 | 3.1.0 |
| python | 3.11.15 | 3.11.15 |

v1 was trained with numpy 2.4.6 from the project's user site, and its pickle cannot be loaded by the
serving runtime's numpy 1.26.4. v2 was trained under the runtime's own packages and is the one served.

## 11. Known limitations

- **SUGGEST is weak on TIMING breaks.** A TIMING break settles two to three days late, so on its
  scoring date the true settlement line has not arrived and is not among its candidates. Any pair
  SUGGEST offers for it is wrong: 179 of SUGGEST's 260 false pairs in the v1 run were TIMING breaks.
  SUGGEST precision is 0.669 (v2) against a 0.97 target, which is why the band is not released.
  Phase 5.2 plans to suppress SUGGEST for a break younger than its file's maximum settlement lag.
- **ONE_TO_MANY recall is low.** On the cluster book ONE_TO_MANY is 17% of the true pairs; 63% of them
  are in the candidates, and AUTO_MATCH recalls 4.1% (v1). One-to-one matching can pair a ledger item
  with at most one of its several settlement lines, and the amounts of the parts do not match the
  whole.
- **Triage is rule-based, and below its target.** Triage (`subledger/triage.py`) labels a break still
  open three days after its break date as MATCH, WRITE_OFF, CLAIM, CUSTOMER_CREDIT or ESCALATE using
  the model's best score and fixed rules. Its macro F1 against the answer key is 0.830 (v2) against
  the 0.85 target; v1's per-label F1: MATCH 0.729, WRITE_OFF 0.826, CLAIM 0.815. R26 makes a triage
  classifier trained on the team's record due; it is in Phase 5.2's scope.
- **Hyperparameters are untuned** (section 7).
- **The answer key exists only because the data is synthetic.** Threshold choice and the gate read
  `break_truth`. Every KPI above is measured against a generator's truth, and the generator also
  decides how hard the breaks are; real data would bring break patterns it does not model. A real
  deployment needs the audit-sample design of section 8.
- **Overall recall is low by design.** AUTO_MATCH closes 13.7% of the test window's true pairs (v1):
  the rules have already closed the easy ones, and coverage caps the rest at about a quarter.

## 12. Operations

- **Retraining: weekly, on Sunday.** The DAG's `cai_retrain` task runs `subl-model-training`, then
  `subl-model-evaluation` with registration, when the run date is a Sunday (the night of the full
  rebuild, which processes Friday's as_of). `{"retrain": "yes"}` in a manual trigger forces it.
- **Scoring: nightly.** `cai_score` runs `subl-score-breaks` after the CDE stages and dq. It scores the
  as_of's breaks from `match_scoring_set` with the champion and its stored thresholds, and overwrites
  the as_of partitions of `subl_gold.model_match` and `subl_gold.break_triage` (deterministic, R32).
  Without a champion, or with a feature hash that differs from it, nothing is scored.
- **Deploy only on a champion change** (R47). `cai_deploy` runs `subl-deploy-scorer`, which compares
  the registered champion with the one the serving deployment names. If they are the same it logs
  "champion unchanged, no deploy" and exits. A new version is built and deployed.
- **Last-good fallback.** When a new build fails, its deployment stays "deploying" with no healthy
  replica for 8 minutes (`SUBL_DEPLOY_STALL_MIN`), or it does not come up within 25 minutes,
  `ci/model_deploy.py` stops it, redeploys the last good build (15 minutes allowed) and the job fails.
  This path is unit-tested; its first controlled test on the cluster is planned in
  `docs/sessions/PHASE5_2_SESSION.md`.
- **Endpoint data freshness** (R48). A replica starts without an Impala call, on the as_of its bundle
  records (the latest dq-passed as_of at deploy time, else the champion's gate as_of). A background
  thread then re-reads the latest dq-passed as_of (the latest `subl_ref.source_snapshot` as_of whose
  run's latest dq run passed every blocking check) once after start-up and every
  `endpoint.refresh_ttl_s` seconds (600; `SUBL_ENDPOINT_REFRESH_TTL_S`), with the Impala connect and each
  query bounded at 20 s, and switches to it in-process, the model still loaded, once `match_scoring_set`
  has rows for it. A failed refresh keeps the current as_of and is logged to stdout and stderr. Every answer's `runtime.as_of` names the as_of it used. No restart or rebuild is
  needed after a nightly run. Live since 2026-12-09 (deployment cd2b07d8; the first R48 build,
  which queried Impala at start-up, failed to deploy).
- **Serving versions in the runtime block.** Every scorer answer, errors included, carries a
  `runtime` block: model name, registry version, MLflow model version, local run id, the as_of served,
  and the serving engine's numpy, scikit-learn and python versions. The live contract test
  (`cai/subledger/model/test_endpoint.py --remote`) checks that it names the champion, the runtime's
  numpy and the latest dq-passed as_of.
- **The constraints file (R46).** The sub-ledger trains and serves under the CAI runtime's own
  packages. `ci/cai_runtime_constraints.txt` is the runtime image's pip freeze (generated by
  `ci/gen_runtime_constraints.py`, never edited by hand). Every pip install in the project uses it,
  so pip adds only what the runtime lacks (`ci/subledger_resolved.txt`: scikit-learn 1.9.1, scipy
  1.17.1, pyarrow 25.0.1, joblib 1.6.0, threadpoolctl 3.8.0, narwhals 2.30.0). The scorer refuses a
  champion whose numpy major version differs from the serving engine's, before unpickling it.

## 13. Planned models (not built)

| Model | Method | Gate | Status |
|---|---|---|---|
| Posting anomaly | IsolationForest on journal-line and account-day features, scored against `subl_ref.anomaly_truth` | precision@100 >= 0.5 (`gate.anomaly_precision_at_k_min`), a placeholder until measured | **not built** (Phase 7); `subl_gold.posting_anomaly_score` exists in the schema only |
| Cash forecast | Chronos-2 (`amazon/chronos-2`, pretrained, zero-shot) through Spend's `spend/forecast.py`: the GL 1100 settlement position and ATM cash per atm_id | WAPE <= 0.9 x seasonal-naive WAPE (`gate.wape_ratio_max`), as Spend | **not built** (Phase 7); `subl_gold.cash_forecast` exists in the schema only |
