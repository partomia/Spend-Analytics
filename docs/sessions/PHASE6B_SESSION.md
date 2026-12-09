# Phase 6b session - ML demo notebook and the knowledge hub in the repo

Read first: notebooks/ml_development_demo.ipynb (Spend's notebook: copy its structure and
style), docs/SUBLEDGER_README.md, docs/SUBLEDGER_MODEL.md, docs/PROJECT_LOG.md (latest
entries), and .cursor/rules/*.mdc.

Rules for this session:
- Cluster window 02:15-19:45 UTC.
- Read-only on every table; the notebook writes nothing.
- Never print credentials or environment variables.
- Use set -o pipefail on filtered commands.
- Spend's files stay unchanged, except the one link in README.md (step 3).

## Step 1 - Knowledge hub into the repo

Ravi has placed the hub file at docs/hub/index.html (Spend_Analytics_Subledger_Hub.html,
renamed). If it is not there, stop and ask for it.

1. Do not restructure or reformat the file. Make only targeted text edits (exact
   find/replace on the visible text). Keep its scripts, styles and embedded images
   byte-for-byte.
2. Fix the "Coverage" row in its "Numbers and decisions" table. Today it reads
   "0.248 / share of residual breaks auto-matched". Coverage means the share of breaks
   whose true counterpart is among the candidates (the ceiling on recall), as defined in
   docs/SUBLEDGER_MODEL.md. Use the value and definition from SUBLEDGER_MODEL.md. If
   0.248 is actually a different metric, rename it correctly instead.
3. Refresh numbers that have moved since 9 Dec, only where PROJECT_LOG gives the new
   value. For example, tests went from 561 to 574 or more (use the latest full-suite
   result). Keep every figure's date. Report a table of each change: old, new and its
   source line in PROJECT_LOG.
4. Check that the file still opens: run a headless browser over docs/hub/index.html,
   report any console errors, and take one screenshot of the home page.
5. Add docs/hub/README.md (see the template below).

## Step 2 - The ML demo notebook

Build notebooks/subledger_ml_demo.ipynb. Each section has a short markdown cell (what,
why, how), then code that calls the production modules (never re-implemented logic),
then visible output.

Sections:
0. Setup and framing: the as_of, the pinned snapshot ids read (subl_ref.source_snapshot),
   the library versions (they must match the champion's train_* columns), and a one-line
   note that the data is synthetic.
1. The ledger is right before ML: dq for the as_of (23 critical + 1 warning pass,
   6 reports), journal balance, trial balance net zero per branch (counts only).
2. Rules first: R1-R4 close counts, "Ledger lines closed by rules" with its definition,
   and R3 suggest-only with the reason.
3. What is left for the model: open breaks, candidates per break (top_k=5), and candidate
   coverage (same definition as SUBLEDGER_MODEL.md).
4. Features: the 19 features with one-line definitions; one real pair shown feature by
   feature; the point-in-time rule, shown with one break's score date.
5. Labels: confirmations, rejections and implicit negatives from ops_resolution; label
   counts; the 0.5% simulated ops error.
6. Training: the time split (train / validate / test windows with dates and counts),
   HistGradientBoostingClassifier with its effective hyperparameters printed from the
   fitted object, and permutation importance on the validation window.
7. Operating point and gate: a precision-recall plot, the AUTO_MATCH and SUGGEST
   thresholds, the noise gap, the Wilson lower bound, and the gate table. This section
   uses the evaluation code path, the only one allowed to read the answer key. Label it
   "evaluation only".
8. Scoring live: call subledger-scorer (match, classify_break, explain_balance) for one
   real open break and one account, and show the runtime block.
9. Production view: the champion in the CAI registry, the nightly DAG's 16 tasks, and the
   cockpit link.
10. Known limitations: the same list as docs/SUBLEDGER_MODEL.md.

Rules for the notebook:
- Pandas-only, reading through Impala (the same storage layer as the CAI jobs). It runs
  in a CAI session in rsingh-subledger, and locally with SUBL_STORAGE_BACKEND=impala.
- Every query is filtered by as_of; the whole notebook runs in under 5 minutes.
- Extend the truth-isolation test to scan notebooks too: only section 7's evaluation
  calls may reference the answer key.
- Execute it end to end against live Impala (jupyter nbconvert --execute --inplace),
  and commit it with outputs. Report the run time.
- Add the notebook's dependencies (jupyter/nbconvert, matplotlib if not present) to
  requirements-dev.txt only, never to the CAI or CDE runtime requirements.

## Step 3 - Links and docs

1. docs/SUBLEDGER_README.md gets a "Learning and demo material" section:
   - docs/hub/index.html (the knowledge hub, for learning and interview prep);
   - notebooks/subledger_ml_demo.ipynb (the ML walkthrough for data-science audiences);
   - the cockpit (the live demo);
   - the talk track, kept outside the repo (Ravi's Claude doc). Say "ask Ravi" for the
     link; do not invent a URL.
2. Root README.md, in the existing "Products" section: one line linking the hub.
3. docs/SUBLEDGER_MODEL.md: add a link to the notebook under section 6 (Algorithm) and
   section 8 (Thresholds).

## Done when

- The hub is in docs/hub with the coverage fix and refreshed numbers, and opens without
  console errors.
- The notebook runs end to end against live Impala, under 5 minutes, committed with
  outputs.
- The truth-isolation test covers notebooks.
- The links are in place.
- The full suite is green.

Then write a PROJECT_LOG entry, commit, push, and stop. No CDE repository sync is needed
(no job code changes). Sync the CAI project once so the notebook is available in CAI
sessions.

---

## Template: docs/hub/README.md

```markdown
# Spend Analytics + Sub-ledger Knowledge Hub

A single self-contained HTML page (open docs/hub/index.html in a browser; no server
needed) that explains this repo end to end, beginner to advanced:

- Hub: the big-picture diagram, layer map, glossary, sources.
- Sub-ledger, layer by layer (L1-L13): sources, storage, processing, accounting core,
  reconciliation, data quality, orchestration, ML, MLOps, serving, governance, DevOps,
  and the layers not used (with the trigger that would bring each in).
- Spend Analytics (X1-X3): the upstream product.
- Interview track: the 30-second / 2-minute / 10-minute story, numbers and decisions,
  question banks, mock interviews, checklist.

## Keeping it current

- Numbers come from docs/PROJECT_LOG.md, docs/SUBLEDGER_MODEL.md and
  docs/SUBLEDGER_SIZING.md, each with its date. When a number changes there, update it
  here with a targeted text edit, and note the change in PROJECT_LOG.
- Do not reformat the file; edit text in place.
- Definitions must match docs/SUBLEDGER_MODEL.md (for example "coverage" and the two
  rules metrics: "Ledger lines closed by rules" against "Breaks closed by rules
  (evaluation)").

## Related

- docs/SUBLEDGER_README.md: product overview and how to run it.
- docs/SUBLEDGER_MODEL.md: the model card.
- notebooks/subledger_ml_demo.ipynb: the ML walkthrough with live outputs.
```
