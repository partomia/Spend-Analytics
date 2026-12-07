# Phase 4c session - check 5 fixes, versioned rebuild, incremental writes

Run after docs/sessions/R1_FOLLOWUP_SESSION.md has finished, including its step 3
(prefix-stability check on tonight's run).

Read first: docs/SUBLEDGER_SPEC.md (R18, R19, R21, R33, R40-R43), docs/SUBLEDGER_PLAN.md,
docs/SUBLEDGER_SIZING.md (the incremental-writes design) and the Phase 4b entry in
docs/PROJECT_LOG.md.

Same rules as Phase 4b:
- Cluster work only in the cluster window (.cursor/rules/cluster-window.mdc: 02:15-19:45 UTC, not
  05:45-06:45 on the 1st; no run started that would still be running at 19:45 UTC).
- Write only to subl_* databases and rsingh-spend-anl-subl-* resources.
- Dry-run before writes; never --scope platform.
- Check progress every 5 minutes at most.
- At most 2 fix attempts per stage.

## Rulings (already recorded in the spec as R41-R43)

R41 - R2 must make zero false matches at full volume (R18 applies at every scale).
At 11x volume, R2's truncated-reference step made 40 false matches. Tighten it, for
example:
- a longer minimum prefix;
- same file and the same cycle or batch;
- amount within 0.01;
- uniqueness in both directions within a date window of +/-1 day.
Tune the rule, never the break rates. Measure against break_truth on the cluster book.
If R2 cannot reach 0 false matches without collapsing its recall, make the truncated-
reference step suggest-only (like R3), and report its recall before and after.

R42 - Ops generator: one role per line. generate_ops_actions must never give the same
settlement line or ledger item two roles (for example, a CONFIRM_MATCH target and a
DUPLICATE copy). Track which lines are already assigned while generating, so the choice
stays deterministic. Add a test that fails if any line or item has two roles.

R43 - Suspense lifecycle: when an item that was moved to 2900 is later closed by a
match (rules, model or ops):
- post a TRANSFER_BACK journal from 2900 to the clearing GL, dated on the match date;
- void any ops actions on that item dated after the match (claims, recoveries,
  write-offs), and post no journals for them;
- ops actions dated before the match stay as they are.
The earliest closing event wins, deterministically. Check 5 and the suspense check
stay unchanged. Add a test that builds this exact case (transferred, then matched)
and requires both checks to pass.

## Step 1 - Reproduce locally

1. Add a deterministic test fixture that reproduces all three cluster cases (2320 x2,
   2340 x1) on a small book.
2. Show check 5 failing on it before the fixes, and passing after.
3. Run verify --smoke and the full test suite.
4. Commit on feature/subledger.

## Step 2 - Versioned rebuild on the cluster

R42 and R43 change generated legs and journal history, so this is a deliberate
generator version change, not a prefix-stability break:
1. Add generator_version to subl_ref.source_snapshot and to the PROJECT_LOG.
2. Push, sync the subl repository, and rerun the full pipeline once for the latest as_of.
   Run it as a manual run while the DAG is paused, and unpause the DAG afterwards.
3. Done when: all 30 dq checks pass (including check 5 on all six clearing GLs), R2
   makes 0 false matches, the close rate and precision are compared with Phase 4b, and
   stage timings are recorded.

## Step 3 - Incremental writes (from the design in SUBLEDGER_SIZING.md)

1. Implement the lookback-window approach for generate-settlement first, then the other
   stages the design covers.
2. Prove equivalence locally: an incremental run plus the earlier full run gives the same
   rows (by hash) as a full rebuild, on the sample book.
3. On the cluster: run the daily incremental for the next as_of and compare a sample
   against a full rebuild. Report the runtime against the design's estimate (about
   22 minutes).
4. Switch the DAG to incremental mode, with a weekly full rebuild (Sunday) as a safety
   net, configurable in config/subledger.yaml.

## Step 4 - platform_ctl restart fix: done

Done in [PR #3](https://github.com/partomia/Spend-Analytics/pull/3), merged to main as 85ad5d5
and already merged into feature/subledger (R1 follow-up, step 5). Nothing to do in this session.

## Follow-up - R41 out of sample (next 3 nights)

R41's date and network rule was chosen against break_truth on the 2026-12-03 book, so its
"0 false matches" there is in sample. After each of the next 3 scheduled DAG runs
(as_of 2026-12-04, -05, -06), run `scripts/subl_r2_oos.py --as-of <as_of>`: R2's false
matches among that night's new pairs only (in recon_match at as_of, not at as_of - 1). Report
the count each night and every false pair. Do not adjust the rule on the same data again
without saying so.

## Done when

- R41-R43 are implemented and tested.
- The versioned rebuild has all 30 checks green.
- R2 makes 0 false matches.
- Incremental mode is proven equal to a full rebuild and is live in the DAG.

Then write a PROJECT_LOG entry, commit, push feature/subledger, and stop.
