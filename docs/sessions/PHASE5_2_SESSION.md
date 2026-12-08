# Phase 5.2 session - sub-ledger scorer: controlled fallback test

Read first: docs/SUBLEDGER_SPEC.md (R29, R46, R47), the 2026-12-08 entries in docs/PROJECT_LOG.md,
ci/model_deploy.py, ci/deploy_subl_scorer.py, cai/subledger/model/predict.py and .cursor/rules/*.mdc.

Rules for this session:
- Cluster work only in the cluster window (02:15-19:45 UTC, not 05:45-06:45 on the 1st). The test takes
  up to ~45 min (the deploy job's timeout): start it by 18:45 UTC at the latest.
- A quiet window: no subledger_pipeline run active (its CAI tasks end by ~04:00 UTC) and nobody using
  the endpoint. Ravi's "go" before step 2.
- One subl-deploy-scorer run at a time; never a second deploy while one is in progress. A timed-out
  submit is looked up before anything else.
- set -o pipefail on filtered commands; report exit codes.
- Spend's project, jobs and models are not touched.

## Step 0 - Before

1. subledger-scorer serves build 7919f375 / deployment d4bc859e (v2), or whatever is serving then:
   note its build, deployment and environment. That build is the last good one the fallback must
   bring back.
2. One live match call answers, with runtime.registry_version 2 and numpy 1.26.4.

## Step 1 - The breaking flag (code, tests, push, sync; no deploy yet)

1. `cai/subledger/model/predict.py`: with `SUBL_SCORER_FAIL_IMPORT=1` in the deployment's environment
   the module raises at import, on CAI only, before `context()`. The error goes to subl_ref.job_errors
   like any start-up failure.
2. `ci/deploy_subl_scorer.py --break-for-test`: adds `SUBL_SCORER_FAIL_IMPORT=1` to the new build's
   deployment environment only. The fallback redeploys the last good build with that build's own
   environment, so it never carries the flag; a test asserts it. The job switch is
   `SUBL_DEPLOY_BREAK_TEST=1` (implies `--rebuild`).
3. Unit tests: the flag fails the import; the fallback deployment's environment has no flag.
   Full suite, commit, push, subl-sync-code (EXPECTED_GIT_SHA), file sizes checked.

## Step 2 - The test (on Ravi's go)

1. Start a probe on the laptop: one `match` call every 10 s, logging the UTC time, HTTP status and
   runtime.registry_version, to a file. It is a measurement, not a stage chain: it runs only while the
   deploy job runs and stops when the job ends.
2. Run subl-deploy-scorer once, `{"SUBL_DEPLOY_BREAK_TEST": "1"}`, with the safe starter.
3. What should happen (ci/model_deploy.deploy):
   - the new build is created and auto-deployed; CAI stops the serving deployment once the new one
     starts (a817ecca stopped 45 s after d4bc859e was created on 2026-12-08), so the endpoint goes
     down here;
   - the new replica fails at import. It may restart and stay "deploying" (predict.py's comment)
     rather than report "failed" (3385588e did report failed after ~3 min). Either way the job
     waits at most NEW_DEADLINE_S (25 min), stops it, and redeploys the last good build;
   - the fallback is a new deployment of build 7919f375 (a new deployment id, not d4bc859e itself),
     with d4bc859e's environment; it should be up in ~1-2 min;
   - the job exits 1 (the new build failed) and its run ends ENGINE_FAILED, by design.
4. Pass when, with no manual step:
   - the fallback deployment of the last good build is "deployed", with SUBL_SCORER_REGISTRY_VERSION 2
     and no SUBL_SCORER_FAIL_IMPORT;
   - the probe answers again with registry_version 2 and numpy 1.26.4;
   - subl_ref.job_errors has the import error from the broken replica.

## Step 3 - Measure and report

- Endpoint downtime: from the first failed probe to the first good one after the fallback.
- Split it into: the old deployment stopping to the new one failing (or reaching 25 min), then the
  fallback's deploy time. If the failure was only detected at the 25-min deadline, propose a fix (fail
  fast when the replica restarts, or a shorter NEW_DEADLINE_S); do not change it in this session.
- Report the job's run id, its status and runtime, the build and deployment ids, and the probe log's
  timestamps.
- PROJECT_LOG, commit, push, sync the subl CDE repository. Stop on any NO-GO, for example if the
  fallback does not come up: then redeploy build 7919f375 by hand (one deploy) and report.
