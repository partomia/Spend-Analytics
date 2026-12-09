# Phase 5.2 session - sub-ledger scorer: controlled fallback test

**Status (2026-12-09):** the fallback on the **"failed" path is proven live**: deployment c5a16880 of the
first R48 build (02c968fc) reported "failed" 2 min 43 s after creation; subl-deploy-scorer
0y5u4udftb3olv4d redeployed the last good build 7919f375 (deployment 0f5d94d6) with no manual step, and the
endpoint was down about **3.3 min** (05:27:59 to about 05:31:19 UTC). The **"stuck deploying" path** (the
8-minute stall rule) is **still to test**: this session's breaking flag must make the replica restart and
stay "deploying", not fail.

Read first: docs/SUBLEDGER_SPEC.md (R29, R46, R47, R48), the 2026-12-08 and 2026-12-09 entries in docs/PROJECT_LOG.md,
ci/model_deploy.py, ci/deploy_subl_scorer.py, cai/subledger/model/predict.py and .cursor/rules/*.mdc.

Rules for this session:
- Cluster work only in the cluster window (02:15-19:45 UTC, not 05:45-06:45 on the 1st). The test should
  take ~12 min (8 min stall limit, then the fallback) and at most ~45 min (the deploy job's timeout):
  start it by 18:45 UTC at the latest.
- A quiet window: no subledger_pipeline run active (its CAI tasks end by ~04:00 UTC) and nobody using
  the endpoint. Ravi's "go" before step 2.
- One subl-deploy-scorer run at a time; never a second deploy while one is in progress. A timed-out
  submit is looked up before anything else.
- set -o pipefail on filtered commands; report exit codes.
- Spend's project, jobs and models are not touched.

## Step 0 - Before

1. subledger-scorer serves the build and deployment the latest rebuild left (on 2026-12-09, after the
   R48 deploy; not d4bc859e any more), v2: note its build, deployment and environment. That build is
   the last good one the fallback must bring back.
2. One live match call answers, with runtime.registry_version 2, numpy 1.26.4 and runtime.as_of the
   latest dq-passed as_of (R48).
3. subl-deploy-scorer's stall limit: the default 8 min (`STALL_MIN` in ci/deploy_subl_scorer.py), unless
   SUBL_DEPLOY_STALL_MIN is set in the job or project environment; note which.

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
   - the new replica fails at import. It may report "failed" (3385588e did, after ~3 min): the job falls
     back at once. Or it restarts and stays "deploying" (predict.py's comment; 7558182d stayed so for 94
     min on 2026-12-08): the job treats 8 min of "deploying" with no healthy replica as a failure
     (ci/model_deploy.wait, stall_s), stops that deployment and falls back then, not at the 25-min
     NEW_DEADLINE_S, which stays as the outer limit;
   - the fallback is a new deployment of the last good build from step 0 (a new deployment id), with
     its deployment's environment; it should be up in ~1-2 min;
   - the job exits 1 (the new build failed) and its run ends ENGINE_FAILED, by design.
4. Pass when, with no manual step:
   - the fallback deployment of the last good build is "deployed", with SUBL_SCORER_REGISTRY_VERSION 2
     and no SUBL_SCORER_FAIL_IMPORT;
   - the probe answers again with registry_version 2 and numpy 1.26.4;
   - subl_ref.job_errors has the import error from the broken replica.

## Step 3 - Measure and report

- Endpoint downtime: from the first failed probe to the first good one after the fallback. Expected:
  about 8 min (the stall limit, or ~3 min if the deployment reports "failed") plus the fallback's 1-2 min.
- Split it into: the old deployment stopping to the new one failing or stalling (which of the two, and
  when the job logged "deploying with no healthy replica for 8 min"), then the fallback's deploy time.
  If the failure was detected only at the 25-min deadline, the stall rule did not fire: report why; do
  not change the code in this session.
- Report the job's run id, its status and runtime, the build and deployment ids, and the probe log's
  timestamps.
- PROJECT_LOG, commit, push, sync the subl CDE repository. Stop on any NO-GO, for example if the
  fallback does not come up: then redeploy step 0's last good build by hand (one deploy) and report.
