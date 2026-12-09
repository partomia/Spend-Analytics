"""
The CAI projects ci/setup_cai.py builds, one profile each (docs/SUBLEDGER_SPEC.md, R2, R37).

  spend      rsingh-spend-analytics: Spend's jobs, spend-scorer and the Spend Insights Console,
             exactly what setup_cai.py built before profiles (tests/test_ci_trigger.py checks it).
  subledger  rsingh-subledger, cloned from the same repo and kept on feature/subledger
             (GIT_BRANCH): subl-sync-code, subl-model-training, subl-model-evaluation
             (SUBL_EVAL_REGISTER=1: the evaluation registers the gated champion in the CAI
             Registry in its own engine), subl-score-breaks, subl-deploy-scorer and
             subl-register-champion (the same registration alone), and the model
             subledger-scorer. No job depends on another: the sub-ledger DAG
             (cde/dags/subledger_dag.py) starts each with the night's as_of, which a dependent
             run would not get. The application Sub-ledger Reconciliation Cockpit
             (app/subledger/run.py, Phase 6) on the Second Resource Group. Its own API v2 and Model API
             keys (SUBL_CAI_API_KEY, SUBL_ENDPOINT_API_KEY), so either project rotates alone.

A CAI job run takes no arguments: the run's environment (the DAG's SUBL_AS_OF / SUBL_RUN_ID), else the
project environment's, pins the run it reads (default: the latest run for Spend's last txn_date).

The sub-ledger jobs are pandas only (R44, Decision 64): the CDE stage build-training-set builds the
point-in-time features in Spark (gold match_training_labelled, match_scoring_set; R45) and the jobs read them
through Impala (subledger/gold_reader.py), so none takes the Spark runtime add-on. Profiles still
carry add-ons (addons: [...]) for any job that needs one; setup_cai removes add-ons a job has beyond
those (CAI's own hadoop-cli add-on aside) and deletes the profile's retired_jobs. Pure Python, no cmlapi.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from ci import cai_jobs

GIT_URL = "https://github.com/partomia/Spend-Analytics"
SPARK_ADDON = "spark354-26.1-h2"
# a job's resource_group_id (GET /api/v2/resourcegroups); a job without one is not checked (Spend's)
DEFAULT_RESOURCE_GROUP, SECOND_RESOURCE_GROUP = 0, 3


@dataclass(frozen=True)
class Profile:
    name: str                                  # the CAI project
    description: str
    host_env: tuple[str, ...]                  # the first one set is the workbench URL
    key_env: str                               # the API v2 key setup_cai calls with
    env_from_caller: tuple[str, ...]           # copied into the project environment, never printed
    project_env: dict
    jobs: list                                 # name, script, cpu, memory[, parent, addons, timeout,
                                               # resource_group_id]
    model: dict | None
    endpoint_prefix: str                       # <prefix>_URL / _ACCESS_KEY / _API_KEY
    app: dict | None = None
    id_vars: tuple[tuple[str, str], ...] = field(default=())   # (job, variable) printed for Airflow
    git_url: str = GIT_URL
    retired_jobs: tuple[str, ...] = ()         # deleted if present (jobs the profile no longer runs)

    def build_body(self, project_id: str, model_id: str, comment: str = "") -> dict:
        """A build of the profile's model that deploys itself when built."""
        m = self.model
        return {"project_id": project_id, "model_id": model_id, "file_path": m["file"], "function_name": "predict",
                "kernel": "python3", "runtime_identifier": cai_jobs.RUNTIME, "comment": comment,
                "auto_deploy_model": True,
                "auto_deployment_config": {"cpu": m["cpu"], "memory": m["memory"], "replicas": 1}}


SPEND = Profile(
    name="rsingh-spend-analytics",
    description="Spend Analytics: categorise, personas, forecast, signals (github.com/partomia/Spend-Analytics)",
    host_env=("SPEND_CAI_HOST",),
    key_env="SPEND_CAI_API_KEY",
    env_from_caller=("SPEND_IMPALA_USER", "SPEND_IMPALA_PASSWORD"),
    project_env={"HF_HOME": "/home/cdsw/.hf_cache"},
    jobs=cai_jobs.JOBS,
    model=cai_jobs.MODEL,
    endpoint_prefix="SPEND_ENDPOINT",
    app={"name": "Spend Insights Console", "subdomain": "rsingh-spend-insights", "script": "app/run.py",
         "cpu": 2, "memory": 4, "description": "Streamlit console over the published spend run"},
    id_vars=(("spend-categorise", "SPEND_CAI_CATEGORISE_JOB_ID"),
             ("spend-feature-engineering", "SPEND_CAI_FEATURES_JOB_ID"),
             ("spend-model-training", "SPEND_CAI_TRAIN_JOB_ID"),
             ("spend-model-evaluation", "SPEND_CAI_EVALUATE_JOB_ID")),
)

SUBLEDGER = Profile(
    name="rsingh-subledger",
    description="Sub-ledger reconciliation: match model, gate, scorer (github.com/partomia/Spend-Analytics, "
                "branch feature/subledger)",
    host_env=("SUBL_CAI_HOST", "SPEND_CAI_HOST"),
    key_env="SUBL_CAI_API_KEY",
    env_from_caller=("SUBL_IMPALA_USER", "SUBL_IMPALA_PASSWORD"),
    # R46: every pip in the project runs under the runtime's freeze; subl-sync-code installs the sub-ledger's own list
    project_env={"HF_HOME": "/home/cdsw/.hf_cache", "GIT_BRANCH": "feature/subledger", "SUBL_EVAL_REGISTER": "1",
                 "PIP_CONSTRAINT": "/home/cdsw/ci/cai_runtime_constraints.txt",
                 "SYNC_REQUIREMENTS": "requirements-subledger.txt"},
    # R47: Second Resource Group (m5.8xlarge, 32 vCPU / 128 GiB nodes, autoscale 4-8) schedules in seconds where
    # the default group's nodes stall; subl-model-evaluation moved there too on 2026-12-09 (Ravi). The
    # subledger-scorer deployment stays on the default group.
    jobs=[
        {"name": "subl-sync-code", "script": "cai/jobs/sync_code.py", "cpu": 4, "memory": 8,
         "resource_group_id": SECOND_RESOURCE_GROUP},
        {"name": "subl-model-training", "script": "cai/subledger/jobs/train_models.py", "cpu": 4, "memory": 8,
         "resource_group_id": SECOND_RESOURCE_GROUP},
        {"name": "subl-model-evaluation", "script": "cai/subledger/jobs/evaluate_models.py", "cpu": 2, "memory": 24,
         "resource_group_id": SECOND_RESOURCE_GROUP},
        {"name": "subl-score-breaks", "script": "cai/subledger/jobs/score_breaks.py", "cpu": 4, "memory": 8,
         "resource_group_id": SECOND_RESOURCE_GROUP},
        # timeout (minutes) covers ci/deploy_subl_scorer.py's waits, inside the DAG's 50-minute deploy limit
        {"name": "subl-deploy-scorer", "script": "cai/subledger/jobs/deploy_scorer.py", "cpu": 4, "memory": 8,
         "timeout": 45, "resource_group_id": SECOND_RESOURCE_GROUP},
        # manual: the nightly registration runs inside subl-model-evaluation (no second engine)
        {"name": "subl-register-champion", "script": "cai/subledger/jobs/register_champion.py", "cpu": 4,
         "memory": 8, "resource_group_id": SECOND_RESOURCE_GROUP},
    ],
    model={"name": "subledger-scorer", "file": "cai/subledger/model/predict.py", "cpu": 2, "memory": 8,
           "description": "Sub-ledger match, classify_break and explain_balance (R29)"},
    endpoint_prefix="SUBL_ENDPOINT",
    # Phase 6: app/subledger/run.py installs requirements-subledger-app.txt (Streamlit) under the constraints itself,
    # so requirements-subledger.txt and the scorer build stay without it
    app={"name": "Sub-ledger Reconciliation Cockpit", "subdomain": "rsingh-subledger-cockpit",
         "script": "app/subledger/run.py", "cpu": 2, "memory": 8, "resource_group_id": SECOND_RESOURCE_GROUP,
         "description": "Streamlit cockpit over the sub-ledger gold tables (Impala) and subledger-scorer"},
    id_vars=(("subl-sync-code", "SUBL_CAI_SYNC_JOB_ID"), ("subl-model-training", "SUBL_CAI_TRAIN_JOB_ID"),
             ("subl-model-evaluation", "SUBL_CAI_EVALUATE_JOB_ID"), ("subl-score-breaks", "SUBL_CAI_SCORE_JOB_ID"),
             ("subl-deploy-scorer", "SUBL_CAI_DEPLOY_JOB_ID"), ("subl-register-champion", "SUBL_CAI_REGISTER_JOB_ID")),
    retired_jobs=("subl-feature-engineering",),   # replaced by the CDE stage build-training-set (R44)
)

PROFILES = {"spend": SPEND, "subledger": SUBLEDGER}
