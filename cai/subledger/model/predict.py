"""
CAI model subledger-scorer (Phase 5b, R29): match, classify_break and explain_balance.

subledger/scorer.py on gold, pandas only: Impala on CAI (SUBL_IMPALA_USER / SUBL_IMPALA_PASSWORD from the
project environment), a local Spark session on the Iceberg Hadoop catalog (data/warehouse) elsewhere.
The champion is the one ci/deploy_subl_scorer.py exported into the build (subledger/champion_bundle.py:
a build's git snapshot leaves out the gitignored file store), locally the file-store champion; either
is checked against the registered version (SUBL_SCORER_LOCAL_RUN_ID, set on the deployment). On CAI the context loads
when the replica starts, so a build that cannot serve (no champion, the wrong one, no gold) fails its
deployment and ci/model_deploy.py redeploys the last good build. The replica then follows the latest
dq-passed as_of in-process (scorer.Freshness, R48): no restart is needed for a newer run.
Request / response format: see subledger/scorer.py; cai/subledger/model/test_endpoint.py checks all three
actions (--local in-process, --remote against the deployment).
"""

import os
import sys
from pathlib import Path


def _repo_root() -> Path:
    try:
        return Path(__file__).resolve().parents[3]
    except NameError:
        return Path(os.getcwd())


ROOT = _repo_root()
sys.path[:0] = [str(ROOT), str(ROOT / "scripts")]

from subledger import scorer  # noqa: E402

try:
    import cml.models_v1 as models

    cml_model = models.cml_model
except ImportError:  # outside CAI (local tests)
    def cml_model(fn):
        return fn

ON_CAI = bool(os.environ.get("CDSW_PROJECT_ID"))
_FRESH = None


def context():
    """Impala on CAI; locally a Spark session on the local warehouse, through the same reader. The served
    context, on the latest dq-passed as_of (R48)."""
    global _FRESH
    if _FRESH is None:
        from subledger import gold_reader
        if ON_CAI:
            gold = gold_reader.connect()
        else:
            from run_cde_local import local_spark

            spark = local_spark(Path(os.environ.get("SUBL_WAREHOUSE", ROOT / "data" / "warehouse")),
                                os.environ.get("SUBL_DRIVER_MEMORY", "8g"))
            spark.sparkContext.setLogLevel("ERROR")
            gold = gold_reader.connect(spark)
        from subledger import champion_bundle
        bundle = champion_bundle.load()
        if ON_CAI and bundle is None:
            raise RuntimeError(f"no champion in this build ({champion_bundle.DIR}): deploy through the CAI job "
                               "subl-deploy-scorer, which exports it before the build")
        ctx = scorer.load(gold, champion=bundle)
        _FRESH = scorer.Freshness(ctx)
        print(f"subledger-scorer: champion v{ctx.version} (run {ctx.local_run_id}), "
              f"threshold {ctx.threshold:.6f}, as of {ctx.as_of}, as_of refresh every {_FRESH.ttl_s:.0f} s",
              flush=True)
    return _FRESH.current()


if ON_CAI:
    # a replica that fails here restarts and the deployment stays "deploying", with no log the API v2
    # key can read: the traceback goes to subl_ref.job_errors, as a job's does
    print(f"subledger-scorer: loading, python {sys.version.split()[0]}", flush=True)
    try:
        context()
    except BaseException as e:
        import traceback

        from subledger import job_log
        job_log.record_error("subledger-scorer", e, traceback.format_exc())
        raise


@cml_model
def predict(args):
    return scorer.score(args, context())
