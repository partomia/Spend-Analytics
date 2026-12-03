"""
Sub-ledger scorer (Phase 5, R29): match, classify_break and explain_balance.

Local only for now: a local Spark session on the Iceberg Hadoop catalog (data/warehouse) and the
champion of the local MLflow registry (subledger/tracking.py). Not deployed to CAI; when it is,
the context will read gold through Impala like cai/model/predict.py. Request / response format:
see subledger/scoring.py; cai/subledger/model/test_endpoint.py --local exercises all three actions.
A SUGGEST-band candidate answers REVIEW_RANKED until the band is released (R34).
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

from subledger.scoring import load_context, score  # noqa: E402

try:
    import cml.models_v1 as models

    cml_model = models.cml_model
except ImportError:  # outside CAI (local tests)
    def cml_model(fn):
        return fn

_CTX = None


def context():
    """Started on the first request: the local Spark session and the champion."""
    global _CTX
    if _CTX is None:
        from run_cde_local import local_spark

        spark = local_spark(Path(os.environ.get("SUBL_WAREHOUSE", ROOT / "data" / "warehouse")),
                            os.environ.get("SUBL_DRIVER_MEMORY", "8g"))
        spark.sparkContext.setLogLevel("ERROR")
        _CTX = load_context(spark)
    return _CTX


@cml_model
def predict(args):
    return score(args, context())
