"""subledger/scorer.py's served answers: the amount difference in every band and the runtime block."""

import platform
from datetime import date

import numpy as np
import pytest
import sklearn
from sklearn.linear_model import LogisticRegression

from subledger import config, scorer
from subledger.feature_names import FEATURES


@pytest.fixture
def ctx(monkeypatch):
    monkeypatch.setenv("SUBL_SCORER_REGISTRY_VERSION", "2")
    x = np.zeros((4, len(FEATURES)))
    x[2:, FEATURES.index("same_ref_norm")] = 1
    model = LogisticRegression().fit(x, [0, 0, 1, 1])
    return scorer.Context(gold=None, model=model, threshold=0.9, as_of=date(2026, 12, 6), version=4,
                          suggest_threshold=0.6, local_run_id="151848a3")


def _pair(**kw):
    return {"action": "match", "pair": {**dict.fromkeys(FEATURES, 0), **kw}}


def test_every_band_carries_the_amount_difference(ctx):
    tol = float(config.settings()["recon"]["amount_tolerance"])
    same = scorer.score(_pair(), ctx)
    assert same["decision"] == "NO_MATCH"
    assert (same["amount_diff"], same["amount_diff_pct"], same["amount_mismatch"]) == (0.0, 0.0, False)
    off = scorer.score(_pair(amount_diff=-310.0, amount_diff_pct=-0.1, abs_amount_diff_pct=0.1), ctx)
    assert off["decision"] == "NO_MATCH" and "proposed_amount" not in off      # not a match, so nothing proposed
    assert (off["amount_diff"], off["amount_diff_pct"], off["amount_mismatch"]) == (-310.0, -0.1, True)
    within = scorer.score(_pair(amount_diff=tol / 2), ctx)
    assert within["amount_mismatch"] is False
    assert scorer.amount(None, None) == {"amount_diff": None, "amount_diff_pct": None, "amount_mismatch": None}


def test_every_answer_has_the_runtime_block(ctx):
    want = {"model": config.settings()["registry"]["model_name"], "registry_version": 2, "model_version": 4,
            "local_run_id": "151848a3", "as_of": "2026-12-06", "numpy": np.__version__,
            "scikit_learn": sklearn.__version__, "python": platform.python_version()}
    assert scorer.score(_pair(), ctx)["runtime"] == want
    assert scorer.score({"action": "nope"}, ctx)["runtime"] == want
    assert scorer.score({"action": "match"}, ctx)["runtime"] == want              # missing field: an error


def test_without_the_registry_version_the_block_says_so(ctx, monkeypatch):
    monkeypatch.delenv("SUBL_SCORER_REGISTRY_VERSION")
    assert scorer.score(_pair(), ctx)["runtime"]["registry_version"] is None
