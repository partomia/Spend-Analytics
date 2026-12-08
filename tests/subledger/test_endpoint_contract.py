"""cai/subledger/model/test_endpoint.py: the checks of the live contract test, on canned answers."""

import math

from tests.conftest import ROOT, _load

te = _load(ROOT / "cai" / "subledger" / "model" / "test_endpoint.py")
CHAMP = {"model_version": 4, "match_threshold": 0.909, "suggest_threshold": 0.609}
ROW = {"l_amount": 3100.0, "days_open": 2, "batch_size": 2600}


def test_the_identical_pair_is_features_py_on_a_copy_of_the_item():
    p = te.identical_pair(ROW)
    from subledger.feature_names import FEATURES
    assert set(p) == set(FEATURES)
    assert (p["amount_diff"], p["abs_amount_diff_pct"], p["day_diff"], p["ref_edit_distance"]) == (0, 0, 0, 0)
    assert p["ref_jaro_winkler"] == 1.0 and p["same_ref_norm"] == p["same_channel"] == p["r3_suggested"] == 1
    assert p["log_amount"] == math.log10(3100.0) and p["days_open"] == 2 and p["break_is_ledger"] == 1
    c = te.identical_pair(ROW, 0.10)
    assert abs(c["amount_diff"] + 310.0) < 1e-6 and abs(c["abs_amount_diff_pct"] - 0.10) < 1e-12
    assert c["r3_suggested"] == 0                      # R3's key holds the amount


def test_the_band_follows_the_score_and_the_thresholds():
    assert te.band(0.95, 0, 0.909, 0.609, 0.01) == {"MATCH"}
    assert te.band(0.95, 5, 0.909, 0.609, 0.01) == {"MATCH_WITH_EXCEPTION"}
    assert te.band(0.70, 0, 0.909, 0.609, 0.01) == {"SUGGEST", "REVIEW_RANKED"}
    assert te.band(0.50, 0, 0.909, 0.609, 0.01) == {"NO_MATCH"}


def test_a_match_answer_is_checked_against_the_champion():
    ok = {"model_version": 4, "threshold": 0.909, "suggest_threshold": 0.609,
          "candidates": [{"score": 0.99, "amount_diff": 0, "decision": "MATCH"},
                         {"score": 0.40, "amount_diff": -9, "decision": "NO_MATCH"}]}
    assert te.check_band("top_pair", ok, CHAMP, 0.01) == []
    wrong = {**ok, "model_version": 3, "threshold": 0.917,
             "candidates": [{"score": 0.95, "amount_diff": 0, "decision": "NO_MATCH"}]}
    bad = te.check_band("top_pair", wrong, CHAMP, 0.01)
    assert len(bad) == 3 and any("model_version 3" in b for b in bad) and any("gives NO_MATCH" in b for b in bad)


def test_the_invariants_need_auto_for_the_copy_and_a_flag_for_the_changed_amount():
    base = {"score": 0.99, "threshold": 0.909}
    assert te.check("identical_pair", {**base, "decision": "MATCH"}) == []
    assert te.check("identical_pair", {**base, "decision": "NO_MATCH"})
    flagged = {"score": 0.5, "threshold": 0.909, "decision": "NO_MATCH", "amount_diff": -310.0}
    assert te.check("changed_pair", flagged) == []
    assert any("does not flag" in b for b in te.check("changed_pair", {**flagged, "amount_diff": None}))
    assert any("AUTO-matched" in b for b in te.check("changed_pair", {**flagged, "decision": "MATCH_WITH_EXCEPTION"}))
