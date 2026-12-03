"""Phase 5 units (R23-R27): the threshold on the ops labels, the time split and its widening,
one-to-one decisions, the gate's PASS / FAIL lines, the Wilson bound, triage rules and their truth
mapping, and the local MLflow registry (champion = highest registered version)."""

from datetime import date, timedelta

import numpy as np
import pandas as pd
import pytest

from subledger import config, evaluation, features, gate, match_model, triage


def test_threshold_is_the_lowest_score_meeting_the_precision():
    s = np.array([0.99, 0.98, 0.97, 0.96, 0.5, 0.4])
    y = np.array([1, 1, 1, 0, 1, 0])
    assert match_model.threshold(s, y, 1.0) == 0.97
    assert match_model.threshold(s, y, 0.75) == 0.5        # 4 of the 5 at or above 0.5
    assert match_model.threshold(s, y, 0.0) == 0.4
    assert match_model.threshold(np.array([0.9]), np.array([0]), 0.5) == float("inf")
    # a tie block counts whole
    assert match_model.threshold(np.array([0.9, 0.9, 0.8]), np.array([1, 0, 1]), 1.0) == float("inf")


def _labelled(days: int, per_day: int = 10, pos_every: int = 2) -> pd.DataFrame:
    d0 = date(2026, 1, 1)
    rows = [{"score_date": d0 + timedelta(days=i), "label": 1 if j % pos_every == 0 else 0}
            for i in range(days) for j in range(per_day)]
    return pd.DataFrame(rows)


def test_split_is_consecutive_and_widens_to_the_minimum(monkeypatch):
    df = _labelled(100)
    base = config.settings()

    def need(n):
        monkeypatch.setattr(config, "settings", lambda: {**base, "gate": {**base["gate"], "min_test_positives": n}})
    need(50)
    s = match_model.split(df)
    assert s["train_end"] < s["val_end"] and not s["widened"]
    tr, va, te = (match_model.window(df, s, w) for w in ("train", "validate", "test"))
    assert tr["score_date"].max() < va["score_date"].min() and va["score_date"].max() < te["score_date"].min()
    assert len(tr) + len(va) + len(te) == len(df)
    need(150)                       # the 20-day test window holds 100 positives
    s2 = match_model.split(df)
    assert s2["widened"] and s2["test_positives"] >= 150 and s2["val_end"] < s["val_end"]


def test_decide_is_one_to_one_day_by_day():
    df = pd.DataFrame({
        "pair_id": list("abcde"), "break_side": ["LEDGER"] * 4 + ["SETTLEMENT"],
        "item_id": ["L1", "L1", "L2", "L3", "S9"], "l_id": ["L1", "L1", "L2", "L3", "L2"],
        "stl_line_id": ["S1", "S2", "S1", "S3", "S9"],
        "score_date": [date(2026, 1, 1)] * 4 + [date(2025, 12, 31)]})
    out = match_model.decide(df, np.array([0.9, 0.95, 0.99, 0.2, 0.6]), 0.5)
    # day 1: S9-L2 first; day 2: L1-S2 (best of L1); L2 is taken; L3 is under the threshold
    assert list(out["pair_id"]) == ["e", "b"]


def test_gate_lines_and_failures():
    cfg = config.settings()["gate"]
    good = {"model_precision": 0.999, "model_precision_wilson_lb": 0.997, "model_matches": 4000,
            "model_false_matches": 4, "combined_precision": 0.9999, "automation_share": 0.1,
            "automated_confirmations": 400, "manual_confirmations": 4000, "median_days_saved": 2.0,
            "test_positives": 1200, "feature_hash": "h", "triage_macro_f1": 0.9}
    passed, lines = gate.evaluate(good, cfg, "h")
    assert passed and all(x.startswith(("PASS", "INFO")) for x in lines)
    assert any("Wilson 95% lower bound 0.997, 4 false of 4000" in x for x in lines)
    for k, v in {"model_precision": 0.99, "combined_precision": 0.98, "automation_share": 0.0,
                 "median_days_saved": None, "test_positives": 999, "feature_hash": "other"}.items():
        passed, lines = gate.evaluate({**good, k: v}, cfg, "h")
        assert not passed and sum(x.startswith("FAIL") for x in lines) == 1, k
    # triage below its floor is reported, not failed (R26)
    passed, lines = gate.evaluate({**good, "triage_macro_f1": 0.5}, cfg, "h")
    assert passed and any("a classifier on ops_resolution is due" in x for x in lines)


def test_wilson_lower_bound():
    assert evaluation.wilson_lower(0, 0) is None
    assert evaluation.wilson_lower(362, 362) == pytest.approx(0.98955, abs=1e-4)
    assert evaluation.wilson_lower(995, 1000) < 0.995 < evaluation.wilson_lower(9990, 10000)


def test_triage_rules_and_their_truth():
    thr = float(config.settings()["ops"]["writeoff_threshold"])
    m = float(config.settings()["triage"]["match_score"])
    assert triage.classify(m, 5000, True, None) == "MATCH"
    assert triage.classify(None, thr, True, None) == "WRITE_OFF"
    assert triage.classify(0.0, 5000, True, None) == "CLAIM"
    assert triage.classify(0.0, -5000, False, "REVERSAL") == "CUSTOMER_CREDIT"
    assert triage.classify(float("nan"), 5000, False, "CREDIT") == "ESCALATE"
    t = evaluation.triage_truth
    assert t(None, None, 5000) == t("TIMING", None, 5000) == t("REVERSAL", "two_sided x", 5000) == "MATCH"
    assert t("MISSING_IN_SETTLEMENT", None, thr) == "WRITE_OFF"
    assert t("MISSING_IN_SETTLEMENT", None, 5000) == t("REVERSAL", "timeout x", 5000) == "CLAIM"
    assert t("REVERSAL", "deemed x", 5000) == "CUSTOMER_CREDIT"
    assert t("MISSING_IN_LEDGER", None, 5000) == t("DUPLICATE", None, 5000) == "ESCALATE"
    assert set(triage.SUGGESTION) == set(triage.ACTIONS)


def test_feature_hash_tracks_the_definition(monkeypatch):
    h = features.feature_hash()
    monkeypatch.setattr(features, "FEATURES", [*features.FEATURES, "extra"])
    assert features.feature_hash() != h


def test_registry_champion_is_the_highest_version(tmp_path, monkeypatch):
    pytest.importorskip("mlflow")
    from sklearn.dummy import DummyClassifier

    from subledger import tracking
    s = config.settings()
    monkeypatch.setattr(config, "settings", lambda: {**s, "tracking": {**s["tracking"], "uri": str(tmp_path / "ml")}})
    assert tracking.champion() is None
    clf = DummyClassifier(strategy="prior").fit([[0], [1]], [0, 1])
    f = tmp_path / "f.json"
    f.write_text("{}")
    runs = [tracking.log_training({"as_of": f"2026-01-0{i}", "threshold": 0.9 + i / 100, "feature_hash": "h"},
                                  {"m": 1.0}, clf, [f]) for i in (1, 2)]
    tracking.log_gate(runs[0], {"model_precision": 1.0}, True, ["PASS x"])
    assert tracking.register(runs[0]) == 1
    assert tracking.champion()["version"] == 1
    assert tracking.register(runs[1]) == 2          # a later PASS becomes the champion
    model, champ = tracking.load_champion()
    assert champ["version"] == 2 and champ["threshold"] == pytest.approx(0.92) and model.predict([[0]]) is not None
