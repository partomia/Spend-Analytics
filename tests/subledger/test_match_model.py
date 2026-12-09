"""Phase 5 / 5.1 units (R23-R27, R30-R33): the threshold on a precision floor, the time split and
its widening, one-to-one decisions and the two bands, the operating point on the curves, the gate's
PASS / FAIL lines, the Wilson bound, triage rules and their truth mapping, and the local MLflow
registry (champion = highest registered version, its operating point from the version's tags)."""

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


def test_decide_bands_suggest_only_what_auto_left_free():
    df = pd.DataFrame({
        "pair_id": list("abcd"), "break_side": ["LEDGER"] * 4, "item_id": ["L1", "L1", "L2", "L3"],
        "l_id": ["L1", "L1", "L2", "L3"], "stl_line_id": ["S1", "S2", "S1", "S3"],
        "score_date": [date(2026, 1, 1)] * 4})
    out = match_model.decide_bands(df, np.array([0.99, 0.8, 0.85, 0.7]), 0.9, 0.6)
    # AUTO takes L1-S1; L1 and S1 are no longer free, so SUGGEST is L3-S3 only
    assert list(zip(out["pair_id"], out["band"])) == [("a", "AUTO_MATCH"), ("d", "SUGGEST")]
    assert list(match_model.decide_bands(df, np.array([0.99, 0.8, 0.85, 0.7]), 0.9, None)["pair_id"]) == ["a"]


def _curve_world(n: int = 3000, noise: float = 0.01) -> tuple[pd.DataFrame, pd.Series]:
    """n breaks, one true candidate each scoring high and one false scoring low; the team's label of
    a true pair is wrong for a noise share (it confirmed another line)."""
    rng = np.random.default_rng(0)
    rows = []
    for i in range(n):
        for true in (True, False):
            rows.append({"pair_id": f"{i}{true}", "break_side": "LEDGER", "item_id": f"L{i}", "l_id": f"L{i}",
                         "stl_line_id": f"S{i}" if true else f"X{i}", "score_date": date(2026, 1, 1 + i % 28),
                         "score": rng.uniform(0.9, 1.0) if true else rng.uniform(0.0, 0.95), "truth": true})
    df = pd.DataFrame(rows)
    flip = rng.random(len(df)) < noise
    df["label"] = np.where(flip, ~df["truth"], df["truth"]).astype(float)
    return df.drop(columns="truth"), df["truth"]


def test_operating_point_bands_and_noise_gap():
    val, truth = _curve_world()
    op = evaluation.operating_point(val, truth)
    target = config.settings()["model"]["operating_point"]["auto_precision"]
    a = op["auto_point"]
    assert a and a["truth_precision"] >= target and a["truth_wilson_lb"] >= target
    assert a["ops_precision"] >= op["ops_target"] and op["ops_target"] == pytest.approx(target - op["noise_gap"])
    assert op["noise_gap"] > 0                      # the labels understate the truth
    assert op["suggest_threshold"] is None or op["suggest_threshold"] < op["auto_threshold"]
    assert op["phase5"]["threshold"] >= op["auto_threshold"]
    # too few matches for the Wilson bound: no AUTO point, and the reason says so
    small, st = _curve_world(200)
    op2 = evaluation.operating_point(small, st)
    assert op2["auto_threshold"] is None and "need >=" in op2["reason"]
    assert evaluation._lb_n(0.995) == 765


def test_gate_lines_and_failures():
    cfg = config.settings()["gate"]
    good = {"auto_threshold": 0.98, "noise_gap": 0.007, "model_precision": 0.999,
            "model_precision_wilson_lb": 0.997, "model_matches": 4000, "min_auto_matches_for_lb": 765,
            "model_false_matches": 4, "combined_precision": 0.9999, "automation_share": 0.1,
            "automated_confirmations": 400, "manual_confirmations": 4000, "median_days_saved": 2.0,
            "test_positives": 1200, "feature_hash": "h", "triage_macro_f1": 0.9,
            "bands": {"SUGGEST": {"matches": 100, "false_matches": 20, "precision": 0.8}}}
    passed, lines = gate.evaluate(good, cfg, "h")
    assert passed and all(x.startswith(("PASS", "INFO")) for x in lines)
    assert any("Wilson 95% lower bound 0.997 >= 0.995" in x for x in lines)
    assert any(x.startswith("INFO SUGGEST") and "precision 0.8" in x for x in lines)
    assert any(x.startswith("INFO Phase 5 operating point") for x in lines)
    for k, v in {"auto_threshold": None, "model_precision": 0.99, "model_precision_wilson_lb": 0.99,
                 "combined_precision": 0.98, "automation_share": 0.0, "median_days_saved": None,
                 "test_positives": 999, "feature_hash": "other"}.items():
        passed, lines = gate.evaluate({**good, k: v}, cfg, "h")
        assert not passed and sum(x.startswith("FAIL") for x in lines) == 1, k
    passed, lines = gate.evaluate({**good, "model_matches": 362, "model_precision_wilson_lb": 0.9895}, cfg, "h")
    assert not passed and any("too few matches (362 < 765" in x for x in lines)
    # triage below its floor is reported, not failed (R26)
    passed, lines = gate.evaluate({**good, "triage_macro_f1": 0.5}, cfg, "h")
    assert passed and any("a classifier on ops_resolution is due" in x for x in lines)


def test_suggest_band_is_review_ranked_until_released(monkeypatch):
    from subledger import scoring
    assert config.settings()["model"]["operating_point"]["suggest_released"] is False
    assert scoring.decision(0.95, 0.0, 0.98, 0.8) == "REVIEW_RANKED"
    assert scoring.decision(0.5, 0.0, 0.98, 0.8) == "NO_MATCH" == scoring.decision(0.95, 0.0, 0.98, None)
    assert scoring.decision(0.99, 0.0, 0.98, 0.8) == "MATCH"
    from subledger import scorer
    monkeypatch.setattr(scorer, "suggest_released", lambda: True)           # Phase 5.2
    assert scoring.decision(0.95, 0.0, 0.98, 0.8) == "SUGGEST"
    passed, lines = gate.evaluate({"suggest_released": False}, config.settings()["gate"])
    assert any(x.startswith("INFO SUGGEST") and "not released: REVIEW_RANKED" in x for x in lines)


def test_fit_is_independent_of_row_order(monkeypatch):
    """R49: the classifier bins features from a 200,000-row sample drawn by position, so more rows than
    that in another order give another model; fit() sorts by pair_id first."""
    from subledger.feature_names import FEATURES
    base = config.settings()
    monkeypatch.setattr(config, "settings", lambda: {**base, "model": {**base["model"], "max_iter": 5}})
    rng = np.random.default_rng(7)
    n = 250_000
    df = pd.DataFrame(rng.normal(size=(n, len(FEATURES))), columns=FEATURES)
    df.insert(0, "pair_id", [f"p{i:07d}" for i in range(n)])
    df["label"] = (df[FEATURES[0]] + rng.normal(scale=0.5, size=n) > 0).astype(int)
    shuffled = df.sample(frac=1, random_state=11)
    probe = df.head(20_000)
    a, b = (match_model.score(match_model.fit(x), probe) for x in (df, shuffled))
    assert np.max(np.abs(a - b)) == 0
    raw = match_model.score(match_model.train(shuffled), probe)
    assert np.max(np.abs(a - raw)) > 0                   # the control: unsorted, the order does matter


def test_stability_gate_needs_enough_permuted_runs():
    cfg = {**config.settings()["gate"], "stability_min_passes": 4}
    summ = {k: {"min": 0.9, "median": 0.9, "max": 0.9} for k in ("auto_threshold", "false_matches", "wilson_lb")}
    st = lambda k: {"runs": [{"passed": i < k} for i in range(5)], "summary": summ}  # noqa: E731
    assert gate.stability(st(4), cfg)[0] and not gate.stability(st(3), cfg)[0]
    ok, line = gate.stability(None, cfg)
    assert not ok and line.startswith("FAIL stability (R49): not measured")
    passed, lines = gate.with_stability(True, ["PASS a", "FAIL b", "INFO c"], st(5), cfg)
    assert passed is True and lines[2].startswith("PASS stability") and lines[3] == "INFO c"
    assert gate.with_stability(False, ["FAIL a"], st(5), cfg)[0] is False   # the model itself must pass
    assert gate.with_stability(True, ["PASS a"], st(3), cfg)[0] is False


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
    assert triage.classify(float("nan"), 5000, False, "CREDIT") == "CUSTOMER_CREDIT"   # missing in ledger
    assert triage.classify(0.0, 5000, False, None, has_twin=True) == "CLAIM"            # a duplicate copy
    assert triage.classify(0.0, 5000, False, None) == "ESCALATE"
    t = evaluation.triage_truth
    assert t(None, None, 5000) == t("TIMING", None, 5000) == t("REVERSAL", "two_sided x", 5000) == "MATCH"
    assert t("MISSING_IN_SETTLEMENT", None, thr) == "WRITE_OFF"
    assert t("MISSING_IN_SETTLEMENT", None, 5000) == t("REVERSAL", "timeout x", 5000) == "CLAIM"
    assert t("REVERSAL", "deemed x", 5000) == "CUSTOMER_CREDIT"
    assert t("DUPLICATE", None, 5000) == "CLAIM" and t("MISSING_IN_LEDGER", None, 5000) == "CUSTOMER_CREDIT"
    assert t("AMOUNT_MISMATCH", None, 5000) == "MATCH"
    assert set(triage.SUGGESTION) == set(triage.ACTIONS)


def test_feature_hash_tracks_the_definition(monkeypatch):
    from subledger import feature_names
    h = features.feature_hash()
    monkeypatch.setattr(feature_names, "FEATURES", [*feature_names.FEATURES, "extra"])
    assert features.feature_hash() != h and feature_names.feature_hash() != h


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
    runs = [tracking.log_training({"as_of": f"2026-01-0{i}", "feature_hash": "h"}, {"m": 1.0}, clf, [f])
            for i in (1, 2)]
    tracking.log_gate(runs[0], {"model_precision": 1.0}, True, ["PASS x"])
    assert tracking.register(runs[0]) == 1
    assert tracking.champion()["version"] == 1 and tracking.champion()["threshold"] is None
    point = {"auto_threshold": 0.92, "suggest_threshold": 0.5, "noise_gap": 0.007}
    tracking.log_operating_point(runs[1], point, [f])
    assert tracking.register(runs[1], point) == 2          # a later PASS becomes the champion
    model, champ = tracking.load_champion()
    assert champ["version"] == 2 and model.predict([[0]]) is not None
    assert (champ["threshold"], champ["suggest_threshold"], champ["noise_gap"]) == pytest.approx((0.92, 0.5, 0.007))
