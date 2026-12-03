"""The match model (R23, Decision 44): a HistGradientBoostingClassifier on the point-in-time
candidate features (subledger/features.py), trained on the team's labels (subledger/labels.py).

  split      consecutive break-date windows train / validate / test by labelled-pair share
             (model.split); the test window is widened until it holds gate.min_test_positives
  threshold  the lowest score whose validation precision against the ops labels is at least
             model.ops_precision_min
  decide     one-to-one matches day by day: each day's breaks in score order, a pair kept when the
             break, its ledger item and its line are all still free and it clears the threshold

pandas and sklearn only: the frames are the breaks' candidates, small enough for the driver.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier

from subledger import config
from subledger.features import FEATURES


def model_dir(as_of) -> Path:
    """artifacts/subledger/model/<as_of>/: what the CAI jobs hand each other, as Spend's do."""
    return config.ROOT / config.settings()["storage"]["artifacts_dir"] / "model" / str(as_of)


def split(df: pd.DataFrame) -> dict:
    """{train_end, val_end, widened, test_positives}: train <= train_end < val <= val_end < test."""
    m, g = config.settings()["model"], config.settings()["gate"]
    f_train, f_val = float(m["split"][0]), float(m["split"][1])
    lab = df[df["label"].notna()]
    per_day = lab.groupby("score_date").size().sort_index()
    share = per_day.cumsum() / per_day.sum()
    days = list(share.index)
    train_end = days[int(np.searchsorted(share.values, f_train))]
    val_end = days[int(np.searchsorted(share.values, f_train + f_val))]
    pos = lab[lab["label"] == 1].groupby("score_date").size().reindex(days, fill_value=0)
    need, widened = int(g["min_test_positives"]), False
    while int(pos[pos.index > val_end].sum()) < need and days.index(val_end) > days.index(train_end) + 1:
        val_end, widened = days[days.index(val_end) - 1], True
    return {"train_end": train_end, "val_end": val_end, "widened": widened,
            "test_positives": int(pos[pos.index > val_end].sum())}


def window(df: pd.DataFrame, s: dict, name: str) -> pd.DataFrame:
    d = df["score_date"]
    mask = {"train": d <= s["train_end"], "validate": (d > s["train_end"]) & (d <= s["val_end"]),
            "test": d > s["val_end"]}[name]
    return df[mask]


def train(df: pd.DataFrame) -> HistGradientBoostingClassifier:
    m = config.settings()["model"]
    lab = df[df["label"].notna()]
    clf = HistGradientBoostingClassifier(max_iter=int(m["max_iter"]), learning_rate=float(m["learning_rate"]),
                                         early_stopping=False, random_state=0)
    return clf.fit(lab[FEATURES].astype(float), lab["label"].astype(int))


def score(clf, df: pd.DataFrame) -> np.ndarray:
    if df.empty:
        return np.zeros(0)
    return clf.predict_proba(df[FEATURES].astype(float))[:, 1]


def threshold(scores: np.ndarray, labels: np.ndarray, min_precision: float | None = None) -> float:
    """The lowest score s with precision(score >= s) >= min_precision; inf when none qualifies."""
    p = float(config.settings()["model"]["ops_precision_min"]) if min_precision is None else min_precision
    order = np.argsort(-scores, kind="stable")
    s, y = scores[order], labels[order].astype(float)
    prec = np.cumsum(y) / np.arange(1, len(y) + 1)
    # a tie block counts whole: the precision at its last row
    last = np.r_[s[1:] != s[:-1], True]
    ok = np.where(last & (prec >= p))[0]
    return float(s[ok.max()]) if len(ok) else float("inf")


def precision(scores: np.ndarray, labels: np.ndarray, thr: float) -> tuple[int, int]:
    """(pairs at or above thr, of which labelled 1) on labelled rows."""
    hit = scores >= thr
    return int(hit.sum()), int(labels[hit].sum())


def decide(df: pd.DataFrame, scores: np.ndarray, thr: float) -> pd.DataFrame:
    """The model's matches: one-to-one, day by day, best score first."""
    d = df.assign(score=scores)
    d = d[d["score"] >= thr].sort_values(["score_date", "score", "pair_id"], ascending=[True, False, True])
    used_b, used_l, used_s, keep = set(), set(), set(), []
    for i, b, l_id, s_id in zip(d.index, zip(d["break_side"], d["item_id"]), d["l_id"], d["stl_line_id"]):
        if b in used_b or l_id in used_l or s_id in used_s:
            continue
        used_b.add(b), used_l.add(l_id), used_s.add(s_id)
        keep.append(i)
    return d.loc[keep]
