"""The match model (R23, Decision 44): a HistGradientBoostingClassifier on the point-in-time
candidate features (subledger/features.py), trained on the team's labels (subledger/labels.py).

  split      consecutive break-date windows train / validate / test by labelled-pair share
             (model.split); the test window is widened until it holds gate.min_test_positives
  threshold  the lowest score whose precision is at least a floor (the operating point, R30, is
             chosen in subledger/evaluation.operating_point: it needs the answer key)
  decide     one-to-one matches day by day: each day's breaks in score order, a pair kept when the
             break, its ledger item and its line are all still free and it clears the threshold
  bands      AUTO_MATCH = decide at the AUTO threshold; SUGGEST = decide at the SUGGEST threshold
             on the pairs whose items AUTO left free, below the AUTO threshold

pandas and sklearn only: the frames are the breaks' candidates, small enough for the driver.
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd

from subledger import config
from subledger.feature_names import FEATURES

if TYPE_CHECKING:
    from sklearn.ensemble import HistGradientBoostingClassifier

ADJUST_GL = {"charges": "5200", "income": "4400"}     # the team's ADJUST_CHARGES / ADJUST_INCOME contras


def model_dir(as_of) -> Path:
    """artifacts/subledger/model/<as_of>/: what the CAI jobs hand each other, as Spend's do."""
    return config.ROOT / config.settings()["storage"]["artifacts_dir"] / "model" / str(as_of)


def split(df: pd.DataFrame) -> dict:
    """{train_end, val_end, widened, test_positives}: train <= train_end < val <= val_end < test."""
    lab = df[df["label"].notna()]
    return split_counts(pd.DataFrame({"labelled": lab.groupby("score_date").size(),
                                      "positives": lab[lab["label"] == 1].groupby("score_date").size()}).fillna(0))


def split_counts(counts: pd.DataFrame) -> dict:
    """split from the labelled and positive pairs per score_date (index): what build_training_set
    aggregates in Spark, so no pair leaves the executors."""
    m, g = config.settings()["model"], config.settings()["gate"]
    f_train, f_val = float(m["split"][0]), float(m["split"][1])
    counts = counts[counts["labelled"] > 0].sort_index()
    per_day = counts["labelled"]
    share = per_day.cumsum() / per_day.sum()
    days = list(share.index)
    train_end = days[int(np.searchsorted(share.values, f_train))]
    val_end = days[int(np.searchsorted(share.values, f_train + f_val))]
    pos = counts["positives"].astype(int)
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


def ordered(df: pd.DataFrame) -> pd.DataFrame:
    """df in pair_id order: the fit depends on row order, since the classifier bins each feature from a
    row sample drawn by position (R49)."""
    return df.sort_values("pair_id", kind="mergesort", ignore_index=True)


def fit(df: pd.DataFrame) -> HistGradientBoostingClassifier:
    """The deterministic fit (R49): the same rows in any order give the same model."""
    return train(ordered(df))


def train(df: pd.DataFrame) -> HistGradientBoostingClassifier:
    """The fit on df's rows in the order given; fit() is the order-independent entry."""
    from sklearn.ensemble import HistGradientBoostingClassifier   # not in the CDE python env (build-training-set)

    m = config.settings()["model"]
    lab = df[df["label"].notna()]
    clf = HistGradientBoostingClassifier(max_iter=int(m["max_iter"]), learning_rate=float(m["learning_rate"]),
                                         early_stopping=False, random_state=0)
    return clf.fit(lab[FEATURES].astype(float), lab["label"].astype(int))


def score(clf, df: pd.DataFrame) -> np.ndarray:
    if df.empty:
        return np.zeros(0)
    return clf.predict_proba(df[FEATURES].astype(float))[:, 1]


def threshold(scores: np.ndarray, labels: np.ndarray, min_precision: float) -> float:
    """The lowest score s with precision(score >= s) >= min_precision; inf when none qualifies."""
    p = min_precision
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


def decide_bands(df: pd.DataFrame, scores: np.ndarray, auto: float, suggest: float | None) -> pd.DataFrame:
    """decide's rows with a band column: AUTO_MATCH at the auto threshold, then SUGGEST among the
    pairs below it whose break, ledger item and line AUTO left free (suggest None or >= auto: none)."""
    a = decide(df, scores, auto).assign(band="AUTO_MATCH")
    if suggest is None or not suggest < auto:
        return a
    d = df.assign(score=scores)
    free = (d["score"] < auto) & ~pd.Series(list(zip(d["break_side"], d["item_id"])), index=d.index).isin(
        set(zip(a["break_side"], a["item_id"]))) & ~d["l_id"].isin(set(a["l_id"])) & ~d["stl_line_id"].isin(
        set(a["stl_line_id"]))
    s = decide(d[free].drop(columns="score"), d.loc[free, "score"].to_numpy(), suggest).assign(band="SUGGEST")
    return pd.concat([a, s])


def proposed(diff: float) -> dict:
    """R25: the adjustment a match with an amount difference proposes (ledger - settlement, in the
    settlement direction): a positive difference is charges (5200), a negative one income (4400)."""
    return {"proposed_gl": ADJUST_GL["charges"] if diff > 0 else ADJUST_GL["income"],
            "proposed_amount": round(float(diff), 2)}


def suggest_released() -> bool:
    """R34: the SUGGEST band is released for one-click approval only from Phase 5.2; until then its
    pairs are a ranked list for review (REVIEW_RANKED) with no proposed adjustment."""
    return bool(config.settings()["model"]["operating_point"]["suggest_released"])
