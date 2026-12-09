#!/usr/bin/env python3
"""
Sub-ledger CAI job 1 of 3 (Phase 5, R23; pandas only, R44): train the match model.

From <prefix>_subl_gold.match_training_labelled (CDE build_training_set) as of --as-of:
  - the split (model.split on the labelled and positive pairs per break date, the test window
    widened to gate.min_test_positives ops-confirmed pairs), checked against the windows the
    CDE stage wrote;
  - a HistGradientBoostingClassifier fitted on the train window's labelled pairs, the only rows
    this job reads.
No threshold here: the operating point (R30) is chosen against the answer key, so evaluate_models
picks it on the validation window and writes it to the model's metadata. Logs the run to MLflow
(subledger/tracking.py; not registered: evaluate_models gates first). No answer key here: the
labels are the team's.

Reads:   <prefix>_subl_gold.match_training_labelled (Impala on CAI, Spark SQL locally; pinned snapshot)
Writes:  artifacts/subledger/model/<as_of>/{model.pkl, train.json}

CAI job subl-model-training (ci/cai_profiles.py, the chain's head), or locally:
scripts/run_subl_local.py train.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import pickle
import sys
from datetime import date
from pathlib import Path


def _repo_root() -> Path:
    try:
        return Path(__file__).resolve().parents[3]
    except NameError:
        return Path(os.getcwd())


ROOT = _repo_root()
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pandas as pd  # noqa: E402

from subledger import config, gold_reader, job_log, match_model, tracking  # noqa: E402
from subledger.feature_names import FEATURES, feature_hash  # noqa: E402
from subledger.gold_reader import d  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

SET = "match_training_labelled"


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=os.environ.get("SUBL_AS_OF") or None,
                   help="default: the latest as_of of match_training_labelled")
    p.add_argument("--run-id", default=os.environ.get("SUBL_RUN_ID") or None,
                   help="accepted for the runner; the training set carries the CDE run's id")
    args, _ = p.parse_known_args(argv)
    return args


def counts(g: gold_reader.Gold, as_of: date) -> pd.DataFrame:
    """Rows per window and kind: n, labelled, positives, first and last break date."""
    df = g.query(f"SELECT split_window, row_kind, COUNT(*) AS n, COUNT(label) AS labelled, "
                 f"SUM(CASE WHEN label = 1 THEN 1 ELSE 0 END) AS positives, MIN(score_date) AS first_day, "
                 f"MAX(score_date) AS last_day, MIN(run_id) AS run_id FROM {g.src(SET)} t "
                 f"WHERE as_of = {d(as_of)} GROUP BY split_window, row_kind")
    for c in ("first_day", "last_day"):
        df[c] = pd.to_datetime(df[c]).dt.date
    return df.fillna({"positives": 0})


def split(g: gold_reader.Gold, as_of: date) -> dict:
    per_day = g.query(f"SELECT score_date, COUNT(*) AS labelled, SUM(CASE WHEN label = 1 THEN 1 ELSE 0 END) "
                      f"AS positives FROM {g.src(SET)} t WHERE as_of = {d(as_of)} AND row_kind = 'PAIR' "
                      f"AND label IS NOT NULL GROUP BY score_date")
    per_day["score_date"] = pd.to_datetime(per_day["score_date"]).dt.date
    per_day[["labelled", "positives"]] = per_day[["labelled", "positives"]].astype(int)
    return match_model.split_counts(per_day.set_index("score_date"))


def train_rows(g: gold_reader.Gold, as_of: date) -> pd.DataFrame:
    """The train window's labelled pairs in pair_id order (R49)."""
    return g.read(SET, f"t.as_of = {d(as_of)} AND row_kind = 'PAIR' AND split_window = 'train'",
                  ["pair_id", "score_date", "label", *FEATURES], order="pair_id")


def run(g: gold_reader.Gold, as_of: date | None, run_id: str | None = None) -> dict:
    as_of = g.resolve(SET, as_of, run_id)
    c = counts(g, as_of)
    if c.empty:
        raise SystemExit(f"{config.table(SET)} has no rows as of {as_of}")
    s = split(g, as_of)
    pair = c[c["row_kind"] == "PAIR"].set_index("split_window")
    # the windows the CDE stage wrote are the split's: the labelled per-day counts are the same rows
    if pair.loc["train", "last_day"] != s["train_end"] or pair.loc["validate", "last_day"] != s["val_end"]:
        raise SystemExit(f"split {s} differs from the training set's windows {pair[['first_day', 'last_day']]}")
    clf = match_model.fit(train_rows(g, as_of))
    folder = match_model.model_dir(as_of)
    folder.mkdir(parents=True, exist_ok=True)
    fh = feature_hash()
    with open(folder / "model.pkl", "wb") as fh_:
        pickle.dump({"model": clf, "features": FEATURES, "feature_hash": fh}, fh_)
    for stale in ("decisions.parquet", "scored.parquet", "triage.parquet"):
        (folder / stale).unlink(missing_ok=True)
    brk = c[c["row_kind"] == "BREAK"]
    out = {
        "as_of": str(as_of), "run_id": str(pair["run_id"].iloc[0]), "feature_hash": fh,
        "train_end": str(s["train_end"]), "val_end": str(s["val_end"]),
        "test_window": [str(pair.loc["test", "first_day"]), str(pair.loc["test", "last_day"])]
        if "test" in pair.index else None,
        "window_widened": s["widened"], "test_positives": s["test_positives"],
        "train_pairs": int(pair.loc["train", "labelled"]), "train_positives": int(pair.loc["train", "positives"]),
        "validate_pairs": int(pair.loc["validate", "n"]), "validate_labelled": int(pair.loc["validate", "labelled"]),
        "test_pairs": int(pair.loc["test", "n"]), "test_labelled": int(pair.loc["test", "labelled"]),
        "test_breaks": int(brk["n"].sum()), "source_snapshots": g.pins,
    }
    if tracking.enabled():
        params = {k: out[k] for k in ("as_of", "run_id", "feature_hash", "train_end", "val_end")}
        params.update({f"model_{k}": v for k, v in config.settings()["model"].items() if k in
                       ("split", "pool_horizon_days", "max_iter", "learning_rate")})
        params["training_set_snapshot"] = g.pins.get(SET)
        metrics = {k: out[k] for k in ("test_positives", "train_positives", "validate_labelled", "test_labelled")}
        (folder / "train_set.json").write_text(json.dumps(out, indent=2, default=str))
        out["mlflow_run_id"] = tracking.log_training(params, metrics, clf, [folder / "train_set.json"])
    (folder / "train.json").write_text(json.dumps(out, indent=2, default=str))
    logger.info("trained %s: %s", as_of, out)
    return {**out, "ok": True}


def main(argv=None, spark=None) -> dict:
    args = parse_args(argv)
    return run(gold_reader.connect(spark), date.fromisoformat(args.as_of) if args.as_of else None, args.run_id)


if __name__ == "__main__":
    job_log.start("subl-model-training")
    main()
