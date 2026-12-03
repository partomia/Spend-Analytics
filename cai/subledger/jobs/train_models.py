#!/usr/bin/env python3
"""
Sub-ledger CAI job 2 of 4 (Phase 5, R23, R26): train the match model and triage the breaks.

From artifacts/subledger/model/<as_of>/pairs.parquet (feature_engineering):
  - split the labelled pairs into consecutive break-date windows (model.split), the test window
    widened to gate.min_test_positives ops-confirmed pairs;
  - fit a HistGradientBoostingClassifier on the train window;
  - pick the threshold on the validation window: the lowest score with precision against the ops
    labels >= model.ops_precision_min;
  - the model's one-to-one matches on the validation and test windows (labelled or not);
  - the rule triage (R26) of the test window's breaks still open triage.after_days later.
Logs the run to MLflow (subledger/tracking.py; not registered: evaluate_models gates first).
No answer key here: the labels are the team's.

Writes:  artifacts/subledger/model/<as_of>/{model.pkl, scored.parquet, decisions.parquet,
         triage.parquet, train.json}

Local only for now (scripts/run_subl_local.py train); not deployed to CAI.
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

from subledger import config, match_model, tracking, triage  # noqa: E402
from subledger.features import FEATURES  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=None, help="default: the latest prepared folder")
    p.add_argument("--run-id", default=None, help="accepted for the runner; the folder carries it")
    args, _ = p.parse_known_args(argv)
    return args


def latest_dir() -> Path:
    base = match_model.model_dir("x").parent
    dirs = sorted(d for d in base.iterdir() if (d / "pairs.parquet").exists()) if base.exists() else []
    if not dirs:
        raise SystemExit(f"no prepared folder under {base}: run feature_engineering first")
    return dirs[-1]


def run(folder: Path) -> dict:
    meta = json.loads((folder / "features.json").read_text())
    pairs = pd.read_parquet(folder / "pairs.parquet")
    breaks = pd.read_parquet(folder / "breaks.parquet")
    pairs["score_date"] = pd.to_datetime(pairs["score_date"]).dt.date
    breaks["score_date"] = pd.to_datetime(breaks["score_date"]).dt.date

    s = match_model.split(pairs)
    tr, va, te = (match_model.window(pairs, s, w) for w in ("train", "validate", "test"))
    clf = match_model.train(tr)
    pairs["score"] = match_model.score(clf, pairs)
    pairs["window"] = "train"
    pairs.loc[va.index, "window"], pairs.loc[te.index, "window"] = "validate", "test"
    vl = pairs.loc[va.index][pairs.loc[va.index, "label"].notna()]
    thr = match_model.threshold(vl["score"].to_numpy(), vl["label"].to_numpy())

    def ops_precision(df):
        lab = df[df["label"].notna()]
        n, ok = match_model.precision(lab["score"].to_numpy(), lab["label"].to_numpy(), thr)
        return n, ok, (round(ok / n, 6) if n else None)
    nv, okv, pv = ops_precision(pairs.loc[va.index])
    nt, okt, pt = ops_precision(pairs.loc[te.index])
    dec_v = match_model.decide(pairs.loc[va.index], pairs.loc[va.index, "score"].to_numpy(), thr)
    dec_t = match_model.decide(pairs.loc[te.index], pairs.loc[te.index, "score"].to_numpy(), thr)
    dec_v, dec_t = dec_v.assign(window="validate"), dec_t.assign(window="test")

    # triage of the test window's breaks still open triage.after_days after their break date
    still = breaks["open_at_triage"].astype("boolean").fillna(False).astype(bool)
    tb = breaks[(breaks["score_date"] > s["val_end"]) & still].copy()
    best = pairs.loc[te.index].groupby(["break_side", "item_id"])["score"].max()
    tb["triage_action"] = triage.classify_frame(tb, best).to_numpy()

    with open(folder / "model.pkl", "wb") as fh:
        pickle.dump({"model": clf, "threshold": thr, "features": FEATURES, "feature_hash": meta["feature_hash"]}, fh)
    pairs.drop(columns=FEATURES).to_parquet(folder / "scored.parquet", index=False)
    pd.concat([dec_v, dec_t]).drop(columns=FEATURES).to_parquet(folder / "decisions.parquet", index=False)
    tb.to_parquet(folder / "triage.parquet", index=False)
    test_dates = te["score_date"]
    out = {
        "as_of": meta["as_of"], "run_id": meta["run_id"], "feature_hash": meta["feature_hash"],
        "train_end": str(s["train_end"]), "val_end": str(s["val_end"]),
        "test_window": [str(test_dates.min()), str(test_dates.max())] if len(te) else None,
        "window_widened": s["widened"], "test_positives": s["test_positives"],
        "train_pairs": int(tr["label"].notna().sum()), "train_positives": int((tr["label"] == 1).sum()),
        "threshold": thr, "ops_precision_validate": pv, "ops_pairs_validate": nv,
        "ops_precision_test": pt, "ops_pairs_test": nt,
        "model_matches_validate": len(dec_v), "model_matches_test": len(dec_t),
        "test_breaks": int(breaks[breaks["score_date"] > s["val_end"]].shape[0]), "triaged_breaks": len(tb),
        "triage_counts": tb["triage_action"].value_counts().to_dict(),
    }
    if tracking.enabled():
        params = {k: out[k] for k in ("as_of", "run_id", "feature_hash", "train_end", "val_end", "threshold")}
        params.update({f"model_{k}": v for k, v in config.settings()["model"].items() if k in
                       ("split", "ops_precision_min", "pool_horizon_days", "max_iter", "learning_rate")})
        metrics = {k: out[k] for k in ("ops_precision_validate", "ops_precision_test", "test_positives",
                                       "model_matches_test", "train_positives")}
        out["mlflow_run_id"] = tracking.log_training(params, metrics, clf, [folder / "features.json"])
    (folder / "train.json").write_text(json.dumps(out, indent=2, default=str))
    logger.info("trained %s: %s", folder.name, out)
    return out


def main(argv=None, spark=None) -> dict:
    args = parse_args(argv)
    if args.as_of is None and args.run_id and spark is not None:
        from subledger import spark_io
        as_of, _ = spark_io.resolve_run(spark, None, args.run_id)
        args.as_of = str(as_of)
    folder = match_model.model_dir(args.as_of) if args.as_of else latest_dir()
    return run(folder)


if __name__ == "__main__":
    main()
