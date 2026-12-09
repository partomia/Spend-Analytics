#!/usr/bin/env python3
"""
Sub-ledger CAI job 2 of 3 (Phase 5, R24, R27; pandas only, R44): the match model's gate against
the answer key.

The only CAI job allowed to read subl_ref.break_truth (through subledger/evaluation_pd.py,
tests/subledger/test_truth_isolation.py).
  - scores train_models' model on match_training_labelled's validate and test pairs, and triages the
    test window's breaks still open triage.after_days later (R26, triage.classify_frame);
  - R30: the operating point on the validation window (evaluation_core.operating_point): the
    precision-recall curves against the ops labels and the answer key (pr_curve.json, pr_curve.svg),
    the noise gap between them, the AUTO_MATCH and SUGGEST thresholds; written to the model's
    metadata (model.pkl, the MLflow run's params, the registered version's tags, subl_model_run);
  - R31, on the test window, per band: precision vs the truth with its Wilson 95% lower bound and
    false-match count, rules + AUTO_MATCH precision, the automation value (the team's confirmations
    matched or proposed first, median days saved), candidate coverage, recall per break type and
    file, triage macro F1; the Phase 5 rule (ops precision >= 0.997) on the same model beside it;
  - the gate (subledger/gate.py, spend.gate's form); a PASS registers the run's model in the
    in-project MLflow registry (the new champion; register_champion copies it to CAI's), a FAIL
    keeps the previous one;
  - one row in subl_gold.subl_model_run with the PASS / FAIL detail and the snapshot ids read;
  - --register (or SUBL_EVAL_REGISTER=1): on a PASS, the champion into the CAI Registry in this
    process (subledger/cai_registry.py), after subl_model_run is written.

Reads:   artifacts/subledger/model/<as_of>/ (train_models), <prefix>_subl_gold.match_training_labelled,
         subl_ref.break_truth and the recon tables (Impala on CAI, Spark SQL locally; pinned)
Writes:  <prefix>_subl_gold.subl_model_run, artifacts/subledger/model/<as_of>/{gate.json, pr_curve.json,
         pr_curve.svg, decisions.parquet, triage.parquet, model.pkl (the thresholds)}

CAI job subl-model-evaluation (ci/cai_profiles.py, after training), or locally:
scripts/run_subl_local.py gate.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import pickle
import sys
import time
from datetime import date, datetime, timezone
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

# cai_registry reads CAI's experiment tracking URI at import: before tracking points MLflow at the file store
from subledger import cai_registry  # noqa: E402,I001
from subledger import config, evaluation_pd, gate, gold_reader, job_log, match_model, tracking, triage  # noqa: E402
from subledger.feature_names import FEATURES, feature_hash  # noqa: E402
from subledger.gold_reader import d  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=os.environ.get("SUBL_AS_OF") or None)
    p.add_argument("--run-id", default=os.environ.get("SUBL_RUN_ID") or None)
    p.add_argument("--register", action="store_true",
                   default=os.environ.get("SUBL_EVAL_REGISTER", "").lower() in ("1", "true", "yes"),
                   help="on a PASS, register the champion in the CAI Registry in this process "
                        "(subledger/cai_registry.py; the standalone subl-register-champion stays)")
    args, _ = p.parse_known_args(argv)
    return args


SET = "match_training_labelled"
PAIR_COLS = ["pair_id", "break_side", "item_id", "l_id", "stl_line_id", "score_date", "gl_code", "l_amount",
             "s_amount", *FEATURES, "label", "ops_date", "l_ext_ref", "s_ext_ref", "split_window"]
BREAK_COLS = ["break_side", "item_id", "score_date", "gl_code", "amount", "record_type", "has_twin",
              "open_at_triage"]


def pair_rows(g: gold_reader.Gold, as_of: date) -> tuple[pd.DataFrame, pd.DataFrame]:
    """(validate and test pairs with their features, test-window breaks), in a fixed order (R49)."""
    where = f"t.as_of = {d(as_of)}"
    rows = g.read(SET, f"{where} AND row_kind = 'PAIR' AND split_window IN ('validate', 'test')", PAIR_COLS,
                  order="pair_id")
    breaks = g.read(SET, f"{where} AND row_kind = 'BREAK'", BREAK_COLS, order="break_side, item_id")
    return rows, breaks


def scored(rows: pd.DataFrame, clf) -> tuple[pd.DataFrame, pd.DataFrame]:
    """(validate pairs, test pairs) scored by clf, without the features."""
    out = rows.drop(columns=FEATURES).assign(score=match_model.score(clf, rows))
    val = out[out["split_window"] == "validate"].reset_index(drop=True)
    test = out[out["split_window"] == "test"].reset_index(drop=True)
    return val, test


def scored_sets(g: gold_reader.Gold, as_of: date, clf) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """(validate pairs, test pairs, test-window breaks), the pairs scored by clf."""
    rows, breaks = pair_rows(g, as_of)
    return (*scored(rows, clf), breaks)


def triaged(breaks: pd.DataFrame, pairs: pd.DataFrame) -> pd.DataFrame:
    """The test window's breaks still open triage.after_days after their break date, triaged (R26)."""
    still = breaks["open_at_triage"].astype("boolean").fillna(False).astype(bool)
    tb = breaks[still].copy()
    best = pairs.groupby(["break_side", "item_id"])["score"].max()
    tb["has_twin"] = tb["has_twin"].astype("boolean").fillna(False).astype(bool)
    tb["triage_action"] = triage.classify_frame(tb, best).to_numpy()
    return tb


def assess(as_of: date, window: tuple[date, date], val: pd.DataFrame, pairs: pd.DataFrame, breaks: pd.DataFrame,
           tl: evaluation_pd.Truth, rules: tuple[int, int], manual: pd.DataFrame, tr: dict) -> dict:
    """One scored model through R30 and R31: the operating point on validation, the bands on the test
    window, the KPIs and gate.evaluate. rules and manual are the window's (the same for every model)."""
    tri = triaged(breaks, pairs)
    op = evaluation_pd.operating_point(val, tl.label(val))
    auto, sug = op["auto_threshold"], op["suggest_threshold"]
    sc = pairs["score"].to_numpy()
    parts = [match_model.decide_bands(pairs, sc, auto, sug)] if auto is not None else []
    parts.append(match_model.decide(pairs, sc, op["phase5"]["threshold"]).assign(band="PHASE5"))
    decisions = pd.concat(parts, ignore_index=True)
    kpis = evaluation_pd.model_kpis(as_of, window, decisions, pairs, breaks, tri, tl, rules, manual)
    lab = decisions[(decisions["band"] == "AUTO_MATCH") & decisions["label"].notna()]
    kpis.update({k: tr[k] for k in ("test_positives", "window_widened", "feature_hash")})
    kpis.update({
        "auto_threshold": auto, "suggest_threshold": sug, "noise_gap": op["noise_gap"],
        "operating_point_reason": op.get("reason"), "ops_target": op["ops_target"],
        "validate_auto": op["auto_point"], "validate_suggest": op["suggest_point"],
        "validate_suggest_band": op.get("suggest_band"), "validate_phase5": op["phase5"],
        "ops_precision_validate": (op["auto_point"] or {}).get("ops_precision"),
        "ops_precision_test": round(float((lab["label"] == 1).mean()), 6) if len(lab) else None,
        "phase5_threshold": op["phase5"]["threshold"], "phase5_test": kpis["bands"].get("PHASE5"),
        "min_auto_matches_for_lb": evaluation_pd._lb_n(float(config.settings()["gate"]["auto_match_wilson_lb_min"])),
        "suggest_released": bool(config.settings()["model"]["operating_point"]["suggest_released"]),
    })
    passed, lines = gate.evaluate(kpis, config.settings()["gate"], feature_hash())
    return {"op": op, "triage": tri, "decisions": decisions, "kpis": kpis, "passed": passed, "lines": lines}


STABILITY_KPIS = {"auto_threshold": "auto_threshold", "matches": "model_matches",
                  "false_matches": "model_false_matches", "precision": "model_precision",
                  "wilson_lb": "model_precision_wilson_lb"}


def stability(g: gold_reader.Gold, as_of: date, window: tuple[date, date], rows: pd.DataFrame,
              breaks: pd.DataFrame, tl: evaluation_pd.Truth, rules: tuple[int, int], manual: pd.DataFrame,
              tr: dict) -> dict:
    """R49: refit on the training rows in each model.stability_seeds permutation of pair_id order, and
    assess each refit like the model itself: per run and min / median / max across runs."""
    import numpy as np

    from cai.subledger.jobs.train_models import train_rows
    started = time.time()
    base = match_model.ordered(train_rows(g, as_of))
    runs = []
    for seed in [int(s) for s in config.settings()["model"]["stability_seeds"]]:
        t0 = time.time()
        clf = match_model.train(base.iloc[np.random.default_rng(seed).permutation(len(base))])
        a = assess(as_of, window, *scored(rows, clf), breaks, tl, rules, manual, tr)
        runs.append({"seed": seed, **{k: a["kpis"].get(v) for k, v in STABILITY_KPIS.items()},
                     "passed": a["passed"], "seconds": round(time.time() - t0, 1)})
        logger.info("stability seed %s: %s", seed, runs[-1])
    summary = {}
    for k in STABILITY_KPIS:
        v = [r[k] for r in runs if r[k] is not None]
        summary[k] = ({"min": float(min(v)), "median": float(np.median(v)), "max": float(max(v))} if v
                      else {"min": None, "median": None, "max": None})
    return {"runs": runs, "passed_runs": sum(bool(r["passed"]) for r in runs), "summary": summary,
            "duration_s": round(time.time() - started, 1)}


def run(g: gold_reader.Gold, as_of: date | None, run_id: str | None, register: bool = False) -> dict:
    started = time.time()
    as_of = g.resolve(SET, as_of, run_id)
    folder = match_model.model_dir(as_of)
    tr = json.loads((folder / "train.json").read_text())
    run_id = run_id or tr["run_id"]
    val_end = date.fromisoformat(tr["val_end"])
    with open(folder / "model.pkl", "rb") as fh:
        bundle = pickle.load(fh)
    rows, breaks = pair_rows(g, as_of)
    val, pairs = scored(rows, bundle["model"])
    window = (val_end + pd.Timedelta(days=1).to_pytimedelta(), as_of)

    # R30 on the validation window and R31 on the test window, against the answer key
    tl = evaluation_pd.Truth(evaluation_pd.truth(g, as_of))
    rules, manual = evaluation_pd.rules_counts(g, as_of, *window), evaluation_pd.confirmations(g, as_of, *window)
    a = assess(as_of, window, val, pairs, breaks, tl, rules, manual, tr)
    op, kpis = a["op"], a["kpis"]
    auto, sug = op["auto_threshold"], op["suggest_threshold"]
    a["triage"].to_parquet(folder / "triage.parquet", index=False)
    (folder / "pr_curve.json").write_text(json.dumps(op, indent=2, default=str))
    evaluation_pd.pr_curve_svg(op, folder / "pr_curve.svg")
    a["decisions"].to_parquet(folder / "decisions.parquet", index=False)

    # R49: the same rows refitted in permuted orders; PASS needs the model and enough of them
    st = stability(g, as_of, window, rows, breaks, tl, rules, manual, tr)
    kpis["stability"] = st
    passed, lines = gate.with_stability(a["passed"], a["lines"], st, config.settings()["gate"])
    champ = tracking.champion() if tracking.enabled() else None

    # the operating point is the model's metadata: the bundle, the run's params, the version's tags
    point = {"auto_threshold": auto, "suggest_threshold": sug, "noise_gap": op["noise_gap"]}
    with open(folder / "model.pkl", "wb") as fh:
        pickle.dump({**bundle, **point}, fh)
    version = None
    if tracking.enabled() and tr.get("mlflow_run_id"):
        tracking.log_operating_point(tr["mlflow_run_id"], point, [folder / "pr_curve.json", folder / "pr_curve.svg"])
        tracking.log_gate(tr["mlflow_run_id"], kpis, passed, lines)
        if passed and config.sample_fraction() < 1:
            logger.info("smoke run (sample %s): gate passed, nothing registered (R35)", config.sample_fraction())
        elif passed:
            version = tracking.register(tr["mlflow_run_id"], point)
    out = {"as_of": str(as_of), "run_id": run_id, "gate_passed": passed, "gate": lines, "kpis": kpis,
           "registered_version": version, "previous_champion": champ,
           "champion": version if version is not None else (champ or {}).get("version"),
           "source_snapshots": g.pins}
    (folder / "gate.json").write_text(json.dumps(out, indent=2, default=str))

    n_breaks = len(breaks)
    s_band = kpis["bands"]["SUGGEST"]
    row = {
        "run_date": as_of, "run_id": run_id, "run_ts": datetime.now(timezone.utc).replace(tzinfo=None),
        "triggered_by": "cai" if isinstance(g, gold_reader.ImpalaGold) else "local",
        "source_snapshot_json": json.dumps({"training": tr.get("source_snapshots"), "evaluation": g.pins}),
        "rules_version": None, "feature_hash": tr["feature_hash"], "n_journal_lines": None,
        "n_open_items": n_breaks, "rules_close_rate": None,
        "model_close_rate": round(kpis["model_matches"] / n_breaks, 6) if n_breaks else None,
        "match_threshold": auto, "auto_match_precision": kpis["model_precision"],
        "triage_macro_f1": kpis["triage_macro_f1"], "anomaly_precision_at_k": None, "wape_model": None,
        "wape_naive": None, "wape_ratio": None, "gate_passed": passed, "gate_detail": "\n".join(lines),
        "outputs_published": passed and config.sample_fraction() >= 1, "mlflow_run_id": tr.get("mlflow_run_id"),
        "duration_s": round(time.time() - started, 1),
        "model_version": version, "champion_version": out["champion"],
        "model_precision_wilson_lb": kpis["model_precision_wilson_lb"],
        "model_false_matches": kpis["model_false_matches"], "model_matches": kpis["model_matches"],
        "combined_precision": kpis["combined_precision"], "automation_share": kpis["automation_share"],
        "median_days_saved": kpis["median_days_saved"], "candidate_coverage": kpis["candidate_coverage"],
        "ops_precision_validate": kpis["ops_precision_validate"], "ops_precision_test": kpis["ops_precision_test"],
        "test_positives": tr["test_positives"], "test_window_from": window[0], "test_window_to": window[1],
        "suggest_threshold": sug, "noise_gap": op["noise_gap"], "suggest_matches": s_band["matches"],
        "suggest_precision": s_band["precision"], "suggest_share": s_band["share_of_manual"],
        "kpis_json": json.dumps(kpis, default=str),
    }
    libs = tracking.recorded_libraries(tr["mlflow_run_id"]) if tracking.enabled() and tr.get("mlflow_run_id") else {}
    row.update({f"train_{n.replace('-', '_')}": libs.get(n) for n in tracking.LIBRARIES})
    row.update({"stability_runs": len(st["runs"]), "stability_passed_runs": st["passed_runs"],
                "stability_duration_s": st["duration_s"], "stability_json": json.dumps(st, default=str)})
    row.update({f"stability_{k}_{m}": st["summary"][k][m] for k in STABILITY_KPIS for m in ("min", "median", "max")})
    g.write_run("subl_model_run", pd.DataFrame([row]))
    for line in lines:
        print(line, flush=True)
    logger.info("gate as of %s: %s", as_of, "PASS" if passed else "FAIL")
    registry = None
    if register and passed and out["champion"] is not None and config.sample_fraction() >= 1:
        registry = cai_registry.register_champion()
    elif register:
        logger.info("--register: nothing to register (gate %s, champion %s)", "PASS" if passed else "FAIL",
                    out["champion"])
    return {**out, "registry": registry, "ok": True}


def main(argv=None, spark=None) -> dict:
    args = parse_args(argv)
    return run(gold_reader.connect(spark), date.fromisoformat(args.as_of) if args.as_of else None, args.run_id,
               args.register)


if __name__ == "__main__":
    job_log.run("subl-model-evaluation", main)
