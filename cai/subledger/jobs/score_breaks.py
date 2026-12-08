#!/usr/bin/env python3
"""
Sub-ledger CAI job (Phase 5, R25, R26, R30, R32; pandas only, R44): the champion on the as_of
break queue.

Every BREAK in reconcile_rules' break_queue as of --as-of, with its candidates against the other
side's items open that day (score date = as_of), comes from match_scoring_set (CDE
build_training_set, subledger/training_set.scoring). The champion scores them, and its
one-to-one matches in the champion's two bands (match_model.decide_bands) go to model_match:
  - AUTO_MATCH, amounts agree (within recon.amount_tolerance): status MATCHED;
  - AUTO_MATCH with an amount difference: status APPROVAL (R25: matched with exception), with the
    proposed adjustment (proposed_gl 5200 for a positive ledger - settlement difference, 4400 for a
    negative one; proposed_amount);
  - SUGGEST: status REVIEW_RANKED while the band is not released (R34: a ranked list for review, no
    one-click approval, no proposed adjustment); once released (model.operating_point.suggest_released,
    Phase 5.2) status SUGGESTED, for one-click approval with maker-checker (R30), with the proposed
    adjustment when the amounts differ.
Nothing is posted. The breaks at least triage.after_days old get a break_triage row (R26): MATCH
when an AUTO pair names them, else the rule triage.

Deterministic (R32): it reads build_training_set's as_of snapshot and the champion, never its own
earlier output, and overwrites its as_of partitions in full. reconcile_rules never
reads model_match or break_triage, and the model's matches never feed generate_ops_actions or
ops_resolution (no feedback loop, R23). No champion (or a feature definition that differs from the
champion's): nothing is scored and the partitions are emptied.

Reads:   <prefix>_subl_gold.match_scoring_set (Impala on CAI, Spark SQL locally; pinned); the champion
         from the in-project MLflow registry
Writes:  <prefix>_subl_gold.{model_match, break_triage} as_of partitions (back to gold: Impala on CAI)

Locally scripts/run_subl_local.py score; a CAI job in Phase 5b step 3.
"""

from __future__ import annotations

import argparse
import hashlib
import logging
import os
import pickle
import sys
from dataclasses import dataclass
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

from subledger import config, gold_reader, job_log, match_model, schema, tracking, triage  # noqa: E402
from subledger.feature_names import feature_hash  # noqa: E402
from subledger.gold_reader import d  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

SET = "match_scoring_set"
OUTPUTS = ("model_match", "break_triage")


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=os.environ.get("SUBL_AS_OF") or None)
    p.add_argument("--run-id", default=os.environ.get("SUBL_RUN_ID") or None)
    args, _ = p.parse_known_args(argv)
    return args


@dataclass
class Champion:
    model: object
    threshold: float                  # AUTO_MATCH (R30)
    suggest_threshold: float | None = None
    version: int | None = None
    feature_hash: str | None = None


def load_champion(bundle: Path | None = None) -> Champion:
    """The registry's champion, or the bundle given (tests). RuntimeError when there is none."""
    if bundle is not None:
        with open(bundle, "rb") as fh:
            b = pickle.load(fh)
        if b.get("auto_threshold") is None:
            raise RuntimeError(f"{bundle} has no operating point: run evaluate_models (gate)")
        sug = b.get("suggest_threshold")
        return Champion(b["model"], float(b["auto_threshold"]), None if sug is None else float(sug), None,
                        b.get("feature_hash"))
    model, champ = tracking.load_champion() if tracking.enabled() else (None, None)
    if model is None:
        raise RuntimeError("no champion in the registry: run the gate (scripts/run_subl_local.py gate)")
    if champ["threshold"] is None:
        raise RuntimeError(f"champion v{champ['version']} has no AUTO_MATCH threshold")
    sug = champ.get("suggest_threshold")
    return Champion(model, champ["threshold"], None if sug is None else float(sug), champ["version"],
                    champ.get("feature_hash"))


def _status(band: str, diff: float, tol: float) -> str:
    if band == "SUGGEST":
        return "SUGGESTED" if match_model.suggest_released() else "REVIEW_RANKED"
    return "MATCHED" if abs(diff) <= tol else "APPROVAL"


def _id(*parts: str) -> str:
    return hashlib.sha256("|".join(parts).encode()).hexdigest()[:24]


def build(rows: pd.DataFrame, champ: Champion, as_of: date, run_id: str) -> tuple[dict, dict]:
    """(the model_match and break_triage as_of frames, counts) from match_scoring_set's as_of rows."""
    tol = float(config.settings()["recon"]["amount_tolerance"])
    cands = rows[rows["row_kind"] == "PAIR"].reset_index(drop=True)
    brk = rows[rows["row_kind"] == "BREAK"].reset_index(drop=True)
    cands["score"] = match_model.score(champ.model, cands)
    dec = (match_model.decide_bands(cands, cands["score"].to_numpy(), champ.threshold, champ.suggest_threshold)
           if len(cands) else pd.DataFrame(columns=[*cands.columns, "band"]))
    mm = []
    for r in dec.itertuples():
        st = _status(r.band, r.amount_diff, tol)
        p = match_model.proposed(r.amount_diff) if abs(r.amount_diff) > tol and st != "REVIEW_RANKED" else {
            "proposed_gl": None, "proposed_amount": None}
        journal_id, line_no = str(r.l_id).rsplit("#", 1)
        mm.append({"as_of": as_of, "match_id": _id(r.l_id, r.stl_line_id), "journal_id": journal_id,
                   "line_no": int(line_no), "stl_line_id": r.stl_line_id, "gl_code": r.gl_code,
                   "break_side": r.break_side, "break_item_id": r.item_id, "band": r.band, "status": st,
                   "score": float(r.score), "amount_diff": float(r.amount_diff), "day_diff": int(r.day_diff), **p,
                   "model_version": champ.version, "run_id": run_id})
    model_match = pd.DataFrame(mm, columns=[c for c, _ in schema.TABLES["model_match"]])

    # R26: the breaks triage.after_days old; an AUTO pair's items are a MATCH
    auto = model_match[model_match["band"] == "AUTO_MATCH"]
    auto_ids = set(dec.loc[dec["band"] == "AUTO_MATCH", "l_id"]) | set(auto["stl_line_id"])
    best = cands.groupby(["break_side", "item_id"])["score"].max() if len(cands) else pd.Series(dtype=float)
    tri = []
    for r in brk.itertuples():
        b = best.get((r.break_side, r.item_id))
        b = None if b is None or pd.isna(b) else float(b)
        rt = r.record_type if isinstance(r.record_type, str) else None
        tw = bool(r.has_twin) if not pd.isna(r.has_twin) else False
        action = ("MATCH" if r.item_id in auto_ids else
                  triage.classify(b, float(r.amount), r.break_side == "LEDGER", rt, tw))
        tri.append({"as_of": as_of, "item_id": r.item_id, "item_side": r.break_side, "age_days": int(r.age_days),
                    "best_score": b, "triage_action": action, "model_version": champ.version, "run_id": run_id})
    break_triage = pd.DataFrame(tri, columns=[c for c, _ in schema.TABLES["break_triage"]])
    n_breaks = int(cands[["break_side", "item_id"]].drop_duplicates().shape[0]) if len(cands) else 0
    counts = {"breaks_with_candidates": n_breaks, "candidates": len(cands),
              "by_status": model_match["status"].value_counts().to_dict(), "triaged": len(break_triage),
              "triage": break_triage["triage_action"].value_counts().to_dict()}
    return {"model_match": model_match, "break_triage": break_triage}, counts


def run(g: gold_reader.Gold, as_of: date | None, run_id: str | None, bundle: Path | None = None) -> dict:
    as_of = g.resolve(SET, as_of, run_id)
    rows = g.read(SET, f"t.as_of = {d(as_of)}")
    run_id = run_id or (str(rows["run_id"].iloc[0]) if len(rows) else None)
    reason = None
    try:
        champ = load_champion(bundle)
        if champ.feature_hash and champ.feature_hash != feature_hash():
            reason = f"champion feature_hash {champ.feature_hash} != code {feature_hash()}"
    except RuntimeError as e:
        champ, reason = None, str(e)
    if reason:
        logger.warning("nothing scored: %s", reason)
        for name in OUTPUTS:
            g.write_snapshot(name, pd.DataFrame(columns=[c for c, _ in schema.TABLES[name]]), as_of)
        return {"run_id": run_id, "as_of": as_of, "scored": False, "ok": True, "source_snapshots": g.pins}
    frames, counts = build(rows, champ, as_of, run_id)
    for name in OUTPUTS:
        g.write_snapshot(name, frames[name], as_of)
    out = {"run_id": run_id, "as_of": as_of, "scored": True, "model_version": champ.version,
           "auto_threshold": champ.threshold, "suggest_threshold": champ.suggest_threshold, **counts,
           "source_snapshots": g.pins}
    logger.info("scored as of %s: %s", as_of, out)
    return {**out, "ok": True}


def main(argv=None, spark=None) -> dict:
    args = parse_args(argv)
    return run(gold_reader.connect(spark), date.fromisoformat(args.as_of) if args.as_of else None, args.run_id)


if __name__ == "__main__":
    job_log.run("subl-score-breaks", main)
