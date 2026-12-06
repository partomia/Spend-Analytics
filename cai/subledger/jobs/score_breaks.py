#!/usr/bin/env python3
"""
Sub-ledger CAI job 4 of 4 (Phase 5, R25, R26, R30, R32): the champion on the as_of break queue.

Every BREAK in reconcile_rules' break_queue as of --as-of is scored against the other side's items
open that day (subledger/features.py, score date = as_of) with the registry's champion, and its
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

Deterministic (R32): it reads reconcile_rules' as_of snapshot, the silver lines and the champion,
never its own earlier output, and overwrites its as_of partitions in full. reconcile_rules never
reads model_match or break_triage, and the model's matches never feed generate_ops_actions or
ops_resolution (no feedback loop, R23). No champion (or a feature definition that differs from the
champion's): nothing is scored and the partitions are emptied.

Reads:   <prefix>_subl_gold.{break_queue, recon_match, recon_match_exact, ops_resolution} and the silver
         lines; the champion from the local MLflow registry
Writes:  <prefix>_subl_gold.{model_match, break_triage} as_of partitions

Local only for now (scripts/run_subl_local.py score); a CAI job in Phase 5b step 3.
"""

from __future__ import annotations

import argparse
import logging
import os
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
from pyspark.sql import DataFrame, SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from subledger import cai_spark, config, features, match_model, schema, scoring, spark_io, triage  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

OUTPUTS = ("model_match", "break_triage")
MATCH_COLS = ["l_id", "stl_line_id", "gl_code", "break_side", "item_id", "band", "status", "score", "amount_diff",
              "day_diff", "proposed_gl", "proposed_amount"]


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=os.environ.get("SUBL_AS_OF") or None)
    p.add_argument("--run-id", default=os.environ.get("SUBL_RUN_ID") or None)
    args, _ = p.parse_known_args(argv)
    return args


def _status(band: str, diff: float, tol: float) -> str:
    if band == "SUGGEST":
        return "SUGGESTED" if scoring.suggest_released() else "REVIEW_RANKED"
    return "MATCHED" if abs(diff) <= tol else "APPROVAL"


def build(ctx: scoring.Context, bq: DataFrame, run_id: str) -> tuple[dict, dict]:
    """(the model_match and break_triage as_of frames, counts) from reconcile_rules' queue bq."""
    spark, as_of = ctx.spark, ctx.as_of
    tol = float(config.settings()["recon"]["amount_tolerance"])
    open_ = bq.where(F.col("status") == "BREAK").select("item_id", "item_side").toPandas()
    cands = scoring.candidates_for(ctx, open_) if len(open_) else pd.DataFrame()
    dec = (match_model.decide_bands(cands, cands["score"].to_numpy(), ctx.threshold, ctx.suggest_threshold)
           if len(cands) else pd.DataFrame(columns=[*cands.columns, "band"]))
    rows = []
    for r in dec.itertuples():
        st = _status(r.band, r.amount_diff, tol)
        p = scoring.proposed(r.amount_diff) if abs(r.amount_diff) > tol and st != "REVIEW_RANKED" else {
            "proposed_gl": None, "proposed_amount": None}
        rows.append({"l_id": r.l_id, "stl_line_id": r.stl_line_id, "gl_code": r.gl_code, "break_side": r.break_side,
                     "item_id": r.item_id, "band": r.band, "status": st, "score": float(r.score),
                     "amount_diff": float(r.amount_diff), "day_diff": int(r.day_diff), **p})
    mm = pd.DataFrame(rows, columns=MATCH_COLS)
    schema = ("l_id string, stl_line_id string, gl_code string, break_side string, item_id string, band string, "
              "status string, score double, amount_diff double, day_diff int, proposed_gl string, "
              "proposed_amount double")
    model_match = spark.createDataFrame(mm, schema).select(
        F.lit(as_of).alias("as_of"), F.sha2(F.concat_ws("|", "l_id", "stl_line_id"), 256).substr(1, 24).alias("match_id"),
        F.regexp_extract("l_id", r"^(.*)#\d+$", 1).alias("journal_id"),
        F.regexp_extract("l_id", r"#(\d+)$", 1).cast("int").alias("line_no"), "stl_line_id", "gl_code", "break_side",
        F.col("item_id").alias("break_item_id"), "band", "status", "score", "amount_diff", "day_diff", "proposed_gl",
        "proposed_amount", F.lit(ctx.version).cast("int").alias("model_version"), F.lit(run_id).alias("run_id"))

    # R26: the breaks triage.after_days old; an AUTO pair's items are a MATCH
    auto = mm[mm["band"] == "AUTO_MATCH"]
    auto_ids = set(auto["l_id"]) | set(auto["stl_line_id"])
    best = cands.groupby(["break_side", "item_id"])["score"].max() if len(cands) else pd.Series(dtype=float)
    after = int(config.settings()["triage"]["after_days"])
    left = bq.where((F.col("status") == "BREAK") & (F.col("age_days") >= after)).select(
        "item_id", "item_side", "age_days", F.col("amount").cast("double").alias("amount")).toPandas()
    rt, tw = {}, {}
    sids = left.loc[left["item_side"] == "SETTLEMENT", "item_id"].astype(str).tolist()
    if sids:
        _, stl = ctx.items()
        lines = stl.join(spark.createDataFrame([(i,) for i in sids], "id string"), "id")
        for r in features.with_twin(lines, stl, F.lit(as_of)).select("id", "record_type", "has_twin").collect():
            rt[r["id"]], tw[r["id"]] = r["record_type"], bool(r["has_twin"])
    tri = []
    for r in left.itertuples():
        b = best.get((r.item_side, r.item_id))
        b = None if b is None or pd.isna(b) else float(b)
        action = ("MATCH" if r.item_id in auto_ids else
                  triage.classify(b, r.amount, r.item_side == "LEDGER", rt.get(r.item_id), tw.get(r.item_id, False)))
        tri.append((r.item_id, r.item_side, int(r.age_days), b, action))
    break_triage = spark.createDataFrame(
        tri, "item_id string, item_side string, age_days int, best_score double, triage_action string").select(
        F.lit(as_of).alias("as_of"), "*", F.lit(ctx.version).cast("int").alias("model_version"),
        F.lit(run_id).alias("run_id"))
    by_action = pd.Series([t[4] for t in tri], dtype=object).value_counts().to_dict()
    counts = {"breaks_scored": len(open_), "candidates": len(cands),
              "by_status": mm["status"].value_counts().to_dict(), "triaged": len(tri),
              "untriaged_younger_than_after_days": len(open_) - len(tri), "triage": by_action}
    return {"model_match": spark_io.conform(model_match, "model_match"),
            "break_triage": spark_io.conform(break_triage, "break_triage")}, counts


def run(spark: SparkSession, as_of: date | None, run_id: str | None) -> dict:
    as_of, run_id = spark_io.resolve_run(spark, as_of, run_id)
    spark_io.ship_package(spark)
    bq = spark.table(config.table("break_queue")).where(F.col("as_of") == F.lit(as_of)).cache()
    reason = None
    try:
        ctx = scoring.load_context(spark, as_of)
        if ctx.feature_hash and ctx.feature_hash != features.feature_hash():
            reason = f"champion feature_hash {ctx.feature_hash} != code {features.feature_hash()}"
    except RuntimeError as e:
        ctx, reason = None, str(e)
    if reason:
        logger.warning("nothing scored: %s", reason)
        for name in OUTPUTS:
            empty = spark.createDataFrame([], schema.spark_ddl(name))
            spark_io.write_snapshot(spark, empty, name, as_of)
        return {"run_id": run_id, "as_of": as_of, "scored": False, "ok": True}
    frames, counts = build(ctx, bq, run_id)
    for name in OUTPUTS:
        spark_io.write_snapshot(spark, frames[name], name, as_of)
    out = {"run_id": run_id, "as_of": as_of, "scored": True, "model_version": ctx.version,
           "auto_threshold": ctx.threshold, "suggest_threshold": ctx.suggest_threshold, **counts}
    logger.info("scored as of %s: %s", as_of, out)
    return {**out, "ok": True}


def main(argv=None, spark: SparkSession | None = None) -> dict:
    args = parse_args(argv)
    own = spark is None
    spark = spark or cai_spark.session("subl-score-breaks")
    try:
        return run(spark, date.fromisoformat(args.as_of) if args.as_of else None, args.run_id)
    finally:
        if own:
            spark.stop()


if __name__ == "__main__":
    main()
