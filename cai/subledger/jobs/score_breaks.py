#!/usr/bin/env python3
"""
Sub-ledger CAI job 4 of 4 (Phase 5, R23, R25, R26): the champion on the as_of break queue.

Every BREAK in break_queue as of --as-of is scored against the other side's items open that day
(subledger/features.py, score date = as_of) with the registry's champion; its one-to-one matches
(subledger/match_model.decide) at or above the champion's threshold become
  - tier MODEL rows in recon_match when the amounts agree (within recon.amount_tolerance); both
    items leave the queue;
  - status APPROVAL in break_queue when they do not (R25: matched with exception), both items
    carrying model_counterpart, model_score and the proposed adjustment (proposed_gl 5200 for a
    positive ledger - settlement difference, 4400 for a negative one; proposed_amount). Nothing
    is posted: the approval list waits for the team.
The breaks left at least triage.after_days old get their triage_action (R26).

The model's matches never feed generate_ops_actions or ops_resolution (no feedback loop, R23);
reconcile_rules rebuilds the as_of snapshot without them, so this job runs after it. No champion
(or a feature definition that differs from the champion's): nothing is scored.

Reads:   the recon snapshots and the silver lines; the champion from the local MLflow registry
Writes:  <prefix>_subl_gold.{recon_match, break_queue} as_of partitions

Local only for now (scripts/run_subl_local.py score); not deployed to CAI.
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
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from subledger import config, features, match_model, scoring, spark_io, triage  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

SNAPSHOTS = ("recon_match", "break_queue")


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=None)
    p.add_argument("--run-id", default=None)
    args, _ = p.parse_known_args(argv)
    return args


def build(ctx: scoring.Context, rm, bq, run_id: str) -> tuple[dict, dict]:
    """(the new recon_match and break_queue as_of frames, counts)."""
    spark, as_of = ctx.spark, ctx.as_of
    tol = float(config.settings()["recon"]["amount_tolerance"])
    open_ = bq.where(F.col("status") == "BREAK").select("item_id", "item_side").toPandas()
    cands = scoring.candidates_for(ctx, open_) if len(open_) else pd.DataFrame()
    dec = match_model.decide(cands, cands["score"].to_numpy(), ctx.threshold) if len(cands) else cands
    clean = dec[dec["amount_diff"].abs() <= tol] if len(dec) else dec
    exc = dec[dec["amount_diff"].abs() > tol] if len(dec) else dec

    if len(clean):
        c = clean.assign(journal_id=clean["l_id"].str.rsplit("#", n=1).str[0],
                         line_no=clean["l_id"].str.rsplit("#", n=1).str[1].astype(int))
        model_rows = spark.createDataFrame(c[["l_id", "journal_id", "line_no", "gl_code", "stl_line_id", "score",
                                              "amount_diff", "day_diff"]]).select(
            F.lit(as_of).alias("as_of"),
            F.sha2(F.concat_ws("|", "l_id", "stl_line_id"), 256).substr(1, 24).alias("match_id"),
            F.concat_ws("|", F.lit("MODEL"), "l_id", "stl_line_id").alias("match_group_id"),
            "journal_id", "line_no", "gl_code", "stl_line_id", F.lit("MODEL").alias("rule_tier"), "score",
            F.col("amount_diff").cast("decimal(18,2)").alias("amount_diff"), F.col("day_diff").cast("int"),
            F.lit(as_of).alias("matched_on"), F.lit(0).alias("late_days"), F.lit(run_id).alias("run_id"))
        rm = rm.unionByName(spark_io.conform(model_rows, "recon_match"))
    gone = set(clean["l_id"]) | set(clean["stl_line_id"]) if len(clean) else set()

    # R25: both sides of a match with an amount difference wait for approval
    appr = []
    for r in exc.itertuples() if len(exc) else []:
        p = scoring.proposed(r.amount_diff)
        for item, other in ((r.l_id, r.stl_line_id), (r.stl_line_id, r.l_id)):
            appr.append({"_id": item, "_cp": other, "_score": float(r.score), "_gl": p["proposed_gl"],
                         "_amt": p["proposed_amount"]})
    # R26: triage of the breaks left, triage.after_days old
    best = cands.groupby(["break_side", "item_id"])["score"].max() if len(cands) else pd.Series(dtype=float)
    after = int(config.settings()["triage"]["after_days"])
    stl_rt = {}
    left = bq.where((F.col("status") == "BREAK") & (F.col("age_days") >= after)).select(
        "item_id", "item_side", F.col("amount").cast("double").alias("amount")).toPandas()
    if len(left):
        ids = left.loc[left["item_side"] == "SETTLEMENT", "item_id"].tolist()
        if ids:
            stl_rt = dict(spark.table(config.table("settlement_line")).where(F.col("stl_line_id").isin(ids))
                          .select("stl_line_id", "record_type").collect())
        left["triage_action"] = [triage.classify(best.get((s, i)), a, s == "LEDGER", stl_rt.get(i))
                                 for i, s, a in zip(left["item_id"], left["item_side"], left["amount"])]
    upd = pd.DataFrame(appr, columns=["_id", "_cp", "_score", "_gl", "_amt"]).drop_duplicates("_id")
    tri = left[["item_id", "triage_action"]].rename(columns={"item_id": "_tid", "triage_action": "_tri"}) if len(left) \
        else pd.DataFrame(columns=["_tid", "_tri"])
    upd_df = spark.createDataFrame(upd, "_id string, _cp string, _score double, _gl string, _amt double")
    tri_df = spark.createDataFrame(tri, "_tid string, _tri string")
    gone_df = spark.createDataFrame([(g,) for g in gone], "_gone string")
    approve = F.col("_id").isNotNull() & (F.col("status") == "BREAK")
    out = (bq.join(gone_df, F.col("item_id") == F.col("_gone"), "left").where(F.col("_gone").isNull())
           .join(upd_df, F.col("item_id") == F.col("_id"), "left")
           .join(tri_df, F.col("item_id") == F.col("_tid"), "left")
           .withColumn("model_counterpart", F.when(approve, F.col("_cp")))
           .withColumn("model_score", F.when(approve, F.col("_score")))
           .withColumn("proposed_gl", F.when(approve, F.col("_gl")))
           .withColumn("proposed_amount", F.when(approve, F.col("_amt")).cast("decimal(18,2)"))
           .withColumn("triage_action", F.when(approve, F.lit("MATCH")).otherwise(F.col("_tri")))
           .withColumn("status", F.when(approve, F.lit("APPROVAL")).otherwise(F.col("status"))))
    counts = {"breaks_scored": len(open_), "candidates": len(cands), "model_matches": len(clean),
              "approval_pairs": len(exc), "triaged": len(left),
              "triage": left["triage_action"].value_counts().to_dict() if len(left) else {}}
    return {"recon_match": rm, "break_queue": spark_io.conform(out, "break_queue")}, counts


def run(spark: SparkSession, as_of: date | None, run_id: str | None) -> dict:
    as_of, run_id = spark_io.resolve_run(spark, as_of, run_id)
    spark_io.ship_package(spark)
    try:
        ctx = scoring.load_context(spark, as_of)
    except RuntimeError as e:
        logger.warning("nothing scored: %s", e)
        return {"run_id": run_id, "as_of": as_of, "scored": False, "ok": True}
    if ctx.feature_hash and ctx.feature_hash != features.feature_hash():
        logger.warning("nothing scored: champion feature_hash %s != code %s", ctx.feature_hash, features.feature_hash())
        return {"run_id": run_id, "as_of": as_of, "scored": False, "ok": True}
    t = config.table
    rm = spark.table(t("recon_match")).where((F.col("as_of") == F.lit(as_of)) & (F.col("rule_tier") != "MODEL"))
    bq = spark.table(t("break_queue")).where(F.col("as_of") == F.lit(as_of))
    frames, counts = build(ctx, rm.localCheckpoint(), bq.localCheckpoint(), run_id)
    for name in SNAPSHOTS:
        spark_io.write_snapshot(spark, frames[name], name, as_of)
    out = {"run_id": run_id, "as_of": as_of, "scored": True, "model_version": ctx.version,
           "threshold": ctx.threshold, **counts}
    logger.info("scored as of %s: %s", as_of, out)
    return {**out, "ok": True}


def main(argv=None, spark: SparkSession | None = None) -> dict:
    args = parse_args(argv)
    own = spark is None
    spark = spark or SparkSession.builder.appName("subl-score-breaks").getOrCreate()
    try:
        return run(spark, date.fromisoformat(args.as_of) if args.as_of else None, args.run_id)
    finally:
        if own:
            spark.stop()


if __name__ == "__main__":
    main()
