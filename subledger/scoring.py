"""The sub-ledger scorer behind cai/subledger/model/predict.py and score_breaks (R25, R26, R29).

Actions (score(request, ctx)):
  match            {"pair": {feature: value, ...}}: the pair's score and the threshold decision; or
                   {"item_id", "item_side"[, "k"]}: the open item's top-k candidates as of ctx.as_of,
                   scored, with the decision (a match with an amount difference is MATCH_WITH_EXCEPTION
                   and carries the proposed adjustment: never posted, it waits for approval, R25; a
                   SUGGEST-band candidate is REVIEW_RANKED until the band is released, R34)
  classify_break   {"item_id", "item_side"}: the triage label (subledger/triage.py) and suggested action
  explain_balance  {"account_id", "date"}: opening balance + the day's journal lines + their source
                   events + the team's adjustments = closing balance

The champion comes from the local MLflow registry (subledger/tracking.py), or a model.pkl bundle.
No answer key here.
"""

from __future__ import annotations

import pickle
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from subledger import config, features, match_model, recon, spark_io, tracking, triage

ADJUST_GL = {"charges": "5200", "income": "4400"}     # the team's ADJUST_CHARGES / ADJUST_INCOME contras


@dataclass
class Context:
    spark: SparkSession
    model: object
    threshold: float                  # AUTO_MATCH (R30)
    as_of: date
    version: int | None = None
    feature_hash: str | None = None
    suggest_threshold: float | None = None
    # frames by table name instead of the catalog (tests); rule_matches and spend_event included
    frames: dict | None = field(default=None, repr=False)
    _items: tuple | None = field(default=None, repr=False)

    def table(self, name: str) -> DataFrame:
        return self.frames[name] if self.frames is not None else self.spark.table(config.table(name))

    def items(self) -> tuple[DataFrame, DataFrame]:
        if self._items is None:
            f = self.frames if self.frames is not None else features.inputs(self.spark, self.as_of)
            led, stl = features.items(f["journal_line"], f["settlement_line"], f["rule_matches"],
                                      f["ops_resolution"].where(F.col("action_date") <= F.lit(self.as_of)),
                                      self.as_of)
            # cached, not checkpointed: spark.catalog.clearCache() frees them once a job is done
            self._items = (led.cache(), stl.cache())
        return self._items


def load_context(spark: SparkSession, as_of: date | None = None, bundle: Path | None = None) -> Context:
    """The champion (or the bundle given) and the latest break_queue as_of (or the one given)."""
    if bundle is not None:
        with open(bundle, "rb") as fh:
            b = pickle.load(fh)
        if b.get("auto_threshold") is None:
            raise RuntimeError(f"{bundle} has no operating point: run evaluate_models (gate)")
        model, thr, version, fh_ = b["model"], float(b["auto_threshold"]), None, b.get("feature_hash")
        sug = b.get("suggest_threshold")
    else:
        model, champ = tracking.load_champion() if tracking.enabled() else (None, None)
        if model is None:
            raise RuntimeError("no champion in the registry: run the gate (scripts/run_subl_local.py gate)")
        if champ["threshold"] is None:
            raise RuntimeError(f"champion v{champ['version']} has no AUTO_MATCH threshold")
        thr, version, fh_, sug = champ["threshold"], champ["version"], champ.get("feature_hash"), \
            champ.get("suggest_threshold")
    if as_of is None:
        as_of = spark.table(config.table("break_queue")).agg(F.max("as_of")).first()[0]
    return Context(spark, model, thr, as_of, version, fh_, None if sug is None else float(sug))


def proposed(diff: float) -> dict:
    """R25: the adjustment a match with an amount difference proposes (ledger - settlement, in the
    settlement direction): a positive difference is charges (5200), a negative one income (4400)."""
    return {"proposed_gl": ADJUST_GL["charges"] if diff > 0 else ADJUST_GL["income"],
            "proposed_amount": round(float(diff), 2)}


def suggest_released() -> bool:
    """R34: the SUGGEST band is released for one-click approval only from Phase 5.2; until then its
    pairs are a ranked list for review (REVIEW_RANKED) with no proposed adjustment."""
    return bool(config.settings()["model"]["operating_point"]["suggest_released"])


def decision(score: float, diff: float, thr: float, suggest: float | None = None) -> str:
    """AUTO_MATCH band: MATCH, or MATCH_WITH_EXCEPTION with an amount difference (waits for
    approval); SUGGEST band: REVIEW_RANKED while it is not released (R34), else SUGGEST (one-click
    approval, maker-checker; never posted, R30)."""
    if score < thr:
        if suggest is None or score < suggest:
            return "NO_MATCH"
        return "SUGGEST" if suggest_released() else "REVIEW_RANKED"
    tol = float(config.settings()["recon"]["amount_tolerance"])
    return "MATCH" if abs(diff) <= tol else "MATCH_WITH_EXCEPTION"


def _tol() -> float:
    return float(config.settings()["recon"]["amount_tolerance"])


def candidates_for(ctx: Context, items: pd.DataFrame) -> pd.DataFrame:
    """Scored point-in-time candidates as of ctx.as_of of the given (item_id, item_side) rows."""
    led, stl = ctx.items()
    spark = ctx.spark
    ids = spark.createDataFrame(items[["item_id", "item_side"]].astype(str))
    pick = lambda x, side: (x.join(ids.where(F.col("item_side") == side).select(F.col("item_id").alias("id")), "id")  # noqa: E731
                            .withColumn("score_date", F.lit(ctx.as_of)))
    cands = features.candidates(led, stl, ctx.as_of, pick(led, "LEDGER"), pick(stl, "SETTLEMENT")).toPandas()
    cands["score"] = match_model.score(ctx.model, cands)
    return cands


def _match(req: dict, ctx: Context) -> dict:
    if "pair" in req:
        row = pd.DataFrame([{f: float(req["pair"].get(f, 0) or 0) for f in features.FEATURES}])
        s = float(match_model.score(ctx.model, row)[0])
        diff = float(req["pair"].get("amount_diff", 0) or 0)
        out = {"score": round(s, 6), "threshold": ctx.threshold, "suggest_threshold": ctx.suggest_threshold,
               "decision": decision(s, diff, ctx.threshold, ctx.suggest_threshold)}
        if out["decision"] in ("MATCH_WITH_EXCEPTION", "SUGGEST") and abs(diff) > _tol():
            out.update(proposed(diff))
        return out
    k = int(req.get("k", config.settings()["recon"]["top_k"]))
    cands = candidates_for(ctx, pd.DataFrame([{"item_id": req["item_id"], "item_side": req["item_side"]}]))
    cands = cands.sort_values(["score", "pair_id"], ascending=[False, True]).head(k)
    rows = []
    for r in cands.itertuples():
        d = decision(r.score, r.amount_diff, ctx.threshold, ctx.suggest_threshold)
        row = {"l_id": r.l_id, "stl_line_id": r.stl_line_id, "score": round(float(r.score), 6),
               "amount_diff": round(float(r.amount_diff), 2), "day_diff": int(r.day_diff),
               "r3_suggested": int(r.r3_suggested), "decision": d}
        if d in ("MATCH_WITH_EXCEPTION", "SUGGEST") and abs(r.amount_diff) > _tol():
            row.update(proposed(r.amount_diff))
        rows.append(row)
    best = rows[0]["decision"] if rows else "NO_CANDIDATES"
    return {"item_id": req["item_id"], "item_side": req["item_side"], "as_of": str(ctx.as_of),
            "threshold": ctx.threshold, "suggest_threshold": ctx.suggest_threshold, "model_version": ctx.version,
            "decision": best, "candidates": rows}


def _break_row(ctx: Context, item_id: str) -> dict | None:
    r = (ctx.table("break_queue")
         .where((F.col("as_of") == F.lit(ctx.as_of)) & (F.col("item_id") == item_id)).limit(1).collect())
    return r[0].asDict() if r else None


def _classify(req: dict, ctx: Context) -> dict:
    row = _break_row(ctx, req["item_id"])
    if row is None:
        return {"error": f"{req['item_id']} is not in break_queue as of {ctx.as_of}"}
    side = row["item_side"]
    record_type, twin = None, False
    if side == "SETTLEMENT":
        _, stl = ctx.items()
        line = stl.where(F.col("id") == req["item_id"])
        rt = features.with_twin(line, stl, F.lit(ctx.as_of)).select("record_type", "has_twin").collect()
        record_type, twin = (rt[0][0], bool(rt[0][1])) if rt else (None, False)
    m = _match({"item_id": req["item_id"], "item_side": side, "k": 1}, ctx)
    best = m["candidates"][0]["score"] if m["candidates"] else None
    label = triage.classify(best, float(row["amount"]), side == "LEDGER", record_type, twin)
    return {"item_id": req["item_id"], "item_side": side, "as_of": str(ctx.as_of), "status": row["status"],
            "age_days": row["age_days"], "amount": float(row["amount"]), "best_score": best,
            "triage_action": label, "suggested_action": triage.SUGGESTION[label],
            "after_days": int(config.settings()["triage"]["after_days"])}


def explain_balance(ctx: Context, account_id: str, on: date) -> dict:
    """Opening balance + the day's journal lines (with their source events; the team's OPS_*
    adjustments listed apart) = the closing balance of account_balance_daily."""
    bal = ctx.table("account_balance_daily").where(F.col("account_id") == account_id)
    day = bal.where(F.col("balance_date") == F.lit(on)).collect()
    prev = bal.where(F.col("balance_date") < F.lit(on)).orderBy(F.col("balance_date").desc()).limit(1).collect()
    if day:
        opening, closing = float(day[0]["opening_balance"]), float(day[0]["closing_balance"])
    elif prev:
        opening = closing = float(prev[0]["closing_balance"])
    else:
        return {"error": f"no balance for {account_id} on or before {on}"}
    lines = (ctx.table("journal_line").where((F.col("account_id") == account_id) & (F.col("posting_date") == F.lit(on)))
             .select("journal_id", "line_no", "event_type", "leg", "source_kind", "source_id", "gl_code",
                     F.col("dr_amount").cast("double").alias("dr"), F.col("cr_amount").cast("double").alias("cr"),
                     "ext_ref", "narration").orderBy("journal_id", "line_no").toPandas())
    events = {}
    se = lines.loc[lines["source_kind"] == "spend_event", "source_id"].unique().tolist()
    if se:
        if ctx.frames is not None:
            ev = ctx.frames["spend_event"]
        else:
            run_id = spark_io.latest_run_id(ctx.spark, ctx.as_of)
            ev = spark_io.read_sources(ctx.spark, spark_io.read_pins(ctx.spark, run_id))["spend_event"]
        events = {r["event_id"]: r for r in ev.where(F.col("event_id").isin(se)).select(
            "event_id", "source", "txn_ts", "amount", "channel", "merchant_key", "payee_vpa").toPandas()
            .astype(str).to_dict("records")}
    gl = ctx.table("generated_leg").where(F.col("leg_id").isin(
        lines.loc[lines["source_kind"] == "generated_leg", "source_id"].unique().tolist() or ["~"]))
    legs = {r["leg_id"]: r for r in gl.select("leg_id", "leg_type", "value_date", "amount", "ext_ref", "source_event_id")
            .toPandas().astype(str).to_dict("records")}
    movement = float((lines["cr"] - lines["dr"]).sum()) if len(lines) else 0.0
    ops = lines["event_type"].fillna("").str.startswith(recon.OPS_PREFIX)
    detail = []
    for r in lines.to_dict("records"):
        r["source"] = events.get(r["source_id"]) or legs.get(r["source_id"])
        detail.append({k: (None if isinstance(v, float) and np.isnan(v) else v) for k, v in r.items()})
    return {"account_id": account_id, "date": str(on), "opening_balance": round(opening, 2),
            "movement_cr_minus_dr": round(movement, 2), "closing_balance": round(closing, 2),
            "ties": abs(round(opening + movement - closing, 2)) <= 0.01,
            "journal_lines": [d for d, o in zip(detail, ops) if not o],
            "ops_adjustments": [d for d, o in zip(detail, ops) if o]}


def score(req: dict, ctx: Context) -> dict:
    action = req.get("action")
    try:
        if action == "match":
            return _match(req, ctx)
        if action == "classify_break":
            return _classify(req, ctx)
        if action == "explain_balance":
            return explain_balance(ctx, req["account_id"], date.fromisoformat(req["date"]))
        return {"error": f"unknown action {action!r}: match | classify_break | explain_balance"}
    except KeyError as e:
        return {"error": f"missing field {e.args[0]!r} for {action}"}
