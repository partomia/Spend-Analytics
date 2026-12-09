"""The sub-ledger scorer on gold (Phase 5b, R29): what the CAI model subledger-scorer serves.

The same three actions as subledger/scoring.py, read through subledger/gold_reader.py (Impala on CAI,
Spark SQL locally and in the tests) with no Spark session, so the model runs pandas only (R44):
  match            {"pair": {feature: value, ...}}: the pair's score and the threshold decision; or
                   {"item_id", "item_side"[, "k"]}: the break's top-k candidates from match_scoring_set
                   (build_training_set's point-in-time pairs of every BREAK in the as_of queue), scored
  classify_break   {"item_id", "item_side"}: the triage label of a break at least triage.after_days old
                   (the breaks match_scoring_set carries triage inputs for, R26) and the suggested action
  explain_balance  {"account_id", "date"}: opening balance + the day's journal lines + their source
                   events (Spend's spend_event at the run's pinned snapshot) + the team's adjustments =
                   closing balance

The champion is the project's file-store champion (subledger/tracking.py); SUBL_SCORER_LOCAL_RUN_ID (the
registered version's local_run_id, set on the deployment by ci/deploy_subl_scorer.py) makes a different
champion an error at start-up, so a build serves the registered version or does not start. A replica
(serve) starts without an Impala call, on the as_of its bundle records; load() alone takes the latest
dq-passed as_of (match_scoring_set's latest when no run has passed dq). Each table is pinned on first
read. Freshness (R48) re-reads the latest dq-passed as_of in a background thread, once after start-up and
then every endpoint.refresh_ttl_s, with bounded Impala calls, and switches to it in-process, the model
unchanged. No answer key here.
"""

from __future__ import annotations

import copy
import logging
import os
import sys
import threading
from dataclasses import dataclass, replace
from datetime import date

import numpy as np
import pandas as pd

from subledger import config, gold_reader, match_model, triage
from subledger.feature_names import FEATURES, feature_hash
from subledger.gold_reader import d, lit
from subledger.match_model import proposed, suggest_released
from subledger.recon_names import OPS_PREFIX

logger = logging.getLogger(__name__)

SET = "match_scoring_set"
SPEND_EVENT = "src_spend_event"
DQ_BLOCKING = ("critical", "critical-provisional")     # subledger/checks.BLOCKING (pyspark-free here)


@dataclass
class Context:
    gold: gold_reader.Gold
    model: object
    threshold: float                  # AUTO_MATCH (R30)
    as_of: date
    version: int | None = None
    feature_hash: str | None = None
    suggest_threshold: float | None = None
    local_run_id: str | None = None


def decision(score: float, diff: float, thr: float, suggest: float | None = None) -> str:
    """AUTO_MATCH band: MATCH, or MATCH_WITH_EXCEPTION with an amount difference (waits for
    approval); SUGGEST band: REVIEW_RANKED while it is not released (R34), else SUGGEST (one-click
    approval, maker-checker; never posted, R30)."""
    if score < thr:
        if suggest is None or score < suggest:
            return "NO_MATCH"
        return "SUGGEST" if suggest_released() else "REVIEW_RANKED"
    return "MATCH" if abs(diff) <= _tol() else "MATCH_WITH_EXCEPTION"


def _tol() -> float:
    return float(config.settings()["recon"]["amount_tolerance"])


def load(gold: gold_reader.Gold | None = None, as_of: date | None = None, champion=None) -> Context:
    """The champion (or champion=(model, champ dict), tests) and match_scoring_set's latest as_of (or
    the one given). RuntimeError when the champion is missing, is not the registered version's run, or
    was trained on other features."""
    from subledger import tracking
    gold = gold or gold_reader.connect()
    if champion is None and not tracking.enabled():
        raise RuntimeError("mlflow is not importable here: no champion can be loaded")
    model, champ = champion or tracking.load_champion()
    if model is None:
        raise RuntimeError(f"no champion in the file store {tracking.store()} ({tracking.diagnose()}): "
                           "run subl-model-evaluation (gate)")
    from ci.runtime_constraints import check_numpy_major
    check_numpy_major(champ.get("packages"))
    if champ.get("threshold") is None:
        raise RuntimeError(f"champion v{champ['version']} has no AUTO_MATCH threshold")
    want = os.environ.get("SUBL_SCORER_LOCAL_RUN_ID")
    if want and champ.get("run_id") != want:
        raise RuntimeError(f"champion run {champ.get('run_id')} is not the registered version's run {want}")
    if champ.get("feature_hash") and champ["feature_hash"] != feature_hash():
        raise RuntimeError(f"champion feature_hash {champ['feature_hash']} != code {feature_hash()}")
    if as_of is None:
        try:
            as_of = latest_passed_as_of(gold)
        except Exception as e:  # noqa: BLE001  no dq tables (a bare test warehouse): the scoring set's latest
            logger.warning("latest dq-passed as_of not readable (%s): using %s's latest", e, SET)
    as_of = as_of or gold.latest_as_of(SET)
    if as_of is None:
        raise RuntimeError(f"{config.table(SET)} has no rows: run the CDE stage build-training-set")
    sug = champ.get("suggest_threshold")
    return Context(gold, model, float(champ["threshold"]), as_of, champ.get("version"), champ.get("feature_hash"),
                   None if sug is None else float(sug), champ.get("run_id"))


def latest_passed_as_of(gold: gold_reader.Gold) -> date | None:
    """R48: the latest as_of in source_snapshot whose run's latest dq run passed every blocking check."""
    blocking = ", ".join(lit(s, "STRING") for s in DQ_BLOCKING)
    r = gold.src("dq_results")
    v = gold.query(
        f"SELECT MAX(s.as_of) AS a FROM {gold.src('source_snapshot')} s JOIN ("
        f"SELECT q.run_id FROM {r} q JOIN (SELECT run_id, MAX(run_ts) AS ts FROM {r} GROUP BY run_id) l "
        f"ON l.run_id = q.run_id AND l.ts = q.run_ts WHERE q.severity IN ({blocking}) GROUP BY q.run_id "
        f"HAVING SUM(CASE WHEN q.success THEN 0 ELSE 1 END) = 0) p ON p.run_id = s.run_id")["a"].iloc[0]
    return None if v is None or pd.isna(v) else pd.Timestamp(v).date()


def say(msg: str, error: bool = False) -> None:
    """A replica's log line: stdout, and stderr too for an error (an Impala failure cannot record itself in
    job_errors, which is written through Impala)."""
    print(msg, flush=True)
    if error:
        print(msg, file=sys.stderr, flush=True)


def bounded(fn, timeout_s: float, what: str):
    """fn() in a daemon thread, its result or its exception; TimeoutError when it has not returned within
    timeout_s (the thread is abandoned: a hung Impala call never blocks the caller)."""
    box: dict = {}

    def run():
        try:
            box["value"] = fn()
        except BaseException as e:  # noqa: BLE001  re-raised in the caller
            box["error"] = e

    t = threading.Thread(target=run, daemon=True, name=f"subledger-scorer {what}")
    t.start()
    t.join(timeout_s)
    if t.is_alive():
        raise TimeoutError(f"{what} did not answer within {timeout_s:g} s")
    if "error" in box:
        raise box["error"]
    return box.get("value")


def fresh_reader(gold):
    """A copy of gold with no pins and, for Impala, its own new connection (opened on first use): a refresh
    never shares a connection a timed-out call may still hold."""
    g = copy.copy(gold)
    g.pins = {}
    st = getattr(g, "st", None)
    if st is not None and hasattr(st, "cfg"):
        g.st = type(st)(st.cfg)
    return g


def startup_as_of(champ: dict) -> date | None:
    """The as_of a replica serves before its first refresh: the latest dq-passed as_of the deploy recorded
    in the bundle (serving_as_of), else the champion's gate as_of."""
    v = champ.get("serving_as_of") or champ.get("as_of")
    return None if not v else pd.Timestamp(v).date()


def serve(gold, champion=None, start: bool = True, **kw) -> "Freshness":
    """R48: the replica's served context, built without an Impala call: the champion (the bundle, or the
    file store), the bundle's as_of; the first refresh runs in the background once serving."""
    from subledger import tracking
    if champion is None:
        if not tracking.enabled():
            raise RuntimeError("mlflow is not importable here: no champion can be loaded")
        champion = tracking.load_champion()
    if champion[0] is None:
        raise RuntimeError(f"no champion in the file store {tracking.store()}: run subl-model-evaluation (gate)")
    as_of = startup_as_of(champion[1])
    if as_of is None:
        raise RuntimeError(f"champion v{champion[1].get('version')} names no as_of to serve")
    f = Freshness(load(gold, as_of=as_of, champion=champion), **kw)
    return f.start() if start else f


class Freshness:
    """R48: the served context, switched to the latest dq-passed as_of when it changes, the model kept. A
    background thread refreshes once after start-up, then every ttl_s; connecting and each query are bounded
    (connect_timeout_s, query_timeout_s). A failed refresh keeps the current context and logs why."""

    def __init__(self, ctx: Context, ttl_s: float | None = None, connect_timeout_s: float | None = None,
                 query_timeout_s: float | None = None, log=None, wait=None):
        e = config.settings()["endpoint"]
        self.ctx = ctx
        self.ttl_s = float(e["refresh_ttl_s"] if ttl_s is None else ttl_s)
        self.connect_timeout_s = float(e["connect_timeout_s"] if connect_timeout_s is None else connect_timeout_s)
        self.query_timeout_s = float(e["query_timeout_s"] if query_timeout_s is None else query_timeout_s)
        self.log = log or say
        self.warn = log or (lambda msg: say(msg, error=True))
        self._stop = threading.Event()
        self._wait = wait or self._stop.wait
        self._thread = None

    def current(self) -> Context:
        return self.ctx

    def start(self) -> "Freshness":
        if self._thread is None:
            self._thread = threading.Thread(target=self._loop, daemon=True, name="subledger-scorer refresh")
            self._thread.start()
        return self

    def stop(self) -> None:
        self._stop.set()

    def _loop(self) -> None:
        while not self._stop.is_set():
            self.refresh()
            if self._wait(self.ttl_s):
                return

    def refresh(self) -> bool:
        """True when it switched to a newer as_of."""
        try:
            gold = fresh_reader(self.ctx.gold)
            st = getattr(gold, "st", None)
            if st is not None and hasattr(st, "_connect"):
                bounded(st._connect, self.connect_timeout_s, "the Impala connect")
            latest = bounded(lambda: latest_passed_as_of(gold), self.query_timeout_s,
                             "the latest dq-passed as_of query")
            if latest is None or latest == self.ctx.as_of:
                return False
            n = bounded(lambda: int(gold.query(f"SELECT COUNT(*) AS n FROM {gold.src(SET)} t "
                                               f"WHERE t.as_of = {d(latest)}")["n"].iloc[0]),
                        self.query_timeout_s, "the scoring-set count")
            if not n:
                self.log(f"subledger-scorer: as_of refresh kept {self.ctx.as_of}: {config.table(SET)} has no rows "
                         f"for the dq-passed as_of {latest}")
                return False
            self.log(f"subledger-scorer: as_of {self.ctx.as_of} -> {latest}")
            self.ctx = replace(self.ctx, gold=gold, as_of=latest)
            return True
        except Exception as e:  # noqa: BLE001  any failure keeps serving the current as_of
            self.warn(f"subledger-scorer: as_of refresh failed, kept {self.ctx.as_of}: {type(e).__name__}: {e}")
            return False


def _rows(ctx: Context, kind: str, item_id: str, side: str | None = None) -> pd.DataFrame:
    side_ = f" AND t.break_side = {lit(side, 'STRING')}" if side else ""
    return ctx.gold.read(SET, f"t.as_of = {d(ctx.as_of)} AND t.row_kind = {lit(kind, 'STRING')} "
                              f"AND t.item_id = {lit(item_id, 'STRING')}{side_}")


def amount(diff: float | None, pct: float | None) -> dict:
    """A pair's amount difference in every band: ledger - settlement, as a share of the ledger amount, and
    amount_mismatch when it is over recon.amount_tolerance. None for an answer without a pair."""
    if diff is None:
        return {"amount_diff": None, "amount_diff_pct": None, "amount_mismatch": None}
    return {"amount_diff": round(float(diff), 2), "amount_diff_pct": None if pct is None else round(float(pct), 6),
            "amount_mismatch": bool(abs(float(diff)) > _tol())}


_VERSIONS: dict | None = None


def runtime(ctx: Context | None) -> dict:
    """What serves the answer: the registered model and its version (SUBL_SCORER_REGISTRY_VERSION, set on the
    deployment), the champion's file-store version and run, the as_of answered (R48), and the engine's
    numpy, scikit-learn and python."""
    global _VERSIONS
    if _VERSIONS is None:
        import platform

        import sklearn
        _VERSIONS = {"numpy": np.__version__, "scikit_learn": sklearn.__version__,
                     "python": platform.python_version()}
    reg = os.environ.get("SUBL_SCORER_REGISTRY_VERSION")
    return {"model": config.settings()["registry"]["model_name"], "registry_version": int(reg) if reg else None,
            "model_version": ctx.version if ctx else None, "local_run_id": ctx.local_run_id if ctx else None,
            "as_of": str(ctx.as_of) if ctx and ctx.as_of else None, **_VERSIONS}


def _match(req: dict, ctx: Context) -> dict:
    if "pair" in req:
        row = pd.DataFrame([{f: float(req["pair"].get(f, 0) or 0) for f in FEATURES}])
        s = float(match_model.score(ctx.model, row)[0])
        diff = float(req["pair"].get("amount_diff", 0) or 0)
        out = {"score": round(s, 6), "threshold": ctx.threshold, "suggest_threshold": ctx.suggest_threshold,
               "model_version": ctx.version, "decision": decision(s, diff, ctx.threshold, ctx.suggest_threshold),
               **amount(diff, float(req["pair"].get("amount_diff_pct", 0) or 0))}
        if out["decision"] in ("MATCH_WITH_EXCEPTION", "SUGGEST") and abs(diff) > _tol():
            out.update(proposed(diff))
        return out
    k = int(req.get("k", config.settings()["recon"]["top_k"]))
    cands = _rows(ctx, "PAIR", req["item_id"], req["item_side"])
    if len(cands):
        cands["score"] = match_model.score(ctx.model, cands)
        cands = cands.sort_values(["score", "pair_id"], ascending=[False, True]).head(k)
    rows = []
    for r in cands.itertuples():
        dec = decision(r.score, r.amount_diff, ctx.threshold, ctx.suggest_threshold)
        row = {"l_id": r.l_id, "stl_line_id": r.stl_line_id, "score": round(float(r.score), 6),
               **amount(r.amount_diff, r.amount_diff_pct), "day_diff": int(r.day_diff),
               "r3_suggested": int(r.r3_suggested), "decision": dec}
        if dec in ("MATCH_WITH_EXCEPTION", "SUGGEST") and abs(r.amount_diff) > _tol():
            row.update(proposed(r.amount_diff))
        rows.append(row)
    top = rows[0] if rows else {}
    return {"item_id": req["item_id"], "item_side": req["item_side"], "as_of": str(ctx.as_of),
            "threshold": ctx.threshold, "suggest_threshold": ctx.suggest_threshold, "model_version": ctx.version,
            "decision": top.get("decision", "NO_CANDIDATES"),
            **amount(top.get("amount_diff"), top.get("amount_diff_pct")), "candidates": rows}


def _classify(req: dict, ctx: Context) -> dict:
    q = ctx.gold.read("break_queue", f"t.as_of = {d(ctx.as_of)} AND t.item_id = {lit(req['item_id'], 'STRING')}")
    if q.empty:
        return {"error": f"{req['item_id']} is not in break_queue as of {ctx.as_of}"}
    row = q.iloc[0]
    side, after = row["item_side"], int(config.settings()["triage"]["after_days"])
    brk = _rows(ctx, "BREAK", req["item_id"], side)
    if brk.empty:
        return {"error": f"{req['item_id']} ({row['status']}, {int(row['age_days'])} days) has no triage inputs "
                         f"as of {ctx.as_of}: triage covers breaks at least {after} days old (R26)"}
    b = brk.iloc[0]
    record_type = b["record_type"] if isinstance(b["record_type"], str) else None
    twin = bool(b["has_twin"]) if not pd.isna(b["has_twin"]) else False
    m = _match({"item_id": req["item_id"], "item_side": side, "k": 1}, ctx)
    best = m["candidates"][0]["score"] if m["candidates"] else None
    label = triage.classify(best, float(row["amount"]), side == "LEDGER", record_type, twin)
    return {"item_id": req["item_id"], "item_side": side, "as_of": str(ctx.as_of), "status": row["status"],
            "age_days": int(row["age_days"]), "amount": float(row["amount"]), "best_score": best,
            "triage_action": label, "suggested_action": triage.SUGGESTION[label], "after_days": after}


def _in(values: list[str]) -> str:
    return ", ".join(lit(v, "STRING") for v in values) or "'~'"


def _spend_events(ctx: Context, ids: list[str]) -> dict:
    """Spend's spend_event rows at the snapshot the as_of's latest run pinned."""
    g = ctx.gold
    pin = g.query(f"SELECT t.snapshot_id FROM {g.src('source_snapshot')} t "
                  f"WHERE t.source_table = '{SPEND_EVENT}' AND t.as_of = {d(ctx.as_of)} "
                  f"ORDER BY t.pinned_at DESC LIMIT 1")
    snap = int(pin["snapshot_id"].iloc[0]) if len(pin) else None
    ev = g.query(f"SELECT t.event_id, t.source, t.txn_ts, t.amount, t.channel, t.merchant_key, t.payee_vpa "
                 f"FROM {g._table_expr(SPEND_EVENT, snap)} t WHERE t.event_id IN ({_in(ids)})")
    return {r["event_id"]: r for r in ev.astype(str).to_dict("records")}


def explain_balance(ctx: Context, account_id: str, on: date) -> dict:
    """Opening balance + the day's journal lines (with their source events; the team's OPS_*
    adjustments listed apart) = the closing balance of account_balance_daily."""
    g, acct = ctx.gold, lit(account_id, "STRING")
    day = g.query(f"SELECT t.opening_balance, t.closing_balance FROM {g.src('account_balance_daily')} t "
                  f"WHERE t.account_id = {acct} AND t.balance_date = {d(on)}")
    if len(day):
        opening, closing = float(day["opening_balance"].iloc[0]), float(day["closing_balance"].iloc[0])
    else:
        prev = g.query(f"SELECT t.closing_balance FROM {g.src('account_balance_daily')} t "
                       f"WHERE t.account_id = {acct} AND t.balance_date < {d(on)} "
                       f"ORDER BY t.balance_date DESC LIMIT 1")
        if prev.empty:
            return {"error": f"no balance for {account_id} on or before {on}"}
        opening = closing = float(prev["closing_balance"].iloc[0])
    lines = g.query(f"SELECT t.journal_id, t.line_no, t.event_type, t.leg, t.source_kind, t.source_id, t.gl_code, "
                    f"CAST(t.dr_amount AS DOUBLE) AS dr, CAST(t.cr_amount AS DOUBLE) AS cr, t.ext_ref, t.narration "
                    f"FROM {g.src('journal_line')} t WHERE t.account_id = {acct} AND t.posting_date = {d(on)} "
                    f"ORDER BY t.journal_id, t.line_no")
    for c in ("dr", "cr"):
        lines[c] = pd.to_numeric(lines[c], errors="coerce")
    se = lines.loc[lines["source_kind"] == "spend_event", "source_id"].unique().tolist()
    events = _spend_events(ctx, se) if se else {}
    leg_ids = lines.loc[lines["source_kind"] == "generated_leg", "source_id"].unique().tolist()
    legs = {}
    if leg_ids:
        gl = g.query(f"SELECT t.leg_id, t.leg_type, t.value_date, t.amount, t.ext_ref, t.source_event_id "
                     f"FROM {g.src('generated_leg')} t WHERE t.leg_id IN ({_in(leg_ids)})")
        legs = {r["leg_id"]: r for r in gl.astype(str).to_dict("records")}
    movement = float((lines["cr"] - lines["dr"]).sum()) if len(lines) else 0.0
    ops = lines["event_type"].fillna("").str.startswith(OPS_PREFIX)
    detail = []
    for r in lines.to_dict("records"):
        r["source"] = events.get(r["source_id"]) or legs.get(r["source_id"])
        detail.append({k: (None if isinstance(v, float) and np.isnan(v) else v) for k, v in r.items()})
    return {"account_id": account_id, "date": str(on), "opening_balance": round(opening, 2),
            "movement_cr_minus_dr": round(movement, 2), "closing_balance": round(closing, 2),
            "ties": abs(round(opening + movement - closing, 2)) <= 0.01,
            "journal_lines": [x for x, o in zip(detail, ops) if not o],
            "ops_adjustments": [x for x, o in zip(detail, ops) if o]}


def _answer(req: dict, ctx: Context) -> dict:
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


def score(req: dict, ctx: Context) -> dict:
    """The action's answer with the runtime block that served it, errors included."""
    return {**_answer(req, ctx), "runtime": runtime(ctx)}
