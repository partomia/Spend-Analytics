"""Phase 6: the Sub-ledger Reconciliation Cockpit against a storage stub (Spark SQL over frames).

Every page renders; no read of a growing table goes unfiltered or unbounded; with the scorer down every
page still renders from gold and says "scorer unavailable"; the header shows the as_of, the dq status
and the serving model version.
"""
from __future__ import annotations

import re
import threading
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest  # noqa: E402

from app.subledger import memory, queries, scorer_client  # noqa: E402
from subledger import schema  # noqa: E402
from subledger.gold_reader import SparkGold  # noqa: E402

COCKPIT = str(Path(__file__).resolve().parents[2] / "app" / "subledger" / "cockpit.py")
A = date(2026, 12, 7)
P = A - timedelta(days=1)
R7, R6 = "subl-20261207-test", "subl-20261206-test"
DDL = {
    "src_spend_event": "event_id string, source string, account_id string, txn_ts timestamp, txn_date date, "
                       "amount double, channel string, merchant_text string, mcc int, payee_vpa string, "
                       "event_city_code string, event_city string, event_state string, event_city_tier int",
    "src_pincode_geo": "pincode string, city string, state string, city_tier int, lat double, lon double, "
                       "city_code string",
    "src_atm_location": "atm_id string, pincode string, city string, state string, city_tier int",
    "src_atm_txn": "txn_id string, card_hash string, atm_id string, txn_ts timestamp, amount double, "
                   "batch_as_of date",
}
PAGES = ("Overview", "Break queue", "Break detail", "Trial balance", "Account explainer", "Geography",
         "Data sources and lineage", "Model and data health")
KEYWORDS = {"WHERE", "JOIN", "LEFT", "GROUP", "ORDER", "LIMIT", "ON", "UNION", "INNER"}


def ts(day: date, hour: int = 2) -> datetime:
    return datetime(day.year, day.month, day.day, hour)


def frame(spark, name: str, rows: list[dict]):
    if name in DDL:
        ddl = DDL[name]
        cols = [c.split()[0] for c in ddl.split(", ")]
        types = dict(c.split() for c in ddl.split(", "))
    else:
        spec = schema.TABLES[name]
        cols = [c for c, _ in spec]
        types = {c: schema.SPARK_TYPE[t] for c, t in spec}
        ddl = ", ".join(f"{c} {types[c]}" for c in cols)

    def val(c, v):
        if v is not None and types[c].startswith("decimal"):
            return Decimal(str(v)).quantize(Decimal("0.01"))
        return v
    return spark.createDataFrame([tuple(val(c, r.get(c)) for c in cols) for r in rows], ddl)


def bq(item_id, side, status, gl, amount, opened, as_of=A, bucket=None, journal=None, stl=None, **kw):
    return {"item_id": item_id, "item_side": side, "status": status, "gl_code": gl, "amount": amount,
            "opened_on": opened, "txn_date": opened, "as_of": as_of, "age_days": (as_of - opened).days,
            "ageing_bucket": bucket, "journal_id": journal, "line_no": 1 if journal else None, "stl_line_id": stl,
            "ext_ref": f"REF-{item_id}", "run_id": R7, **kw}


def jl(jid, posting, gl, dr, cr, kind="spend_event", source="E1", account="CA1", branch="B1", product="SAVINGS"):
    return {"journal_id": jid, "line_no": 1, "event_type": "CARD_SPEND", "leg": "DR" if dr else "CR",
            "source_kind": kind, "source_id": source, "posting_date": posting, "value_date": posting,
            "txn_ts": ts(posting), "gl_code": gl, "account_id": account, "product": product, "branch_code": branch,
            "dr_amount": dr, "cr_amount": cr, "ext_ref": f"REF-{jid}", "channel": "CARD", "run_id": R7}


def tb(day, gl, branch, product, closing, dr, cr, sub_key=None):
    return {"balance_date": day, "gl_code": gl, "gl_sub_key": sub_key, "branch_code": branch, "product": product,
            "opening_balance": closing - dr + cr, "dr_total": dr, "cr_total": cr, "closing_balance": closing,
            "n_lines": 1, "run_id": R7}


def dq_rows(as_of, run_id, at, fail=False):
    rows = [{"severity": "critical", "check_name": f"c{i}", "success": not (fail and i == 0)} for i in range(23)]
    rows += [{"severity": "warning", "check_name": "w0", "success": True}]
    rows += [{"severity": "info", "check_name": f"i{i}", "success": True} for i in range(6)]
    return [{**r, "run_id": run_id, "run_ts": at, "as_of": as_of, "layer": "gold", "table_name": "break_queue",
             "observed_value": "0"} for r in rows]


def build_frames(spark) -> dict:
    rows = {
        "gl_chart": [{"gl_code": g, "gl_name": n, "gl_type": t, "net_zero_daily": False}
                     for g, n, t in (("1100", "Settlement account with RBI", "ASSET"), ("2300", "UPI clearing", "LIABILITY"),
                                     ("2320", "Card network clearing", "LIABILITY"), ("2900", "Suspense", "LIABILITY"))],
        "source_snapshot": [{"run_id": R7, "as_of": A, "source_table": "src_spend_event", "snapshot_id": 111,
                             "snapshot_ts": ts(A + timedelta(1), 21), "row_count": 3, "pinned_at": ts(A + timedelta(2))},
                            {"run_id": R7, "as_of": A, "source_table": "src_atm_txn", "snapshot_id": 222,
                             "snapshot_ts": ts(A + timedelta(1), 21), "row_count": 1, "pinned_at": ts(A + timedelta(2))},
                            {"run_id": R6, "as_of": P, "source_table": "src_spend_event", "snapshot_id": 100,
                             "snapshot_ts": ts(P + timedelta(1), 21), "row_count": 2, "pinned_at": ts(P + timedelta(2))}],
        # an earlier dq run of R7 failed; the header shows the latest, which passed
        "dq_results": dq_rows(A, R7, ts(A + timedelta(2), 1), fail=True) + dq_rows(A, R7, ts(A + timedelta(2), 3))
                      + dq_rows(P, R6, ts(P + timedelta(2), 3)),
        "break_queue": [
            bq("L-B1", "LEDGER", "BREAK", "2320", 1500.0, A - timedelta(10), bucket="8-30", journal="J1"),
            bq("S-B2", "SETTLEMENT", "BREAK", "2300", 250.0, A, bucket="0-1", stl="S2"),
            bq("L-B3", "LEDGER", "BREAK", "2300", 12000.0, A, bucket="0-1", journal="J3"),
            bq("L-S4", "LEDGER", "SUSPENSE", "2320", 800.0, A - timedelta(40), bucket="31-90", journal="J4",
               suspense_amount=800.0, transferred_on=A - timedelta(35)),
            bq("L-P5", "LEDGER", "PENDING", "2300", 90.0, A, journal="J5"),
            bq("L-B6", "LEDGER", "BREAK", "2330", 2000.0, A - timedelta(5), bucket="4-7", journal="J6"),
            bq("L-B1", "LEDGER", "BREAK", "2320", 1500.0, A - timedelta(10), as_of=P, bucket="8-30", journal="J1"),
        ],
        "model_match": [
            {"as_of": A, "match_id": "M1", "break_side": "LEDGER", "break_item_id": "L-B1", "journal_id": "J1",
             "line_no": 1, "stl_line_id": "S-C1", "gl_code": "2320", "band": "AUTO_MATCH", "status": "MATCHED",
             "score": 0.99, "amount_diff": 0.0, "day_diff": 1, "model_version": 4, "run_id": R7},
            {"as_of": A, "match_id": "M3", "break_side": "LEDGER", "break_item_id": "L-B3", "journal_id": "J3",
             "line_no": 1, "stl_line_id": "S-C3", "gl_code": "2300", "band": "AUTO_MATCH", "status": "APPROVAL",
             "score": 0.97, "amount_diff": 5.0, "day_diff": 0, "proposed_gl": "4100", "proposed_amount": 5.0,
             "model_version": 4, "run_id": R7},
            {"as_of": A, "match_id": "M2", "break_side": "SETTLEMENT", "break_item_id": "S-B2", "journal_id": "J9",
             "line_no": 1, "stl_line_id": "S2", "gl_code": "2300", "band": "SUGGEST", "status": "REVIEW_RANKED",
             "score": 0.6, "amount_diff": 0.0, "day_diff": 2, "model_version": 4, "run_id": R7},
        ],
        "break_triage": [
            {"as_of": A, "item_id": "L-B1", "item_side": "LEDGER", "age_days": 10, "best_score": 0.99,
             "triage_action": "MATCH", "model_version": 4, "run_id": R7},
            {"as_of": A, "item_id": "S-B2", "item_side": "SETTLEMENT", "age_days": 0, "best_score": 0.6,
             "triage_action": "CLAIM", "model_version": 4, "run_id": R7},
        ],
        "recon_match": [
            {"as_of": A, "match_id": "RM1", "journal_id": "J10", "line_no": 1, "stl_line_id": "S10", "rule_tier": "R2",
             "matched_on": A, "gl_code": "2300", "run_id": R7},
            {"as_of": A, "match_id": "RM2", "journal_id": "J11", "line_no": 1, "stl_line_id": "S11", "rule_tier": "R4",
             "matched_on": A, "gl_code": "2300", "run_id": R7},
            {"as_of": A, "match_id": "RM3", "journal_id": "J12", "line_no": 1, "stl_line_id": "S12", "rule_tier": "OPS",
             "matched_on": A, "gl_code": "2300", "run_id": R7},
            {"as_of": A, "match_id": "RM4", "journal_id": "J13", "line_no": 1, "stl_line_id": "S13", "rule_tier": "R2",
             "matched_on": P, "gl_code": "2300", "run_id": R7},
            {"as_of": P, "match_id": "RM4", "journal_id": "J13", "line_no": 1, "stl_line_id": "S13", "rule_tier": "R2",
             "matched_on": P, "gl_code": "2300", "run_id": R6},
        ],
        "recon_match_exact": [
            {"match_id": "X1", "journal_id": "J20", "line_no": 1, "stl_line_id": "S20", "rule_tier": "R1",
             "matched_on": A, "gl_code": "2320", "run_id": R7},
            {"match_id": "X2", "journal_id": "J21", "line_no": 1, "stl_line_id": "S21", "rule_tier": "R1",
             "matched_on": P, "gl_code": "2320", "run_id": R6},
        ],
        "settlement_line": [
            {"stl_line_id": sid, "stl_file": "card_network", "file_id": "F1", "line_no": i, "settle_date": A,
             "txn_date": A, "ext_ref": f"REF-{sid}", "record_type": "SALE", "amount": amt, "fee_amount": 0.0,
             "net_amount": amt, "gl_code": "2320", "channel": "CARD", "network": "VISA", "batch_id": "BATCH1",
             "run_id": R7}
            for i, (sid, amt) in enumerate((("S2", 250.0), ("S10", 100.0), ("S11", 200.0), ("S20", 300.0),
                                             ("S-C1", 1500.0)))],
        "journal_line": [jl("J1", A - timedelta(10), "2320", 1500.0, 0.0),
                         jl("J3", A, "2300", 12000.0, 0.0, kind="generated_leg", source="G1", branch="MUM01"),
                         jl("J6", A - timedelta(5), "2330", 2000.0, 0.0, source="E2"),
                         jl("J30", A, "2320", 0.0, 1000.0, kind="generated_leg", source="G1"),
                         jl("J31", A, "1100", 1000.0, 0.0, kind="settlement_batch", source="BATCH1")],
        "trial_balance_daily": [tb(A, "1100", "B1", "SAVINGS", 1000.0, 1000.0, 0.0),
                                tb(A, "2320", "B1", "SAVINGS", -1000.0, 0.0, 1000.0),
                                tb(A, "1100", "B2", "CURRENT", 500.0, 500.0, 0.0),
                                tb(A, "2300", "B2", "CURRENT", -500.0, 0.0, 500.0),
                                tb(A, "1300", "B1", "ATM", 5000.0, 5000.0, 0.0, sub_key="ATM1"),
                                tb(A, "2330", "B1", "ATM", -5000.0, 0.0, 5000.0)],
        "account_balance_daily": [{"account_id": "CA1", "balance_date": A, "product": "SAVINGS", "branch_code": "B1",
                                   "gl_code": "2100", "opening_balance": 5000.0, "dr_total": 1500.0, "cr_total": 0.0,
                                   "closing_balance": 3500.0, "n_lines": 1, "run_id": R7}],
        "ops_resolution": [{"action_id": "O1", "action_date": A - timedelta(2), "action_type": "INVESTIGATE",
                            "reason": "chased the network", "journal_id": "J1", "line_no": 1, "gl_code": "2320",
                            "amount": 1500.0, "opened_on": A - timedelta(10), "run_id": R7}],
        "generated_leg": [{"leg_id": "G1", "leg_type": "ATM_WITHDRAWAL", "account_id": "CA1", "value_date": A,
                           "txn_ts": ts(A), "amount": 1000.0, "branch_code": "B1", "clearing_gl": "2320",
                           "run_id": R7}],
        "src_spend_event": [{"event_id": "E1", "source": "card", "account_id": "CA1", "txn_ts": ts(A - timedelta(10)),
                             "txn_date": A - timedelta(10), "amount": 1500.0, "channel": "CARD",
                             "event_city_code": "DEL", "event_city": "Delhi", "event_state": "Delhi"},
                            {"event_id": "E2", "source": "atm", "account_id": "CA1", "txn_ts": ts(A - timedelta(5)),
                             "txn_date": A - timedelta(5), "amount": 2000.0, "channel": "ATM",
                             "event_city_code": "MUM", "event_city": "Mumbai", "event_state": "Maharashtra"}],
        "src_pincode_geo": [{"pincode": pc, "city": c, "state": st_, "city_tier": 1, "lat": la, "lon": lo,
                             "city_code": cc}
                            for pc, c, st_, la, lo, cc in (("110001", "Delhi", "Delhi", 28.61, 77.21, "DEL"),
                                                           ("400001", "Mumbai", "Maharashtra", 19.08, 72.88, "MUM"),
                                                           ("560001", "Bengaluru", "Karnataka", 12.97, 77.59, "BLR"))],
        "src_atm_location": [{"atm_id": "ATM1", "pincode": "560001", "city": "Bengaluru", "state": "Karnataka",
                              "city_tier": 1}],
        "src_atm_txn": [{"txn_id": "E2", "atm_id": "ATM1", "txn_ts": ts(A - timedelta(5)), "amount": 2000.0}],
        "match_scoring_set": [
            {"as_of": A, "row_kind": "PAIR", "row_id": f"P{i}", "pair_id": f"P{i}", "break_side": "SETTLEMENT",
             "item_id": "S-B2", "l_id": f"J{i}#1", "stl_line_id": "S2", "amount_diff": diff,
             "amount_diff_pct": diff / 250, "day_diff": i, "r3_suggested": 0, "candidate_rank": i, "run_id": R7}
            for i, diff in ((1, 0.0), (2, 40.0))],
        "match_candidate": [{"candidate_id": "C1", "item_id": "S-B2", "item_side": "SETTLEMENT", "journal_id": "J1",
                             "line_no": 1, "stl_line_id": "S2", "candidate_rank": 1, "as_of": A, "run_id": R7}],
        "subl_model_run": [{"run_date": P, "run_id": "subl-20261206-model", "run_ts": ts(P, 4), "model_version": 4,
                            "champion_version": 4, "gate_passed": True, "outputs_published": True,
                            "match_threshold": 0.9, "suggest_threshold": 0.5, "auto_match_precision": 0.995,
                            "model_precision_wilson_lb": 0.99, "combined_precision": 0.996, "automation_share": 0.4,
                            "suggest_precision": 0.8, "candidate_coverage": 0.97, "gate_detail": "all gates pass",
                            "kpis_json": "{}"}],
        "job_errors": [{"error_ts": ts(A + timedelta(2), 1), "app": "subl-score", "as_of": str(A), "run_id": R7,
                        "error_type": "ENGINE_TIMEDOUT", "message": "engine timed out after 38 s"}],
    }
    return {name: frame(spark, name, r) for name, r in rows.items()}


ALIAS = r"`?{view}\b`?(?:\s+(?:AS\s+)?(\w+))?"
AGG = re.compile(r"\bGROUP\s+BY\b|\b(?:COUNT|SUM|MAX|MIN)\s*\(", re.I)
BOUND = re.compile(r"\bLIMIT\s+\d+|" + AGG.pattern, re.I)


def violations(sql: str) -> list[str]:
    """Reads of a growing table without its filter column (per alias), or without a LIMIT or aggregate."""
    out = []
    for name, cols in queries.FILTERS.items():
        view = f"_gold_{name}"
        if not re.search(rf"{view}\b", sql):
            continue
        if not BOUND.search(sql):
            out.append(f"{name}: no LIMIT or aggregate")
        for m in re.finditer(ALIAS.format(view=view), sql, re.I):
            alias = m.group(1) if m.group(1) and m.group(1).upper() not in KEYWORDS else None
            prefix = rf"\b{alias}\." if alias else r"(?<![\w.])"
            if any(re.search(prefix + rf"{c}\s*(?:=|>=|<=|<|>|BETWEEN\b|IN\b)", sql, re.I) for c in cols):
                continue
            if name in queries.AGGREGATE_OK and AGG.search(sql):
                continue
            out.append(f"{name}: read without a filter on {'/'.join(cols)}")
    return out


class StubReader:
    """SparkGold over the frames, recording every statement and every guard violation."""

    def __init__(self, spark, frames):
        self.gold = SparkGold(spark, frames)
        self.sql: list[str] = []
        self.violations: list[str] = []
        self._lock = threading.Lock()

    def table(self, name: str) -> str:
        with self._lock:
            return self.gold.src(name)

    src = table

    def table_updates(self, names: list[str]):
        import pandas as pd
        return pd.DataFrame({"name": names, "snapshot_id": [1000 + i for i in range(len(names))],
                             "committed_at": [ts(A + timedelta(2), 1)] * len(names)})

    def query(self, sql: str):
        with self._lock:
            self.sql.append(sql)
            self.violations += [f"{v}\n  {' '.join(sql.split())[:400]}" for v in violations(sql)]
        return queries._tidy(self.gold.query(sql))


RUNTIME = {"model": "subledger-match", "registry_version": 2, "model_version": 4, "local_run_id": "run-1",
           "as_of": str(A), "numpy": "2.3", "scikit_learn": "1.7", "python": "3.11"}


def scorer_up(req: dict, timeout_s: float = 15.0) -> dict:
    action = req.get("action")
    if action == "match":
        cands = [{"l_id": "J1#1", "stl_line_id": "S2", "score": 0.95, "amount_diff": 0.0, "amount_diff_pct": 0.0,
                  "amount_mismatch": False, "day_diff": 1, "r3_suggested": 0, "decision": "MATCH"},
                 {"l_id": "J2#1", "stl_line_id": "S2", "score": 0.55, "amount_diff": 40.0, "amount_diff_pct": 0.16,
                  "amount_mismatch": True, "day_diff": 2, "r3_suggested": 0, "decision": "SUGGEST",
                  "proposed_gl": "4100", "proposed_amount": 40.0}]
        return {"item_id": req["item_id"], "item_side": req["item_side"], "as_of": str(A), "threshold": 0.9,
                "suggest_threshold": 0.5, "model_version": 4, "decision": "MATCH", "candidates": cands,
                "runtime": RUNTIME}
    if action == "classify_break":
        return {"status": "BREAK", "age_days": 10, "amount": 1500.0, "best_score": 0.95, "triage_action": "MATCH",
                "suggested_action": "confirm the model's counterpart", "runtime": RUNTIME}
    if action == "explain_balance":
        return {"account_id": req["account_id"], "date": req["date"], "opening_balance": 5000.0,
                "movement_cr_minus_dr": -1500.0, "closing_balance": 3500.0, "ties": True,
                "journal_lines": [{"journal_id": "J1", "line_no": 1, "dr": 1500.0, "cr": 0.0,
                                   "source": {"event_id": "E1", "amount": 1500.0}}],
                "ops_adjustments": [], "runtime": RUNTIME}
    return {"error": f"unknown action {action!r}", "runtime": RUNTIME}


def scorer_down(req: dict, timeout_s: float = 15.0) -> dict:
    return {"error": f"{scorer_client.UNAVAILABLE}: ConnectTimeout", "unavailable": True}


@pytest.fixture(scope="module")
def frames(spark):
    return build_frames(spark)


@pytest.fixture
def stub(spark, frames, monkeypatch):
    import streamlit as st
    r = StubReader(spark, frames)
    monkeypatch.setattr(queries, "OVERRIDE", r, raising=False)
    monkeypatch.setattr(scorer_client, "call", scorer_up)
    st.cache_resource.clear()
    st.cache_data.clear()
    yield r
    st.cache_resource.clear()


def run(page: str | None = None) -> AppTest:
    at = AppTest.from_file(COCKPIT, default_timeout=180)
    at.run()
    assert not at.exception, at.exception
    if page:
        at.radio(key="page").set_value(page).run()
        assert not at.exception, at.exception
    return at


def text(at: AppTest) -> str:
    parts = []
    for kind in ("title", "header", "subheader", "markdown", "caption", "success", "warning", "info", "error"):
        parts += [str(e.value) for e in getattr(at, kind)]
    parts += [f"{m.label} {m.value}" for m in at.metric]
    return "\n".join(parts)


@pytest.mark.parametrize("page", PAGES)
def test_every_page_renders(stub, page):
    at = run(page)
    assert not at.error, [e.value for e in at.error]
    body = text(at)
    assert page in body
    assert "Synthetic data" in body
    assert stub.sql and not stub.violations, "\n".join(stub.violations)


def test_header_shows_as_of_dq_status_and_model_version(stub):
    at = run()
    head = " ".join(str(m.value) for m in at.markdown)
    assert f"**As of** {A}" in head
    assert "**DQ** 23 critical + 1 warning pass, 6 reports" in head
    assert "**Serving model** subledger-match v2" in head and "model version" not in head
    assert at.selectbox(key="as_of").value == A


def test_overview_figures(stub):
    body = text(run("Overview"))
    # rules closed on A: R1 X1 + R2 RM1 + R4 RM2 = 3; due = 3 + the ledger break opened on A (L-B3) = 4
    assert "Ledger lines closed by rules 75.0%" in body
    assert "3 of 4 ledger lines" in body
    assert queries.LEDGER_CLOSED_DEF in body
    assert "AUTO_MATCH 2" in body and "SUGGEST (REVIEW_RANKED) 1" in body
    assert "Open breaks 4" in body and "Suspense (2900) items 1" in body


def all_items(at: AppTest) -> AppTest:
    at.radio(key="q_view").set_value("All, oldest first").run()
    assert not at.exception, at.exception
    return at


def test_queue_default_is_recent_breaks_with_candidates(stub):
    at = run("Break queue")
    assert at.radio(key="q_view").value == f"Aged 0-{queries.RECENT_DAYS} days with candidates, newest first"
    assert at.dataframe[0].value["item_id"].tolist() == ["S-B2"]        # L-B3 is as new but has no pairs
    assert "newest first" in text(at)
    page = [x for x in stub.sql if "ORDER BY q.age_days ASC" in x]
    assert page and all(f"q.age_days BETWEEN 0 AND {queries.RECENT_DAYS}" in x and "EXISTS (SELECT 1 FROM" in x
                        and "p.as_of = DATE" in x for x in page)
    assert not stub.violations, "\n".join(stub.violations)
    all_items(at)
    assert at.dataframe[0].value["item_id"].tolist() == ["L-B1", "L-B6", "L-B3", "S-B2"]  # oldest first
    assert "oldest first" in text(at)


def test_queue_labels_and_no_approval(stub):
    at = all_items(run("Break queue"))
    view = at.dataframe[0].value
    assert set(view["model"]) >= {"auto-closed", "auto-match, adjustment awaiting approval (R25)", "REVIEW_RANKED"}
    assert view["amount_mismatch"].tolist().count(True) == 1           # L-B3, amount_diff 5.00 over tolerance
    labels = [b.label for b in at.button]
    assert not [x for x in labels if "approve" in x.lower()]
    cands = at.dataframe[1].value
    assert "REVIEW_RANKED" in set(cands["meaning"]) and cands["amount_mismatch"].any()


def test_queue_opens_break_detail(stub):
    at = run("Break queue")
    at.selectbox(key="q_pick").set_value("S-B2 | SETTLEMENT").run()
    at.button(key="q_open").click().run()
    assert not at.exception
    assert at.radio(key="page").value == "Break detail"
    body = text(at)
    assert "Label **CLAIM**" in body
    assert at.text_input(key="detail_item").value == "S-B2"


def test_queue_filters_reach_sql(stub):
    at = all_items(run("Break queue"))
    at.selectbox(key="q_file").set_value("card_network").run()
    at.selectbox(key="q_triage").set_value("MATCH").run()
    assert not at.exception and not stub.violations
    view = at.dataframe[0].value
    assert view["item_id"].tolist() == ["L-B1"]
    assert any("t.triage_action = 'MATCH'" in x and "q.gl_code IN ('2320')" in x for x in stub.sql)


def test_trial_balance_ties_and_drills(stub):
    at = run("Trial balance")
    assert "✓ Nets to zero on 2026-12-07: all 2 branches" in text(at)
    at.selectbox(key="tb_gl").set_value("2320").run()
    assert not at.exception and not stub.violations
    assert "Source: **generated_leg** G1" in text(at)
    assert "G1" in at.dataframe[-1].value["leg_id"].tolist()


def test_explainer_tick_when_it_ties(stub):
    at = run("Account explainer")
    assert "✓ Ties" in text(at)


def test_health_shows_champion_stages_dq_errors_runtime(stub):
    at = run("Model and data health")
    body = text(at)
    assert "Champion version 4" in body and "Gate passed" in body
    assert queries.EVAL_CLOSED in body and queries.EVAL_CLOSED_DEF in body
    frames = [df.value for df in at.dataframe]
    stages = next(f for f in frames if "stage" in f)
    assert stages["stage"].tolist() == [x[0] for x in queries.STAGES]
    written = dict(zip(stages["output"], stages["status"]))
    assert written["break_queue"] == written["model_match"] == "output written"
    assert written["ops_resolution"] == "no output"                      # the fixture's action is on A-2
    assert any("ENGINE_TIMEDOUT" in set(f.get("error_type", [])) for f in frames)
    assert at.json and at.json[0].value


@pytest.mark.parametrize("page", PAGES)
def test_endpoint_down_renders_from_gold(stub, monkeypatch, page):
    monkeypatch.setattr(scorer_client, "call", scorer_down)
    at = run(page)
    if page == "Break queue":
        at.selectbox(key="q_pick").set_value("S-B2 | SETTLEMENT").run()
    assert not at.error, [e.value for e in at.error]
    body = text(at)
    assert "**Serving model** scorer unavailable" in body
    if page in ("Break queue", "Break detail", "Account explainer", "Model and data health",
                "Data sources and lineage"):
        assert "scorer unavailable" in "\n".join(str(w.value) for w in [*at.warning, *at.caption])
    if page == "Break queue":                     # the pipeline's pairs instead of the scored candidates
        assert at.dataframe[1].value["candidate_rank"].tolist() == [1, 2]
    if page == "Account explainer":
        assert at.dataframe[0].value["closing_balance"].tolist() == [3500.0]
    assert not stub.violations, "\n".join(stub.violations)


def test_guard_catches_unfiltered_and_unbounded_reads(stub):
    t = stub.table("break_queue")
    assert violations(f"SELECT * FROM {t} q LIMIT 10")                       # no as_of filter
    assert violations(f"SELECT * FROM {t} q WHERE q.as_of = DATE'{A}'")       # no LIMIT
    assert not violations(f"SELECT * FROM {t} q WHERE q.as_of = DATE'{A}' LIMIT 10")
    j = stub.table("journal_line")
    assert violations(f"SELECT * FROM {j} j WHERE j.gl_code = '2320' LIMIT 5")
    d = stub.table("dq_results")
    assert not violations(f"SELECT MAX(run_ts) FROM {d}")                    # an aggregate over a small table
    assert violations(f"SELECT * FROM {d} q LIMIT 5")


def test_scorer_client_down_is_unavailable(monkeypatch):
    monkeypatch.setattr(scorer_client, "_endpoint", {"url": "http://127.0.0.1:9/model", "access_key": "x"})
    ans = scorer_client.call({"action": "match", "item_id": "L1", "item_side": "LEDGER"}, timeout_s=2)
    assert ans["unavailable"] and ans["error"].startswith("scorer unavailable")
    monkeypatch.setattr(scorer_client, "_endpoint", {})
    monkeypatch.setattr(scorer_client, "_discover", lambda: None)
    assert scorer_client.runtime()["unavailable"]


def test_paged_reads_are_limited(stub):
    all_items(run("Break queue"))
    for order in ("ASC", "DESC"):
        page = [x for x in stub.sql if f"ORDER BY q.age_days {order}" in x]
        assert page and all(f"LIMIT {queries.PAGE_ROWS} OFFSET 0" in x for x in page)


def test_health_shows_the_container_memory(stub, monkeypatch, tmp_path):
    (tmp_path / "memory.current").write_text(f"{300 * 2**20}\n")
    (tmp_path / "memory.max").write_text(f"{8 * 2**30}\n")
    (tmp_path / "memory.peak").write_text(f"{420 * 2**20}\n")
    monkeypatch.setattr(memory, "CGROUP", tmp_path)
    monkeypatch.setattr(memory, "PROC_STATUS", tmp_path / "status")
    body = text(run("Model and data health"))
    assert "App container memory" in body
    assert "Container memory in use 300 MB" in body and "Container peak 420 MB" in body
    assert "Container limit 8,192 MB" in body and "cgroup v2" in body


def test_container_memory_v2_v1_and_none(tmp_path):
    v2 = tmp_path / "v2"
    v2.mkdir()
    (v2 / "memory.current").write_text("1048576\n")
    (v2 / "memory.max").write_text("max\n")                              # no limit
    status = tmp_path / "status"
    status.write_text("Name:\tpython\nVmHWM:\t  2048 kB\nVmRSS:\t  1024 kB\n")
    assert memory.container_memory(v2, status) == {"cgroup": "v2", "used": 1048576, "limit": None, "peak": None,
                                                    "rss": 1024 * 1024, "rss_peak": 2048 * 1024}
    v1 = tmp_path / "v1"
    (v1 / "memory").mkdir(parents=True)
    (v1 / "memory" / "memory.usage_in_bytes").write_text("2097152\n")
    (v1 / "memory" / "memory.limit_in_bytes").write_text("9223372036854771712\n")   # v1's "no limit"
    (v1 / "memory" / "memory.max_usage_in_bytes").write_text("3145728\n")
    m = memory.container_memory(v1, tmp_path / "missing")
    assert (m["cgroup"], m["used"], m["limit"], m["peak"], m["rss"]) == ("v1", 2097152, None, 3145728, None)
    assert memory.container_memory(tmp_path / "none", tmp_path / "missing") == {
        "cgroup": None, "used": None, "limit": None, "peak": None, "rss": None, "rss_peak": None}


def geo_tables(at: AppTest) -> list:
    return [df.value for df in at.dataframe]


@pytest.mark.parametrize("tiles", ["off", "auto-unreachable", "on"])
def test_geography_renders_with_and_without_tiles(stub, monkeypatch, tiles):
    import requests
    if tiles == "auto-unreachable":
        monkeypatch.delenv("SUBL_COCKPIT_TILES", raising=False)

        def no_network(*a, **k):
            raise requests.ConnectionError("no route to basemaps.cartocdn.com")
        monkeypatch.setattr(requests, "get", no_network)
    else:
        monkeypatch.setenv("SUBL_COCKPIT_TILES", tiles)
    at = run("Geography")
    assert not at.error, [e.value for e in at.error]
    base = at.radio(key="geo_base").value
    if tiles == "on":
        assert base.startswith("Map tiles") and at.get("deck_gl_json_chart")
    else:
        assert base.startswith("No base map") and at.get("vega_lite_chart") and not at.get("deck_gl_json_chart")
    cities, atm = geo_tables(at)[:2]
    got = dict(zip(cities["city"], cities["breaks"]))
    assert got == {"Delhi": 1, "Mumbai": 1, "Bengaluru": 1}        # event city, posting branch, ATM (not E2's MUM)
    assert set(cities.columns) == {"city", "state", "tier", "breaks", "amount"}
    row = atm[atm["city"] == "Bengaluru"].iloc[0]
    assert row["cash"] == "5,000.00" and row["breaks"] == 1 and row["atms"] == 1
    body = text(at)
    assert "Settlement side (no location) 1" in body and "Open breaks 4" in body
    assert not stub.violations, "\n".join(stub.violations)


def test_geography_filters(stub, monkeypatch):
    monkeypatch.setenv("SUBL_COCKPIT_TILES", "off")
    at = run("Geography")
    at.selectbox(key="geo_file").set_value("atm_switch").run()
    assert dict(zip(geo_tables(at)[0]["city"], geo_tables(at)[0]["breaks"])) == {"Bengaluru": 1}
    at.selectbox(key="geo_bucket").set_value("8-30").run()
    assert "Open breaks 0" in text(at)                      # no ATM break aged 8-30 days
    assert not at.exception and not stub.violations


def test_lineage_page(stub):
    at = run("Data sources and lineage")
    assert not at.error, [e.value for e in at.error]
    assert at.get("graphviz_chart")
    dot = at.get("graphviz_chart")[0].proto.spec
    for node in ("cde_check-pins", "t_break_queue", "cai_reg", "cai_ep", '"app"', "src_spend_event"):
        assert node in dot
    src = geo_tables(at)[0]
    pinned = src[src["note"] == "pinned by check-pins"]
    assert set(pinned["snapshot_id"]) == {"111", "222"} and set(pinned["layer"]) == {"Spend silver", "Spend bronze"}
    assert set(src["type"]) >= {"Iceberg table", "CDE job", "CAI job", "model (CAI Registry)", "endpoint", "application"}
    bq = src[src["name"].str.endswith(".break_queue")].iloc[0]
    assert bq["rows"] == "6" and bq["snapshot_id"] != "-" and bq["last_updated"] != "-"
    layers = geo_tables(at)[1]
    assert list(layers["layer"]) == ["gold"] and layers["critical"].iloc[0] == "23 of 23 pass"
    body = text(at)
    assert "23 critical + 1 warning pass, 6 reports" in body
    assert queries.ANSWER_KEYS in body
    services = geo_tables(at)[2]
    assert {"CDE (Spark 3.5, Iceberg)", "CDW Impala", "Airflow (CDE)", "CAI application"} <= set(services["service"])
    assert not stub.violations, "\n".join(stub.violations)


def test_health_shows_mlflow_version(stub):
    at = run("Model and data health")
    assert "in-project MLflow model version 4" in text(at)
