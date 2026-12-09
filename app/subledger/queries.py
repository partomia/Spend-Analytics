"""The cockpit's reads: SQL over the sub-ledger gold layer, no Streamlit.

Every statement filters a table that grows with each run on its partition column (as_of, or a date
window on the month-partitioned tables) and is aggregated or limited (Phase 6 design rules;
tests/subledger/test_cockpit.py fails on any read that is not). Reads are Impala-only on the cluster;
the tests run the same SQL on Spark over frames.
"""
from __future__ import annotations

import decimal
import json
import queue as queue_mod
import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta

import pandas as pd

from subledger import config
from subledger.gold_reader import d, lit
from subledger.recon_names import CLEARING

SUSPENSE_GL = "2900"                    # subledger.recon.SUSPENSE_GL (a Spark module)
LEDGER_CLOSED = "Ledger lines closed by rules"
LEDGER_CLOSED_DEF = ("The share of the ledger lines due on the as_of that the matching rules (R1 exact, R2, R4) "
                     "closed that day: closed / (closed + ledger breaks opened that day), from the recon outputs.")
EVAL_CLOSED = "Breaks closed by rules (evaluation)"
EVAL_CLOSED_DEF = ("The share of the injected breaks that the rules closed, scored against the generator's "
                   "ground truth in the evaluation / KPI report; the cockpit never reads the ground truth.")
PAGE_ROWS = 100
RECENT_DAYS = 30   # the break queue's default view: items aged 0-30 days with candidates
JOURNAL_ROWS = 200
TREND_DAYS = 30
RULE_TIERS = ("R2", "R4")              # recon_match; R1 is in recon_match_exact
FILE_OF = {gl: f for gl, (f, _, _) in CLEARING.items()}
FILES = sorted(set(FILE_OF.values()))
AMOUNT_BANDS = {
    "up to 1,000": (None, 1_000),
    "1,000 - 10,000": (1_000, 10_000),
    "10,000 - 1,00,000": (10_000, 100_000),
    "over 1,00,000": (100_000, None),
}
BAND_LABEL = {
    ("AUTO_MATCH", "MATCHED"): "auto-closed",
    ("AUTO_MATCH", "APPROVAL"): "auto-match, adjustment awaiting approval (R25)",
    ("SUGGEST", "REVIEW_RANKED"): "REVIEW_RANKED",
}
DECISION_LABEL = {
    "MATCH": "auto-closed",
    "MATCH_WITH_EXCEPTION": "auto-match, adjustment awaiting approval (R25)",
    "SUGGEST": "REVIEW_RANKED",
    "REVIEW_RANKED": "REVIEW_RANKED",
    "NO_MATCH": "no match",
}

# The column each growing table is read through; a read without it is a full scan (the stub test's guard).
FILTERS = {
    "break_queue": ("as_of",), "model_match": ("as_of",), "break_triage": ("as_of",),
    "recon_match": ("as_of",), "match_scoring_set": ("as_of",), "match_candidate": ("as_of",),
    "recon_match_exact": ("matched_on",), "journal_line": ("posting_date",),
    "settlement_line": ("settle_date",), "trial_balance_daily": ("balance_date",),
    "account_balance_daily": ("balance_date",), "ops_resolution": ("action_date",),
    "generated_leg": ("value_date",), "subl_model_run": ("run_date",), "src_spend_event": ("txn_date",),
    "src_atm_txn": ("txn_ts",),
    "dq_results": ("as_of", "run_id"), "source_snapshot": ("as_of", "run_id"), "job_errors": ("error_ts",),
}
# Growing tables that may also be read whole through an aggregate (a few rows per run).
AGGREGATE_OK = ("dq_results", "source_snapshot")


def s(value) -> str:
    return lit(value, "STRING")


def band_label(band, status) -> str:
    return BAND_LABEL.get((band, status), "" if band is None or pd.isna(band) else f"{band} {status}")


def _tidy(df: pd.DataFrame) -> pd.DataFrame:
    """Decimals to floats and date-like objects to dates, the same on Impala and Spark."""
    for c in df.columns:
        col = df[c].dropna()
        if col.empty:
            continue
        v = col.iloc[0]
        if isinstance(v, decimal.Decimal):
            df[c] = df[c].astype(float)
        elif (c == "as_of" or c.endswith(("_date", "_on"))) and isinstance(v, (str, pd.Timestamp)):
            df[c] = pd.to_datetime(df[c], errors="coerce").dt.date
    return df


class ImpalaReader:
    """CDW Impala through a pool of up to POOL connections shared by the app's sessions, so one page's
    statements run side by side (each Impala round trip costs about 2 s). A failed statement is retried
    once on a fresh connection. Table names are not snapshot-pinned: a long-lived app reads the current
    state."""

    POOL = 6

    def __init__(self):
        self._idle: queue_mod.LifoQueue = queue_mod.LifoQueue()
        self._made = 0
        self._lock = threading.Lock()

    def table(self, name: str) -> str:
        return config.table(name)

    src = table                      # scorer.latest_passed_as_of reads through gold.src

    def _take(self):
        with self._lock:
            if self._idle.empty() and self._made < self.POOL:
                from subledger.gold_reader import ImpalaGold
                self._made += 1
                return ImpalaGold()
        return self._idle.get()

    def query(self, sql: str) -> pd.DataFrame:
        gold = self._take()
        try:
            try:
                df = gold.query(sql)
            except Exception:
                gold.st._conn = None
                df = gold.query(sql)
        finally:
            self._idle.put(gold)
        return _tidy(df)

    def query_all(self, sqls: list[str]) -> list[pd.DataFrame]:
        with ThreadPoolExecutor(max_workers=min(len(sqls), self.POOL) or 1) as ex:
            return list(ex.map(self.query, sqls))

    def table_updates(self, names: list[str]) -> pd.DataFrame:
        """Each Iceberg table's current snapshot and its commit time, from the metadata tables (one round trip)."""
        parts = [f"SELECT {s(n)} AS name, x.snapshot_id, x.committed_at FROM {config.table(n)}.snapshots x "
                 f"JOIN (SELECT MAX(z.committed_at) AS m FROM {config.table(n)}.snapshots z) l ON x.committed_at = l.m"
                 for n in names]
        return self.query(" UNION ALL ".join(parts))


def query_all(r, sqls: list[str]) -> list[pd.DataFrame]:
    """Independent statements, side by side when the reader can (Impala), else one after another."""
    if hasattr(r, "query_all"):
        return r.query_all(sqls)
    return [r.query(x) for x in sqls]


# --- as_of and header --------------------------------------------------------------------------------

def latest_as_of(r) -> date | None:
    v = r.query(f"SELECT MAX(s.as_of) AS a FROM {r.table('source_snapshot')} s")["a"].iloc[0]
    return None if v is None or pd.isna(v) else pd.Timestamp(v).date()


def default_as_of(r) -> date | None:
    """The latest as_of whose run passed every blocking dq check (R48), else the latest pinned."""
    from subledger import scorer
    return scorer.latest_passed_as_of(r) or latest_as_of(r)


def as_of_dates(r, upto: date) -> list[date]:
    """The as_of dates the break queue keeps (R22: the last daily dates plus month-ends)."""
    df = r.query(f"SELECT DISTINCT q.as_of FROM {r.table('break_queue')} q "
                 f"WHERE q.as_of BETWEEN {d(upto - timedelta(days=400))} AND {d(upto)} "
                 f"ORDER BY q.as_of DESC LIMIT 60")
    return [pd.Timestamp(v).date() for v in df["as_of"]]


def dq_status(r, as_of: date) -> dict:
    """The as_of's latest dq run: checks passed by severity and the report count."""
    t = r.table("dq_results")
    df = r.query(
        f"SELECT q.run_id, q.severity, COUNT(*) AS n, SUM(CASE WHEN q.success THEN 1 ELSE 0 END) AS ok FROM {t} q "
        f"JOIN (SELECT MAX(l.run_ts) AS ts FROM {t} l WHERE l.as_of = {d(as_of)}) m ON q.run_ts = m.ts "
        f"WHERE q.as_of = {d(as_of)} GROUP BY q.run_id, q.severity")
    out = {"run_id": None, "critical": (0, 0), "warning": (0, 0), "reports": 0, "passed": False,
           "text": "no dq run recorded"}
    if df.empty:
        return out
    out["run_id"] = str(df["run_id"].iloc[0])
    sev = {str(k): (int(ok), int(n)) for k, n, ok in zip(df["severity"], df["n"], df["ok"])}
    crit = tuple(map(sum, zip(sev.get("critical", (0, 0)), sev.get("critical-provisional", (0, 0)))))
    warn, reports = sev.get("warning", (0, 0)), sev.get("info", (0, 0))[1]
    passed = crit[0] == crit[1] and warn[0] == warn[1]
    if passed:
        text = f"{crit[1]} critical + {warn[1]} warning pass, {reports} reports"
    else:
        text = (f"FAILED: {crit[1] - crit[0]} of {crit[1]} critical and {warn[1] - warn[0]} of {warn[1]} "
                f"warning checks fail, {reports} reports")
    out.update(critical=crit, warning=warn, reports=reports, passed=passed, text=text)
    return out


# --- 1. Overview ---------------------------------------------------------------------------------------

def close_rate(r, as_of: date) -> dict:
    """Rules close rate on as_of, operational (no ground truth): ledger lines the rules closed that day
    (R1 from recon_match_exact, R2/R4 from recon_match) over those plus the ledger breaks opened that day.
    Amounts are the settlement side's, read in a 10-day settle_date window."""
    lo, hi = d(as_of - timedelta(days=10)), d(as_of)
    stl = r.table("settlement_line")
    amt = (f"LEFT JOIN {stl} sl ON sl.stl_line_id = x.stl_line_id AND sl.settle_date BETWEEN {lo} AND {hi}")
    tiers = ", ".join(s(t) for t in RULE_TIERS)
    df = r.query(
        f"SELECT 'R1' AS tier, COUNT(*) AS n, SUM(ABS(CAST(sl.amount AS DOUBLE))) AS amount "
        f"FROM {r.table('recon_match_exact')} x {amt} WHERE x.matched_on = {d(as_of)} "
        f"UNION ALL SELECT x.rule_tier AS tier, COUNT(*) AS n, SUM(ABS(CAST(sl.amount AS DOUBLE))) AS amount "
        f"FROM {r.table('recon_match')} x {amt} WHERE x.as_of = {d(as_of)} AND x.matched_on = {d(as_of)} "
        f"AND x.rule_tier IN ({tiers}) GROUP BY x.rule_tier "
        f"UNION ALL SELECT 'opened' AS tier, COUNT(*) AS n, SUM(ABS(CAST(q.amount AS DOUBLE))) AS amount "
        f"FROM {r.table('break_queue')} q WHERE q.as_of = {d(as_of)} AND q.opened_on = {d(as_of)} "
        f"AND q.status = 'BREAK' AND q.item_side = 'LEDGER'")
    df["n"] = df["n"].fillna(0).astype(int)
    df["amount"] = df["amount"].fillna(0.0).astype(float)
    closed = df[df["tier"] != "opened"]
    opened = df[df["tier"] == "opened"]
    n_closed, a_closed = int(closed["n"].sum()), float(closed["amount"].sum())
    n_due, a_due = n_closed + int(opened["n"].sum()), a_closed + float(opened["amount"].sum())
    return {"by_tier": df, "closed": n_closed, "due": n_due, "closed_amount": a_closed, "due_amount": a_due,
            "rate": n_closed / n_due if n_due else None, "rate_amount": a_closed / a_due if a_due else None}


def model_bands(r, as_of: date) -> pd.DataFrame:
    return r.query(f"SELECT m.band, m.status, COUNT(*) AS n FROM {r.table('model_match')} m "
                   f"WHERE m.as_of = {d(as_of)} GROUP BY m.band, m.status")


def queue_summary(r, as_of: date) -> pd.DataFrame:
    """Open items by status, clearing GL and ageing bucket (PENDING has no bucket)."""
    df = r.query(
        f"SELECT q.status, q.gl_code, q.ageing_bucket, COUNT(*) AS n, SUM(ABS(CAST(q.amount AS DOUBLE))) AS amount, "
        f"SUM(CAST(q.suspense_amount AS DOUBLE)) AS suspense_amount, "
        f"SUM(CASE WHEN q.escalated_on IS NULL THEN 0 ELSE 1 END) AS escalated "
        f"FROM {r.table('break_queue')} q WHERE q.as_of = {d(as_of)} "
        f"GROUP BY q.status, q.gl_code, q.ageing_bucket")
    df["file"] = df["gl_code"].map(FILE_OF).fillna(df["gl_code"])
    return df


def trend(r, as_of: date, days: int = TREND_DAYS) -> pd.DataFrame:
    """Per as_of over the last `days`: open breaks, AUTO_MATCH, SUGGEST and the rules close rate (counts).
    The recon snapshots keep only the retained as_of dates (R22), so the series has those points."""
    lo, hi = d(as_of - timedelta(days=days)), d(as_of)
    tiers = ", ".join(s(t) for t in RULE_TIERS)
    q, m, c, e = query_all(r, [
        f"SELECT q.as_of, SUM(CASE WHEN q.status = 'BREAK' THEN 1 ELSE 0 END) AS open_breaks, "
        f"SUM(CASE WHEN q.status = 'SUSPENSE' THEN 1 ELSE 0 END) AS suspense, "
        f"SUM(CASE WHEN q.status = 'BREAK' AND q.item_side = 'LEDGER' AND q.opened_on = q.as_of THEN 1 ELSE 0 END) "
        f"AS opened FROM {r.table('break_queue')} q WHERE q.as_of BETWEEN {lo} AND {hi} GROUP BY q.as_of",
        f"SELECT m.as_of, SUM(CASE WHEN m.band = 'AUTO_MATCH' THEN 1 ELSE 0 END) AS auto_match, "
        f"SUM(CASE WHEN m.band = 'SUGGEST' THEN 1 ELSE 0 END) AS suggest FROM {r.table('model_match')} m "
        f"WHERE m.as_of BETWEEN {lo} AND {hi} GROUP BY m.as_of",
        f"SELECT x.as_of, COUNT(*) AS r24 FROM {r.table('recon_match')} x WHERE x.as_of BETWEEN {lo} AND {hi} "
        f"AND x.matched_on = x.as_of AND x.rule_tier IN ({tiers}) GROUP BY x.as_of",
        f"SELECT x.matched_on AS as_of, COUNT(*) AS r1 FROM {r.table('recon_match_exact')} x "
        f"WHERE x.matched_on BETWEEN {lo} AND {hi} GROUP BY x.matched_on"])
    out = q
    for f in (m, c, e):
        f["as_of"] = pd.to_datetime(f["as_of"]).dt.date
        out["as_of"] = pd.to_datetime(out["as_of"]).dt.date
        out = out.merge(f, on="as_of", how="left")
    out = out.fillna(0).sort_values("as_of")
    closed = out["r1"] + out["r24"]
    due = closed + out["opened"]
    out["rules_close_rate"] = (closed / due.where(due > 0)).astype(float)
    return out.reset_index(drop=True)


# --- 2. Break queue ------------------------------------------------------------------------------------

def triage_actions(r, as_of: date) -> list[str]:
    df = r.query(f"SELECT DISTINCT t.triage_action FROM {r.table('break_triage')} t "
                 f"WHERE t.as_of = {d(as_of)} ORDER BY t.triage_action LIMIT 20")
    return [str(v) for v in df["triage_action"].dropna()]


def _queue_from(r, as_of: date, status: str, file: str | None, triage: str | None, bucket: str | None,
                band: str | None, recent: bool = False) -> str:
    a = d(as_of)
    where = [f"q.as_of = {a}", f"q.status = {s(status)}"]
    if recent:
        where.append(f"q.age_days BETWEEN 0 AND {RECENT_DAYS}")
        where.append(f"EXISTS (SELECT 1 FROM {r.table('match_scoring_set')} p WHERE p.as_of = {a} "
                     f"AND p.row_kind = 'PAIR' AND p.item_id = q.item_id AND p.break_side = q.item_side)")
    if file:
        gls = ", ".join(s(g) for g, f in FILE_OF.items() if f == file) or s(file)
        where.append(f"q.gl_code IN ({gls})")
    if bucket:
        where.append(f"q.ageing_bucket = {s(bucket)}")
    if band:
        lo, hi = AMOUNT_BANDS[band]
        if lo is not None:
            where.append(f"ABS(CAST(q.amount AS DOUBLE)) >= {float(lo)!r}")
        if hi is not None:
            where.append(f"ABS(CAST(q.amount AS DOUBLE)) < {float(hi)!r}")
    if triage:
        where.append(f"t.triage_action = {s(triage)}")
    return (f"FROM {r.table('break_queue')} q "
            f"LEFT JOIN {r.table('break_triage')} t ON t.as_of = {a} AND t.item_id = q.item_id "
            f"AND t.item_side = q.item_side "
            f"LEFT JOIN {r.table('model_match')} m ON m.as_of = {a} AND m.break_item_id = q.item_id "
            f"AND m.break_side = q.item_side WHERE " + " AND ".join(where))


def queue(r, as_of: date, status: str = "BREAK", file: str | None = None, triage: str | None = None,
          bucket: str | None = None, band: str | None = None, page: int = 0,
          recent: bool = False) -> tuple[pd.DataFrame, int]:
    """One page of the queue and the filtered count: oldest first, or with recent only the items aged
    0-RECENT_DAYS days that have candidate pairs in match_scoring_set, newest first."""
    src = _queue_from(r, as_of, status, file, triage, bucket, band, recent)
    order = "q.age_days ASC" if recent else "q.age_days DESC"
    cnt, df = query_all(r, [
        f"SELECT COUNT(*) AS n {src}",
        f"SELECT q.item_id, q.item_side, q.gl_code, q.ext_ref, CAST(q.amount AS DOUBLE) AS amount, q.txn_date, "
        f"q.opened_on, q.age_days, q.ageing_bucket, q.predicted_type, q.status, "
        f"CAST(q.suspense_amount AS DOUBLE) AS suspense_amount, q.escalated_on, t.triage_action, "
        f"t.best_score, m.band, m.status AS model_status, m.score, CAST(m.amount_diff AS DOUBLE) AS amount_diff "
        f"{src} ORDER BY {order}, q.item_id, q.item_side LIMIT {PAGE_ROWS} OFFSET {int(page) * PAGE_ROWS}"])
    n = int(cnt["n"].iloc[0] or 0)
    df["file"] = df["gl_code"].map(FILE_OF).fillna(df["gl_code"])
    df["model"] = [band_label(b, st) for b, st in zip(df["band"], df["model_status"])]
    tol = float(config.settings()["recon"]["amount_tolerance"])
    df["amount_mismatch"] = pd.to_numeric(df["amount_diff"], errors="coerce").abs() > tol
    return df, n


def gold_candidates(r, as_of: date, item_id: str, item_side: str) -> pd.DataFrame:
    """The pipeline's candidate pairs for a break (match_scoring_set PAIR rows, unscored): the fallback
    when the scorer is unavailable."""
    df = r.query(
        f"SELECT p.l_id, p.stl_line_id, p.candidate_rank, p.amount_diff, p.amount_diff_pct, p.day_diff, "
        f"p.r3_suggested FROM {r.table('match_scoring_set')} p WHERE p.as_of = {d(as_of)} "
        f"AND p.row_kind = 'PAIR' AND p.item_id = {s(item_id)} AND p.break_side = {s(item_side)} "
        f"ORDER BY p.candidate_rank LIMIT 10")
    tol = float(config.settings()["recon"]["amount_tolerance"])
    df["amount_mismatch"] = pd.to_numeric(df["amount_diff"], errors="coerce").abs() > tol
    return df


# --- 3. Break detail -----------------------------------------------------------------------------------

def break_detail(r, as_of: date, item_id: str, item_side: str) -> dict:
    a = d(as_of)
    q = r.query(
        f"SELECT q.item_id, q.item_side, q.journal_id, q.line_no, q.stl_line_id, q.gl_code, q.ext_ref, "
        f"CAST(q.amount AS DOUBLE) AS amount, q.txn_date, q.opened_on, q.age_days, q.ageing_bucket, "
        f"q.predicted_type, q.status, q.transferred_on, CAST(q.suspense_amount AS DOUBLE) AS suspense_amount, "
        f"q.escalated_on FROM {r.table('break_queue')} q WHERE q.as_of = {a} AND q.item_id = {s(item_id)} "
        f"AND q.item_side = {s(item_side)} LIMIT 1")
    out = {"item": q, "ledger": pd.DataFrame(), "settlement": pd.DataFrame(), "model": pd.DataFrame(),
           "triage": pd.DataFrame(), "ops": pd.DataFrame()}
    if q.empty:
        return out
    row = q.iloc[0]
    start = min(x for x in (row["txn_date"], row["opened_on"], as_of) if x is not None and not pd.isna(x))
    lo = d(start - timedelta(days=7))
    has_j = row["journal_id"] is not None and not pd.isna(row["journal_id"])
    has_s = row["stl_line_id"] is not None and not pd.isna(row["stl_line_id"])
    sqls = {
        "model": f"SELECT m.band, m.status, m.score, m.journal_id, m.line_no, m.stl_line_id, "
                 f"CAST(m.amount_diff AS DOUBLE) AS amount_diff, m.day_diff, m.proposed_gl, "
                 f"CAST(m.proposed_amount AS DOUBLE) AS proposed_amount, m.model_version "
                 f"FROM {r.table('model_match')} m WHERE m.as_of = {a} AND m.break_item_id = {s(item_id)} "
                 f"AND m.break_side = {s(item_side)} LIMIT 5",
        "triage": f"SELECT t.triage_action, t.best_score, t.age_days, t.model_version "
                  f"FROM {r.table('break_triage')} t WHERE t.as_of = {a} AND t.item_id = {s(item_id)} "
                  f"AND t.item_side = {s(item_side)} LIMIT 1",
    }
    keys = []
    if has_j:
        sqls["ledger"] = (
            f"SELECT j.journal_id, j.line_no, j.event_type, j.leg, j.source_kind, j.source_id, j.posting_date, "
            f"j.value_date, j.gl_code, j.account_id, j.branch_code, j.product, CAST(j.dr_amount AS DOUBLE) AS dr, "
            f"CAST(j.cr_amount AS DOUBLE) AS cr, j.ext_ref, j.channel, j.narration, j.counterparty "
            f"FROM {r.table('journal_line')} j WHERE j.posting_date BETWEEN {lo} AND {a} "
            f"AND j.journal_id = {s(row['journal_id'])} AND j.line_no = {int(row['line_no'])} LIMIT 5")
        keys.append(f"(o.journal_id = {s(row['journal_id'])} AND o.line_no = {int(row['line_no'])})")
    if has_s:
        sqls["settlement"] = (
            f"SELECT sl.stl_line_id, sl.stl_file, sl.file_id, sl.settle_date, sl.txn_date, sl.ext_ref, "
            f"sl.record_type, CAST(sl.amount AS DOUBLE) AS amount, CAST(sl.fee_amount AS DOUBLE) AS fee_amount, "
            f"CAST(sl.net_amount AS DOUBLE) AS net_amount, sl.gl_code, sl.channel, sl.network, sl.batch_id, "
            f"sl.counterparty FROM {r.table('settlement_line')} sl WHERE sl.settle_date BETWEEN {lo} AND {a} "
            f"AND sl.stl_line_id = {s(row['stl_line_id'])} LIMIT 5")
        keys.append(f"o.stl_line_id = {s(row['stl_line_id'])}")
    if keys:
        sqls["ops"] = (
            f"SELECT o.action_date, o.action_type, o.reason, o.journal_id, o.line_no, o.stl_line_id, o.gl_code, "
            f"CAST(o.amount AS DOUBLE) AS amount, o.leg_id, o.contra_gl, o.opened_on "
            f"FROM {r.table('ops_resolution')} o WHERE o.action_date BETWEEN {lo} AND {d(as_of + timedelta(days=1))} "
            f"AND ({' OR '.join(keys)}) ORDER BY o.action_date, o.action_id LIMIT 50")
    out.update(zip(sqls, query_all(r, list(sqls.values()))))
    return out


# --- 4. Trial balance ----------------------------------------------------------------------------------

TB_DIMS = {"GL": "t.gl_code", "Branch": "t.branch_code", "Product": "t.product"}


def trial_balance(r, as_of: date, dims: tuple[str, ...] = ("GL",), branch: str | None = None,
                  gl: str | None = None) -> pd.DataFrame:
    cols = [TB_DIMS[x] for x in dims] or ["t.gl_code"]
    where = [f"t.balance_date = {d(as_of)}"]
    if branch:
        where.append(f"t.branch_code = {s(branch)}")
    if gl:
        where.append(f"t.gl_code = {s(gl)}")
    df = r.query(
        f"SELECT {', '.join(cols)}, SUM(CAST(t.opening_balance AS DOUBLE)) AS opening_balance, "
        f"SUM(CAST(t.dr_total AS DOUBLE)) AS dr_total, SUM(CAST(t.cr_total AS DOUBLE)) AS cr_total, "
        f"SUM(CAST(t.closing_balance AS DOUBLE)) AS closing_balance, SUM(t.n_lines) AS n_lines "
        f"FROM {r.table('trial_balance_daily')} t WHERE {' AND '.join(where)} GROUP BY {', '.join(cols)} "
        f"ORDER BY {', '.join(cols)} LIMIT 20000")
    return df


def gl_names(r) -> pd.DataFrame:
    return r.query(f"SELECT g.gl_code, g.gl_name, g.gl_type, g.net_zero_daily FROM {r.table('gl_chart')} g "
                   f"ORDER BY g.gl_code LIMIT 500")


def net_zero(r, as_of: date) -> pd.DataFrame:
    """Per branch on the day: closing balances and the day's debits less credits, each nets to zero."""
    return r.query(
        f"SELECT t.branch_code, SUM(CAST(t.closing_balance AS DOUBLE)) AS closing_net, "
        f"SUM(CAST(t.dr_total AS DOUBLE)) - SUM(CAST(t.cr_total AS DOUBLE)) AS day_net "
        f"FROM {r.table('trial_balance_daily')} t WHERE t.balance_date = {d(as_of)} GROUP BY t.branch_code "
        f"ORDER BY t.branch_code LIMIT 5000")


def journal_lines(r, as_of: date, gl: str, branch: str | None = None, product: str | None = None,
                  page: int = 0) -> pd.DataFrame:
    """The day's journal lines behind a trial-balance line."""
    where = [f"j.posting_date = {d(as_of)}", f"j.gl_code = {s(gl)}"]
    if branch:
        where.append(f"j.branch_code = {s(branch)}")
    if product:
        where.append(f"j.product = {s(product)}")
    return r.query(
        f"SELECT j.journal_id, j.line_no, j.event_type, j.leg, j.source_kind, j.source_id, j.value_date, "
        f"j.account_id, j.branch_code, j.product, CAST(j.dr_amount AS DOUBLE) AS dr, "
        f"CAST(j.cr_amount AS DOUBLE) AS cr, j.ext_ref, j.narration FROM {r.table('journal_line')} j "
        f"WHERE {' AND '.join(where)} ORDER BY j.journal_id, j.line_no "
        f"LIMIT {JOURNAL_ROWS} OFFSET {int(page) * JOURNAL_ROWS}")


def source_event(r, source_kind: str, source_id: str, value_date: date) -> pd.DataFrame:
    """The event a journal line was posted from: a generated leg or a Spend card/UPI event (read in a
    window around the line's value date); a settlement batch is its settlement lines."""
    lo, hi = d(value_date - timedelta(days=3)), d(value_date + timedelta(days=3))
    if source_kind == "generated_leg":
        return r.query(
            f"SELECT g.leg_id, g.leg_type, g.account_id, g.value_date, g.txn_ts, CAST(g.amount AS DOUBLE) AS amount, "
            f"CAST(g.gst AS DOUBLE) AS gst, g.ext_ref, g.counterparty, g.network, g.source_event_id, "
            f"g.branch_code, g.clearing_gl FROM {r.table('generated_leg')} g "
            f"WHERE g.value_date BETWEEN {lo} AND {hi} AND g.leg_id = {s(source_id)} LIMIT 1")
    if source_kind == "spend_event":
        return r.query(
            f"SELECT e.event_id, e.source, e.account_id, e.txn_ts, e.txn_date, CAST(e.amount AS DOUBLE) AS amount, "
            f"e.channel, e.merchant_text, e.mcc, e.payee_vpa FROM {r.table('src_spend_event')} e "
            f"WHERE e.txn_date BETWEEN {lo} AND {hi} AND e.event_id = {s(source_id)} LIMIT 1")
    if source_kind == "settlement_batch":
        return r.query(
            f"SELECT sl.stl_line_id, sl.stl_file, sl.settle_date, sl.ext_ref, sl.record_type, "
            f"CAST(sl.amount AS DOUBLE) AS amount, sl.batch_id FROM {r.table('settlement_line')} sl "
            f"WHERE sl.settle_date BETWEEN {lo} AND {hi} AND sl.batch_id = {s(source_id)} "
            f"ORDER BY sl.stl_line_id LIMIT 50")
    return pd.DataFrame()


# --- 5. Account explainer (gold side; the explanation itself is the scorer's explain_balance) ----------

def account_day(r, account_id: str, day: date) -> pd.DataFrame:
    return r.query(
        f"SELECT b.account_id, b.balance_date, b.product, b.branch_code, b.gl_code, "
        f"CAST(b.opening_balance AS DOUBLE) AS opening_balance, CAST(b.dr_total AS DOUBLE) AS dr_total, "
        f"CAST(b.cr_total AS DOUBLE) AS cr_total, CAST(b.closing_balance AS DOUBLE) AS closing_balance, b.n_lines "
        f"FROM {r.table('account_balance_daily')} b WHERE b.balance_date = {d(day)} "
        f"AND b.account_id = {s(account_id)} LIMIT 5")


def sample_accounts(r, day: date) -> list[str]:
    df = r.query(f"SELECT b.account_id FROM {r.table('account_balance_daily')} b WHERE b.balance_date = {d(day)} "
                 f"AND b.n_lines > 0 ORDER BY b.account_id LIMIT 5")
    return [str(v) for v in df["account_id"]]


# --- 6. Model and data health --------------------------------------------------------------------------

def model_runs(r, as_of: date) -> pd.DataFrame:
    df = r.query(
        f"SELECT m.run_date, m.run_id, m.run_ts, m.triggered_by, m.model_version, m.champion_version, "
        f"m.gate_passed, m.outputs_published, m.match_threshold, m.suggest_threshold, m.auto_match_precision, "
        f"m.model_precision_wilson_lb, m.combined_precision, m.automation_share, m.suggest_precision, "
        f"m.suggest_share, m.candidate_coverage, m.triage_macro_f1, m.test_positives, m.gate_detail, m.kpis_json "
        f"FROM {r.table('subl_model_run')} m WHERE m.run_date BETWEEN {d(as_of - timedelta(days=60))} "
        f"AND {d(as_of + timedelta(days=5))} ORDER BY m.run_ts DESC LIMIT 20")
    return df


def champion(runs: pd.DataFrame) -> dict:
    """The latest run whose gate passed: the champion's gate KPIs."""
    if runs.empty:
        return {}
    ok = runs[runs["gate_passed"].fillna(False).astype(bool)]
    row = (ok if len(ok) else runs).iloc[0].to_dict()
    try:
        row["kpis"] = json.loads(row.get("kpis_json") or "{}")
    except (TypeError, ValueError):
        row["kpis"] = {}
    return row


STAGES = (  # (stage, table, filter column) - a stage's output rows for the run's as_of
    ("check-pins", "source_snapshot", "as_of"),
    ("generate-legs", "generated_leg", "value_date"),
    ("generate-settlement", "settlement_line", "settle_date"),
    ("generate-ops-actions", "ops_resolution", "action_date"),
    ("build-journal", "journal_line", "posting_date"),
    ("build-balances", "account_balance_daily", "balance_date"),
    ("gl-rollup", "trial_balance_daily", "balance_date"),
    ("reconcile (recon_match)", "recon_match", "as_of"),
    ("reconcile (break_queue)", "break_queue", "as_of"),
    ("match-candidates", "match_candidate", "as_of"),
    ("build-training-set", "match_scoring_set", "as_of"),
    ("dq-check", "dq_results", "as_of"),
    ("score (model_match)", "model_match", "as_of"),
    ("score (break_triage)", "break_triage", "as_of"),
)


def stage_status(r, as_of: date) -> pd.DataFrame:
    """Each nightly stage's output rows for the as_of (inferred from the outputs, one round trip)."""
    a = d(as_of)
    parts = [f"SELECT {s(st)} AS stage, {s(t)} AS output, COUNT(*) AS n_rows FROM {r.table(t)} x WHERE x.{c} = {a}"
             for st, t, c in STAGES]
    df = r.query(" UNION ALL ".join(parts))
    order = {st: i for i, (st, _, _) in enumerate(STAGES)}
    df["n_rows"] = df["n_rows"].fillna(0).astype(int)
    df["status"] = ["output written" if n > 0 else "no output" for n in df["n_rows"]]
    return df.sort_values("stage", key=lambda c: c.map(order)).reset_index(drop=True)


def dq_results(r, as_of: date) -> pd.DataFrame:
    """The checks of the as_of's latest dq run."""
    t = r.table("dq_results")
    return r.query(
        f"SELECT q.severity, q.layer, q.table_name, q.check_name, q.success, q.observed_value, q.unexpected_count "
        f"FROM {t} q JOIN (SELECT MAX(l.run_ts) AS ts FROM {t} l WHERE l.as_of = {d(as_of)}) m ON q.run_ts = m.ts "
        f"WHERE q.as_of = {d(as_of)} ORDER BY q.severity, q.table_name, q.check_name LIMIT 200")


def job_errors(r, as_of: date) -> pd.DataFrame:
    """Errors recorded by the jobs of the run that processed as_of (it runs up to a few days later)."""
    lo, hi = f"CAST('{as_of} 00:00:00' AS TIMESTAMP)", f"CAST('{as_of + timedelta(days=4)} 00:00:00' AS TIMESTAMP)"
    return r.query(
        f"SELECT e.error_ts, e.app, e.as_of, e.run_id, e.error_type, SUBSTR(e.message, 1, 300) AS message "
        f"FROM {r.table('job_errors')} e WHERE e.error_ts >= {lo} AND e.error_ts < {hi} "
        f"ORDER BY e.error_ts DESC LIMIT 20")


# --- Geography ---------------------------------------------------------------------------------------------

def _book_start() -> date:
    return date.fromisoformat(str(config.settings()["generator"]["opening_date"]))


def geo_ref(r) -> pd.DataFrame:
    """Spend's pincode reference (a few hundred rows): city, state, tier and coordinates."""
    return r.query(f"SELECT p.pincode, p.city, p.state, p.city_tier, p.lat, p.lon, p.city_code "
                   f"FROM {r.table('src_pincode_geo')} p ORDER BY p.pincode LIMIT 5000")


def atm_ref(r) -> pd.DataFrame:
    return r.query(f"SELECT a.atm_id, a.pincode, a.city, a.state, a.city_tier FROM {r.table('src_atm_location')} a "
                   f"ORDER BY a.atm_id LIMIT 5000")


def geo_breaks(r, as_of: date) -> pd.DataFrame:
    """Open breaks by GL, ageing bucket and location key. A ledger break is located by its journal line's
    source: an ATM event's ATM (atm_txn, then atm_location), another Spend event's event city, a
    generated leg's ATM, else the posting branch's city. Settlement-side breaks carry no location.
    Every source is read in the book's window (generator.opening_date to as_of)."""
    a, lo = d(as_of), d(_book_start())
    ts_lo, ts_hi = f"CAST('{_book_start()} 00:00:00' AS TIMESTAMP)", f"CAST('{as_of + timedelta(days=1)} 00:00:00' AS TIMESTAMP)"
    df = r.query(
        f"SELECT q.item_side, q.gl_code, q.ageing_bucket, al.pincode AS atm_pincode, e.event_city_code, "
        f"SUBSTR(j.branch_code, 1, 3) AS branch_city, COUNT(*) AS n, SUM(ABS(CAST(q.amount AS DOUBLE))) AS amount "
        f"FROM {r.table('break_queue')} q "
        f"LEFT JOIN {r.table('journal_line')} j ON j.journal_id = q.journal_id AND j.line_no = q.line_no "
        f"AND j.posting_date BETWEEN {lo} AND {a} "
        f"LEFT JOIN {r.table('src_spend_event')} e ON j.source_kind = 'spend_event' AND e.event_id = j.source_id "
        f"AND e.txn_date BETWEEN {lo} AND {a} "
        f"LEFT JOIN {r.table('generated_leg')} g ON j.source_kind = 'generated_leg' AND g.leg_id = j.source_id "
        f"AND g.value_date BETWEEN {lo} AND {a} "
        f"LEFT JOIN {r.table('src_atm_txn')} x ON q.gl_code = '2330' AND x.txn_id = e.event_id "
        f"AND x.txn_ts BETWEEN {ts_lo} AND {ts_hi} "
        f"LEFT JOIN {r.table('src_atm_location')} al ON al.atm_id = COALESCE(x.atm_id, g.atm_id) "
        f"WHERE q.as_of = {a} AND q.status = 'BREAK' "
        f"GROUP BY q.item_side, q.gl_code, q.ageing_bucket, al.pincode, e.event_city_code, SUBSTR(j.branch_code, 1, 3)")
    df["file"] = df["gl_code"].map(FILE_OF).fillna(df["gl_code"])
    return df


def cities(geo: pd.DataFrame) -> pd.DataFrame:
    """One row per city code: name, state, tier and the mean of its pincodes' coordinates."""
    if geo.empty:
        return pd.DataFrame(columns=["city_code", "city", "state", "city_tier", "lat", "lon"])
    return (geo.groupby("city_code").agg(city=("city", "first"), state=("state", "first"),
                                         city_tier=("city_tier", "first"), lat=("lat", "mean"), lon=("lon", "mean"))
            .reset_index())


def locate(breaks: pd.DataFrame, geo: pd.DataFrame) -> pd.DataFrame:
    """breaks with city_code and located_by (ATM, event city, posting branch); None when not located."""
    out = breaks.copy()
    known = set(geo["city_code"].dropna())
    pin = dict(zip(geo["pincode"], geo["city_code"]))
    code, how = [], []
    for p, e, b in zip(out["atm_pincode"], out["event_city_code"], out["branch_city"]):
        if isinstance(p, str) and p in pin:
            code.append(pin[p]), how.append("ATM")
        elif isinstance(e, str) and e in known:
            code.append(e), how.append("event city")
        elif isinstance(b, str) and b in known:
            code.append(b), how.append("posting branch")
        else:
            code.append(None), how.append("not located")
    out["city_code"], out["located_by"] = code, how
    return out


def by_city(located: pd.DataFrame, geo: pd.DataFrame) -> pd.DataFrame:
    """Open breaks and their amount per located city, with coordinates."""
    hit = located[located["city_code"].notna()]
    agg = hit.groupby("city_code").agg(breaks=("n", "sum"), amount=("amount", "sum")).reset_index()
    return cities(geo).merge(agg, on="city_code", how="inner").sort_values("breaks", ascending=False)


def atm_cash(r, as_of: date) -> pd.DataFrame:
    """ATM cash (GL 1300) per ATM at the day's close: the GL's sub-key is the ATM id."""
    return r.query(
        f"SELECT t.gl_sub_key AS atm_id, SUM(CAST(t.closing_balance AS DOUBLE)) AS cash "
        f"FROM {r.table('trial_balance_daily')} t WHERE t.balance_date = {d(as_of)} AND t.gl_code = '1300' "
        f"GROUP BY t.gl_sub_key ORDER BY t.gl_sub_key LIMIT 5000")


# --- Data sources and lineage ------------------------------------------------------------------------------

SUBL_TABLES = (  # (layer, table) the cockpit and the nightly read or write, in pipeline order
    ("sub-ledger bronze", "generated_leg"), ("sub-ledger silver", "settlement_line"),
    ("sub-ledger silver", "ops_resolution"), ("sub-ledger silver", "journal_line"),
    ("sub-ledger silver", "account_balance_daily"), ("sub-ledger gold", "trial_balance_daily"),
    ("sub-ledger gold", "recon_match"), ("sub-ledger gold", "recon_match_exact"), ("sub-ledger gold", "break_queue"),
    ("sub-ledger gold", "match_candidate"), ("sub-ledger gold", "match_scoring_set"),
    ("sub-ledger gold", "model_match"), ("sub-ledger gold", "break_triage"), ("sub-ledger gold", "subl_model_run"),
    ("sub-ledger ref", "source_snapshot"), ("sub-ledger ref", "dq_results"), ("sub-ledger ref", "job_errors"),
)
ANSWER_KEYS = "Answer-key tables exist for evaluation only and are never read by this app."
SERVICES = (
    ("CDE (Spark 3.5, Iceberg)", "the nightly stages: generate, post, roll up, reconcile, candidates, scoring set, dq"),
    ("Airflow (CDE)", "the subledger_pipeline DAG: 01:00 UTC, one run at a time, dq gates the end"),
    ("CDW Impala", "every read of this app, and the CAI jobs' reads of gold"),
    ("CAI jobs", "subl-model-training, subl-model-evaluation, subl-score-breaks, subl-deploy-scorer"),
    ("CAI Registry", "the gated champion subledger-match"),
    ("CAI model deployment", "subledger-scorer: match, classify_break, explain_balance"),
    ("CAI application", "this cockpit"),
)


def pinned_sources(r, as_of: date) -> pd.DataFrame:
    """The Spend snapshots the as_of's latest run pinned (check-pins)."""
    df = r.query(
        f"SELECT s.run_id, s.source_table, s.snapshot_id, s.snapshot_ts, s.row_count, s.pinned_at "
        f"FROM {r.table('source_snapshot')} s WHERE s.as_of = {d(as_of)} ORDER BY s.pinned_at DESC, s.source_table "
        f"LIMIT 200")
    if df.empty:
        return df
    return df[df["run_id"] == df["run_id"].iloc[0]].reset_index(drop=True)


def table_updates(r) -> pd.DataFrame:
    """Each sub-ledger table's current snapshot id and commit time (Iceberg metadata; none on a stub)."""
    if not hasattr(r, "table_updates"):
        return pd.DataFrame(columns=["name", "snapshot_id", "committed_at"])
    return r.table_updates([t for _, t in SUBL_TABLES])


def dq_layers(r, as_of: date) -> pd.DataFrame:
    """The as_of's latest dq run per layer: critical and warning checks passed, reports recorded."""
    t = r.table("dq_results")
    df = r.query(
        f"SELECT q.layer, q.severity, COUNT(*) AS n, SUM(CASE WHEN q.success THEN 1 ELSE 0 END) AS ok FROM {t} q "
        f"JOIN (SELECT MAX(l.run_ts) AS ts FROM {t} l WHERE l.as_of = {d(as_of)}) m ON q.run_ts = m.ts "
        f"WHERE q.as_of = {d(as_of)} GROUP BY q.layer, q.severity")
    rows = []
    for layer, g in df.groupby("layer"):
        sev = {str(k): (int(ok), int(n)) for k, n, ok in zip(g["severity"], g["n"], g["ok"])}
        crit = tuple(map(sum, zip(sev.get("critical", (0, 0)), sev.get("critical-provisional", (0, 0)))))
        warn = sev.get("warning", (0, 0))
        rows.append({"layer": layer, "critical": f"{crit[0]} of {crit[1]} pass",
                     "warning": f"{warn[0]} of {warn[1]} pass", "reports": sev.get("info", (0, 0))[1],
                     "status": "pass" if crit[0] == crit[1] and warn[0] == warn[1] else "FAIL"})
    order = {"bronze": 0, "silver": 1, "gold": 2}
    return pd.DataFrame(rows).sort_values("layer", key=lambda c: c.map(order).fillna(9)).reset_index(drop=True) \
        if rows else pd.DataFrame(columns=["layer", "critical", "warning", "reports", "status"])
