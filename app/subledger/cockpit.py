"""Sub-ledger Reconciliation Cockpit (Phase 6): reconciliation status, the break queue, the trial balance
and the model's health for one as_of, read from the sub-ledger gold layer on CDW Impala.

    SUBL_STORAGE_BACKEND=impala streamlit run app/subledger/cockpit.py     (or python app/subledger/run.py)

Only the selected page runs. Each read is cached per (query, as_of, filters) for CACHE_TTL_S; scorer
answers for SCORER_TTL_S. Drill-downs call subledger-scorer; when it is unavailable the page renders from
gold and says so.
"""
from __future__ import annotations

import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if (ROOT / ".env").exists():
    from dotenv import load_dotenv
    load_dotenv(ROOT / ".env", override=False)

import pandas as pd  # noqa: E402
import streamlit as st  # noqa: E402

from app.subledger import queries, scorer_client  # noqa: E402
from subledger import config, triage  # noqa: E402
SUSPENSE_GL = queries.SUSPENSE_GL

PAGES = ("Overview", "Break queue", "Break detail", "Trial balance", "Account explainer",
         "Model and data health")
CACHE_TTL_S = 300
SCORER_TTL_S = 60
FOOTER = ("Synthetic data: every account, transaction, settlement file and balance in this cockpit is generated "
          "for testing and demonstration. None of it relates to a real customer, bank or network.")
MISMATCH_STYLE = "background-color: #fde2e1"


class BackendError(RuntimeError):
    pass


@st.cache_resource(show_spinner=False)
def _impala() -> queries.ImpalaReader:
    return queries.ImpalaReader()


def reader():
    if getattr(queries, "OVERRIDE", None) is not None:
        return queries.OVERRIDE
    if config.settings()["storage"]["backend"] != "impala" and not os.environ.get("CDSW_PROJECT_ID"):
        raise BackendError("The cockpit reads CDW Impala only: set SUBL_STORAGE_BACKEND=impala.")
    return _impala()


class TTLCache:
    """Answers by (call, as_of, filters), shared by the app's sessions, dropped after ttl_s."""

    def __init__(self, ttl_s: float):
        self.ttl_s, self._d, self._lock = ttl_s, {}, threading.Lock()

    def get(self, key):
        with self._lock:
            hit = self._d.get(key)
            if hit and time.time() - hit[0] < self.ttl_s:
                return True, hit[1]
            self._d.pop(key, None)
            return False, None

    def put(self, key, value) -> None:
        with self._lock:
            self._d[key] = (time.time(), value)


@st.cache_resource(show_spinner=False)
def caches() -> dict[str, TTLCache]:
    return {"gold": TTLCache(CACHE_TTL_S), "scorer": TTLCache(SCORER_TTL_S)}


def _run(r, call: tuple):
    name, *args = call
    if name.startswith("scorer:"):
        return getattr(scorer_client, name.split(":", 1)[1])(*args)
    return getattr(queries, name)(r, *args)


def _kind(call: tuple) -> str:
    return "scorer" if call[0].startswith("scorer:") else "gold"


def fetch(*calls: tuple) -> list:
    """Each call's answer (or its exception): cached ones at once, the rest side by side. A call is
    ("query_name", *args) for queries.py or ("scorer:action", *args) for subledger-scorer."""
    r, cs = reader(), caches()
    got = {}
    for c in dict.fromkeys(calls):
        hit, v = cs[_kind(c)].get(c)
        if hit:
            got[c] = v
    todo = [c for c in dict.fromkeys(calls) if c not in got]
    if todo:
        with ThreadPoolExecutor(max_workers=len(todo)) as ex:
            futs = {c: ex.submit(_run, r, c) for c in todo}
        for c, f in futs.items():
            try:
                got[c] = f.result()
                cs[_kind(c)].put(c, got[c])
            except Exception as e:
                got[c] = e
    return [got[c] for c in calls]


def q(name: str, *args):
    v = fetch((name, *args))[0]
    if isinstance(v, Exception):
        raise v
    return v


def ask(action: str, *args) -> dict:
    v = fetch((f"scorer:{action}", *args))[0]
    return {"error": f"{scorer_client.UNAVAILABLE}: {type(v).__name__}", "unavailable": True} \
        if isinstance(v, Exception) else v


def safe(name: str, *args, default=None):
    """q(name, ...) or, on a failed read, an error box and the default (the rest of the page still renders)."""
    try:
        return q(name, *args)
    except BackendError:
        raise
    except Exception as e:
        st.error(f"{name} could not be read: {type(e).__name__}: {str(e)[:300]}")
        return default


def amt(x) -> str:
    return "-" if x is None or pd.isna(x) else f"{float(x):,.2f}"


def pct(x) -> str:
    return "-" if x is None or pd.isna(x) else f"{100 * float(x):.1f}%"


def highlight(df: pd.DataFrame):
    """Rows with an amount over the matching tolerance, highlighted."""
    if "amount_mismatch" not in df or df.empty:
        return df
    flags = df["amount_mismatch"].fillna(False).astype(bool).tolist()
    return df.style.apply(lambda r: [MISMATCH_STYLE if flags[r.name] else "" for _ in r], axis=1)


def table(df, **kw) -> None:
    if df is None or (isinstance(df, pd.DataFrame) and df.empty):
        st.caption("No rows.")
        return
    st.dataframe(df, hide_index=True, **kw)


def model_text(rt: dict) -> str:
    if rt.get("unavailable") or "model_version" not in rt:
        return scorer_client.UNAVAILABLE
    return (f"{rt.get('model', 'subledger-match')} registry v{rt.get('registry_version', '?')} "
            f"(model version {rt.get('model_version')}, scoring as of {rt.get('as_of', '?')})")


def bucket_key(b) -> float:
    try:
        return float(str(b).split("-")[0].rstrip("+"))
    except ValueError:
        return 1e9


# --- pages ---------------------------------------------------------------------------------------------

def page_overview(a: date) -> None:
    cr = safe("close_rate", a, default={})
    bands = safe("model_bands", a, default=pd.DataFrame(columns=["band", "status", "n"]))
    summ = safe("queue_summary", a, default=pd.DataFrame(columns=["status", "file", "ageing_bucket", "n", "amount",
                                                                  "suspense_amount", "escalated"]))
    n_band = bands.groupby("band")["n"].sum() if len(bands) else pd.Series(dtype=int)
    by_status = summ.groupby("status").agg(n=("n", "sum"), amount=("amount", "sum")) if len(summ) else None

    def status_n(x):
        return int(by_status.loc[x, "n"]) if by_status is not None and x in by_status.index else 0

    c = st.columns(4)
    c[0].metric(queries.LEDGER_CLOSED, pct(cr.get("rate")))
    c[0].caption(f"{cr.get('closed', 0):,} of {cr.get('due', 0):,} ledger lines. {queries.LEDGER_CLOSED_DEF}")
    c[1].metric(f"{queries.LEDGER_CLOSED} (amount)", pct(cr.get("rate_amount")))
    c[1].caption(f"{amt(cr.get('closed_amount'))} of {amt(cr.get('due_amount'))}. The same share by amount "
                 "(the settlement side's amounts).")
    c[2].metric("AUTO_MATCH", f"{int(n_band.get('AUTO_MATCH', 0)):,}")
    c[3].metric("SUGGEST (REVIEW_RANKED)", f"{int(n_band.get('SUGGEST', 0)):,}")
    c = st.columns(4)
    c[0].metric("Open breaks", f"{status_n('BREAK'):,}")
    c[1].metric("Pending (inside the settlement window)", f"{status_n('PENDING'):,}")
    c[2].metric(f"Suspense ({SUSPENSE_GL}) items", f"{status_n('SUSPENSE'):,}")
    susp = summ[summ["status"] == "SUSPENSE"]
    c[3].metric(f"Suspense ({SUSPENSE_GL}) amount", amt(susp["suspense_amount"].sum() if len(susp) else 0))
    st.caption(f"{queries.LEDGER_CLOSED} is not {queries.EVAL_CLOSED} (Model and data health page). AUTO_MATCH and "
               "SUGGEST are the model's bands for the remaining breaks.")
    if len(bands):
        b = bands.assign(meaning=[queries.band_label(x, y) for x, y in zip(bands["band"], bands["status"])])
        table(b[["band", "status", "meaning", "n"]])

    brk = summ[summ["status"] == "BREAK"]
    st.subheader("Open breaks by settlement file and ageing bucket")
    if len(brk):
        piv = brk.pivot_table(index="file", columns="ageing_bucket", values="n", aggfunc="sum", fill_value=0)
        piv = piv[sorted(piv.columns, key=bucket_key)]
        piv["total"] = piv.sum(axis=1)
        piv["amount"] = brk.groupby("file")["amount"].sum().reindex(piv.index).map(amt)
        st.dataframe(piv)
        by_bucket = brk.groupby("ageing_bucket")["n"].sum()
        st.bar_chart(by_bucket.reindex(sorted(by_bucket.index, key=bucket_key)))
    else:
        st.caption("No open breaks.")

    st.subheader(f"Suspense ({SUSPENSE_GL}) ageing")
    if len(susp):
        g = susp.groupby("ageing_bucket").agg(items=("n", "sum"), amount=("suspense_amount", "sum"),
                                              escalated=("escalated", "sum"))
        g = g.reindex(sorted(g.index, key=bucket_key))
        g["amount"] = g["amount"].map(amt)
        st.dataframe(g)
        st.caption("Days since the item was transferred to suspense.")
    else:
        st.caption("Nothing in suspense.")

    st.subheader(f"Trend over the last {queries.TREND_DAYS} days")
    tr = safe("trend", a, default=pd.DataFrame())
    if tr is not None and len(tr):
        t = tr.set_index(pd.to_datetime(tr["as_of"]))
        st.line_chart(t[["open_breaks", "suspense", "auto_match", "suggest"]])
        st.line_chart(t[["rules_close_rate"]].rename(columns={"rules_close_rate": queries.LEDGER_CLOSED}))
        show = tr[["as_of", "rules_close_rate", "open_breaks", "suspense", "auto_match", "suggest"]].copy()
        show["rules_close_rate"] = show["rules_close_rate"].map(pct)
        table(show.rename(columns={"rules_close_rate": queries.LEDGER_CLOSED}))
        st.caption(f"{queries.LEDGER_CLOSED}: {queries.LEDGER_CLOSED_DEF}")
        st.caption("The recon snapshots keep the last daily as_of dates and the month-ends (R22), so the series "
                   "has one point per retained as_of.")


def candidates(a: date, item_id: str, side: str) -> None:
    """The break's top candidates: scored by subledger-scorer, else the pipeline's pairs from gold."""
    ans = ask("match", item_id, side, 5)
    if "candidates" in ans:
        if ans.get("as_of") and ans["as_of"] != str(a):
            st.caption(f"The scorer serves as_of {ans['as_of']}; its candidates are from that day's queue.")
        df = pd.DataFrame(ans["candidates"])
        if df.empty:
            st.caption("No candidates.")
            return
        df.insert(0, "meaning", df["decision"].map(queries.DECISION_LABEL).fillna(df["decision"]))
        st.dataframe(highlight(df), hide_index=True)
        st.caption(f"Match threshold {ans.get('threshold')}, suggest threshold {ans.get('suggest_threshold')}, "
                   f"model version {ans.get('model_version')}. REVIEW_RANKED candidates are a ranked list for "
                   "review: the cockpit has no approval action.")
        return
    if ans.get("unavailable"):
        st.warning(f"{scorer_client.UNAVAILABLE}: the candidates below are the pipeline's pairs from "
                   "match_scoring_set, without scores.")
    else:
        st.info(f"Scorer: {ans.get('error', 'no answer')}. The pipeline's pairs from match_scoring_set:")
    g = safe("gold_candidates", a, item_id, side, default=pd.DataFrame())
    if g is not None and len(g):
        st.dataframe(highlight(g), hide_index=True)
    else:
        st.caption("No candidate pairs in match_scoring_set.")


def open_detail(item_id: str, side: str) -> None:
    st.session_state["detail_item"] = item_id
    st.session_state["detail_side"] = side
    st.session_state["page"] = "Break detail"


def page_queue(a: date) -> None:
    summ = safe("queue_summary", a, default=pd.DataFrame(columns=["status", "ageing_bucket"]))
    c = st.columns(6)
    status = c[0].selectbox("Status", ("BREAK", "SUSPENSE"), key="q_status")
    file = c[1].selectbox("Settlement file", ("All", *queries.FILES), key="q_file")
    actions = safe("triage_actions", a, default=[]) or []
    tri = c[2].selectbox("Triage action", ("All", *actions), key="q_triage")
    buckets = sorted(summ.loc[summ["status"] == status, "ageing_bucket"].dropna().unique(), key=bucket_key)
    bucket = c[3].selectbox("Ageing bucket", ("All", *buckets), key="q_bucket")
    band = c[4].selectbox("Amount band", ("All", *queries.AMOUNT_BANDS), key="q_band")
    page = int(c[5].number_input("Page", min_value=1, value=1, step=1, key="q_page")) - 1
    res = safe("queue", a, status, None if file == "All" else file, None if tri == "All" else tri,
               None if bucket == "All" else bucket, None if band == "All" else band, page)
    if res is None:
        return
    df, n = res
    pages = max(1, -(-n // queries.PAGE_ROWS))
    st.caption(f"{n:,} items match; page {page + 1} of {pages:,}, oldest first, {queries.PAGE_ROWS} per page.")
    cols = ["item_id", "item_side", "file", "gl_code", "ext_ref", "amount", "txn_date", "opened_on", "age_days",
            "ageing_bucket", "predicted_type", "triage_action", "model", "score", "amount_diff", "amount_mismatch"]
    if status == "SUSPENSE":
        cols[cols.index("ageing_bucket") + 1:cols.index("ageing_bucket") + 1] = ["suspense_amount", "escalated_on"]
    view = df[cols].reset_index(drop=True)
    if view.empty:
        st.caption("No items.")
        return
    st.dataframe(highlight(view), hide_index=True)
    st.caption("Model: auto-closed = AUTO_MATCH, matched; auto-match, adjustment awaiting approval = AUTO_MATCH "
               "with an amount difference (R25); REVIEW_RANKED = a SUGGEST pair, ranked for review, with no "
               "approval in this cockpit. Highlighted rows carry an amount mismatch over the tolerance.")

    st.subheader("Top candidates")
    keys = [f"{i} | {s}" for i, s in zip(view["item_id"], view["item_side"])]
    pick = st.selectbox("Break", keys, key="q_pick")
    item_id, side = pick.split(" | ")
    candidates(a, item_id, side)
    st.button("Open break detail", on_click=open_detail, args=(item_id, side), key="q_open")


def page_detail(a: date) -> None:
    if "detail_item" not in st.session_state:
        res = safe("queue", a, "BREAK", None, None, None, None, 0)
        if res is not None and len(res[0]):
            st.session_state["detail_item"] = str(res[0]["item_id"].iloc[0])
            st.session_state["detail_side"] = str(res[0]["item_side"].iloc[0])
    c = st.columns([3, 1])
    item_id = c[0].text_input("Item id", key="detail_item").strip()
    side = c[1].selectbox("Side", ("LEDGER", "SETTLEMENT"), key="detail_side")
    if not item_id:
        st.info("Enter an item id from the break queue.")
        return
    det = safe("break_detail", a, item_id, side, default=None)
    if det is None:
        return
    if det["item"].empty:
        st.info(f"{item_id} ({side}) is not in the break queue as of {a}.")
        return
    item = det["item"].iloc[0]
    st.markdown(f"**{item['status']}** on GL {item['gl_code']} ({queries.FILE_OF.get(item['gl_code'], '-')}), "
                f"amount {amt(item['amount'])}, {int(item['age_days'])} days old ({item['ageing_bucket'] or '-'}), "
                f"opened {item['opened_on']}")
    table(det["item"])
    st.subheader("Ledger side (journal line)")
    table(det["ledger"])
    st.subheader("Settlement side (settlement line)")
    table(det["settlement"])
    st.subheader("Candidates")
    candidates(a, item_id, side)
    st.subheader("Model decision (model_match)")
    table(det["model"])
    st.subheader("Triage")
    tri = det["triage"]
    if len(tri):
        action = str(tri["triage_action"].iloc[0])
        st.markdown(f"Label **{action}**. Suggested action: {triage.SUGGESTION.get(action, '-')}")
        table(tri)
    else:
        st.caption("Not triaged yet (a break is triaged after "
                   f"{config.settings()['triage']['after_days']} days).")
    cl = ask("classify_break", item_id, side)
    if cl.get("unavailable"):
        st.caption(f"{scorer_client.UNAVAILABLE}: the triage label above is the pipeline's (break_triage).")
    elif "triage_action" in cl:
        st.caption(f"Scorer (as of {cl.get('runtime', {}).get('as_of', '?')}): {cl['triage_action']}, "
                   f"{cl.get('suggested_action', '')}")
    elif cl.get("error"):
        st.caption(f"Scorer: {cl['error']}")
    st.subheader("Ops resolution history")
    table(det["ops"])


def page_trial_balance(a: date) -> None:
    nz = safe("net_zero", a, default=pd.DataFrame())
    if nz is not None and len(nz):
        bad = nz[(nz["closing_net"].abs() > 0.005) | (nz["day_net"].abs() > 0.005)]
        if bad.empty:
            st.success(f"✓ Nets to zero on {a}: all {len(nz):,} branches (closing balances, and the day's debits "
                       "less credits).")
        else:
            st.error(f"{len(bad):,} of {len(nz):,} branches do not net to zero on {a}.")
            table(bad)
    c = st.columns([2, 1, 1])
    dims = tuple(c[0].multiselect("Group by", tuple(queries.TB_DIMS), default=["GL"], key="tb_dims")) or ("GL",)
    branches = sorted(nz["branch_code"].dropna().astype(str)) if nz is not None and len(nz) else []
    branch = c[1].selectbox("Branch", ("All", *branches), key="tb_branch")
    tb = safe("trial_balance", a, dims, None if branch == "All" else branch, None, default=pd.DataFrame())
    names = safe("gl_names", default=pd.DataFrame(columns=["gl_code", "gl_name", "gl_type"]))
    if tb is not None and len(tb):
        if "gl_code" in tb and len(names):
            tb = tb.merge(names[["gl_code", "gl_name", "gl_type"]], on="gl_code", how="left")
        c[2].metric("Debits = credits", "yes" if abs(tb["dr_total"].sum() - tb["cr_total"].sum()) < 0.005 else "no")
        st.caption(f"Debits {amt(tb['dr_total'].sum())}, credits {amt(tb['cr_total'].sum())}, closing balances net "
                   f"{amt(tb['closing_balance'].sum())}. Balances are signed debit positive.")
        table(tb)

    st.subheader("Drill down: journal lines, then the source event")
    if names is not None and len(names):
        gls = sorted(names["gl_code"].astype(str))
    else:
        gls = sorted(tb["gl_code"].astype(str)) if tb is not None and "gl_code" in tb else []
    if not gls:
        return
    c = st.columns(4)
    gl = c[0].selectbox("GL", gls, key="tb_gl")
    jbranch = c[1].selectbox("Branch ", ("All", *branches), key="tb_jbranch")
    product = c[2].text_input("Product", key="tb_product").strip()
    jpage = int(c[3].number_input("Page", min_value=1, value=1, step=1, key="tb_jpage")) - 1
    jl = safe("journal_lines", a, gl, None if jbranch == "All" else jbranch, product or None, jpage,
              default=pd.DataFrame())
    if jl is None or jl.empty:
        st.caption(f"No journal lines on GL {gl} posted on {a}.")
        return
    st.caption(f"The day's journal lines on GL {gl}, {queries.JOURNAL_ROWS} per page.")
    table(jl)
    keys = [f"{j} / {n}" for j, n in zip(jl["journal_id"], jl["line_no"])]
    pick = st.selectbox("Journal line", keys, key="tb_line")
    row = jl.iloc[keys.index(pick)]
    st.markdown(f"Source: **{row['source_kind']}** {row['source_id']}")
    vd = row["value_date"] if row["value_date"] is not None and not pd.isna(row["value_date"]) else a
    ev = safe("source_event", str(row["source_kind"]), str(row["source_id"]), pd.Timestamp(vd).date(),
              default=pd.DataFrame())
    table(ev)


def page_explainer(a: date) -> None:
    samples = safe("sample_accounts", a, default=[]) or []
    if "ex_account" not in st.session_state and samples:
        st.session_state["ex_account"] = samples[0]
    c = st.columns([3, 1])
    account = c[0].text_input("Account id", key="ex_account").strip()
    day = c[1].date_input("Date", value=a, key="ex_date")
    if not account:
        st.info("Enter an account id.")
        return
    gold = safe("account_day", account, day, default=pd.DataFrame())
    ans = ask("explain_balance", account, str(day))
    if ans.get("unavailable"):
        st.warning(f"{scorer_client.UNAVAILABLE}: the balance below is the pipeline's (account_balance_daily), "
                   "without the line-by-line explanation.")
        table(gold)
        return
    if "ties" not in ans:
        st.info(f"Scorer: {ans.get('error', 'no answer')}")
        table(gold)
        return
    if ans["ties"]:
        st.success(f"✓ Ties: opening {amt(ans['opening_balance'])} + credits less debits "
                   f"{amt(ans['movement_cr_minus_dr'])} = closing {amt(ans['closing_balance'])}")
    else:
        st.error(f"Does not tie: opening {amt(ans['opening_balance'])} + movement {amt(ans['movement_cr_minus_dr'])} "
                 f"is not the closing {amt(ans['closing_balance'])}")
    c = st.columns(3)
    c[0].metric("Opening balance", amt(ans["opening_balance"]))
    c[1].metric("Credits less debits", amt(ans["movement_cr_minus_dr"]))
    c[2].metric("Closing balance", amt(ans["closing_balance"]))

    def lines(rows):
        df = pd.DataFrame(rows)
        if "source" in df:
            df["source"] = [json.dumps(x, default=str)[:300] if x else "" for x in df["source"]]
        return df

    st.subheader("Journal lines, each with its source event")
    table(lines(ans.get("journal_lines", [])))
    st.subheader("Ops adjustments")
    table(lines(ans.get("ops_adjustments", [])))
    st.subheader("Account balance (account_balance_daily)")
    table(gold)


def page_health(a: date, dq: dict, rt: dict) -> None:
    runs = safe("model_runs", a, default=pd.DataFrame())
    ch = queries.champion(runs) if runs is not None else {}
    st.subheader("Champion and gate KPIs (subl_model_run)")
    if ch:
        c = st.columns(4)
        c[0].metric("Champion version", ch.get("champion_version") or ch.get("model_version"))
        c[1].metric("Gate", "passed" if ch.get("gate_passed") else "failed")
        c[2].metric("Auto-match precision", pct(ch.get("auto_match_precision")))
        c[3].metric("Precision lower bound (Wilson)", pct(ch.get("model_precision_wilson_lb")))
        c = st.columns(4)
        c[0].metric("Combined precision", pct(ch.get("combined_precision")))
        c[1].metric("Automation share", pct(ch.get("automation_share")))
        c[2].metric("SUGGEST precision", pct(ch.get("suggest_precision")))
        c[3].metric("Candidate coverage", pct(ch.get("candidate_coverage")))
        st.caption(f"Run {ch.get('run_id')} on {ch.get('run_date')}; gate: {str(ch.get('gate_detail') or '')[:400]}")
        c = st.columns(4)
        c[0].metric(queries.EVAL_CLOSED, "see the KPI report")
        st.caption(f"{queries.EVAL_CLOSED}: {queries.EVAL_CLOSED_DEF} It is not stored in a gold table, so the "
                   f"cockpit cannot show its value. It is not {queries.LEDGER_CLOSED} (Overview).")
        table(runs.drop(columns=["kpis_json", "gate_detail"], errors="ignore"))
    else:
        st.caption("No model runs recorded in the last 60 days.")
    st.subheader("Nightly stages")
    table(safe("stage_status", a, default=pd.DataFrame()))
    st.caption("Inferred from each stage's output rows for the as_of; the Airflow run itself is in CDE.")
    st.subheader("Data quality")
    st.markdown(f"Run {dq.get('run_id') or '-'}: {dq['text']}")
    table(safe("dq_results", a, default=pd.DataFrame()))
    st.subheader("Job errors")
    table(safe("job_errors", a, default=pd.DataFrame()))
    st.subheader("Serving endpoint (runtime block)")
    if rt.get("unavailable"):
        st.warning(rt.get("error", scorer_client.UNAVAILABLE))
    else:
        st.json(rt)


# --- layout --------------------------------------------------------------------------------------------

def _all(v):
    return None if v in (None, "", "All") else v


def prefetch(page: str, a: date) -> list[tuple]:
    """The page's reads for its current widget values, so they run side by side before the page draws."""
    ss = st.session_state
    if page == "Overview":
        return [("close_rate", a), ("model_bands", a), ("queue_summary", a), ("trend", a)]
    if page == "Break queue":
        return [("queue_summary", a), ("triage_actions", a),
                ("queue", a, ss.get("q_status", "BREAK"), _all(ss.get("q_file")), _all(ss.get("q_triage")),
                 _all(ss.get("q_bucket")), _all(ss.get("q_band")), int(ss.get("q_page", 1)) - 1)]
    if page == "Break detail":
        calls = [("queue", a, "BREAK", None, None, None, None, 0)]
        if ss.get("detail_item"):
            calls.append(("break_detail", a, ss["detail_item"].strip(), ss.get("detail_side", "LEDGER")))
        return calls
    if page == "Trial balance":
        calls = [("net_zero", a), ("gl_names",),
                 ("trial_balance", a, tuple(ss.get("tb_dims") or ("GL",)), _all(ss.get("tb_branch")), None)]
        if ss.get("tb_gl"):
            calls.append(("journal_lines", a, ss["tb_gl"], _all(ss.get("tb_jbranch")),
                          _all((ss.get("tb_product") or "").strip()), int(ss.get("tb_jpage", 1)) - 1))
        return calls
    if page == "Account explainer":
        calls = [("sample_accounts", a)]
        acct, day = (ss.get("ex_account") or "").strip(), ss.get("ex_date", a)
        if acct:
            calls += [("account_day", acct, day), ("scorer:explain_balance", acct, str(day))]
        return calls
    return [("model_runs", a), ("stage_status", a), ("dq_results", a), ("job_errors", a)]


def main() -> None:
    st.set_page_config(page_title="Sub-ledger Reconciliation Cockpit", layout="wide")
    st.sidebar.title("Sub-ledger cockpit")
    try:
        default, latest, dates, _ = fetch(("default_as_of",), ("latest_as_of",),
                                          ("as_of_dates", date.today() + timedelta(days=1)), ("scorer:runtime",))
    except BackendError as e:
        st.error(str(e))
        st.stop()
    for v in (default, latest):
        if isinstance(v, Exception):
            st.error(f"CDW Impala could not be read: {type(v).__name__}: {str(v)[:300]}")
            st.caption(FOOTER)
            st.stop()
    if latest is None:
        st.info("No sub-ledger run has been pinned yet.")
        st.stop()
    dates = [] if isinstance(dates, Exception) else dates
    dates = sorted({*dates, *(x for x in (default, latest) if x)}, reverse=True)
    a = st.sidebar.selectbox("As of", dates, index=dates.index(default) if default in dates else 0, key="as_of")
    st.sidebar.caption("Defaults to the latest as_of whose run passed every blocking dq check.")
    page = st.sidebar.radio("Page", PAGES, key="page")
    st.sidebar.divider()
    st.sidebar.caption(FOOTER)

    fetch(("dq_status", a), *prefetch(page, a))
    dq = safe("dq_status", a, default={"text": "dq status could not be read", "run_id": None})
    rt = ask("runtime")
    st.title("Sub-ledger Reconciliation Cockpit")
    st.markdown(f"**As of** {a} &nbsp;|&nbsp; **DQ** {dq['text']} &nbsp;|&nbsp; **Serving model** {model_text(rt)}")
    st.header(page)
    if page == "Overview":
        page_overview(a)
    elif page == "Break queue":
        page_queue(a)
    elif page == "Break detail":
        page_detail(a)
    elif page == "Trial balance":
        page_trial_balance(a)
    elif page == "Account explainer":
        page_explainer(a)
    else:
        page_health(a, dq, rt)
    st.divider()
    st.caption(FOOTER)


main()
