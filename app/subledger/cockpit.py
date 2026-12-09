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

from app.subledger import memory, queries, scorer_client  # noqa: E402
from subledger import config, triage  # noqa: E402
SUSPENSE_GL = queries.SUSPENSE_GL

PAGES = ("Overview", "Break queue", "Break detail", "Trial balance", "Account explainer", "Geography",
         "Data sources and lineage", "Model and data health")
QUEUE_VIEWS = (f"Aged 0-{queries.RECENT_DAYS} days with candidates, newest first", "All, oldest first")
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


def mb(n: int | None) -> str:
    return "-" if n is None else f"{n / 2**20:,.0f} MB"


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
    """The serving champion as the CAI Registry names it, e.g. "subledger-match v2"."""
    if rt.get("unavailable") or "registry_version" not in rt:
        return scorer_client.UNAVAILABLE
    return f"{rt.get('model', 'subledger-match')} v{rt['registry_version']}"


def model_detail(rt: dict) -> str:
    if rt.get("unavailable") or "registry_version" not in rt:
        return rt.get("error", scorer_client.UNAVAILABLE)
    return (f"{model_text(rt)} (CAI Registry), in-project MLflow model version {rt.get('model_version')}, "
            f"MLflow run {rt.get('local_run_id', '-')}, scoring as of {rt.get('as_of', '?')}; "
            f"numpy {rt.get('numpy', '-')}, scikit-learn {rt.get('scikit_learn', '-')}, "
            f"Python {rt.get('python', '-')}")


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
    recent = st.radio("View", QUEUE_VIEWS, horizontal=True, key="q_view") == QUEUE_VIEWS[0]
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
               None if bucket == "All" else bucket, None if band == "All" else band, page, recent)
    if res is None:
        return
    df, n = res
    pages = max(1, -(-n // queries.PAGE_ROWS))
    st.caption(f"{n:,} items match; page {page + 1} of {pages:,}, {'newest' if recent else 'oldest'} first, "
               f"{queries.PAGE_ROWS} per page.")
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


TILE_URL = "https://basemaps.cartocdn.com/gl/positron-gl-style/style.json"
BASE_TILES, BASE_NONE = "Map tiles", "No base map (lat/lon axes)"
FILE_NAMES = {"npci_upi": "UPI", "card_network": "Card", "atm_switch": "ATM / NFS", "bbps": "BBPS",
              "neft_inward": "NEFT"}


@st.cache_resource(show_spinner=False)
def _tile_probe() -> dict:
    return {}


def tiles_reachable() -> bool:
    """Whether the base-map tile server answers from here (SUBL_COCKPIT_TILES=on/off overrides; probed every
    10 minutes). The tiles load in the viewer's browser, so the page offers both views either way."""
    mode = os.environ.get("SUBL_COCKPIT_TILES", "auto").lower()
    if mode in ("on", "off"):
        return mode == "on"
    box = _tile_probe()
    if "ok" not in box or time.time() - box["at"] > 600:
        try:
            import requests
            ok = requests.get(TILE_URL, timeout=3).status_code < 400
        except Exception:
            ok = False
        box.update(ok=ok, at=time.time())
    return box["ok"]


def _colour(values: pd.Series) -> list[list[int]]:
    """Amounts as colours from amber (smallest) to dark red (largest), by rank."""
    if values.empty:
        return []
    f = values.rank(pct=True).fillna(0).to_numpy()
    return [[int(255 - 115 * x), int(190 * (1 - x)), 0, 190] for x in f]


def point_map(layers: list[dict], base: str, geo: pd.DataFrame) -> None:
    """Bubbles on a tiled map (pydeck), or on lat/lon axes with state labels (Altair, no network).
    Each layer: data (lat, lon, size column, colour column or fixed colour), label, tooltip fields."""
    if base == BASE_TILES:
        import pydeck as pdk
        decks = []
        for ly in layers:
            df = ly["data"].copy()
            if df.empty:
                continue
            top = float(df[ly["size"]].max()) or 1.0
            df["radius"] = (df[ly["size"]] / top) ** 0.5 * ly.get("max_radius", 60000)
            df["colour"] = _colour(df[ly["colour"]]) if ly.get("colour") else [ly["fixed"]] * len(df)
            decks.append(pdk.Layer("ScatterplotLayer", df, get_position=["lon", "lat"], get_radius="radius",
                                   get_fill_color="colour", pickable=True, stroked=True, get_line_color=[60, 60, 60],
                                   line_width_min_pixels=1, opacity=0.8))
        tip = {"html": "<b>{city}</b>, {state}<br/>" + "<br/>".join(f"{c}: {{{c}}}" for c in layers[0]["tooltip"])}
        st.pydeck_chart(pdk.Deck(layers=decks, map_provider="carto", map_style="light", tooltip=tip,
                                 initial_view_state=pdk.ViewState(latitude=22.5, longitude=79.0, zoom=3.6)))
        return
    import altair as alt
    states = geo.groupby("state").agg(lat=("lat", "mean"), lon=("lon", "mean")).reset_index() if len(geo) else geo
    x = alt.X("lon:Q", title="longitude", scale=alt.Scale(domain=[67, 98]))
    y = alt.Y("lat:Q", title="latitude", scale=alt.Scale(domain=[7, 36]))
    charts = [alt.Chart(states).mark_text(color="#888", fontSize=10).encode(x=x, y=y, text="state:N")]
    for ly in layers:
        df = ly["data"]
        if df.empty:
            continue
        enc = {"x": x, "y": y, "size": alt.Size(f"{ly['size']}:Q", title=ly["label"]),
               "tooltip": ["city:N", "state:N", *[f"{c}:Q" for c in ly["tooltip"]]]}
        if ly.get("colour"):
            enc["color"] = alt.Color(f"{ly['colour']}:Q", scale=alt.Scale(scheme="orangered"), title="amount")
            mark = alt.Chart(df).mark_circle(opacity=0.75, stroke="#444", strokeWidth=0.5)
        else:
            r, g, b, _ = ly["fixed"]
            mark = alt.Chart(df).mark_circle(opacity=0.5, color=f"rgb({r},{g},{b})")
        charts.append(mark.encode(**enc))
    st.altair_chart(alt.layer(*charts).resolve_scale(size="independent").properties(height=560), width="stretch")


def page_geography(a: date) -> None:
    geo = safe("geo_ref", default=pd.DataFrame(columns=["pincode", "city", "state", "city_tier", "lat", "lon",
                                                         "city_code"]))
    br = safe("geo_breaks", a, default=None)
    if br is None or geo is None:
        return
    c = st.columns([1, 1, 2])
    files = c[0].selectbox("Settlement file", ("All", *queries.FILES), key="geo_file",
                           format_func=lambda f: FILE_NAMES.get(f, f))
    buckets = sorted(br["ageing_bucket"].dropna().unique(), key=bucket_key)
    bucket = c[1].selectbox("Ageing bucket", ("All", *buckets), key="geo_bucket")
    reach = tiles_reachable()
    base = c[2].radio("Base map", (BASE_TILES, BASE_NONE), index=0 if reach else 1, key="geo_base",
                      horizontal=True)
    st.caption(f"Map tiles load in your browser from basemaps.cartocdn.com (this server "
               f"{'reaches' if reach else 'does not reach'} it). Without them, the points are drawn on latitude and "
               "longitude axes with state labels.")
    f = br
    if files != "All":
        f = f[f["file"] == files]
    if bucket != "All":
        f = f[f["ageing_bucket"] == bucket]
    loc = queries.locate(f, geo)
    city = queries.by_city(loc, geo)
    how = loc.groupby("located_by")["n"].sum()
    k = st.columns(4)
    k[0].metric("Open breaks", f"{int(loc['n'].sum()):,}")
    k[1].metric("Located", f"{int(loc.loc[loc['city_code'].notna(), 'n'].sum()):,}")
    k[2].metric("Settlement side (no location)", f"{int(loc.loc[loc['item_side'] == 'SETTLEMENT', 'n'].sum()):,}")
    k[3].metric("Ledger side, not located", f"{int(loc.loc[(loc['item_side'] == 'LEDGER') & loc['city_code'].isna(), 'n'].sum()):,}")
    st.caption("A ledger break is placed at its ATM's city (ATM events and generated ATM legs), else the Spend event's "
               "city, else the posting branch's city; head-office lines and settlement lines carry no location. "
               f"Located by: {', '.join(f'{k_} {int(v):,}' for k_, v in how.items()) or '-'}.")
    st.subheader("Open breaks by city")
    point_map([{"data": city, "size": "breaks", "colour": "amount", "label": "open breaks",
                "tooltip": ["breaks", "amount"]}], base, geo)
    st.caption("Bubble size: open breaks; colour: their amount.")
    show = city[["city", "state", "city_tier", "breaks", "amount"]].rename(columns={"city_tier": "tier"})
    table(show.assign(amount=show["amount"].map(amt)))

    st.subheader("ATM cash (GL 1300) by ATM city, with ATM / NFS breaks")
    cash = safe("atm_cash", a, default=pd.DataFrame(columns=["atm_id", "cash"]))
    atms = safe("atm_ref", default=pd.DataFrame(columns=["atm_id", "pincode", "city", "state", "city_tier"]))
    pin = dict(zip(geo["pincode"], geo["city_code"]))
    held = cash.merge(atms[["atm_id", "pincode"]], on="atm_id", how="left")
    held["city_code"] = held["pincode"].map(pin)
    per = held.dropna(subset=["city_code"]).groupby("city_code").agg(atms=("atm_id", "nunique"),
                                                                     cash=("cash", "sum")).reset_index()
    per = queries.cities(geo).merge(per, on="city_code", how="inner")
    atm_br = queries.locate(br[(br["gl_code"] == "2330") & ((br["ageing_bucket"] == bucket) if bucket != "All"
                                                             else True)], geo)
    atm_city = queries.by_city(atm_br, geo)
    merged = per.merge(atm_city[["city_code", "breaks", "amount"]], on="city_code", how="outer")
    merged = merged.merge(queries.cities(geo), on="city_code", how="left", suffixes=("", "_c"))
    for col in ("city", "state", "city_tier", "lat", "lon"):
        merged[col] = merged[col].fillna(merged[f"{col}_c"])
    merged = merged[["city", "state", "city_tier", "lat", "lon", "atms", "cash", "breaks", "amount"]]
    merged[["atms", "cash", "breaks", "amount"]] = merged[["atms", "cash", "breaks", "amount"]].fillna(0)
    point_map([{"data": merged[merged["cash"] > 0], "size": "cash", "fixed": [30, 100, 200, 120],
                "label": "ATM cash", "tooltip": ["atms", "cash", "breaks"], "max_radius": 70000},
               {"data": merged[merged["breaks"] > 0], "size": "breaks", "fixed": [200, 30, 30, 200],
                "label": "ATM / NFS breaks", "tooltip": ["breaks", "amount"], "max_radius": 35000}], base, geo)
    st.caption(f"Blue: ATM cash held at the day's close ({amt(cash['cash'].sum())} in {len(cash):,} ATMs, "
               f"{int(held['city_code'].isna().sum()):,} without a known city). Red: open ATM / NFS breaks (GL 2330).")
    show = merged.sort_values("cash", ascending=False)[["city", "state", "city_tier", "atms", "cash", "breaks",
                                                        "amount"]].rename(columns={"city_tier": "tier"})
    table(show.assign(cash=show["cash"].map(amt), amount=show["amount"].map(amt),
                      atms=show["atms"].astype(int), breaks=show["breaks"].astype(int)))


def _layer(db: str) -> str:
    pre = config.settings()["databases"]["prefix"]
    rest = db.removeprefix(pre).strip("_")
    return {"silver": "Spend silver", "bronze": "Spend bronze", "ref": "Spend ref"}.get(
        rest, rest.replace("subl_", "sub-ledger "))


def lineage_dot(sources: pd.DataFrame, rt: dict) -> str:
    """Spend sources -> sub-ledger CDE stages -> gold tables -> CAI jobs and model -> scorer -> this app."""
    def node(n, label, shape="box", fill="#ffffff"):
        return f'"{n}" [label="{label}", shape={shape}, style="filled,rounded", fillcolor="{fill}"];'

    srcs = [str(x) for x in sources["source_table"]] if sources is not None and len(sources) else []
    cde = ["check-pins", "generate-legs", "generate-settlement", "generate-ops-actions", "build-journal",
           "build-balances", "gl-rollup", "reconcile", "match-candidates", "build-training-set", "dq-check"]
    gold = ["trial_balance_daily", "break_queue", "recon_match", "match_scoring_set", "dq_results",
            "model_match", "break_triage", "subl_model_run"]
    model = model_text(rt) if not rt.get("unavailable") else "subledger-match"
    out = ["digraph lineage {", 'rankdir=LR; node [fontsize=10, fontname="Helvetica"]; edge [color="#777"];',
           'subgraph cluster_spend { label="Spend (CDE, Iceberg; pinned snapshots)"; color="#bbb";',
           *[node(sname, f"{config.table(sname).split('.')[0].removeprefix('rsingh_spend_anl_')}.\\n"
                  f"{config.table(sname).split('.')[1]}", fill="#eef5ff") for sname in srcs], "}",
           'subgraph cluster_cde { label="Sub-ledger CDE stages (Airflow subledger_pipeline)"; color="#bbb";',
           *[node(f"cde_{x}", x, fill="#fff6e6") for x in cde], "}",
           'subgraph cluster_gold { label="Sub-ledger gold and ref (Iceberg)"; color="#bbb";',
           *[node(f"t_{x}", x, shape="cylinder", fill="#f3f3f3") for x in gold], "}",
           'subgraph cluster_cai { label="CAI"; color="#bbb";',
           node("cai_train", "subl-model-training", fill="#eefaf0"),
           node("cai_eval", "subl-model-evaluation", fill="#eefaf0"),
           node("cai_score", "subl-score-breaks", fill="#eefaf0"),
           node("cai_reg", f"Registry\\n{model}", shape="component", fill="#eefaf0"),
           node("cai_ep", "subledger-scorer\\n(model endpoint)", shape="component", fill="#eefaf0"), "}",
           node("impala", "CDW Impala", shape="ellipse", fill="#ffffff"),
           node("app", "Sub-ledger Reconciliation\\nCockpit (CAI application)", shape="doubleoctagon",
                fill="#fffbe0")]
    out += [f'"{x}" -> "cde_check-pins";' for x in srcs]
    out += [f'"cde_{x}" -> "cde_{y}";' for x, y in zip(cde, cde[1:])]
    out += ['"cde_gl-rollup" -> "t_trial_balance_daily";', '"cde_reconcile" -> "t_break_queue";',
            '"cde_reconcile" -> "t_recon_match";', '"cde_build-training-set" -> "t_match_scoring_set";',
            '"cde_dq-check" -> "t_dq_results";', '"t_match_scoring_set" -> "cai_train";',
            '"t_match_scoring_set" -> "cai_eval";', '"t_match_scoring_set" -> "cai_score";',
            '"cai_train" -> "cai_eval";', '"cai_eval" -> "t_subl_model_run";', '"cai_eval" -> "cai_reg";',
            '"cai_reg" -> "cai_ep";', '"cai_score" -> "t_model_match";', '"cai_score" -> "t_break_triage";',
            *[f'"t_{x}" -> "impala";' for x in gold], '"impala" -> "app";', '"impala" -> "cai_ep" [style=dashed];',
            '"cai_ep" -> "app" [label="match, classify_break,\\nexplain_balance", fontsize=8];', "}"]
    return "\n".join(out)


def page_lineage(a: date, dq: dict, rt: dict) -> None:
    src = safe("pinned_sources", a, default=pd.DataFrame())
    upd = safe("table_updates", default=pd.DataFrame(columns=["name", "snapshot_id", "committed_at"]))
    stages = safe("stage_status", a, default=pd.DataFrame(columns=["stage", "output", "n_rows", "status"]))
    layers = safe("dq_layers", a, default=pd.DataFrame())
    st.markdown(f"Everything below is for as_of **{a}**, run {src['run_id'].iloc[0] if len(src) else '-'}.")
    st.graphviz_chart(lineage_dot(src, rt), width="stretch")

    st.subheader("Sources read for this as_of")
    rows = []
    for x in src.to_dict("records") if len(src) else []:
        t = config.table(x["source_table"])
        rows.append({"layer": _layer(t.split(".")[0]), "type": "Iceberg table", "name": t,
                     "snapshot_id": str(x["snapshot_id"]), "rows": f"{int(x['row_count']):,}",
                     "last_updated": str(x["snapshot_ts"])[:19], "note": "pinned by check-pins"})
    rows_for = dict(zip(stages["output"], stages["n_rows"])) if len(stages) else {}
    snap = {str(n): (s_, c_) for n, s_, c_ in zip(upd["name"], upd["snapshot_id"], upd["committed_at"])}
    for layer, name in queries.SUBL_TABLES:
        s_, c_ = snap.get(name, (None, None))
        n = rows_for.get(name)
        rows.append({"layer": layer, "type": "Iceberg table", "name": config.table(name),
                     "snapshot_id": "-" if s_ is None or pd.isna(s_) else str(int(s_)),
                     "rows": "-" if n is None else f"{int(n):,}",
                     "last_updated": "-" if c_ is None or pd.isna(c_) else str(c_)[:19],
                     "note": "rows for this as_of; current snapshot" if n is not None else "current snapshot"})
    done = dict(zip(stages["stage"], stages["status"])) if len(stages) else {}
    for stage in ("check-pins", "generate-legs", "generate-settlement", "generate-ops-actions", "build-journal",
                  "build-balances", "gl-rollup", "reconcile", "match-candidates", "build-training-set", "dq-check"):
        status = next((v for k_, v in done.items() if k_.split(" (")[0] == stage), "-")
        rows.append({"layer": "sub-ledger CDE", "type": "CDE job", "name": f"rsingh-spend-anl-subl-{stage}",
                     "snapshot_id": "-", "rows": "-", "last_updated": "-", "note": status})
    for job in ("subl-model-training", "subl-model-evaluation", "subl-score-breaks", "subl-deploy-scorer"):
        rows.append({"layer": "CAI", "type": "CAI job", "name": job, "snapshot_id": "-", "rows": "-",
                     "last_updated": "-", "note": ""})
    up = not rt.get("unavailable") and "registry_version" in rt
    rows.append({"layer": "CAI", "type": "model (CAI Registry)", "name": model_text(rt) if up else "subledger-match",
                 "snapshot_id": "-", "rows": "-", "last_updated": "-",
                 "note": f"MLflow model version {rt.get('model_version')}" if up else scorer_client.UNAVAILABLE})
    rows.append({"layer": "CAI", "type": "endpoint", "name": "subledger-scorer", "snapshot_id": "-", "rows": "-",
                 "last_updated": "-", "note": f"serving as_of {rt.get('as_of')}" if up else scorer_client.UNAVAILABLE})
    rows.append({"layer": "CAI", "type": "application", "name": "Sub-ledger Reconciliation Cockpit",
                 "snapshot_id": "-", "rows": "-", "last_updated": "-", "note": "reads CDW Impala only"})
    table(pd.DataFrame(rows))
    if not up:
        st.caption(f"{scorer_client.UNAVAILABLE}: the model and endpoint rows have no runtime block.")
    st.caption("Spend tables: the snapshot the run pinned, its row count and commit time. Sub-ledger tables: the "
               "rows written for this as_of where the table is partitioned by it, and the table's current Iceberg "
               "snapshot.")

    st.subheader("Data quality by layer")
    st.markdown(f"Run {dq.get('run_id') or '-'}: {dq['text']}")
    table(layers)
    st.subheader("Platform services")
    table(pd.DataFrame(queries.SERVICES, columns=["service", "used for"]))
    st.markdown(queries.ANSWER_KEYS)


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
        st.markdown(f"Serving: {model_detail(rt)}")
        st.json(rt)
    st.subheader("App container memory")
    m = memory.container_memory()
    c = st.columns(4)
    c[0].metric("Container memory in use", mb(m["used"]))
    c[1].metric("Container peak", mb(m["peak"]))
    c[2].metric("Container limit", mb(m["limit"]))
    c[3].metric("This process (RSS, peak)", f"{mb(m['rss'])}, {mb(m['rss_peak'])}")
    st.caption(f"Read at each visit from the cgroup {m['cgroup']} files (page cache included) and /proc."
               if m["cgroup"] else "No cgroup memory files here: not running in a Linux container.")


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
                 _all(ss.get("q_bucket")), _all(ss.get("q_band")), int(ss.get("q_page", 1)) - 1,
                 ss.get("q_view", QUEUE_VIEWS[0]) == QUEUE_VIEWS[0])]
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
    if page == "Geography":
        return [("geo_ref",), ("geo_breaks", a), ("atm_cash", a), ("atm_ref",)]
    if page == "Data sources and lineage":
        return [("pinned_sources", a), ("table_updates",), ("stage_status", a), ("dq_layers", a)]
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
    elif page == "Geography":
        page_geography(a)
    elif page == "Data sources and lineage":
        page_lineage(a, dq, rt)
    else:
        page_health(a, dq, rt)
    st.divider()
    st.caption(FOOTER)


main()
