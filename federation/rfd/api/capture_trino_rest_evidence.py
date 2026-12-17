#!/usr/bin/env python3
"""
Evidence for the Trino REST API report: exercises Trino's own HTTP API (client protocol and query resources) with
plain HTTP calls (python requests, no Trino client library), as the manager and as the analyst.

  .venv/bin/python federation/rfd/api/capture_trino_rest_evidence.py
      -> federation/rfd/api/evidence/trino_rest_<ts>.json

Read-only: the only write attempted is a CREATE TABLE in the PoC's own lake schema as the analyst, which Ranger is
expected to refuse (dropped again by the manager if it were ever created). Logins come from .env and are never written
to the evidence; the Authorization header is not recorded.
"""
from __future__ import annotations

import json
import platform
import sys
import time
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path
from urllib.parse import quote

import requests

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
EV = HERE / "evidence"


def env() -> dict:
    out = {}
    for ln in (ROOT / ".env").read_text().splitlines():
        if "=" in ln and not ln.lstrip().startswith("#"):
            k, v = ln.split("=", 1)
            out[k.strip().removeprefix("export ").strip()] = v.strip().strip('"').strip("'")
    return out


E = env()
BASE = f"https://{E['TRINO_HOST']}:{E.get('TRINO_PORT', '443')}"
LOGIN = {"manager": (E["TRINO_USER"], E["TRINO_PASSWORD"]),
         "analyst": (E["FED_ANALYST_USER"], E.get("FED_ANALYST_WORKLOAD_PASSWORD") or E.get("FED_ANALYST_PASSWORD"))}
SCHEMA = "rsingh_spend_anl_fed"
LAKE = f"iceberg.{SCHEMA}"
S = requests.Session()
CASES: list[dict] = []
KEEP_HDR = ("x-trino-", "content-type", "content-encoding", "www-authenticate")


def hdrs_of(r) -> dict:
    return {k: v for k, v in r.headers.items() if k.lower().startswith(KEEP_HDR)}


def abridge(doc: dict, rows: int = 3) -> dict:
    d = dict(doc)
    if isinstance(d.get("data"), list) and len(d["data"]) > rows:
        d["data"] = d["data"][:rows] + [f"... {len(doc['data']) - rows} more rows in this page"]
    if "columns" in d:
        d["columns"] = [{"name": c["name"], "type": c["type"]} for c in d["columns"]]
    if "stats" in d:
        st = d["stats"]
        d["stats"] = {k: st.get(k) for k in ("state", "queued", "scheduled", "nodes", "totalSplits", "completedSplits",
                                              "elapsedTimeMillis", "queuedTimeMillis", "cpuTimeMillis", "processedRows",
                                              "processedBytes", "peakMemoryBytes") if k in st}
    if "error" in d and isinstance(d["error"], dict):
        e = d["error"]
        d["error"] = {k: e.get(k) for k in ("message", "errorCode", "errorName", "errorType", "errorLocation") if k in e}
    return d


def run(case: str, who: str, sql: str, *, user: str | None = None, headers: dict | None = None, follow: bool = True,
        trace: bool = False, cancel_after_running: bool = False, note: str = "", keep_rows: int = 20) -> dict:
    """POST /v1/statement, then GET nextUri until it is absent. Records the whole exchange."""
    h = {"X-Trino-User": user or LOGIN[who][0], "X-Trino-Source": "rest-api-poc", "X-Trino-Catalog": "iceberg",
         "X-Trino-Schema": SCHEMA} | (headers or {})
    t0 = time.time()
    r = S.post(f"{BASE}/v1/statement", data=sql.encode(), headers=h, auth=LOGIN[who], timeout=120)
    rec = {"case": case, "login": who, "login_user": LOGIN[who][0], "x_trino_user": h["X-Trino-User"], "sql": sql,
           "request_headers": h, "note": note, "http_status": r.status_code, "steps": [], "columns": None, "rows": [],
           "row_count": 0, "pages_with_data": 0, "http_calls": 1, "bytes": len(r.content),
           "at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    if r.status_code != 200:
        rec |= {"response_text": r.text[:400], "response_headers": hdrs_of(r), "wall_ms": round((time.time() - t0) * 1000)}
        CASES.append(rec)
        print(f"{len(CASES):>2} {case:<28} {who:<8} HTTP {r.status_code}")
        return rec
    rec["first_response"] = abridge(r.json())
    rec["post_response_headers"] = hdrs_of(r)
    doc = r.json()
    rec["query_id"] = doc.get("id")
    set_hdrs = {}
    while True:
        st = (doc.get("stats") or {}).get("state")
        rec["steps"].append({"state": st, "has_columns": "columns" in doc, "data_rows": len(doc.get("data") or []),
                             "next": bool(doc.get("nextUri"))})
        if trace and len(rec["steps"]) <= 6:
            rec.setdefault("trace", []).append(abridge(doc))
        if "columns" in doc and rec["columns"] is None:
            rec["columns"] = [{"name": c["name"], "type": c["type"]} for c in doc["columns"]]
        if doc.get("data"):
            rec["pages_with_data"] += 1
            rec["row_count"] += len(doc["data"])
            room = keep_rows - len(rec["rows"])
            if room > 0:
                rec["rows"] += doc["data"][:room]
        if "error" in doc:
            rec["error"] = abridge(doc)["error"]
        nxt = doc.get("nextUri")
        if not nxt or not follow:
            break
        if cancel_after_running and st == "RUNNING":
            d = S.delete(nxt, headers={"X-Trino-User": h["X-Trino-User"]}, auth=LOGIN[who], timeout=60)
            rec["cancel"] = {"method": "DELETE", "uri": "<nextUri>", "http_status": d.status_code,
                             "after_ms": round((time.time() - t0) * 1000)}
            rec["http_calls"] += 1
            break
        r = S.get(nxt, headers={"X-Trino-User": h["X-Trino-User"]}, auth=LOGIN[who], timeout=300)
        rec["http_calls"] += 1
        rec["bytes"] += len(r.content)
        for k, v in hdrs_of(r).items():
            if k.lower().startswith(("x-trino-set", "x-trino-added", "x-trino-deallocated", "x-trino-clear")):
                set_hdrs[k] = v
        doc = r.json()
    rec["wall_ms"] = round((time.time() - t0) * 1000)
    rec["final_state"] = (doc.get("stats") or {}).get("state")
    rec["final_stats"] = abridge(doc).get("stats")
    rec["update_type"] = doc.get("updateType")
    rec["session_headers_returned"] = set_hdrs | {k: v for k, v in rec["post_response_headers"].items()
                                                  if k.lower().startswith(("x-trino-set", "x-trino-added", "x-trino-deallocated"))}
    CASES.append(rec)
    print(f"{len(CASES):>2} {case:<28} {who:<8} as {h['X-Trino-User']:<10} {rec['final_state'] or rec.get('error', {}).get('errorName')} "
          f"rows {rec['row_count']} calls {rec['http_calls']} {rec['wall_ms']} ms")
    return rec


def get(case: str, who: str | None, path: str, note: str = "", keep=None) -> dict:
    t0 = time.time()
    r = S.get(BASE + path, auth=LOGIN[who] if who else None,
              headers={"X-Trino-User": LOGIN[who][0]} if who else {}, timeout=60)
    try:
        body = r.json()
    except ValueError:
        body = r.text[:400]
    if keep:
        body = keep(body)
    rec = {"case": case, "login": who, "method": "GET", "path": path, "http_status": r.status_code, "body": body,
           "response_headers": hdrs_of(r), "wall_ms": round((time.time() - t0) * 1000), "note": note,
           "at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
    CASES.append(rec)
    print(f"{len(CASES):>2} {case:<28} {str(who):<8} GET {path[:50]} -> {r.status_code}")
    return rec


def query_summary(q: dict) -> dict:
    s = q.get("session", {})
    st = q.get("queryStats", {})
    return {"queryId": q.get("queryId"), "state": q.get("state"), "user": s.get("user"), "source": s.get("source"),
            "clientTags": s.get("clientTags"), "clientInfo": s.get("clientInfo"),
            "systemProperties": s.get("systemProperties"), "errorCode": (q.get("errorCode") or {}).get("name"),
            "elapsedTime": st.get("elapsedTime"), "totalCpuTime": st.get("totalCpuTime"),
            "query": (q.get("query") or "")[:200]}


def main() -> int:
    EV.mkdir(exist_ok=True)
    started = datetime.now(timezone.utc)
    # warm-up (workers may be scaled to zero)
    t0 = time.time()
    run("warm-up", "manager", "SELECT 1")
    warm_ms = round((time.time() - t0) * 1000)
    CASES.clear()

    # A server
    get("server info", None, "/v1/info", "no login")
    get("server state", None, "/v1/info/state", "no login")
    # B protocol walk-through
    run("protocol trace", "manager", "SELECT current_user AS who, current_catalog AS catalog, current_schema AS schema, now() AS at",
        trace=True)
    # C discovery as the analyst
    run("discover catalogs", "analyst", "SHOW CATALOGS")
    run("discover tables", "analyst", f"SHOW TABLES FROM {LAKE} LIKE 'v\\_%' ESCAPE '\\'")
    run("discover columns", "analyst", f"SELECT column_name, data_type FROM iceberg.information_schema.columns "
        f"WHERE table_schema = '{SCHEMA}' AND table_name = 'v_customer_tier_90d' ORDER BY ordinal_position")
    run("product definition", "manager", f"SHOW CREATE VIEW {LAKE}.v_customer_tier_90d")
    # D governance: same SQL, two callers
    cust = ("SELECT customer_id, full_name, email, credit_card, country_of_residence FROM oracle.fed_demo.customer_profile "
            "WHERE customer_id IN (1, 2, 51) ORDER BY customer_id")
    run("governance (source)", "manager", cust)
    run("governance (source)", "analyst", cust)
    prod = f"SELECT * FROM {LAKE}.v_customer_tier_90d WHERE customer_id IN (1, 51, 339) ORDER BY customer_id"
    run("data product view", "manager", prod)
    run("data product view", "analyst", prod)
    run("denied table", "analyst", "SELECT count(*) FROM mysql.fed_demo.crm_interactions")
    run("denied write", "analyst", f"CREATE TABLE {LAKE}.rest_api_write_test AS SELECT 1 AS x",
        note="Ranger is expected to refuse; nothing is written to any source")
    # E federation in one call
    fed = (f"SELECT tier, residence, count(*) AS customers, round(sum(spend_90d)) AS spend_90d FROM {LAKE}.v_customer_tier_90d "
           "GROUP BY tier, residence ORDER BY tier, residence")
    run("federated aggregate", "manager", fed)
    run("federated aggregate", "analyst", fed)
    # F impersonation
    run("impersonation", "manager", cust, user=LOGIN["analyst"][0],
        note="logs in as the manager, X-Trino-User = analyst (Ranger impersonation policy)")
    run("impersonation refused", "analyst", "SELECT current_user", user=LOGIN["manager"][0],
        note="the analyst tries to act as the manager")
    # G parameterised
    run("EXECUTE IMMEDIATE", "analyst", "EXECUTE IMMEDIATE 'SELECT customer_id, email, credit_card FROM oracle.fed_demo.customer_profile "
        "WHERE customer_id = ?' USING 51")
    p = run("PREPARE", "analyst", "PREPARE cust_by_id FROM SELECT customer_id, email, credit_card, country_of_residence "
            "FROM oracle.fed_demo.customer_profile WHERE customer_id = ?")
    added = {k.lower(): v for k, v in p.get("session_headers_returned", {}).items()}.get("x-trino-added-prepare", "")
    run("EXECUTE (prepared header)", "analyst", "EXECUTE cust_by_id USING 51",
        headers={"X-Trino-Prepared-Statement": added} if added else {},
        note="the client sends the prepared statement back in X-Trino-Prepared-Statement")
    run("EXECUTE (prepared header)", "analyst", "EXECUTE cust_by_id USING 1",
        headers={"X-Trino-Prepared-Statement": added} if added else {}, note="customer 1 is outside the US row filter")
    # H session control
    run("session property", "analyst", fed, headers={"X-Trino-Session": "query_max_run_time=1s"},
        note="per-call limit set by the client")
    run("session property", "manager", fed, headers={"X-Trino-Session": "query_max_run_time=1s"},
        note="the same limit set by a user allowed to set it")
    run("client tags", "analyst", "SELECT current_user", headers={"X-Trino-Client-Tags": "app=branch-portal,env=poc",
                                                                   "X-Trino-Client-Info": "rest-api-poc capture"})
    tagged = CASES[-1]["query_id"]
    run("USE (session change)", "analyst", "USE oracle.fed_demo")
    # I paging
    run("paging 200k rows", "manager", f"SELECT * FROM {LAKE}.bench_fetch_1m LIMIT 200000", keep_rows=2)
    # J cancel
    run("cancel", "analyst", f"SELECT tier, count(*) FROM {LAKE}.v_customer_tier_90d GROUP BY tier", cancel_after_running=True)
    cancelled = CASES[-1]["query_id"]
    # K errors
    run("syntax error", "analyst", "SELEC 1")
    run("missing table", "analyst", f"SELECT * FROM {LAKE}.no_such_table")
    S.auth = None
    r = requests.post(f"{BASE}/v1/statement", data=b"SELECT 1", auth=(LOGIN["analyst"][0], "not-the-password"),
                      headers={"X-Trino-User": LOGIN["analyst"][0]}, timeout=60)
    CASES.append({"case": "wrong password", "login": "analyst (wrong password)", "sql": "SELECT 1", "http_status": r.status_code,
                  "response_text": r.text[:200], "response_headers": hdrs_of(r)})
    print(f"{len(CASES):>2} wrong password -> {r.status_code}")
    r = requests.post(f"{BASE}/v1/statement", data=b"SELECT 1", timeout=60)
    CASES.append({"case": "no login", "login": None, "sql": "SELECT 1", "http_status": r.status_code,
                  "response_text": r.text[:200], "response_headers": hdrs_of(r)})
    print(f"{len(CASES):>2} no login -> {r.status_code}")
    # L query resources (monitoring)
    time.sleep(2)
    get("query resource", "manager", f"/v1/query/{tagged}", keep=query_summary)
    get("query resource", "manager", f"/v1/query/{cancelled}", keep=query_summary)
    get("query resource", "analyst", f"/v1/query/{tagged}", "the analyst reads its own query", keep=query_summary)
    mine = CASES[[c.get("case") for c in CASES].index("governance (source)")]["query_id"]
    get("query resource", "analyst", f"/v1/query/{mine}", "the analyst asks for the manager's query",
        keep=lambda b: query_summary(b) if isinstance(b, dict) else b)
    get("query list", "analyst", "/v1/query", "list as the analyst",
        keep=lambda b: {"count": len(b), "users": sorted({q.get("session", {}).get("user") for q in b})} if isinstance(b, list) else b)
    get("query list", "manager", "/v1/query", "list as the manager",
        keep=lambda b: {"count": len(b), "users": sorted({q.get("session", {}).get("user") for q in b})} if isinstance(b, list) else b)

    # M data product lifecycle natively: CREATE OR REPLACE VIEW / COMMENT / DROP VIEW in the PoC's own lake schema
    v = f"{LAKE}.dp_online_merchants"
    body = ("SELECT merchant_id, name, category, city, acquirer FROM mysql.fed_demo.merchant_master WHERE is_online = 1")
    run("lifecycle: create", "manager", f"CREATE OR REPLACE VIEW {v} SECURITY INVOKER AS {body}")
    run("lifecycle: comment", "manager", f"COMMENT ON VIEW {v} IS 'Data product: online merchants (MySQL). Owner: PoC team. v1'")
    run("lifecycle: read v1", "analyst", f"SELECT * FROM {v} WHERE category = 'TRAVEL' ORDER BY merchant_id LIMIT 3")
    run("lifecycle: describe", "analyst", f"SHOW CREATE VIEW {v}")
    run("lifecycle: refused", "analyst", f"CREATE OR REPLACE VIEW {v} SECURITY INVOKER AS SELECT 1 AS x",
        note="the analyst may read the product but not change it")
    run("lifecycle: replace v2", "manager", f"CREATE OR REPLACE VIEW {v} SECURITY INVOKER AS "
        "SELECT merchant_id, name, category, mcc, city, acquirer FROM mysql.fed_demo.merchant_master WHERE is_online = 1")
    run("lifecycle: read v2", "analyst", f"SELECT * FROM {v} WHERE category = 'TRAVEL' ORDER BY merchant_id LIMIT 3")
    run("lifecycle: drop", "manager", f"DROP VIEW {v}")
    run("lifecycle: after drop", "analyst", f"SELECT * FROM {v} LIMIT 1")

    # safety: if the analyst's CREATE TABLE had succeeded, drop it
    w = next(c for c in CASES if c.get("case") == "denied write")
    if w.get("final_state") == "FINISHED":
        run("cleanup", "manager", f"DROP TABLE IF EXISTS {LAKE}.rest_api_write_test")

    ts = started.strftime("%Y%m%dT%H%M%SZ")
    info = requests.get(f"{BASE}/v1/info", timeout=20).json()
    out = {"collected_at": started.isoformat(timespec="seconds"), "trino": {"host": E["TRINO_HOST"], "version": info["nodeVersion"]["version"]},
           "client": {"python": platform.python_version(), "requests": version("requests"), "os": f"{platform.system()} {platform.machine()}",
                      "library": "none (plain HTTP)"},
           "warmup_ms": warm_ms, "cases": CASES}
    path = EV / f"trino_rest_{ts}.json"
    path.write_text(json.dumps(out, indent=1, default=str))
    print(f"wrote {path.relative_to(ROOT)}: {len(CASES)} cases")
    return 0


if __name__ == "__main__":
    sys.exit(main())
