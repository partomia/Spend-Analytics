#!/usr/bin/env python3
"""
Evidence for the data product API report: starts dataproduct_api.py on its own port, runs every verb (GET, PUT,
POST, DELETE) as the manager and as the analyst, and records each call (request, status, headers, body, client
time). Then reads Trino's query list as the manager to show which Trino user and source each call ran as.

  .venv/bin/python federation/rfd/api/capture_api_evidence.py      -> federation/rfd/api/evidence/dataproduct_api_<ts>.json

Logins come from .env and are never written to the evidence (only the user names).
"""
from __future__ import annotations

import json
import os
import platform
import subprocess
import sys
import time
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path

import requests

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
EV = HERE / "evidence"
PORT = int(os.environ.get("CAPTURE_PORT", 8089))
BASE = f"http://127.0.0.1:{PORT}"


def env() -> dict:
    out = {}
    for ln in (ROOT / ".env").read_text().splitlines():
        if "=" in ln and not ln.lstrip().startswith("#"):
            k, v = ln.split("=", 1)
            out[k.strip().removeprefix("export ").strip()] = v.strip().strip('"').strip("'")
    return out


E = env()
LOGINS = {
    "manager": (E["TRINO_USER"], E["TRINO_PASSWORD"]),
    "analyst": (E["FED_ANALYST_USER"], E.get("FED_ANALYST_WORKLOAD_PASSWORD") or E.get("FED_ANALYST_PASSWORD")),
    "wrong-password": (E["FED_ANALYST_USER"], "not-the-password"),
    "no-login": None,
}
CALLS: list[dict] = []


def call(step: str, who: str, method: str, path: str, body=None, note: str = "") -> requests.Response:
    t0 = time.time()
    r = requests.request(method, BASE + path, json=body, auth=LOGINS[who], timeout=900)
    ms = round((time.time() - t0) * 1000)
    try:
        out = r.json()
    except ValueError:
        out = r.text or None
    CALLS.append({"step": step, "caller": who, "user": LOGINS[who][0] if LOGINS[who] else None,
                  "method": method, "path": path, "request_body": body, "status": r.status_code,
                  "reason": r.reason, "location": r.headers.get("location"), "client_ms": ms,
                  "response": out, "note": note, "at": datetime.now(timezone.utc).isoformat(timespec="seconds")})
    print(f"{len(CALLS):>2} {who:<14} {method:<6} {path:<60} {r.status_code} {ms:>6} ms")
    return r


def poll(step: str, who: str, loc: str, until=("FINISHED", "FAILED", "CANCELED")) -> dict:
    n = 0
    while True:
        r = requests.get(BASE + loc, auth=LOGINS[who], timeout=60).json()
        n += 1
        if r.get("state") in until:
            break
        time.sleep(1)
    call(step, who, "GET", loc, note=f"final poll after {n} polls (1 s apart)")
    return CALLS[-1]["response"]


def scenario():
    call("health", "no-login", "GET", "/health", note="no login needed")
    call("catalogue", "manager", "GET", "/v1/products")
    call("definition", "analyst", "GET", "/v1/products/customers-by-state")
    # resources: same URL, two callers
    call("resource", "manager", "GET", "/v1/customers/51")
    call("resource", "analyst", "GET", "/v1/customers/51")
    call("row filter", "manager", "GET", "/v1/customers/1")
    call("row filter", "analyst", "GET", "/v1/customers/1", note="customer 1 lives in IN; the analyst's filter is US only")
    # product data with parameters
    q = "/v1/products/customers-by-state/data?state=Maharashtra&limit=3"
    call("product", "manager", "GET", q)
    call("product", "analyst", "GET", q)
    call("product", "analyst", "GET", "/v1/products/merchant/data?merchant_id=43004")
    call("bad parameter", "analyst", "GET", "/v1/products/merchant/data?merchant_id=abc")
    call("bad parameter", "analyst", "GET", "/v1/products/merchant/data?shop=1")
    # PUT / DELETE products
    put = {"description": "Online merchants of one category (MySQL)",
           "sql": "SELECT merchant_id, name, city, acquirer FROM mysql.fed_demo.merchant_master "
                  "WHERE category = :category AND is_online = 1 ORDER BY merchant_id LIMIT :limit",
           "params": {"category": {"type": "varchar", "default": "DINING"}, "limit": {"type": "integer", "default": 5}}}
    call("PUT create", "manager", "PUT", "/v1/products/merchant-by-category", put)
    put2 = put | {"description": "Online merchants of one category (MySQL), with MCC",
                  "sql": put["sql"].replace("SELECT merchant_id, name,", "SELECT merchant_id, name, mcc,")}
    call("PUT replace", "manager", "PUT", "/v1/products/merchant-by-category", put2)
    call("PUT refused", "analyst", "PUT", "/v1/products/my-product", {"description": "x", "sql": "SELECT 1"})
    call("PUT refused", "manager", "PUT", "/v1/products/bad-write",
         {"description": "x", "sql": "DELETE FROM mysql.fed_demo.merchant_master"})
    call("read new product", "analyst", "GET", "/v1/products/merchant-by-category/data?category=TRAVEL&limit=3")
    # POST async queries
    r = call("POST async", "analyst", "POST", "/v1/queries", {"product": "zone-spend-tiers", "params": {"zone": "West"}})
    loc = r.headers["location"]
    call("POST async", "analyst", "GET", loc, note="first poll, straight after the POST")
    call("privacy", "manager", "GET", loc, note="the manager asks for the analyst's query id")
    poll("POST async", "analyst", loc)
    r = call("POST async", "manager", "POST", "/v1/queries", {"product": "zone-spend-tiers", "params": {"zone": "West"}})
    poll("POST async", "manager", r.headers["location"])
    r = call("POST denied", "analyst", "POST", "/v1/queries", {"sql": "SELECT count(*) FROM mysql.fed_demo.crm_interactions"})
    poll("POST denied", "analyst", r.headers["location"])
    call("POST refused", "analyst", "POST", "/v1/queries", {"sql": "DELETE FROM mysql.fed_demo.merchant_master"})
    call("POST refused", "analyst", "POST", "/v1/queries", {"sql": "SELECT 1; DROP TABLE x"})
    # cancel
    r = call("DELETE cancel", "analyst", "POST", "/v1/queries", {"product": "zone-spend-tiers", "params": {"zone": "North", "days": 365}})
    loc = r.headers["location"]
    time.sleep(2)
    call("DELETE cancel", "analyst", "DELETE", loc)
    poll("DELETE cancel", "analyst", loc)
    # auth
    call("auth", "no-login", "GET", "/v1/customers/51")
    call("auth", "wrong-password", "GET", "/v1/customers/51")
    # clean up
    call("DELETE product", "manager", "DELETE", "/v1/products/merchant-by-category")
    call("DELETE product", "manager", "GET", "/v1/products/merchant-by-category", note="after the delete")


def trino_log(qids: list[str]) -> list[dict]:
    """Trino's own record of the gateway's queries (read as the manager, an admin who sees every user's queries)."""
    import trino
    from trino.auth import BasicAuthentication
    u, p = LOGINS["manager"]
    cur = trino.dbapi.connect(host=E["TRINO_HOST"], port=int(E.get("TRINO_PORT", 443)), http_scheme="https", user=u,
                              auth=BasicAuthentication(u, p), source="rfd-api-evidence").cursor()
    ids = ", ".join(f"'{q}'" for q in qids)
    cur.execute(f"SELECT query_id, \"user\", source, state, error_code, queued_time_ms, analysis_time_ms, created, "
                f" substr(regexp_replace(query, '\\s+', ' '), 1, 160) "
                f"FROM system.runtime.queries WHERE query_id IN ({ids}) ORDER BY created")
    cols = ["query_id", "user", "source", "state", "error_code", "queued_ms", "analysis_ms", "created", "query"]
    return [dict(zip(cols, [str(v) if v is not None and not isinstance(v, (int, float, str)) else v for v in r]))
            for r in cur.fetchall()]


def qids_from(calls) -> list[str]:
    found = set()

    def walk(o):
        if isinstance(o, dict):
            for k, v in o.items():
                if k in ("trino_query_id", "query_id") and isinstance(v, str) and v:
                    found.add(v)
                walk(v)
        elif isinstance(o, list):
            for v in o:
                walk(v)
    walk([c["response"] for c in calls])
    return sorted(found)


def main() -> int:
    EV.mkdir(exist_ok=True)
    reg = EV / "products_registry_capture.json"
    reg.unlink(missing_ok=True)
    srv_env = os.environ | E | {"PRODUCTS_FILE": str(reg)}
    log = open(EV / "gateway_capture.log", "w")
    srv = subprocess.Popen([str(ROOT / ".venv/bin/uvicorn"), "--app-dir", str(HERE), "dataproduct_api:app",
                            "--host", "127.0.0.1", "--port", str(PORT)], env=srv_env, stdout=log, stderr=subprocess.STDOUT)
    try:
        for _ in range(40):
            try:
                if requests.get(BASE + "/health", timeout=1).ok:
                    break
            except requests.ConnectionError:
                time.sleep(0.25)
        started = datetime.now(timezone.utc)
        # warm-up: the warehouse workers may be scaled to zero; this call waits for them (recorded, not part of the run)
        t0 = time.time()
        requests.get(BASE + "/v1/customers/2", auth=LOGINS["manager"], timeout=900)
        warm_ms = round((time.time() - t0) * 1000)
        print(f"warm-up {warm_ms} ms")
        scenario()
    finally:
        srv.terminate()
        srv.wait(10)
        log.close()
        reg.unlink(missing_ok=True)
    qids = qids_from(CALLS)
    tlog = trino_log(qids)
    ts = started.strftime("%Y%m%dT%H%M%SZ")
    out = {
        "collected_at": started.isoformat(timespec="seconds"), "gateway": f"127.0.0.1:{PORT} (laptop)",
        "trino": {"host": E["TRINO_HOST"], "version": requests.get(f"https://{E['TRINO_HOST']}/v1/info", timeout=20).json()["nodeVersion"]["version"]},
        "software": {"python": platform.python_version(), **{p: version(p) for p in ("fastapi", "uvicorn", "pydantic", "trino", "requests")}},
        "client_os": f"{platform.system()} {platform.release()} ({platform.machine()})",
        "warmup_ms": warm_ms, "api_admins": [LOGINS["manager"][0]],
        "calls": CALLS, "trino_queries": tlog,
    }
    path = EV / f"dataproduct_api_{ts}.json"
    path.write_text(json.dumps(out, indent=1, default=str))
    print(f"wrote {path.relative_to(ROOT)}: {len(CALLS)} calls, {len(tlog)} of {len(qids)} Trino queries found in the log")
    return 0


if __name__ == "__main__":
    sys.exit(main())
