"""
UC4: federated data products behind a plain REST API (GET / PUT / POST / DELETE), on top of federal-trino.

Every request carries the caller's own workload login (HTTP Basic). The gateway passes it straight to Trino,
so Ranger authorises, masks, filters and audits each call as the caller - the gateway itself has no
service identity and stores no password (a running query keeps its connection in memory until it ends).

  Data products (named, parameterised SELECTs; nobody sends SQL to read one)
    GET    /v1/products                      list the products
    GET    /v1/products/{name}               definition: description, SQL, parameters
    GET    /v1/products/{name}/data?k=v      run it with its parameters, rows come back (sync)
    PUT    /v1/products/{name}               create or replace a product (API_ADMINS only; SELECT only)
    DELETE /v1/products/{name}               remove a product added with PUT (API_ADMINS only)
  Resources
    GET    /v1/customers/{id}                one customer profile (Oracle), as the caller sees it
  Queries (asynchronous, for heavy work)
    POST   /v1/queries                       {"product": "...", "params": {...}} or {"sql": "SELECT ..."}
                                             -> 202 Accepted, Location: /v1/queries/{id}
    GET    /v1/queries/{id}                  state; columns and rows once FINISHED
    DELETE /v1/queries/{id}                  cancel
  GET /health                                no login

Sources stay read-only: the gateway runs only SELECT / WITH statements, one per request; PUT changes the
gateway's own product registry file (PRODUCTS_FILE), never a source table.

  run:  cd ~/Downloads/py_aws/Spend-Analytics && set -a && source .env && set +a
        .venv/bin/uvicorn --app-dir federation/rfd/api dataproduct_api:app --port 8088
"""
from __future__ import annotations

import json
import os
import re
import threading
import time
import uuid
from datetime import date
from decimal import Decimal
from pathlib import Path

import trino
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel, Field
from trino.auth import BasicAuthentication

HOST = os.environ["TRINO_HOST"]
PORT = int(os.environ.get("TRINO_PORT", 443))
ADMINS = {u.strip() for u in os.environ.get("API_ADMINS", os.environ.get("TRINO_USER", "")).split(",") if u.strip()}
PRODUCTS_FILE = Path(os.environ.get("PRODUCTS_FILE", Path(__file__).with_name("products_registry.json")))
MAX_ROWS = int(os.environ.get("API_MAX_ROWS", 10000))
TYPES = {"integer": int, "double": float, "varchar": str, "date": date.fromisoformat}

BUILTIN = {
    "customer-profile": {
        "description": "One customer's profile from Oracle FED_DEMO.CUSTOMER_PROFILE (PII masked per caller)",
        "sql": "SELECT customer_id, full_name, email, credit_card, segment, home_state, country_of_residence "
               "FROM oracle.fed_demo.customer_profile WHERE customer_id = :customer_id",
        "params": {"customer_id": {"type": "integer"}},
    },
    "customers-by-state": {
        "description": "Customers of one home state and segment (Oracle), capped by limit",
        "sql": "SELECT customer_id, full_name, email, segment, home_state, country_of_residence "
               "FROM oracle.fed_demo.customer_profile WHERE home_state = :state AND segment = :segment "
               "ORDER BY customer_id LIMIT :limit",
        "params": {"state": {"type": "varchar", "default": "Maharashtra"}, "segment": {"type": "varchar", "default": "NRI"},
                   "limit": {"type": "integer", "default": 20}},
    },
    "merchant": {
        "description": "One merchant from MySQL fed_demo.merchant_master",
        "sql": "SELECT merchant_id, name, category, mcc, city, state, is_online, acquirer "
               "FROM mysql.fed_demo.merchant_master WHERE merchant_id = :merchant_id",
        "params": {"merchant_id": {"type": "integer"}},
    },
    "zone-spend-tiers": {
        "description": "D3: 90-day spend tiers of one zone, Iceberg txn_fact joined with Oracle customers",
        "sql": """
WITH bounds AS (SELECT max(txn_date) AS max_d FROM iceberg.rsingh_spend_anl_fed.txn_fact),
cust AS (
  SELECT t.customer_id, sum(t.amount_inr) AS spend_90d, count(*) AS txn_90d
  FROM iceberg.rsingh_spend_anl_fed.txn_fact t CROSS JOIN bounds b
  WHERE t.txn_date > date_add('day', -:days, b.max_d) AND t.txn_date <= b.max_d
    AND t.status = 'SUCCESS' AND t.zone = :zone
  GROUP BY t.customer_id)
SELECT CASE WHEN c.spend_90d >= 600000 THEN 'PLATINUM' WHEN c.spend_90d >= 210000 THEN 'GOLD' ELSE 'SILVER' END AS tier,
       p.segment, count(*) AS customers, round(sum(c.spend_90d), 2) AS spend_90d
FROM cust c JOIN oracle.fed_demo.customer_profile p ON p.customer_id = c.customer_id
GROUP BY 1, 2 ORDER BY 1, 2""",
        "params": {"zone": {"type": "varchar", "default": "South"}, "days": {"type": "integer", "default": 90}},
    },
}

app = FastAPI(title="RFD federated data products", version="1.0",
              description="Data products on federal-trino; every call runs as the caller (Ranger applies).")
basic = HTTPBasic()
_lock = threading.Lock()
_queries: dict[str, dict] = {}


# ---------- registry ----------
def _custom() -> dict:
    try:
        return json.loads(PRODUCTS_FILE.read_text())
    except (FileNotFoundError, json.JSONDecodeError):
        return {}


def products() -> dict:
    return {**BUILTIN, **{k: v | {"custom": True} for k, v in _custom().items()}}


def product(name: str) -> dict:
    p = products().get(name)
    if not p:
        raise HTTPException(404, f"no data product '{name}'")
    return p


# ---------- SQL safety ----------
def select_only(sql: str) -> str:
    s = re.sub(r"--[^\n]*|/\*.*?\*/", " ", sql, flags=re.S).strip().rstrip(";").strip()
    if ";" in s:
        raise HTTPException(400, "one statement only")
    if not re.match(r"(?is)^(select|with)\b", s):
        raise HTTPException(400, "only SELECT / WITH statements are allowed (sources are read-only)")
    return s


def bind(p: dict, given: dict) -> tuple[str, list]:
    """:name placeholders -> ? with typed bind values (Trino prepared statement, never pasted into SQL)."""
    spec, values = p.get("params", {}), []
    unknown = set(given) - set(spec)
    if unknown:
        raise HTTPException(400, f"unknown parameter(s) {sorted(unknown)}; expected {sorted(spec)}")

    def repl(m):
        name = m.group(1)
        if name not in spec:
            raise HTTPException(500, f"product SQL uses :{name} but does not declare it")
        raw = given.get(name, spec[name].get("default"))
        if raw is None:
            raise HTTPException(400, f"parameter '{name}' is required")
        try:
            values.append(TYPES[spec[name].get("type", "varchar")](raw))
        except (ValueError, TypeError):
            raise HTTPException(400, f"parameter '{name}' must be {spec[name].get('type', 'varchar')}")
        return "?"

    sql = re.sub(r"(?<!:):([A-Za-z_]\w*)", repl, select_only(p["sql"]))
    return sql, values


# ---------- Trino ----------
def connect(c: HTTPBasicCredentials):
    return trino.dbapi.connect(host=HOST, port=PORT, http_scheme="https", user=c.username,
                               auth=BasicAuthentication(c.username, c.password), catalog="iceberg",
                               schema="rsingh_spend_anl_fed", source="rfd-dataproduct-api", request_timeout=600)


def jsonable(v):
    if isinstance(v, Decimal):
        return int(v) if v == v.to_integral_value() else float(v)
    if hasattr(v, "isoformat"):
        return v.isoformat()
    return v


def trino_error(e: Exception) -> HTTPException:
    name = getattr(e, "error_name", "") or type(e).__name__
    msg = getattr(e, "message", None) or str(e)
    code = 401 if "error 401" in msg or "Invalid credentials" in msg else \
        403 if name == "PERMISSION_DENIED" or "Access Denied" in msg else 400
    return HTTPException(code, {"error": name, "message": msg[:500], "query_id": getattr(e, "query_id", None)})


def run(c: HTTPBasicCredentials, sql: str, binds: list, holder: dict | None = None) -> dict:
    t0 = time.time()
    cur = connect(c).cursor()
    if holder is not None:
        holder["cursor"] = cur
    try:
        cur.execute(sql, binds or None)
        rows = cur.fetchmany(MAX_ROWS + 1)
    except Exception as e:  # noqa: BLE001
        raise trino_error(e)
    st = cur.stats or {}
    return {"trino_query_id": cur.query_id, "user": c.username,
            "columns": [d[0] for d in cur.description or []],
            "rows": [[jsonable(v) for v in r] for r in rows[:MAX_ROWS]], "row_count": min(len(rows), MAX_ROWS),
            "truncated": len(rows) > MAX_ROWS,
            "elapsed_ms": st.get("elapsedTimeMillis"), "wall_ms": round((time.time() - t0) * 1000)}


def admin(c: HTTPBasicCredentials = Depends(basic)) -> HTTPBasicCredentials:
    if c.username not in ADMINS:
        raise HTTPException(403, f"{c.username} may read products but not change them (API_ADMINS)")
    return c


# ---------- routes: products ----------
@app.get("/health")
def health():
    return {"status": "ok", "trino": f"{HOST}:{PORT}", "products": len(products())}


@app.get("/v1/products")
def list_products(c: HTTPBasicCredentials = Depends(basic)):
    return [{"name": k, "description": v["description"], "params": v.get("params", {}),
             "custom": v.get("custom", False), "href": f"/v1/products/{k}/data"} for k, v in products().items()]


@app.get("/v1/products/{name}")
def get_product(name: str, c: HTTPBasicCredentials = Depends(basic)):
    return {"name": name, **product(name)}


@app.get("/v1/products/{name}/data")
def product_data(name: str, request: Request, c: HTTPBasicCredentials = Depends(basic)):
    sql, binds = bind(product(name), dict(request.query_params))
    return {"product": name, "params": dict(request.query_params), **run(c, sql, binds)}


class ProductIn(BaseModel):
    description: str = Field(..., max_length=300)
    sql: str = Field(..., max_length=20000)
    params: dict[str, dict] = {}


@app.put("/v1/products/{name}")
def put_product(name: str, body: ProductIn, response: Response, c: HTTPBasicCredentials = Depends(admin)):
    if not re.fullmatch(r"[a-z0-9][a-z0-9-]{1,60}", name):
        raise HTTPException(400, "name: lower-case letters, digits and '-'")
    if name in BUILTIN:
        raise HTTPException(409, f"'{name}' is built in; choose another name")
    for k, v in body.params.items():
        if v.get("type", "varchar") not in TYPES:
            raise HTTPException(400, f"param {k}: type must be one of {list(TYPES)}")
    select_only(body.sql)
    # validate as the caller with the default values: Trino plans it and returns no rows (EXPLAIN takes no binds)
    if all("default" in v for v in body.params.values()):
        sql, binds = bind(body.model_dump(), {})
        run(c, f"SELECT * FROM ({sql}) LIMIT 0", binds)
    with _lock:
        reg = _custom()
        created = name not in reg
        reg[name] = body.model_dump() | {"owner": c.username, "updated": time.strftime("%Y-%m-%dT%H:%M:%S")}
        PRODUCTS_FILE.write_text(json.dumps(reg, indent=1))
    response.status_code = 201 if created else 200
    return {"name": name, "created": created, "href": f"/v1/products/{name}/data"}


@app.delete("/v1/products/{name}", status_code=204)
def delete_product(name: str, c: HTTPBasicCredentials = Depends(admin)):
    if name in BUILTIN:
        raise HTTPException(409, f"'{name}' is built in")
    with _lock:
        reg = _custom()
        if reg.pop(name, None) is None:
            raise HTTPException(404, f"no custom product '{name}'")
        PRODUCTS_FILE.write_text(json.dumps(reg, indent=1))
    return Response(status_code=204)


# ---------- routes: resources ----------
@app.get("/v1/customers/{customer_id}")
def get_customer(customer_id: int, c: HTTPBasicCredentials = Depends(basic)):
    sql, binds = bind(BUILTIN["customer-profile"], {"customer_id": customer_id})
    r = run(c, sql, binds)
    if not r["rows"]:
        raise HTTPException(404, f"customer {customer_id} not found or not visible to {c.username}")
    return {"customer": dict(zip(r["columns"], r["rows"][0])), "user": c.username,
            "trino_query_id": r["trino_query_id"], "elapsed_ms": r["elapsed_ms"]}


# ---------- routes: async queries ----------
class QueryIn(BaseModel):
    product: str | None = None
    params: dict = {}
    sql: str | None = Field(None, max_length=20000)


def _worker(qid: str, c: HTTPBasicCredentials, sql: str, binds: list):
    q = _queries[qid]
    try:
        q.update(state="RUNNING")
        q.update(run(c, sql, binds, holder=q), state="FINISHED")
    except HTTPException as e:
        q.update(state="CANCELED" if q["state"] == "CANCELING" else "FAILED", error=e.detail)
    except Exception as e:  # noqa: BLE001
        q.update(state="FAILED", error=str(e)[:500])
    finally:
        q.pop("cursor", None)
        q["finished_at"] = time.time()


@app.post("/v1/queries", status_code=202)
def submit(body: QueryIn, response: Response, c: HTTPBasicCredentials = Depends(basic)):
    if bool(body.product) == bool(body.sql):
        raise HTTPException(400, "send either product (+ params) or sql")
    sql, binds = bind(product(body.product), body.params) if body.product else (select_only(body.sql), [])
    qid = uuid.uuid4().hex[:12]
    _queries[qid] = {"id": qid, "user": c.username, "state": "QUEUED", "submitted_at": time.time(),
                     "product": body.product}
    threading.Thread(target=_worker, args=(qid, c, sql, binds), daemon=True).start()
    response.headers["Location"] = f"/v1/queries/{qid}"
    return {"id": qid, "state": "QUEUED", "href": f"/v1/queries/{qid}"}


def _own(qid: str, c: HTTPBasicCredentials) -> dict:
    q = _queries.get(qid)
    if not q or q["user"] != c.username:  # another user's query is invisible, not forbidden
        raise HTTPException(404, f"no query {qid}")
    return q


@app.get("/v1/queries/{qid}")
def poll(qid: str, c: HTTPBasicCredentials = Depends(basic)):
    q = _own(qid, c)
    out = {k: v for k, v in q.items() if k != "cursor"}
    out["trino_query_id"] = out.get("trino_query_id") or getattr(q.get("cursor"), "query_id", None)
    return out


@app.delete("/v1/queries/{qid}", status_code=202)
def cancel(qid: str, c: HTTPBasicCredentials = Depends(basic)):
    q = _own(qid, c)
    if q["state"] in ("FINISHED", "FAILED", "CANCELED"):
        return {"id": qid, "state": q["state"]}
    q["state"] = "CANCELING"
    cur = q.get("cursor")
    if cur is not None:
        try:
            cur.cancel()
        except Exception:  # noqa: BLE001
            pass
    return {"id": qid, "state": "CANCELING"}
