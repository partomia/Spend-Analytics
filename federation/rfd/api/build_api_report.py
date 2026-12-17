#!/usr/bin/env python3
"""
Data product API PoC report: docs/reports/Trino_Data_Product_API_PoC.docx and .pdf. A separate report (the
benchmark report is not touched). Every output in it is read from federation/rfd/api/evidence/dataproduct_api_*.json
(written by capture_api_evidence.py); code excerpts are read from dataproduct_api.py. All text passes through the
neutral names, and the built files are checked for real names before the script reports success.

  .venv/bin/python federation/rfd/api/capture_api_evidence.py     (fresh evidence; optional)
  .venv/bin/python federation/rfd/api/build_api_report.py
"""
from __future__ import annotations

import ast
import json
import subprocess
import sys
from datetime import datetime
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch  # noqa: E402
from docx.enum.text import WD_ALIGN_PARAGRAPH  # noqa: E402
from docx.shared import Pt, RGBColor  # noqa: E402

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "federation/rfd/report"))
import build_report as RB  # noqa: E402  (Report class, to_pdf, orphan_check)
import neutral  # noqa: E402
from neutral import N  # noqa: E402

HERE = Path(__file__).resolve().parent
EV = HERE / "evidence"
SRC = HERE / "dataproduct_api.py"
OUT = ROOT / "docs/reports"
NAME = "Trino_Data_Product_API_PoC"
ROLE = {"manager": "manager", "analyst": "analyst", "no-login": "no login", "wrong-password": "analyst, wrong password"}


def evidence() -> tuple[dict, Path]:
    f = sorted(EV.glob("dataproduct_api_2*.json"))[-1]
    return json.loads(f.read_text()), f


def code_of(*names: str) -> str:
    """Source of top-level functions/classes in dataproduct_api.py, as written."""
    src = SRC.read_text()
    tree = ast.parse(src)
    out = []
    for node in tree.body:
        if getattr(node, "name", None) in names:
            start = min([d.lineno for d in getattr(node, "decorator_list", [])] + [node.lineno])
            out.append("\n".join(src.splitlines()[start - 1:node.end_lineno]))
    return "\n\n".join(out)


def jdump(o, limit_rows: int = 3) -> str:
    """Pretty JSON of a response; long row lists cut to limit_rows (the cut is stated)."""
    if isinstance(o, dict) and isinstance(o.get("rows"), list) and len(o["rows"]) > limit_rows:
        o = o | {"rows": o["rows"][:limit_rows] + [f"... {len(o['rows']) - limit_rows} more rows"]}
    if isinstance(o, list) and len(o) > limit_rows:
        o = o[:limit_rows] + [f"... {len(o) - limit_rows} more items"]
    def one(v):
        return json.dumps(v, ensure_ascii=False)

    def cut(ln):
        return ln if len(ln) <= 140 else ln[:137] + "..."
    if isinstance(o, list):
        return "\n".join(["["] + [cut(" " + one(v) + ("," if i < len(o) - 1 else "")) for i, v in enumerate(o)] + ["]"])
    if not isinstance(o, dict):
        return one(o)
    lines = ["{"]
    for k, v in o.items():
        if k == "rows" and isinstance(v, list):
            lines += [f' "rows": ['] + [cut("   " + one(r) + ",") for r in v] + ["  ],"]
        elif isinstance(v, dict) and len(one(v)) > 110:
            lines += [f' "{k}": {{'] + [cut(f'   "{kk}": {one(vv)},') for kk, vv in v.items()] + ["  },"]
        else:
            lines.append(cut(f' "{k}": {one(v)},'))
    lines.append("}")
    return "\n".join(ln[:-1] if ln.endswith(",") and i + 1 < len(lines) and lines[i + 1].strip()[:1] in "]}" else ln
                     for i, ln in enumerate(lines))


def outcome(c: dict) -> str:
    r, st = c["response"], c["status"]
    if st == 204:
        return "deleted (no body)"
    if isinstance(r, list):
        return f"{len(r)} products: " + ", ".join(p["name"] for p in r)
    if not isinstance(r, dict):
        return str(r)[:80]
    if "detail" in r:
        d = r["detail"]
        return d if isinstance(d, str) else f"{d.get('error')}: {d.get('message', '')[:70]}"
    if "customer" in r:
        x = r["customer"]
        return f"customer {x['customer_id']} ({x['country_of_residence']}): email {x['email'][:24]}{'...' if len(x['email']) > 24 else ''}, card {x['credit_card']}"
    if "rows" in r and "state" not in r:
        return f"{r['row_count']} rows; Trino {r['elapsed_ms']} ms; first: " + ", ".join(str(v) for v in r["rows"][0][:3]) if r["rows"] else "0 rows"
    if "state" in r:
        s = f"state {r['state']}"
        if r.get("row_count") is not None:
            s += f", {r['row_count']} rows, Trino {r['elapsed_ms']} ms"
        if r.get("error"):
            e = r["error"]
            s += f": {e.get('error') if isinstance(e, dict) else e}"
        if c["location"]:
            s += f"; Location {c['location']}"
        return s
    if "created" in r:
        return "created (201)" if r["created"] else "replaced (200)"
    if "sql" in r:
        return f"definition: {len(r.get('params', {}))} parameters, SQL {len(r['sql'])} characters"
    if "status" in r:
        return f"status {r['status']}, {r['products']} products"
    return json.dumps(r)[:80]


# ------------------------------------------------------------------ figure
def architecture(path: Path):
    fig, ax = plt.subplots(figsize=(7.4, 3.9), dpi=170)
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 56)
    ax.axis("off")

    def box(x, y, w, h, title, lines, fc):
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.4,rounding_size=1.2", fc=fc, ec="#4A5A6A", lw=0.8))
        ax.text(x + w / 2, y + h - 2.6, title, ha="center", va="top", fontsize=7.6, weight="bold", color="#1F3A5F")
        ax.text(x + w / 2, y + h - 7.0, "\n".join(lines), ha="center", va="top", fontsize=6.1, color="#2B2B2B", linespacing=1.35)

    def arrow(x1, y1, x2, y2, label="", dy=1.4):
        ax.add_patch(FancyArrowPatch((x1, y1), (x2, y2), arrowstyle="-|>", mutation_scale=8, lw=0.8, color="#4A5A6A"))
        if label:
            ax.text((x1 + x2) / 2, (y1 + y2) / 2 + dy, label, ha="center", fontsize=5.8, color="#4A5A6A")

    box(1, 30, 19, 22, "API clients", ["curl, apps, scripts", "manager login", "analyst login", "(HTTP Basic)"], "#EEF3F8")
    box(26, 4, 30, 48, "Data product gateway", ["FastAPI + uvicorn (Python)", "", "/v1/products  GET PUT DELETE",
                                                 "/v1/products/{name}/data  GET", "/v1/customers/{id}  GET",
                                                 "/v1/queries  POST GET DELETE", "",
                                                 "product registry (built-in + JSON)", ":param -> typed bind values",
                                                 "SELECT/WITH guard, one statement", "async runner (threads)",
                                                 "no service identity"], "#F4F1EA")
    box(63, 26, 16, 26, "Trino 481", ["CDW virtual warehouse", "trino-vw", "client protocol", "/v1/statement", "(HTTPS, LDAP)"], "#EEF3F8")
    box(63, 4, 16, 17, "Ranger", ["cm_trino, cm_hive", "masks, row filter,", "denials, audit", "per Trino user"], "#F8EEEE")
    box(84, 40, 15, 12, "Iceberg lake", ["txn_fact (2B rows)"], "#EEF5EE")
    box(84, 23, 15, 12, "Oracle", ["customer_profile"], "#EEF5EE")
    box(84, 6, 15, 12, "MySQL", ["merchant_master", "crm_interactions"], "#EEF5EE")
    arrow(20, 43, 26, 43, "HTTP + Basic")
    arrow(26, 37, 20, 37, "JSON")
    arrow(56, 41, 63, 41, "caller's login")
    arrow(56, 35, 63, 35, "same user", dy=-3.2)
    arrow(71, 26, 71, 21)
    for y in (46, 29, 12):
        arrow(79, 39 if y == 46 else 33 if y == 29 else 28, 84, y)
    fig.tight_layout(pad=0.2)
    fig.savefig(path)
    plt.close(fig)


# ------------------------------------------------------------------ report
def build() -> Path:
    d, evf = evidence()
    C = d["calls"]
    TQ = d["trino_queries"]
    sw = d["software"]
    run_date = d["collected_at"][:16].replace("T", " ")

    def find(step, who, method=None, i=0):
        xs = [c for c in C if c["step"] == step and c["caller"] == who and (method is None or c["method"] == method)]
        return xs[i]

    m51, a51 = find("resource", "manager"), find("resource", "analyst")
    mst, ast_ = find("product", "manager"), find("product", "analyst")
    a_async = [c for c in C if c["step"] == "POST async" and c["caller"] == "analyst"]
    a_fin = a_async[-1]["response"]
    m_fin = [c for c in C if c["step"] == "POST async" and c["caller"] == "manager"][-1]["response"]
    denied = find("POST denied", "analyst", "GET")["response"]
    cancel = [c for c in C if c["step"] == "DELETE cancel"]
    sync_ms = sorted(c["client_ms"] for c in C if c["method"] == "GET" and c["status"] == 200 and
                     isinstance(c["response"], dict) and ("rows" in c["response"] or "customer" in c["response"])
                     and "state" not in c["response"])
    users = {q["user"] for q in TQ}
    verbs = sorted({c["method"] for c in C})

    R = RB.Report()
    R.doc.core_properties.author = "PoC team"
    R.doc.core_properties.last_modified_by = "PoC team"
    R.doc.core_properties.title = "Federated Data Product API on Trino"
    for _ in range(4):
        R.doc.add_paragraph()
    tp = R.doc.add_paragraph()
    tp.alignment = WD_ALIGN_PARAGRAPH.CENTER
    r = tp.add_run("Federated Data Product API on Trino")
    r.bold = True
    r.font.size = Pt(22)
    r.font.color.rgb = RGBColor(0x1F, 0x3A, 0x5F)
    for line in ("PoC report: a REST layer (GET, PUT, POST, DELETE) over federated data, with each caller's own governance",
                 "UC4 (expose federated data as an API), data product approach",
                 f"Measured {run_date} UTC", f"Report build {datetime.utcnow():%Y-%m-%d}"):
        p = R.doc.add_paragraph()
        p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        p.add_run(line).font.size = Pt(10.5)
    R.page_break()

    # ---------- 1 summary
    R.h(1, "1. Summary")
    R.bullets([
        "A small REST gateway turns federated Trino queries into data products: named, parameterised resources that "
        "applications read with GET, without sending SQL. Products are added or replaced with PUT and removed with DELETE; "
        "heavy work runs as an asynchronous query (POST, then GET until finished, DELETE to cancel).",
        f"Every verb was exercised in one recorded run: {len(C)} calls ({', '.join(verbs)}) as a manager and as an analyst, "
        "including refusals (bad parameter, write attempt, non-admin PUT, wrong password, no login) and a cancel.",
        "Governance follows the caller. The gateway has no service identity: it forwards each caller's login to Trino, and "
        f"Trino's own query list shows every query under the caller's user ({', '.join(sorted(N(u) for u in users))}). The same URL "
        f"returned clear PII to the manager and hashed email, last-4 card and US-only rows to the analyst; a table the analyst "
        "may not read failed with Trino's PERMISSION_DENIED.",
        "Parameters reach Trino as typed bind values (the client sends EXECUTE IMMEDIATE ... USING), never pasted into SQL; "
        "only one SELECT/WITH statement is accepted, so the sources stay read-only.",
        f"Synchronous reads took {sync_ms[0]}-{sync_ms[-1]} ms end to end on warm workers; the D3 federated product (Iceberg "
        f"2 billion rows joined with Oracle) took {a_fin['elapsed_ms'] / 1000:.1f} s in Trino as an asynchronous query.",
        "The gateway ran on a laptop for the PoC. The same application can be hosted as a Cloudera AI Application or a "
        "container; that, token-based login and a shared registry are the production steps (section 9).",
    ])

    # ---------- 2 scope
    R.h(1, "2. Requirement and scope")
    R.p("UC4 asks for federated data to be available to applications over an API. The question raised during the PoC was "
        "how to offer it as a data product with ordinary REST semantics: GET to read, PUT and POST to create or submit, DELETE "
        "to remove or cancel, while keeping the governance already applied to SQL users.")
    R.table(["In scope", "Out of scope"], [
        ["A REST layer over the existing Trino warehouse; read-only access to Iceberg, Oracle and MySQL",
         "Writes to source systems (refused by design)"],
        ["Data product catalogue, definitions, parameterised reads", "API portal, keys, quotas, billing"],
        ["Product lifecycle (PUT, DELETE) for API admins", "Approval workflow for new products"],
        ["Asynchronous queries with status and cancel", "Result storage beyond the gateway's memory"],
        ["Per-caller governance through Ranger", "Hosting the gateway for other users (section 9)"],
    ], "PoC scope", "Scope", widths=[8.5, 8.5])
    R.p("No change was made to the warehouse, its connectors, catalogs or Ranger for this API: it uses the policies "
        "already in place for SQL users.", italic=True, size=9)

    # ---------- 3 how it was built
    R.h(1, "3. How the API layer was built")
    R.h(2, "3.1 Architecture")
    png = RB.TMP / "api_arch.png"
    architecture(png)
    R.image(png, 16.5, "The gateway sits between API clients and Trino; Trino and Ranger do the federation and the governance.",
            "dataproduct_api.py")
    R.table(["Component", "Role", "Built with"], [
        ["Gateway application", "HTTP routes, validation, JSON responses, OpenAPI page (/docs)", f"FastAPI {sw['fastapi']}, pydantic {sw['pydantic']}"],
        ["HTTP server", "Serves the application", f"uvicorn {sw['uvicorn']}, Python {sw['python']}"],
        ["Trino access", "Runs queries with the caller's login (DB-API, prepared statements)", f"trino Python client {sw['trino']}"],
        ["Login", "HTTP Basic from the caller, passed through to Trino (LDAP over TLS); nothing stored", "FastAPI HTTPBasic"],
        ["Product registry", "Built-in products in code; products added with PUT in a JSON file", "Python dict + JSON file"],
        ["Async runner", "POSTed queries run in a thread; state and rows kept in memory per query id", "Python threading"],
        ["Federation and governance", "Plans and runs the queries; masks, row filters, denials, audit", "Trino 481 (CDW), Ranger"],
    ], "dataproduct_api.py; evidence software versions", "Components", widths=[3.4, 8.6, 5.0])

    R.h(2, "3.2 What happens on a request")
    R.bullets([
        "1. The client sends a request with HTTP Basic credentials (its own workload user). No login: 401 before anything else.",
        "2. The route validates the input: product name, parameter names and types (integer, double, varchar, date), JSON body.",
        "3. The product's SQL has named placeholders (:state, :limit). Each becomes a ? and its value is converted to the declared "
        "type; unknown or ill-typed parameters return 400 without a Trino call.",
        "4. A SQL guard strips comments and accepts exactly one SELECT or WITH statement (400 otherwise).",
        "5. The gateway opens a Trino connection as the caller (user and password from the request) and executes the prepared "
        "statement; the Trino client sends it as EXECUTE IMMEDIATE ... USING with the bind values.",
        "6. Trino authenticates the user, Ranger authorises and masks or filters per that user, and Trino federates across the "
        "lake, Oracle and MySQL.",
        "7. Rows come back as JSON with the columns, the Trino query id and timings. Trino errors are mapped: wrong password "
        "401, Ranger denial 403 (or FAILED on an async query), other errors 400.",
        "8. For POST /v1/queries steps 5-7 run in a background thread; the client gets 202 with a Location header and polls it. "
        "Only the submitting user can see or cancel the query.",
    ])

    R.h(2, "3.3 Build steps")
    R.table(["Step", "What was done"], [
        ["1", "Chose the pattern: a thin gateway that forwards the caller's login (so Ranger applies per caller) and exposes "
              "named products instead of free SQL (so the interface is fixed)."],
        ["2", "Defined four built-in products from tables already used in the PoC: customer-profile and customers-by-state "
              "(Oracle), merchant (MySQL), zone-spend-tiers (the D3 federated query: Iceberg joined with Oracle)."],
        ["3", "Wrote the FastAPI application (one file, about 300 lines): routes, parameter binding, SQL guard, error mapping, "
              "registry, async runner."],
        ["4", "Used the Python packages already in the project environment (FastAPI, uvicorn, trino client); no new platform "
              "component."],
        ["5", "Started it locally with uvicorn; tested each verb as the manager and the analyst with curl and a demo script."],
        ["6", "Fixed what the tests found: Trino's EXPLAIN does not accept bind parameters, so a PUT is validated with "
              "SELECT * FROM (<sql>) LIMIT 0 and the defaults; Oracle NUMBER keys arrived as decimals (51.0) and are returned as "
              "integers; a wrong password was mapped to 403 and is now 401."],
        ["7", "Recorded the run in this report with a capture script that starts the gateway, calls every route and reads "
              "Trino's query list."],
    ], "build history of dataproduct_api.py", "Build steps", widths=[1.0, 16.0])
    R.p("Run it:", bold_prefix=None)
    R.mono("cd <repo>\nset -a; source .env; set +a\n"
           ".venv/bin/uvicorn --app-dir federation/rfd/api dataproduct_api:app --port 8088\n"
           "# OpenAPI (Swagger) page: http://localhost:8088/docs", size=7.5)
    R.p("Configuration (environment): TRINO_HOST and TRINO_PORT (the warehouse), API_ADMINS (users allowed to PUT and DELETE "
        "products; default: the manager), PRODUCTS_FILE (registry file), API_MAX_ROWS (row cap per response, default 10,000).",
        size=9)

    R.h(2, "3.4 Key code")
    R.p("Parameter binding: named placeholders become typed bind values.", bold_prefix="a) ")
    R.mono(code_of("select_only", "bind"), size=6.5)
    R.p("Connection as the caller, execution, error mapping.", bold_prefix="b) ")
    R.mono(code_of("connect", "trino_error", "run"), size=6.5)
    R.p("Asynchronous queries: POST returns 202 and a Location; the work runs in a thread.", bold_prefix="c) ")
    R.mono(code_of("_worker", "submit"), size=6.5)
    R.p("A product definition (built in; PUT takes the same JSON shape).", bold_prefix="d) ")
    R.mono('"customers-by-state": {\n'
           ' "description": "Customers of one home state and segment (Oracle), capped by limit",\n'
           ' "sql": "SELECT customer_id, full_name, email, segment, home_state, country_of_residence\n'
           '         FROM oracle.fed_demo.customer_profile WHERE home_state = :state AND segment = :segment\n'
           '         ORDER BY customer_id LIMIT :limit",\n'
           ' "params": {"state": {"type": "varchar", "default": "Maharashtra"},\n'
           '            "segment": {"type": "varchar", "default": "NRI"}, "limit": {"type": "integer", "default": 20}}}', size=6.5)

    R.h(2, "3.5 Design decisions")
    R.table(["Decision", "Why", "Alternative considered"], [
        ["Forward the caller's login to Trino", "Ranger masks, filters, denies and audits per caller with no new policy",
         "One service user (the CAI model API): simpler, but every caller gets that user's rights"],
        ["Named products, not free SQL, for reads", "A stable contract for applications; parameters validated before Trino",
         "Trino's own REST protocol (any SQL); kept for trusted analysts"],
        ["Bind parameters", "No SQL injection through parameters; typed values", "String formatting (rejected)"],
        ["SELECT/WITH only, one statement", "Sources stay read-only even if a product definition is wrong", "Rely on Ranger alone"],
        ["PUT/DELETE limited to API admins", "Product lifecycle is a governed action; reading stays open to all callers",
         "Anyone may define products (execution would still be governed)"],
        ["Async queries in memory", "Enough for the PoC; no extra component", "A queue and a results store (production)"],
        ["Validate PUT by planning with defaults as the caller", "A broken product is refused at PUT, not at first use",
         "EXPLAIN (does not accept bind parameters in Trino)"],
    ], "dataproduct_api.py", "Design decisions", widths=[4.4, 6.4, 6.2])

    # ---------- 4 API reference
    R.h(1, "4. API reference")
    R.table(["Verb", "Path", "Purpose", "Success", "Who"], [
        ["GET", "/health", "Gateway status", "200", "anyone"],
        ["GET", "/v1/products", "Catalogue of data products", "200", "any login"],
        ["GET", "/v1/products/{name}", "Definition: description, SQL, parameters", "200", "any login"],
        ["GET", "/v1/products/{name}/data?k=v", "Run the product with parameters (synchronous)", "200", "any login"],
        ["PUT", "/v1/products/{name}", "Create or replace a product (SELECT/WITH only)", "201 / 200", "API admins"],
        ["DELETE", "/v1/products/{name}", "Remove a product added with PUT", "204", "API admins"],
        ["GET", "/v1/customers/{id}", "One customer, as the caller may see it", "200", "any login"],
        ["POST", "/v1/queries", "Submit a product (+ params) or a SELECT asynchronously", "202 + Location", "any login"],
        ["GET", "/v1/queries/{id}", "State; columns and rows when FINISHED", "200", "submitter only"],
        ["DELETE", "/v1/queries/{id}", "Cancel the running Trino query", "202", "submitter only"],
    ], "dataproduct_api.py", "Endpoints", widths=[1.4, 4.8, 6.5, 2.0, 2.3])
    R.table(["Status", "Meaning in this API"], [
        ["400", "Unknown or ill-typed parameter, not SELECT/WITH, more than one statement, invalid name, Trino query error"],
        ["401", "No login, or Trino rejected the login (wrong password)"],
        ["403", "Ranger denied the caller (synchronous calls), or a non-admin tried PUT/DELETE"],
        ["404", "No such product or query; a customer outside the caller's row filter; another user's query id"],
        ["409", "PUT or DELETE on a built-in product"],
    ], "dataproduct_api.py", "Status codes", widths=[1.6, 15.4])

    # ---------- 5 products
    R.h(1, "5. Data products in the run")
    prod = next(c for c in C if c["path"] == "/v1/products")["response"]
    put = find("PUT replace", "manager")["request_body"]
    rows = [[p["name"], p["description"], ", ".join(f"{k} ({v.get('type')}{', default ' + str(v['default']) if 'default' in v else ''})"
                                                    for k, v in p["params"].items())] for p in prod]
    rows.append(["merchant-by-category (added with PUT, removed with DELETE)", put["description"],
                 ", ".join(f"{k} ({v['type']}, default {v['default']})" for k, v in put["params"].items())])
    R.table(["Product", "Description", "Parameters"], rows, evf.name, "Products", widths=[4.2, 7.6, 5.2])

    # ---------- 6 test run
    R.h(1, "6. Test run and outputs")
    R.h(2, "6.1 Setup")
    R.table(["Item", "Value"], [
        ["Date", f"{run_date} UTC (one run, {len(C)} calls)"],
        ["Gateway", f"localhost port {d['gateway'].split(':')[1].split()[0]} on the laptop, started by the capture script"],
        ["Client", f"Python requests {sw['requests']} on {d['client_os']}"],
        ["Trino", f"{d['trino']['version']}, warehouse trino-vw"],
        ["Callers", f"manager {N(d['api_admins'][0])} (API admin, Ranger admin group); analyst {N('federal02')} (masks, US row filter, no crm_interactions)"],
        ["Warm-up", f"one call before the run, {d['warmup_ms']} ms (workers already running)"],
    ], evf.name, "Run setup", widths=[3.0, 14.0])

    R.h(2, "6.2 Every call")
    R.table(["#", "Caller", "Verb", "Path", "HTTP", "ms", "Outcome"],
            [[str(i), ROLE[c["caller"]], c["method"], c["path"], str(c["status"]), str(c["client_ms"]), outcome(c)]
             for i, c in enumerate(C, 1)],
            evf.name, "All calls in order (ms: client wall time, gateway on the same machine)", font=6.5,
            widths=[0.7, 1.8, 1.3, 5.0, 1.0, 1.0, 6.2])

    R.h(2, "6.3 Same URL, two callers")
    R.table(["Call", "manager", "analyst"], [
        ["GET /v1/customers/51: email", m51["response"]["customer"]["email"], a51["response"]["customer"]["email"]],
        ["GET /v1/customers/51: card", m51["response"]["customer"]["credit_card"], a51["response"]["customer"]["credit_card"]],
        ["GET /v1/customers/1 (resident of IN)", str(find("row filter", "manager")["status"]), f"{find('row filter', 'analyst')['status']} (US row filter)"],
        ["customers-by-state (Maharashtra, 3): ids", ", ".join(f"{r[0]} ({r[5]})" for r in mst["response"]["rows"]),
         ", ".join(f"{r[0]} ({r[5]})" for r in ast_["response"]["rows"])],
        ["zone-spend-tiers (West): tiers", "; ".join(f"{r[0]} {r[1]} {r[2]:,}" for r in m_fin["rows"]),
         "; ".join(f"{r[0]} {r[1]} {r[2]:,}" for r in a_fin["rows"])],
        ["SELECT from crm_interactions", "-", f"FAILED: {denied['error']['error']}"],
    ], evf.name, "Governance seen through the API", font=7, widths=[4.2, 6.4, 6.4])
    R.p("The analyst's zone-spend-tiers result covers US residents only (NRI segment), because the row filter applies inside "
        "the federated join; the manager sees all segments.", size=9)

    R.h(2, "6.4 Requests and responses")
    shown = [
        ("GET a resource as the manager", m51), ("The same URL as the analyst", a51),
        ("GET product data with parameters (analyst)", ast_),
        ("PUT a new product (manager)", find("PUT create", "manager")),
        ("PUT by a non-admin (analyst)", find("PUT refused", "analyst")),
        ("PUT with a write statement (manager)", find("PUT refused", "manager")),
        ("POST an asynchronous query (analyst)", a_async[0]),
        ("GET the query straight after", a_async[1]),
        ("GET the query when finished", a_async[-1]),
        ("POST a query on a table Ranger denies, then GET", find("POST denied", "analyst", "GET")),
        ("DELETE a running query (cancel)", cancel[1]), ("GET it after the cancel", cancel[2]),
        ("DELETE a product (manager)", find("DELETE product", "manager", "DELETE")),
        ("Wrong password", find("auth", "wrong-password")),
    ]
    for title, c in shown:
        R.p(f"{title}: {c['method']} {c['path']} -> HTTP {c['status']} {c['reason']}"
            + (f", Location: {c['location']}" if c["location"] else "") + f" ({c['client_ms']} ms)", bold_prefix=None, size=9)
        body = ""
        if c["request_body"] is not None:
            body = "request body:\n" + jdump(c["request_body"]) + "\nresponse:\n"
        R.mono(body + (jdump(c["response"]) if c["response"] is not None else "(no body)"), size=6.3)

    # ---------- 7 trino log
    R.h(1, "7. Proof from Trino: which user ran each query")
    R.p("Read after the run from Trino's own query list (system.runtime.queries) as an admin. Every query the gateway ran "
        "carries the caller's user, not a service account, and the source rfd-dataproduct-api. Parameterised products appear "
        "as EXECUTE IMMEDIATE with the values in USING.")
    R.table(["Trino query id", "User", "State", "Error", "Statement (start)"],
            [[q["query_id"], q["user"], q["state"], q["error_code"] or "", q["query"][:95]] for q in TQ],
            evf.name, "Trino query list for the run's query ids (source rfd-dataproduct-api for all)", font=6.5,
            widths=[3.6, 1.8, 1.7, 2.6, 7.3])
    R.p("PUT validation queries (SELECT * FROM (...) LIMIT 0) also run as the caller; their ids are not returned by the API "
        "and are not in this table.", size=8.5, italic=True)

    # ---------- 8 options
    R.h(1, "8. Where this fits among the PoC's API options")
    R.table(["Option", "Identity at Trino and Ranger", "Interface", "Best for"], [
        ["CAI model API (D7)", "one service user for every caller", "fixed POST, JSON parameters; CAI keys", "apps that need one fixed query, hosted today"],
        ["Trino client protocol", "the caller", "any SQL: POST /v1/statement, then GET nextUri", "trusted analysts and tools"],
        ["Data product gateway (this report)", "the caller", "REST resources, GET/PUT/POST/DELETE, named products", "applications consuming governed data products"],
    ], "PoC API options", "API options", widths=[3.8, 3.8, 5.0, 4.4])

    # ---------- 9 production
    R.h(1, "9. Path to production")
    R.bullets([
        "Hosting: run the same application as a Cloudera AI Application or a container behind the bank's API gateway, with "
        "TLS on the gateway itself (in the PoC it listened on the laptop only).",
        "Login: replace HTTP Basic with a token (OAuth or JWT) and pass the identity to Trino the same way; Trino accepts JWT "
        "if the warehouse is configured for it (not tested in this PoC).",
        "Registry: keep product definitions in a governed store (a table or a repository) with review before publishing; "
        "version products (v1, v2) so consumers are not broken by a PUT.",
        "Asynchronous results: a queue and a results store instead of gateway memory, so results survive restarts and "
        "several gateway instances can serve them.",
        "Limits: per-caller rate limits and row caps (API_MAX_ROWS is 10,000 in the PoC); paging for large results.",
        "Warm capacity: after idle time the warehouse workers scale to zero and the first query waits for them (about 148 s "
        "observed the same day, outside this run); set a minimum worker count for API traffic.",
        "Audit: Trino and Ranger already audit per caller; add the gateway's access log to the same store.",
    ])

    # ---------- 10 caveats
    R.h(1, "10. Caveats")
    R.bullets([
        "One run on one day, gateway and client on the same laptop; client times include the laptop-to-warehouse network.",
        "Workers were warm (warm-up call before the run); cold-start time is not part of these numbers.",
        "No load test of the gateway; the D7 load test applies to the CAI model only.",
        "The analyst's rights come from the PoC's Ranger policies; the API adds no policy of its own beyond API_ADMINS.",
        "Customer names, emails and card numbers in the outputs are synthetic test data.",
    ])
    OUT.mkdir(parents=True, exist_ok=True)
    path = OUT / f"{NAME}.docx"
    R.doc.save(path)
    RB.LAST_TABLES = [(n, N(c) if c else c, [N(x) for x in first]) for n, c, first in R.tables]
    return path


def main() -> int:
    docx = build()
    pdf = RB.to_pdf(docx)
    bad = RB.orphan_check(pdf, RB.LAST_TABLES)
    pages = [ln for ln in subprocess.run(["pdfinfo", str(pdf)], capture_output=True, text=True).stdout.splitlines()
             if ln.startswith("Pages")][0]
    res = neutral.check_texts({"pdf": neutral.file_text(pdf), "docx": neutral.file_text(docx)})
    hits = {k: v for k, v in res.items() if not k.startswith("_") and any(v.values())}
    print(f"wrote {docx.relative_to(ROOT)} and {pdf.relative_to(ROOT)}; {pages} | table header check: {bad or 'ok'} | "
          f"neutral names: {'ok, 0 hits' if not hits else hits}")
    if hits:
        print(res.get("_examples"))
    return 1 if hits else 0


if __name__ == "__main__":
    raise SystemExit(main())
