#!/usr/bin/env python3
"""
Trino REST API PoC report: docs/reports/Trino_REST_API_PoC.docx and .pdf. Trino's own HTTP API captured with plain
HTTP calls (no client library, no gateway), and how it delivers governed data products natively. A separate report;
the benchmark report and the data product gateway report are not touched.

Every output is read from federation/rfd/api/evidence/trino_rest_*.json (capture_trino_rest_evidence.py). All text
passes through the neutral names and the built files are checked for real names.

  .venv/bin/python federation/rfd/api/capture_trino_rest_evidence.py     (fresh evidence; optional)
  .venv/bin/python federation/rfd/api/build_trino_rest_report.py
"""
from __future__ import annotations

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

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path.insert(0, str(ROOT / "federation/rfd/report"))
sys.path.insert(0, str(HERE))
import build_report as RB  # noqa: E402
import neutral  # noqa: E402
from neutral import N  # noqa: E402
from build_api_report import jdump  # noqa: E402

EV = HERE / "evidence"
OUT = ROOT / "docs/reports"
NAME = "Trino_REST_API_PoC"
LAKE = "iceberg.rsingh_spend_anl_fed"


def evidence():
    f = sorted(EV.glob("trino_rest_2*.json"))[-1]
    return json.loads(f.read_text()), f


# ------------------------------------------------------------------ figures
def protocol_figure(path: Path, steps: list[dict]):
    fig, ax = plt.subplots(figsize=(7.2, 3.3), dpi=170)
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 50)
    ax.axis("off")
    for x, t in ((14, "Client (any HTTP)"), (78, "Trino coordinator")):
        ax.add_patch(FancyBboxPatch((x - 11, 44), 22, 5, boxstyle="round,pad=0.3", fc="#EEF3F8", ec="#4A5A6A", lw=0.8))
        ax.text(x, 46.5, t, ha="center", va="center", fontsize=7.2, weight="bold", color="#1F3A5F")
        ax.plot([x, x], [2, 44], color="#9AA7B4", lw=0.8, ls="--")
    msgs = [("POST /v1/statement   body: SQL   headers: X-Trino-User, Catalog, Schema, Source", "->")]
    msgs.append((f"200: id, infoUri, nextUri, stats.state = {steps[0]['state']}", "<-"))
    for s in steps[1:]:
        msgs.append(("GET nextUri", "->"))
        extra = (" + columns" if s["has_columns"] else "") + (f" + {s['data_rows']} row(s)" if s["data_rows"] else "")
        msgs.append((f"200: state {s['state']}{extra}" + ("" if s["next"] else "   (no nextUri: done)"), "<-"))
    y = 41
    dy = 38 / max(len(msgs), 1)
    for text, d in msgs:
        a, b = (14, 78) if d == "->" else (78, 14)
        ax.add_patch(FancyArrowPatch((a, y), (b, y), arrowstyle="-|>", mutation_scale=7, lw=0.7,
                                     color="#2F5D8A" if d == "->" else "#C9772E"))
        ax.text(46, y + 0.6, text, ha="center", va="bottom", fontsize=5.6, color="#2B2B2B")
        y -= dy
    fig.tight_layout(pad=0.2)
    fig.savefig(path)
    plt.close(fig)


def product_figure(path: Path):
    fig, ax = plt.subplots(figsize=(7.4, 3.6), dpi=170)
    ax.set_xlim(0, 100)
    ax.set_ylim(0, 52)
    ax.axis("off")

    def box(x, y, w, h, title, lines, fc):
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.4,rounding_size=1.2", fc=fc, ec="#4A5A6A", lw=0.8))
        ax.text(x + w / 2, y + h - 2.4, title, ha="center", va="top", fontsize=7.4, weight="bold", color="#1F3A5F")
        ax.text(x + w / 2, y + h - 6.6, "\n".join(lines), ha="center", va="top", fontsize=6.0, color="#2B2B2B", linespacing=1.35)

    def arrow(x1, y1, x2, y2, label="", dy=1.2):
        ax.add_patch(FancyArrowPatch((x1, y1), (x2, y2), arrowstyle="-|>", mutation_scale=8, lw=0.8, color="#4A5A6A"))
        if label:
            ax.text((x1 + x2) / 2, (y1 + y2) / 2 + dy, label, ha="center", fontsize=5.6, color="#4A5A6A")

    box(1, 30, 18, 19, "Consumers", ["apps, services,", "BI, notebooks", "own login, or a", "service login +", "X-Trino-User"], "#EEF3F8")
    box(1, 4, 18, 20, "Product owner", ["CREATE OR REPLACE", "VIEW, COMMENT ON,", "DROP VIEW", "(same API)"], "#F4F1EA")
    ax.add_patch(FancyBboxPatch((25, 3), 47, 46, boxstyle="round,pad=0.4,rounding_size=1.2", fc="#FBFBFB", ec="#4A5A6A", lw=0.8))
    ax.text(48.5, 46.8, "Trino 481 (CDW virtual warehouse)", ha="center", va="top", fontsize=7.6, weight="bold", color="#1F3A5F")
    box(28, 30, 19, 13, "REST API", ["/v1/statement", "/v1/query", "/v1/info"], "#EEF3F8")
    box(50, 30, 19, 13, "Product schema", ["SECURITY INVOKER", "views = products", "comment = description"], "#EEF5EE")
    box(28, 7, 19, 17, "Session controls", ["prepared statements", "session limits", "source, client tags"], "#EEF3F8")
    box(50, 7, 19, 17, "Ranger", ["masks, row filters,", "denials, impersonation,", "audit per user"], "#F8EEEE")
    box(79, 36, 20, 12, "Iceberg lake", ["txn_fact"], "#EEF5EE")
    box(79, 20, 20, 12, "Oracle", ["customer_profile"], "#EEF5EE")
    box(79, 4, 20, 12, "MySQL", ["merchant_master"], "#EEF5EE")
    arrow(19, 40, 28, 38, "HTTPS")
    arrow(19, 14, 28, 34, "DDL", dy=-4)
    arrow(47, 36.5, 50, 36.5)
    arrow(59.5, 30, 59.5, 24)
    for y in (42, 26, 10):
        arrow(72, 36 if y == 42 else 30 if y == 26 else 24, 79, y)
    fig.tight_layout(pad=0.2)
    fig.savefig(path)
    plt.close(fig)


# ------------------------------------------------------------------ report
def build() -> Path:
    d, evf = evidence()
    C = d["cases"]
    run_date = d["collected_at"][:16].replace("T", " ")

    def case(name, login=None, i=0):
        xs = [c for c in C if c["case"] == name and (login is None or c.get("login") == login)]
        return xs[i]

    def num(name):
        return next(i for i, c in enumerate(C, 1) if c["case"] == name)

    def rows_s(c, n=6):
        return "; ".join(", ".join(str(v) for v in r) for r in c["rows"][:n])

    def err(c):
        e = c.get("error") or {}
        return f"{e.get('errorName')}: {e.get('message', '')[:90]}"

    trace = case("protocol trace")
    gm, ga = case("governance (source)", "manager"), case("governance (source)", "analyst")
    vm, va = case("data product view", "manager"), case("data product view", "analyst")
    fm, fa = case("federated aggregate", "manager"), case("federated aggregate", "analyst")
    imp, impr = case("impersonation"), case("impersonation refused")
    prep = case("PREPARE")
    added = {k.lower(): v for k, v in prep["session_headers_returned"].items()}["x-trino-added-prepare"]
    ex51, ex1 = case("EXECUTE (prepared header)", i=0), case("EXECUTE (prepared header)", i=1)
    sa, sm = case("session property", "analyst"), case("session property", "manager")
    page = case("paging 200k rows")
    canc = case("cancel")
    qres = [c for c in C if c["case"] == "query resource"]
    qlist = [c for c in C if c["case"] == "query list"]
    use = case("USE (session change)")
    life = [c for c in C if c["case"].startswith("lifecycle")]
    mb = page["bytes"] / 1e6

    R = RB.Report()
    R.doc.core_properties.author = "PoC team"
    R.doc.core_properties.last_modified_by = "PoC team"
    R.doc.core_properties.title = "Trino REST API: direct access to federated data products"
    for _ in range(4):
        R.doc.add_paragraph()
    tp = R.doc.add_paragraph()
    tp.alignment = WD_ALIGN_PARAGRAPH.CENTER
    r = tp.add_run("Trino REST API")
    r.bold = True
    r.font.size = Pt(24)
    r.font.color.rgb = RGBColor(0x1F, 0x3A, 0x5F)
    for line, sz in (("Direct API access to federated data products", 14),
                     ("PoC report: Trino's own HTTP API, exercised with plain HTTP calls (no driver, no gateway),", 10.5),
                     ("and how it delivers governed data products natively", 10.5), ("UC4 (expose federated data as an API)", 10.5),
                     (f"Measured {run_date} UTC", 10.5), (f"Report build {datetime.utcnow():%Y-%m-%d}", 10.5)):
        p = R.doc.add_paragraph()
        p.alignment = WD_ALIGN_PARAGRAPH.CENTER
        p.add_run(line).font.size = Pt(sz)
    R.page_break()

    # ---------- 1 summary
    R.h(1, "1. Summary")
    R.bullets([
        "Trino can be used directly as an API. Its client interface is HTTP and JSON: an application POSTs SQL to "
        "/v1/statement and follows nextUri with GET until the result is complete; DELETE cancels; /v1/query exposes the "
        "query as a resource. JDBC, the Python client and Hue use the same API underneath.",
        f"{len(C)} calls were made with plain HTTP (python requests, no Trino library) against the PoC warehouse, as a "
        "manager and as an analyst, covering discovery, federation, governance, impersonation, prepared statements, session "
        "controls, large results, cancel, monitoring, errors and a data product lifecycle.",
        "Governance is the caller's: the same request returned clear PII to the manager and hashed email, last-4 card and "
        "US-only rows to the analyst, directly from Oracle and through a federated view; a table outside the analyst's "
        "rights and a write attempt were refused with PERMISSION_DENIED.",
        "Data products need no extra component: a product is a SECURITY INVOKER view in a product schema (definition, "
        "description and columns discoverable through the same API), governed by Ranger per caller, read with prepared "
        "statements, and created, versioned and retired by its owner with CREATE OR REPLACE VIEW and DROP VIEW over the "
        "same API. All of these were run in this PoC.",
        f"Applications can log in once and act for each end user (X-Trino-User), so Ranger applies the end user's policies; "
        f"only principals that Ranger allows can do so (the analyst's attempt was refused).",
        f"A 200,000-row result arrived in {page['pages_with_data']} pages over {page['http_calls']} HTTP calls in "
        f"{page['wall_ms'] / 1000:.1f} s ({mb:.0f} MB of JSON). Large extracts are better served by parallel readers; "
        "Trino's spooled result protocol is not configured on this warehouse.",
    ])

    # ---------- 2 what it is
    R.h(1, "2. Trino's REST API")
    R.p("Trino exposes its coordinator over HTTPS. On the PoC warehouse it is the warehouse endpoint on port 443, with LDAP "
        "login (HTTP Basic) for workload users. There is no separate API product to install: every client, including JDBC, "
        "speaks this protocol.")
    R.table(["Verb", "Path", "Purpose", "Used here"], [
        ["POST", "/v1/statement", "Submit one SQL statement; the answer is a query id, infoUri, nextUri and state", "yes"],
        ["GET", "nextUri", "Next step of the query: state, columns, a page of rows, next nextUri; no nextUri = done", "yes"],
        ["DELETE", "nextUri", "Cancel the query", "yes"],
        ["GET", "/v1/query", "Queries visible to the caller (own queries; admins see all)", "yes"],
        ["GET", "/v1/query/{queryId}", "One query: user, source, client tags, state, error, statistics", "yes"],
        ["GET", "/v1/info, /v1/info/state", "Version, uptime, state; no login", "yes"],
    ], evf.name, "Endpoints", widths=[1.4, 3.6, 10.0, 2.0])
    R.table(["Request header", "Meaning"], [
        ["X-Trino-User", "User the query runs as (the login user, or another user if Ranger allows impersonation)"],
        ["X-Trino-Catalog, X-Trino-Schema", "Default catalog and schema for unqualified names"],
        ["X-Trino-Source", "Application name; shown in the query list and audit"],
        ["X-Trino-Client-Tags, X-Trino-Client-Info", "Free tags and text for usage tracking and resource groups"],
        ["X-Trino-Session", "Session properties for this call (e.g. query_max_run_time), subject to Ranger"],
        ["X-Trino-Prepared-Statement", "Prepared statements the client holds (name=URL-encoded SQL)"],
    ], evf.name, "Request headers used", widths=[5.4, 11.6])
    R.table(["Response header", "Returned when"], [
        ["X-Trino-Added-Prepare", "after PREPARE: the statement for the client to send back on EXECUTE"],
        ["X-Trino-Set-Catalog, X-Trino-Set-Schema", "after USE: the client's new defaults"],
        ["X-Trino-Set-Session", "after SET SESSION: the property for the client to send on later calls"],
    ], evf.name, "Response headers (the protocol is stateless; the client carries session state)", widths=[5.4, 11.6])
    png = RB.TMP / "trest_proto.png"
    protocol_figure(png, trace["steps"])
    R.image(png, 16, f"The exchange recorded for SELECT current_user (call {num('protocol trace')}): one POST and "
            f"{trace['http_calls'] - 1} GETs.", evf.name)

    # ---------- 3 method
    R.h(1, "3. How it was tested")
    R.table(["Item", "Value"], [
        ["Date", f"{run_date} UTC, one run of {len(C)} calls (after one warm-up query, {d['warmup_ms']} ms)"],
        ["Client", f"Python {d['client']['python']}, requests {d['client']['requests']}, {d['client']['os']}; no Trino library"],
        ["Server", f"Trino {d['trino']['version']}, warehouse trino-vw, HTTPS 443, LDAP login"],
        ["Callers", f"manager {N('rsingh')} (Ranger admin group); analyst {N('federal02')} (masks on PII, US row filter, "
                    "no crm_interactions)"],
        ["Changes", "none to the warehouse, connectors, catalogs or Ranger. One view was created, changed and dropped in the "
                    "PoC's own lake schema (section 5.2); no source was written to"],
        ["Evidence", f"{evf.name}: every request (SQL, headers without the login), every state, columns, first rows, errors"],
    ], evf.name, "Setup", widths=[2.6, 14.4])

    # ---------- 4 capabilities
    R.h(1, "4. Capabilities captured")
    cap = [
        ["Protocol", num("protocol trace"), "POST, then GET nextUri", f"{trace['http_calls']} calls, states " + " > ".join(dict.fromkeys(s['state'] for s in trace['steps']))],
        ["Discovery", num("discover catalogs"), "SHOW CATALOGS / SHOW TABLES / information_schema", "analyst sees only what it may use"],
        ["Federation", num("federated aggregate"), "one SQL over Iceberg + Oracle (view)", f"{len(fm['rows'])} groups, {fm['wall_ms']} ms"],
        ["Governance", num("governance (source)"), "same SQL, two users", "clear vs hashed / last-4, all vs US rows"],
        ["Denials", num("denied table"), "crm_interactions; CREATE TABLE", "PERMISSION_DENIED for both"],
        ["Impersonation", num("impersonation"), "manager login, X-Trino-User = analyst", "analyst's masks applied; reverse refused"],
        ["Parameters", num("EXECUTE IMMEDIATE"), "EXECUTE IMMEDIATE ... USING; PREPARE + header", "bind values, governed"],
        ["Session controls", num("session property"), "X-Trino-Session query_max_run_time=1s", "analyst refused; manager: EXCEEDED_TIME_LIMIT"],
        ["Usage tagging", num("client tags"), "Source, Client-Tags, Client-Info", "visible on /v1/query/{id}"],
        ["Large results", num("paging 200k rows"), "200,000 rows", f"{page['pages_with_data']} pages, {page['wall_ms'] / 1000:.1f} s"],
        ["Cancel", num("cancel"), "DELETE nextUri", f"HTTP {canc['cancel']['http_status']}; query USER_CANCELED"],
        ["Monitoring", num("query resource"), "GET /v1/query, /v1/query/{id}", "own queries only for the analyst; 403 on others"],
        ["Errors", num("syntax error"), "syntax, missing table, wrong or no login", "structured error; 401 for login"],
        ["Product lifecycle", num("lifecycle: create"), "CREATE OR REPLACE VIEW, COMMENT, DROP", "v1, v2, retired; analyst refused"],
    ]
    R.table(["Capability", "Call #", "How", "Result"], [[a, str(b), c, e] for a, b, c, e in cap], evf.name,
            "Capability matrix (call numbers: the list of every call in section 4.10)", font=7.5, widths=[2.8, 1.2, 6.2, 6.8])

    R.h(2, "4.1 Protocol walk-through")
    R.p("The first two responses of the exchange, as returned (rows abridged, statistics reduced to the main fields):", size=9)
    R.mono("POST /v1/statement\n" + jdump(trace["trace"][0]) + "\nGET nextUri\n" + jdump(trace["trace"][1]), size=6.2)
    last = trace["trace"][-1]
    R.p("The response that carries the result:", size=9)
    R.mono(jdump(next(t for t in trace["trace"] if t.get("data")) if any(t.get("data") for t in trace["trace"]) else last), size=6.2)
    R.p("Numbers keep their SQL type: bigint and double arrive as JSON numbers, decimal (Oracle NUMBER) as a string so no "
        "precision is lost, timestamps as strings with the time zone.", size=9)

    R.h(2, "4.2 Discovery: what a caller can find")
    R.table(["Call", "As", "Result"], [
        ["SHOW CATALOGS", "analyst", ", ".join(r[0] for r in case("discover catalogs")["rows"])],
        ["SHOW TABLES ... LIKE 'v_%'", "analyst", ", ".join(r[0] for r in case("discover tables")["rows"])],
        ["information_schema.columns of v_customer_tier_90d", "analyst",
         ", ".join(f"{r[0]} {r[1]}" for r in case("discover columns")["rows"])],
        ["SHOW CREATE VIEW v_customer_tier_90d", "manager", "the full definition, SECURITY INVOKER (section 5)"],
    ], evf.name, "Discovery through the API", font=7.5, widths=[5.0, 1.6, 10.4])

    R.h(2, "4.3 Federation and governance in one call")
    R.table(["Request", "manager", "analyst"], [
        ["Oracle customer_profile, ids 1, 2, 51", rows_s(gm), rows_s(ga)],
        ["Product view v_customer_tier_90d, ids 1, 51, 339 (Iceberg 2 B rows + Oracle)", rows_s(vm), rows_s(va)],
        ["Tier x residence over the whole view", rows_s(fm), rows_s(fa)],
        ["Server time (ms) of the three", f"{gm['final_stats']['elapsedTimeMillis']}, {vm['final_stats']['elapsedTimeMillis']}, {fm['final_stats']['elapsedTimeMillis']}",
         f"{ga['final_stats']['elapsedTimeMillis']}, {va['final_stats']['elapsedTimeMillis']}, {fa['final_stats']['elapsedTimeMillis']}"],
    ], evf.name, "Same requests, two callers", font=6.8, widths=[4.0, 6.5, 6.5])
    R.table(["Request (analyst)", "Result"], [
        ["SELECT count(*) FROM mysql.fed_demo.crm_interactions", err(case("denied table"))],
        [f"CREATE TABLE {LAKE}.rest_api_write_test AS SELECT 1", err(case("denied write"))],
    ], evf.name, "Refusals", font=7.5, widths=[7.5, 9.5])

    R.h(2, "4.4 Impersonation: one service login, each end user's rights")
    R.p("An application logs in with its own credentials and sets X-Trino-User to the end user. Trino asks Ranger whether "
        "the login may act as that user; if so, the query runs, is governed and is audited as the end user.")
    R.table(["Login", "X-Trino-User", "Result"], [
        [N("rsingh"), N("federal02"), "allowed; " + rows_s(imp)],
        [N("federal02"), N("rsingh"), err(impr)],
    ], evf.name, "Impersonation", font=7.5, widths=[2.6, 2.6, 11.8])

    R.h(2, "4.5 Parameterised queries")
    R.p("Two native ways to send values separately from the SQL text:", size=9.5)
    R.table(["Call", "Result"], [
        ["EXECUTE IMMEDIATE 'SELECT ... WHERE customer_id = ?' USING 51", rows_s(case("EXECUTE IMMEDIATE"))],
        ["PREPARE cust_by_id FROM SELECT ... WHERE customer_id = ?", f"update type {prep['update_type']}; response header "
         f"X-Trino-Added-Prepare: {added[:70]}..."],
        ["EXECUTE cust_by_id USING 51  (header X-Trino-Prepared-Statement)", rows_s(ex51)],
        ["EXECUTE cust_by_id USING 1   (same header)", f"{ex1['row_count']} rows (customer 1 is outside the US row filter)"],
    ], evf.name, "Prepared statements over REST (analyst)", font=7.2, widths=[7.6, 9.4])

    R.h(2, "4.6 Session controls and usage tagging")
    tagged = next(c for c in qres if c["login"] == "manager" and isinstance(c["body"], dict) and c["body"].get("clientTags"))
    R.table(["Call", "Result"], [
        ["analyst: X-Trino-Session query_max_run_time=1s", err(sa)],
        ["manager: the same header on the federated aggregate", err(sm)],
        ["analyst: USE oracle.fed_demo", "response headers " + ", ".join(f"{k}: {v}" for k, v in use["session_headers_returned"].items())],
        ["analyst: X-Trino-Source, X-Trino-Client-Tags, X-Trino-Client-Info",
         f"GET /v1/query/{{id}}: source {tagged['body']['source']}, tags {', '.join(tagged['body']['clientTags'])}, "
         f"info '{tagged['body']['clientInfo']}', user {tagged['body']['user']}"],
    ], evf.name, "Session controls", font=7.2, widths=[6.4, 10.6])
    R.p("Session properties are governed: Ranger decides which users may set which property, so a consumer cannot lift "
        "its own limits.", size=9)

    R.h(2, "4.7 Large results")
    R.p(f"SELECT * of 200,000 rows (14 columns) from a lake table: {page['pages_with_data']} pages with data, "
        f"{page['http_calls']} HTTP calls, {mb:.1f} MB of JSON, {page['wall_ms'] / 1000:.2f} s end to end "
        f"({200000 / page['wall_ms'] * 1000:,.0f} rows/s) from the laptop. Each page is one GET; the client must follow "
        "nextUri to the end. The result streams through the coordinator; the client fetch study measured the same limit "
        "on JDBC, and parallel readers (several queries on slices) raise throughput.", size=9.5)

    R.h(2, "4.8 Cancel and monitoring")
    cq = next(c for c in qres if isinstance(c["body"], dict) and c["body"].get("errorCode") == "USER_CANCELED")
    other = next(c for c in qres if c["login"] == "analyst" and not isinstance(c["body"], dict))
    R.table(["Call", "Result"], [
        ["analyst: DELETE nextUri while RUNNING", f"HTTP {canc['cancel']['http_status']} after {canc['cancel']['after_ms']} ms"],
        ["manager: GET /v1/query/{id} of that query", f"state {cq['body']['state']}, error {cq['body']['errorCode']}, user {cq['body']['user']}"],
        ["analyst: GET /v1/query (list)", f"{qlist[0]['body']['count']} queries, users: {', '.join(qlist[0]['body']['users'])}"],
        ["manager: GET /v1/query (list)", f"{qlist[1]['body']['count']} queries, users: {', '.join(qlist[1]['body']['users'])}"],
        ["analyst: GET /v1/query/{id} of a manager query", f"HTTP {other['http_status']}"],
    ], evf.name, "Cancel and query resources", font=7.5, widths=[6.4, 10.6])

    R.h(2, "4.9 Errors")
    syn, miss = case("syntax error"), case("missing table")
    wp, nl = case("wrong password"), case("no login")
    R.table(["Call", "HTTP", "Error"], [
        ["SELEC 1", "200, then FAILED", f"{syn['error']['errorName']} ({syn['error']['errorType']}) at line "
         f"{syn['error']['errorLocation']['lineNumber']}, column {syn['error']['errorLocation']['columnNumber']}"],
        ["SELECT from a missing table", "200, then FAILED", f"{miss['error']['errorName']}: {miss['error']['message'][:70]}"],
        ["wrong password", str(wp["http_status"]), wp["response_text"][:60].strip()],
        ["no login", str(nl["http_status"]), nl["response_text"][:60].strip()],
    ], evf.name, "Errors", font=7.5, widths=[4.2, 2.6, 10.2])
    R.p("A query error is part of the protocol (HTTP 200 with an error object: name, code, type, location); login problems "
        "are HTTP errors before a query exists.", size=9)

    R.h(2, "4.10 Every call")
    rows = []
    for i, c in enumerate(C, 1):
        if "sql" in c:
            res = c.get("final_state") or ""
            if c.get("error"):
                res = c["error"]["errorName"]
            elif c.get("cancel"):
                res = "canceled (DELETE 204)"
            elif c.get("http_status") != 200:
                res = f"HTTP {c['http_status']}"
            who = c.get("login") or "none"
            if c.get("x_trino_user") and c.get("login_user") and c["x_trino_user"] != c["login_user"]:
                who += f" as {c['x_trino_user']}"
            rows.append([str(i), c["case"], who, c["sql"][:80] + ("..." if len(c["sql"]) > 80 else ""), res,
                         str(c.get("row_count", "")), str(c.get("http_calls", 1)), str(c.get("wall_ms", ""))])
        else:
            rows.append([str(i), c["case"], c.get("login") or "none", f"GET {c['path']}", f"HTTP {c['http_status']}", "", "1",
                         str(c.get("wall_ms", ""))])
    R.table(["#", "Case", "Login", "Request", "Result", "Rows", "HTTP calls", "ms"], rows, evf.name,
            "All calls in order (ms: client wall time from the laptop)", font=6.2,
            widths=[0.6, 2.6, 1.9, 6.3, 2.3, 1.1, 1.1, 1.1])

    # ---------- 5 data products
    R.h(1, "5. Data products on Trino's native API")
    R.p("A data product needs to be discoverable, described, addressable, governed, parameterisable, owned and versioned, "
        "and its use must be traceable. Each of these is a native Trino mechanism reachable through the same REST API:")
    R.table(["Data product need", "Native Trino mechanism", "Shown in call"], [
        ["Addressable", "catalog.schema.view, e.g. iceberg.<product schema>.v_customer_tier_90d", "#" + str(num("data product view"))],
        ["Discoverable", "SHOW TABLES, information_schema (each caller sees only what it may use)", f"#{num('discover catalogs')}-#{num('discover columns')}"],
        ["Described (contract)", "columns and types (information_schema), definition (SHOW CREATE VIEW), COMMENT ON VIEW", f"#{num('discover columns')}, #{num('lifecycle: describe')}"],
        ["Governed per consumer", "SECURITY INVOKER views + Ranger masks, row filters, denials", f"#{num('data product view')}, #{num('governance (source)')}"],
        ["Parameterised reads", "PREPARE / EXECUTE ... USING, EXECUTE IMMEDIATE", f"#{num('EXECUTE IMMEDIATE')}-#{num('EXECUTE (prepared header)') + 1}"],
        ["App access for many end users", "service login + X-Trino-User (Ranger impersonation)", "#" + str(num("impersonation"))],
        ["Federated content", "one view over Iceberg, Oracle and MySQL", "#" + str(num("federated aggregate"))],
        ["Owned and versioned", "CREATE OR REPLACE VIEW / DROP VIEW by the owner; consumers refused", f"#{num('lifecycle: create')}-#{num('lifecycle: after drop')}"],
        ["Guardrails", "Ranger-governed session properties (time, memory limits), resource groups", "#" + str(num("session property"))],
        ["Usage tracking and audit", "X-Trino-Source, client tags, /v1/query; Ranger audit per user", "#" + str(num("query resource"))],
    ], evf.name, "Data product needs and native mechanisms", font=7.3, widths=[3.6, 10.8, 2.6])
    png = RB.TMP / "trest_dp.png"
    product_figure(png)
    R.image(png, 16.5, "Data products natively in Trino: views in a product schema, consumed and managed through the REST API.",
            "this PoC")

    R.h(2, "5.1 The product views of the PoC")
    R.p("The PoC schema already holds four views that serve as data products: v_customer_spend_360 (transactions joined with "
        "Oracle customers and MySQL merchants), v_customer_tier_90d (90-day tiers), v_zone_category_monthly and "
        "v_failure_heatmap. They are SECURITY INVOKER: the view runs with the reader's rights, so Ranger's masks and filters "
        "on the underlying tables apply to each consumer, as the analyst's results in section 4.3 show. (A SECURITY DEFINER "
        "view would run with the owner's rights instead.) Definition of the tier product:", size=9.5)
    R.mono(case("product definition")["rows"][0][0], size=6.3, max_lines=40)

    R.h(2, "5.2 Product lifecycle over the API")
    R.p("A new product, dp_online_merchants (MySQL), was published, read, changed to a v2 and retired, all through "
        "POST /v1/statement:", size=9.5)
    lrows = []
    for c in life:
        res = c["error"]["errorName"] + ": " + c["error"]["message"][:60] if c.get("error") else \
            (c.get("update_type") or "") + (f" {c['row_count']} rows: " + rows_s(c, 2) if c.get("rows") else "")
        if c["case"] == "lifecycle: describe":
            res = "definition with COMMENT 'Data product: online merchants (MySQL). Owner: PoC team. v1' and SECURITY INVOKER"
        lrows.append([c["case"].replace("lifecycle: ", ""), c["login"], c["sql"][:90] + ("..." if len(c["sql"]) > 90 else ""), res[:150]])
    R.table(["Step", "As", "SQL", "Result"], lrows, evf.name, "Lifecycle of a data product", font=6.8, widths=[2.0, 1.6, 6.6, 6.8])

    R.h(2, "5.3 What a consumer application sends")
    R.mono(
        "# 1. find products\n"
        "POST /v1/statement   SHOW TABLES FROM iceberg.<product schema>\n"
        "# 2. read the contract\n"
        "POST /v1/statement   SELECT column_name, data_type FROM iceberg.information_schema.columns\n"
        "                     WHERE table_schema = '<product schema>' AND table_name = 'v_customer_tier_90d'\n"
        "# 3. prepare once, execute with values\n"
        "POST /v1/statement   PREPARE tier_by_id FROM SELECT * FROM iceberg.<product schema>.v_customer_tier_90d\n"
        "                     WHERE customer_id = ?          -> response header X-Trino-Added-Prepare\n"
        "POST /v1/statement   EXECUTE tier_by_id USING 51      header X-Trino-Prepared-Statement: tier_by_id=<encoded SQL>\n"
        "# every call: headers X-Trino-User (end user), X-Trino-Source (application); GET each nextUri to the end\n"
        "\n"
        "curl -s -X POST https://<warehouse host>/v1/statement -u <user> \\\n"
        "  -H 'X-Trino-User: <user>' -H 'X-Trino-Source: <app>' \\\n"
        "  -d \"SELECT * FROM iceberg.<product schema>.v_customer_tier_90d WHERE customer_id = 51\"", size=6.6)

    R.h(2, "5.4 What the native API does not provide")
    R.table(["Need", "Native API", "Options"], [
        ["Resource-style URLs (GET /customers/51)", "no: the request is SQL", "a thin REST facade over the same API (see below)"],
        ["API keys, quotas, rate limits per app", "no", "the bank's API gateway in front; Trino resource groups for concurrency"],
        ["One response with all rows", "no: pages via nextUri", "client libraries do the loop; spooled protocol for large results (not configured here)"],
        ["Token login", "JWT and OAuth 2.0 are Trino authenticators", "warehouse configuration; not tested in this PoC"],
    ], evf.name, "Gaps", font=7.5, widths=[4.6, 4.6, 7.8])
    R.p("A separate PoC report, Federated Data Product API on Trino, shows one such facade: GET, PUT, POST and DELETE routes "
        "that call this API with the caller's login. It is optional; everything in this report works without it.", size=9)

    # ---------- 6 production
    R.h(1, "6. Production notes")
    R.bullets([
        "Product schema: keep products in their own schema with SECURITY INVOKER views; grant consumers read on the views' "
        "underlying objects through Ranger (as for SQL users), and product owners the right to create views there.",
        "Applications: use a service login with an impersonation policy limited to the users or groups that application "
        "serves, and set X-Trino-Source so usage and audit are per application.",
        "Limits: give each application a resource group and allow it only the session properties it needs.",
        "Warm capacity: after idle time the warehouse workers scale to zero and the first query waits for them; set a "
        "minimum worker count for API traffic.",
        "Large extracts: read in parallel slices, or enable Trino's spooled result protocol at the platform level.",
    ])

    # ---------- 7 caveats
    R.h(1, "7. Caveats")
    R.bullets([
        "One run on one day from a laptop; times include the laptop-to-warehouse network. Workers were warm.",
        "No load or concurrency test of the REST API.",
        "Login by HTTP Basic (LDAP) only; JWT and OAuth 2.0 were not tested.",
        "Customer names, emails and card numbers are synthetic test data.",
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
