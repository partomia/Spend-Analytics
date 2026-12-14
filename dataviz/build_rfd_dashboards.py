#!/usr/bin/env python3
"""
RFD 2B step 4: the "RFD PoC - ..." dashboards in Cloudera Data Visualization, through Trino.

Reuses dataviz/build_dashboard.py (the same record builders, export format, import and workspace
move) with this PoC's own connection, workspace, datasets and dashboards; Spend's dashboard is not
touched. Datasets read the Trino views of federation/rfd/rfd_views.sql (iceberg.rsingh_spend_anl_fed),
over the CDV connection rsingh-rfd-poc-trino (Trino VW, iceberg catalog). Every visual has a date
range in its query: a month_start / txn_date filter, or the view's own rolling 90 days (tiers).

  .venv/bin/python dataviz/build_rfd_dashboards.py --views      # (re)create the Trino views
  .venv/bin/python dataviz/build_rfd_dashboards.py              # write dataviz/rfd_dashboards.json, import, move
  .venv/bin/python dataviz/build_rfd_dashboards.py --no-import  # write the file only
  .venv/bin/python dataviz/build_rfd_dashboards.py --verify     # every visual through the CDV Data API, timed
  .venv/bin/python dataviz/build_rfd_dashboards.py --analyst    # "RFD PoC - Governance (analyst)": connection
                                                                # as FED_ANALYST_USER, dataset, import, verify

Needs SPEND_CDV_URL / SPEND_CDV_API_KEY and the Trino settings in .env. Secrets are never printed.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT), str(ROOT / "dataviz"), str(ROOT / "federation"), str(ROOT / "federation" / "rfd")]
from dotenv import load_dotenv  # noqa: E402

load_dotenv(ROOT / ".env")
import build_dashboard as bd  # noqa: E402
from run_uc2_uc3 import statements, trino  # noqa: E402

OUT = ROOT / "dataviz" / "rfd_dashboards.json"
ANALYST_OUT = ROOT / "dataviz" / "rfd_dashboards_analyst.json"
LOGS = ROOT / "federation" / "rfd" / "logs"
DB = "iceberg.rsingh_spend_anl_fed"
bd.DB = DB
bd.CONNECTION = "rsingh-rfd-poc-trino"
bd.WORKSPACE = "RFD PoC"
bd.DATASET_PK0 = 9100

DATASETS = {   # key: (name, view, integer columns that are dimensions)
    # pre-aggregate table (same columns as the view v_zone_category_monthly), refreshed by the CDE job
    # rsingh-spend-anl-fed-agg-refresh (cde/jobs/fed/refresh_exec_agg.py): Executive + ATM-share visuals
    "rfd_zcm": ("RFD PoC - Zone category monthly", "agg_zone_category_monthly", set()),
    "rfd_fail": ("RFD PoC - Failure heatmap", "v_failure_heatmap", {"hour_of_day"}),
    "rfd_360": ("RFD PoC - Customer spend 360", "v_customer_spend_360", {"customer_id"}),
    "rfd_tier": ("RFD PoC - Customer tier 90d", "v_customer_tier_90d", {"customer_id"}),
}
bd.DATASETS = DATASETS

M36 = ["[month_start] >= DATE '2024-01-01'", "[month_start] < DATE '2027-01-01'"]
L12 = ["[month_start] >= DATE '2026-01-01'", "[month_start] < DATE '2027-01-01'"]
Y2 = ["[month_start] >= DATE '2025-01-01'", "[month_start] < DATE '2027-01-01'"]
CRORE = "round(sum([amount_inr]) / 10000000, 1)"
FAIL_PCT = "round(100.0 * sum([failed_txns]) / sum([txns]), 2)"
UPI = "[channel] LIKE 'UPI%'"
DEC = ["[txn_date] >= DATE '2026-12-31'", "[txn_date] <= DATE '2026-12-31'"]

DASHBOARDS = [
    dict(key="rfd-executive", pk=9000, vpk=9200, ds="rfd_zcm", title="RFD PoC - Executive",
         subtitle="2B transactions, 36 months, Iceberg through Trino (synthetic data)", sheets=[
        ("Executive", [
            dict(type="kpi", ds="rfd_zcm", title="Spend 2026 (INR crore)", measures=[(CRORE, "Spend (crore)")],
                 filters=L12, pos=(1, 1, 21, 10)),
            dict(type="kpi", ds="rfd_zcm", title="Transactions 2026 (millions)",
                 measures=[("round(sum([txns]) / 1000000, 1)", "Transactions (M)")], filters=L12, pos=(22, 1, 21, 10)),
            dict(type="kpi", ds="rfd_zcm", title="Spend growth 2026 vs 2025 (%)",
                 measures=[("round(100 * (sum(case when year([month_start]) = 2026 then [amount_inr] else 0 end) / "
                            "sum(case when year([month_start]) = 2025 then [amount_inr] else 0 end) - 1), 1)", "YoY %")],
                 filters=Y2, pos=(43, 1, 22, 10)),
            dict(type="trellis-lines", ds="rfd_zcm", title="Monthly spend by channel, 36 months (INR crore)",
                 x=[("month_start", "Month")], measures=[(CRORE, "Spend (crore)")], color=[("channel", "Channel")],
                 filters=M36, pos=(1, 11, 64, 24)),
            dict(type="trellis-bars", ds="rfd_zcm", title="YoY spend growth by channel, 2026 vs 2025 (%)",
                 x=[("channel", "Channel")],
                 measures=[("round(100 * (sum(case when year([month_start]) = 2026 then [amount_inr] else 0 end) / "
                            "sum(case when year([month_start]) = 2025 then [amount_inr] else 0 end) - 1), 1)", "YoY %")],
                 filters=Y2, sort_desc=True, pos=(1, 35, 32, 22)),
            dict(type="trellis-bars", ds="rfd_zcm", title="Top 10 states by spend, 2026 (INR crore)",
                 x=[("state", "State")], measures=[(CRORE, "Spend (crore)")], filters=L12, sort_desc=True, limit=10,
                 pos=(33, 35, 32, 22)),
            dict(type="table", ds="rfd_zcm", title="Zone x category spend, 2026 (INR crore; heat-map grid as a table)",
                 dims=[("zone", "Zone"), ("category", "Category")], measures=[(CRORE, "Spend (crore)")],
                 filters=L12, sort_measure_desc=True, pos=(1, 57, 64, 26)),
        ])]),
    dict(key="rfd-tiering", pk=9001, vpk=9300, ds="rfd_tier", title="RFD PoC - Customer tiering",
         subtitle="D3 tiers (rolling 90 days to the newest transaction), lake + Oracle customer master", sheets=[
        ("Tiering", [
            dict(type="kpi", ds="rfd_tier", title="PLATINUM customers", measures=[("sum(1)", "Customers")],
                 filters=["[tier] = 'PLATINUM'"], pos=(1, 1, 21, 10)),
            dict(type="kpi", ds="rfd_tier", title="GOLD customers", measures=[("sum(1)", "Customers")],
                 filters=["[tier] = 'GOLD'"], pos=(22, 1, 21, 10)),
            dict(type="kpi", ds="rfd_tier", title="NRI customers active in 90 days", measures=[("sum(1)", "Customers")],
                 filters=["[residence] = 'NRI'"], pos=(43, 1, 22, 10)),
            dict(type="trellis-bars", ds="rfd_tier", title="Customers by tier and segment",
                 x=[("segment", "Segment")], measures=[("sum(1)", "Customers")], color=[("tier", "Tier")],
                 sort_desc=True, pos=(1, 11, 32, 24)),
            dict(type="trellis-bars", ds="rfd_tier", title="Customers by tier and home zone",
                 x=[("home_zone", "Home zone")], measures=[("sum(1)", "Customers")], color=[("tier", "Tier")],
                 sort_desc=True, pos=(33, 11, 32, 24)),
            dict(type="trellis-bars", ds="rfd_tier", title="NRI customers by country of residence and tier",
                 x=[("country_of_residence", "Country")], measures=[("sum(1)", "Customers")], color=[("tier", "Tier")],
                 filters=["[residence] = 'NRI'"], sort_desc=True, pos=(1, 35, 32, 22)),
            dict(type="table", ds="rfd_tier", title="Average 90-day spend by tier and segment (INR)",
                 dims=[("tier", "Tier"), ("segment", "Segment")],
                 measures=[("round(avg([spend_90d]), 0)", "Avg 90-day spend"), ("sum(1)", "Customers")],
                 sort_dim="tier", pos=(33, 35, 32, 22)),
        ])]),
    dict(key="rfd-operations", pk=9002, vpk=9400, ds="rfd_fail", title="RFD PoC - Operations",
         subtitle="Failure rates by channel, hour and state; the UPI outage (Maharashtra, Aug-2025); the ATM decline",
         sheets=[
        ("Operations", [
            dict(type="trellis-bars", ds="rfd_fail", title="Failure rate by channel, 2026 (%)",
                 x=[("channel", "Channel")], measures=[(FAIL_PCT, "Failure %")], filters=L12, sort_desc=True,
                 pos=(1, 1, 32, 22)),
            dict(type="trellis-lines", ds="rfd_fail", title="Failure rate by hour of day and channel, 2026 (%)",
                 x=[("hour_of_day", "Hour")], measures=[(FAIL_PCT, "Failure %")], color=[("channel", "Channel")],
                 filters=L12, sort_dim="hour_of_day", pos=(33, 1, 32, 22)),
            dict(type="trellis-bars", ds="rfd_fail", title="UPI failure rate by state, Aug-2025 (%): the outage",
                 x=[("state", "State")], measures=[(FAIL_PCT, "Failure %")],
                 filters=[UPI, "[month_start] >= DATE '2025-08-01'", "[month_start] < DATE '2025-09-01'"],
                 sort_desc=True, limit=10, pos=(1, 23, 32, 22)),
            dict(type="trellis-lines", ds="rfd_fail", title="UPI failure rate, Maharashtra vs all states, 2025 (%)",
                 x=[("month_start", "Month")],
                 measures=[("round(100.0 * sum(case when [state] = 'Maharashtra' then [failed_txns] else 0 end) / "
                            "sum(case when [state] = 'Maharashtra' then [txns] else 0 end), 2)", "Maharashtra %"),
                           (FAIL_PCT, "All states %")],
                 filters=[UPI, "[month_start] >= DATE '2025-01-01'", "[month_start] < DATE '2026-01-01'"],
                 pos=(33, 23, 32, 22)),
            dict(type="trellis-lines", ds="rfd_zcm", title="ATM share of transactions, 36 months (%): the decline",
                 x=[("month_start", "Month")],
                 measures=[("round(100.0 * sum(case when [channel] = 'ATM' then [txns] else 0 end) / sum([txns]), 2)",
                            "ATM %")], filters=M36, pos=(1, 45, 64, 22)),
        ])]),
    dict(key="rfd-governance", pk=9003, vpk=9500, ds="rfd_360", title="RFD PoC - Governance",
         subtitle="Federated customer 360 (lake + Oracle + MySQL). Open as the analyst and as the manager: "
                  "Ranger masks email and card and filters rows for the analyst",
         sheets=[
        ("Governance", [
            dict(type="kpi", ds="rfd_360", title="Customers with spend on 31-Dec-2026 (row filter: analyst sees US only)",
                 measures=[("count(distinct [customer_id])", "Customers")], filters=DEC, pos=(1, 1, 32, 10)),
            dict(type="trellis-bars", ds="rfd_360", title="Spend on 31-Dec-2026 by residence (INR lakh)",
                 x=[("residence", "Residence")], measures=[("round(sum([amount_inr]) / 100000, 1)", "Spend (lakh)")],
                 filters=DEC, pos=(33, 1, 32, 10)),
            dict(type="table", ds="rfd_360", title="Top 20 customers, Kerala, 31-Dec-2026: masked vs clear PII",
                 dims=[("customer_id", "Customer"), ("full_name", "Name"), ("email", "Email"),
                       ("credit_card", "Card"), ("country_of_residence", "Residence")],
                 measures=[("round(sum([amount_inr]), 2)", "Spend (INR)")],
                 filters=DEC + ["[home_state] = 'Kerala'"], sort_measure_desc=True, limit=20, pos=(1, 11, 64, 26)),
        ])]),
]

TYPE_MAP = {"varchar": "STRING", "char": "STRING", "bigint": "BIGINT", "integer": "INT", "smallint": "INT",
            "tinyint": "INT", "double": "DOUBLE", "real": "DOUBLE", "decimal": "DECIMAL", "date": "DATE",
            "timestamp": "TIMESTAMP", "boolean": "BOOLEAN"}


def column_types(key: str) -> dict[str, str]:
    cur = trino("iceberg", "rsingh_spend_anl_fed").cursor()
    cur.execute(f"DESCRIBE {DATASETS[key][1]}")
    return {r[0]: TYPE_MAP.get(r[1].split("(")[0].split(" ")[0], "STRING") for r in cur.fetchall()}


def use(d: dict) -> None:
    """Point build_dashboard's globals at one RFD dashboard."""
    bd.SHEETS, bd.DASHBOARD_PK, bd.VISUAL_PK0 = d["sheets"], d["pk"], d["vpk"]
    bd.DASHBOARD = {k: d[k] for k in ("key", "pk", "ds", "title", "subtitle")} | {"sheets": d["sheets"]}


def build(conn_id: int, ws_id: int, version: dict, types: dict) -> dict:
    merged, datasets = None, {}
    for d in DASHBOARDS:
        use(d)
        doc = bd.build(conn_id, ws_id, version, types)
        doc["dashboards"][0]["fields"]["report_description"] = "docs/RFD_CDV_DASHBOARD.md"
        for ds in doc["datasets"]:
            src = ("cde/jobs/fed/refresh_exec_agg.py, pre-aggregate" if "agg_" in ds["fields"]["dataset_detail"]
                   else "federation/rfd/rfd_views.sql")
            ds["fields"]["dataset_description"] = f"{ds['fields']['dataset_detail']} ({src})"
            if ds["pk"] in datasets:
                datasets[ds["pk"]]["fields"]["dashboards"] += ds["fields"]["dashboards"]
            else:
                datasets[ds["pk"]] = ds
        if merged is None:
            merged = doc
        else:
            merged["dashboards"] += doc["dashboards"]
            merged["visuals"] += doc["visuals"]
    merged["datasets"] = list(datasets.values())
    return merged


def verify(viz, only: str | None = None) -> list[dict]:
    """Every visual's query through the CDV Data API (CDV -> Trino), timed: the visual's load time.
    only: a substring of the dashboard title (e.g. "Executive") to time just that dashboard."""
    ids = {d["name"]: d["id"] for d in viz.get("/arc/adminapi/v1/datasets")}
    out = []
    for d in DASHBOARDS:
        if only and only.lower() not in d["title"].lower():
            continue
        for sheet, items in d["sheets"]:
            for v in items:
                dims = v.get("dims", []) + v.get("x", []) + v.get("color", [])
                dsreq = {"version": 1, "type": "SQL", "limit": v.get("limit", 1000),
                         "dimensions": [{"type": "SIMPLE", "expr": f"[{c}] as '{a}'"} for c, a in dims],
                         "aggregates": [{"expr": f"{e} as '{a}'"} for e, a in v["measures"]],
                         "filters": v.get("filters", []), "dataset_id": ids[DATASETS[v["ds"]][0]]}
                t = time.time()
                r = viz.s.post(viz.url + "/arc/api/data", data={"version": 1, "dsreq": json.dumps(dsreq)}, timeout=600)
                secs = round(time.time() - t, 1)
                rows = json.loads(r.json()["rows"]) if r.status_code == 200 and "rows" in r.text else None
                ok = bool(rows)
                rec = {"dashboard": d["title"], "visual": v["title"], "seconds": secs, "ok": ok,
                       "rows": len(rows) if rows is not None else None,
                       "first": rows[0] if rows else r.text[:200]}
                out.append(rec)
                print(f"{'ok  ' if ok else 'FAIL'} {secs:6.1f}s {d['title']} / {v['title']}: "
                      f"{rec['rows']} rows, first {str(rec['first'])[:120]}", flush=True)
    return out


ANALYST_CONNECTION = "rsingh-rfd-poc-trino-analyst"
ANALYST_DS = {"rfd_360_an": ("RFD PoC - Customer spend 360 (analyst)", "v_customer_spend_360", {"customer_id"})}


def analyst_dashboard() -> dict:
    """The Governance dashboard again, on a dataset whose connection logs in as the analyst."""
    gov = next(d for d in DASHBOARDS if d["key"] == "rfd-governance")
    sheets = [(s, [{**v, "ds": "rfd_360_an"} for v in items]) for s, items in gov["sheets"]]
    return {**gov, "key": "rfd-governance-analyst", "pk": 9004, "vpk": 9600, "ds": "rfd_360_an",
            "title": "RFD PoC - Governance (analyst)",
            "subtitle": f"The same visuals as RFD PoC - Governance, through the connection {ANALYST_CONNECTION}, "
                        f"which logs in as the analyst ({os.environ.get('FED_ANALYST_USER', 'federal02')}): "
                        "Ranger hashes email, shows the card's last 4, keeps US rows only and nulls amounts",
            "sheets": sheets}


def analyst_connection(viz) -> int:
    """Create or update the CDV Trino connection that logs in as FED_ANALYST_USER (same settings as
    rsingh-rfd-poc-trino). The password (FED_ANALYST_WORKLOAD_PASSWORD) is sent, never printed."""
    params = {"HOST": os.environ["TRINO_HOST"], "PORT": str(os.environ["TRINO_PORT"]),
              "USERNAME": os.environ["FED_ANALYST_USER"], "CONNECTIONNAME_EXTENDED": "cdw-trino", "SOCK": "ssl",
              "AUTH": "ldap", "SSLCERT_NAME_MISMATCH": False, "SOCKET_TIMEOUT": 600, "CONCURRENCY": 20,
              "CONCURRENCY_USER": 5, "QUERY_TIMEOUT": 300, "QUERY_LOADING_WARNING_SECONDS": 20,
              "CACHE": {"ENABLED": 1, "RETENTION": 600}}
    found = next((c for c in viz.get("/arc/adminapi/v1/connections") if c["name"] == ANALYST_CONNECTION), None)
    body = {"name": ANALYST_CONNECTION, "type": "trino", "info": {"PARAMS": params},
            "password": os.environ["FED_ANALYST_WORKLOAD_PASSWORD"]}
    if found:
        body["id"] = found["id"]
        r = viz.s.post(f"{viz.url}/arc/adminapi/v1/connections/{found['id']}", data={"data": json.dumps([body])},
                       timeout=60)
        if r.status_code != 200:
            raise SystemExit(f"connection {ANALYST_CONNECTION}: HTTP {r.status_code} {r.text[:200]}")
        print(f"connection {ANALYST_CONNECTION}: updated ({found['id']})")
        return found["id"]
    conn_id = viz.post("/arc/adminapi/v1/connections", [body])[0]["id"]
    print(f"connection {ANALYST_CONNECTION}: created ({conn_id})")
    return conn_id


def repoint(viz, conn_id: int) -> None:
    """The import's compatibility check fails on the analyst connection, so the file is imported
    through rsingh-rfd-poc-trino and the analyst dataset is then moved to the analyst connection.
    A re-import can add a second dataset of the same name (measured 2026-12-14): every one is moved."""
    for name, _, _ in ANALYST_DS.values():
        for d in [d for d in viz.get("/arc/adminapi/v1/datasets") if d["name"] == name]:
            full = viz.s.get(f"{viz.url}/arc/adminapi/v1/datasets/{d['id']}", params={"detail": "true"},
                             timeout=60).json()[0]
            if full["dc_id"] == conn_id:
                print(f"dataset {name} ({d['id']}): already on {ANALYST_CONNECTION}")
                continue
            body = {k: full[k] for k in ("id", "name", "description", "type", "detail", "info", "settings")
                    if k in full} | {"dc_id": conn_id}
            r = viz.s.post(f"{viz.url}/arc/adminapi/v1/datasets/{d['id']}", data={"data": json.dumps([body])},
                           timeout=60)
            if r.status_code != 200:
                raise SystemExit(f"repoint {name}: HTTP {r.status_code} {r.text[:300]}")
            print(f"dataset {name} ({d['id']}): moved to {ANALYST_CONNECTION} ({conn_id})")


def with_analyst(fn):
    """Run fn with the module globals pointed at the analyst dashboard, dataset and connection."""
    saved_ds, saved_db, saved_conn, saved_pk0 = dict(DATASETS), list(DASHBOARDS), bd.CONNECTION, bd.DATASET_PK0
    DATASETS.clear(); DATASETS.update(ANALYST_DS)
    DASHBOARDS[:] = [analyst_dashboard()]
    bd.DATASET_PK0 = 9110   # the import goes through the manager connection (see repoint)
    try:
        return fn()
    finally:
        DATASETS.clear(); DATASETS.update(saved_ds)
        DASHBOARDS[:] = saved_db
        bd.CONNECTION, bd.DATASET_PK0 = saved_conn, saved_pk0


def workspace(viz) -> int:
    found = next((w for w in viz.get("/arc/adminapi/v1/workspaces") if w["name"] == bd.WORKSPACE), None)
    if found:
        return found["id"]
    body = {"name": bd.WORKSPACE, "desc": "RFD PoC (federation/rfd): Trino federated dashboards; everyone can view",
            "editable": True, "acl": [[1, 3, os.environ["SPEND_IMPALA_USER"]], [2, 1, "Everyone"]]}
    ws_id = viz.post("/arc/adminapi/v1/workspaces", [body])[0]["id"]
    print(f"workspace {bd.WORKSPACE}: created ({ws_id})")
    return ws_id


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--views", action="store_true")
    p.add_argument("--no-import", action="store_true")
    p.add_argument("--verify", action="store_true")
    p.add_argument("--dashboard", help="with --verify: only dashboards whose title contains this")
    p.add_argument("--label", default="", help="with --verify: a label in the log file name (before, after)")
    p.add_argument("--analyst", action="store_true",
                   help="the Governance dashboard as the analyst: its own connection, dataset, import, verify")
    a = p.parse_args()
    if a.views:
        cur = trino("iceberg", "rsingh_spend_anl_fed").cursor()
        for name, sql in statements(ROOT / "federation" / "rfd" / "rfd_views.sql").items():
            cur.execute("\n".join(l for l in sql.splitlines() if not l.lstrip().startswith("--")))
            cur.fetchall()
            print(f"view {name}: ok")
        return 0
    viz = bd.DataViz()
    if a.analyst:
        conn_id, ws_id = analyst_connection(viz), workspace(viz)

        def go():
            types = {k: column_types(k) for k in DATASETS}
            doc = build(conn_id, ws_id, viz.version(), types)
            ANALYST_OUT.write_text(json.dumps(doc, indent=1) + "\n")
            print(f"wrote {ANALYST_OUT.relative_to(ROOT)}: {len(doc['visuals'])} visuals")
            viz.import_file(ANALYST_OUT)
            repoint(viz, conn_id)
            viz.move_to_workspace(ws_id)
            res = verify(viz)
            (LOGS / f"rfd_cdv_governance_analyst_{time.strftime('%Y%m%d_%H%M%S')}.json").write_text(
                json.dumps(res, indent=1, default=str))
            return 0 if all(r["ok"] for r in res) else 1
        return with_analyst(go)
    if a.verify:
        res = verify(viz, a.dashboard)
        (LOGS / f"rfd_cdv_load_times_{a.label + '_' if a.label else ''}{time.strftime('%Y%m%d_%H%M%S')}.json").write_text(json.dumps(res, indent=1, default=str))
        return 0 if all(r["ok"] for r in res) else 1
    types = {k: column_types(k) for k in DATASETS}
    conn_id = next(c["id"] for c in viz.get("/arc/adminapi/v1/connections") if c["name"] == bd.CONNECTION)
    ws_id = workspace(viz)
    doc = build(conn_id, ws_id, viz.version(), types)
    OUT.write_text(json.dumps(doc, indent=1) + "\n")
    print(f"wrote {OUT.relative_to(ROOT)}: {len(doc['datasets'])} datasets, {len(doc['visuals'])} visuals, "
          f"{len(doc['dashboards'])} dashboards")
    if not a.no_import:
        viz.import_file(OUT)
        viz.move_to_workspace(ws_id)
    return 0


if __name__ == "__main__":
    sys.exit(main())
