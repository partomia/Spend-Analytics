#!/usr/bin/env python3
"""
Hue "RFD PoC" saved queries for the demo, as import files (the CDW Hue API does not accept the workload
user's password: /api/v1/token/auth returns 401, sign-in is through Knox SSO). One file per Hue instance:

  docs/hue/rfd_poc_trino.json    Hue of federal-trino   (editor: Trino)
  docs/hue/rfd_poc_impala.json   Hue of federal-impala-1 (editor: Impala)
  docs/hue/rfd_poc_hive.json     Hue of federal-hive-1   (editor: Hive)
  docs/hue/sql/<editor>/<name>.sql  the same queries as plain SQL (fallback: paste and save)
  docs/hue/IMPORT_STEPS.md       how to import, and the expected result and runtime of each query

Each saved query's description: the RFD item, the expected result and runtime, and the evidence file.
Expected runtimes come from the evidence files (production-size runs for Trino and Impala; the AFTER /
BEFORE cells at 32 vCPU for Hive), never typed by hand.

  .venv/bin/python federation/rfd/hue/build_hue_import.py
"""
from __future__ import annotations

import copy
import json
import re
import sys
import uuid
from pathlib import Path
from statistics import median

RFD = Path(__file__).resolve().parents[1]
ROOT = RFD.parents[1]
sys.path[:0] = [str(RFD), str(RFD.parent)]
import run_rfd2b as rb  # noqa: E402
import tune_rfd2b as tr  # noqa: E402

EV = RFD / "evidence" / "rfd2b"
OUT = ROOT / "docs" / "hue"
OWNER = "rsingh"
NS = uuid.UUID("5d0c1c1e-3f5a-4b8e-9d55-0c2a7f1e7a11")


def _ev(pat: str) -> Path | None:
    f = sorted(EV.glob(pat))
    return f[-1] if f else None


def _cell(prefix: str, engine: str) -> dict | None:
    f = _ev(f"{prefix}_{engine}_cell_*.json")
    return (json.loads(f.read_text()) | {"file": f.name}) if f else None


def timing(cell: dict | None, q: str) -> str:
    if not cell:
        return "not measured"
    runs = [r for r in cell["runs"] if r.get("query") == q and "wall_s" in r]
    if not runs:
        return "not measured"
    return f"cold {runs[0]['wall_s']:.1f} s, warm median {median(r['wall_s'] for r in runs[1:]):.1f} s ({cell['file']})"


def queries() -> dict[str, list[dict]]:
    pt, pi = _cell("prodsize", "trino"), _cell("prodsize", "impala")
    after = json.loads(_ev("after_*.json").read_text())["cells"]
    before = json.loads(_ev("before_*.json").read_text())["cells"]
    ha = json.loads((EV / after["hive"]["file"]).read_text()) | {"file": after["hive"]["file"]}
    hb = json.loads((EV / before["hive"]["file"]).read_text()) | {"file": before["hive"]["file"]}
    ib = json.loads((EV / before["impala"]["file"]).read_text()) | {"file": before["impala"]["file"]}
    tb = json.loads((EV / before["trino"]["file"]).read_text()) | {"file": before["trino"]["file"]}
    ref = tr.reference()
    d3x = f"316 rows; customers {ref['d3']['customers']:,}; spend {ref['d3']['spend_90d']:,.0f}"
    # Hue on Trino opens every session with USE "hive"."default": unqualified lake tables would resolve to the
    # hive catalog, which cannot read Iceberg (UNSUPPORTED_TABLE_TYPE). Name the iceberg catalog explicitly.
    d4_trino = re.sub(r"(FROM|JOIN)(\s+)rsingh_spend_anl_fed\.", r"\1\2iceberg.rsingh_spend_anl_fed.", rb.D4)
    d4x = f"8,640 rows; transactions {ref['d4']['txn_cnt']:,}; total {ref['d4']['total_amt']:,.0f}"
    uc2 = rb.statements(RFD / "uc2_federated.sql")["uc2_four_source"]
    stories = [ln for ln in (RFD / "DATA_STORIES.md").read_text().splitlines() if ln.startswith("| ") and "SELECT" in ln]
    gov_oracle = ("SELECT customer_id, full_name, email, credit_card, country_of_residence FROM oracle.fed_demo.customer_profile "
                  "WHERE customer_id IN (1, 2, 3, 51, 1872705, 491875) ORDER BY customer_id")
    gov_lake = ("SELECT customer_id, full_name, email, mobile, credit_card, onboard_date FROM rsingh_spend_anl_fed.customer_dim "
                "WHERE customer_id IN (1, 2, 3, 51, 1872705, 491875) ORDER BY customer_id")
    d6 = ("SELECT query_user, coalesce(source, '') AS source, count(*) AS queries, round(sum(wall_ms) / 1e3, 1) AS wall_s,\n"
          "       round(sum(cpu_ms) / 1e3, 1) AS cpu_s, round(max(peak_user_memory_bytes) / 1e9, 3) AS peak_mem_gb,\n"
          "       round(sum(physical_input_bytes) / 1e9, 2) AS read_gb\n"
          "FROM iceberg.rsingh_spend_anl_fed.trino_query_log GROUP BY 1, 2 ORDER BY 1, 2")
    validation = ("SELECT 'txn_fact' AS t, count(*) AS rows_ FROM iceberg.rsingh_spend_anl_fed.txn_fact\n"
                  "UNION ALL SELECT 'oracle customer_profile', count(*) FROM oracle.fed_demo.customer_profile\n"
                  "UNION ALL SELECT 'mysql merchant_master', count(*) FROM mysql.fed_demo.merchant_master\n"
                  "UNION ALL SELECT 'mysql crm_interactions', count(*) FROM mysql.fed_demo.crm_interactions")
    pf = sorted(EV.glob("d3_parallel_oracle_2*.json"))[-1]
    pd = json.loads(pf.read_text())
    sm = {(x["variant"], x["n"]): x for x in pd["summary"]}
    bestp = min((x for x in pd["summary"] if isinstance(x["n"], int) and x["n"] > 1), key=lambda x: x["wall_median_s"])
    import d3_parallel_oracle as dpo
    par = {"n": bestp["n"], "sql": dpo.d3p(bestp["n"]), "wall_median_s": bestp["wall_median_s"], "cold_s": bestp["cold_s"],
           "single_s": sm[("D3 tuned, single Oracle read", 1)]["wall_median_s"], "lake_s": sm[("D3 on the lake copy (floor)", "-")]["wall_median_s"],
           "file": pf.name}
    T = [
        ("D3 federated - BEFORE", rb.D3, f"RFD UC2 / D3 (default SQL). Expected {d3x}. BEFORE at 32 vCPU: {timing(tb, 'd3')}"),
        ("D3 federated - AFTER", tr.D3T, f"RFD UC2 / D3, tuned SQL (anchored window). Expected {d3x}. Production size (federal-trino, 10 workers): {timing(pt, 'd3')}"),
        ("D3 - Trino lake copy", tr.SQL[("trino", "d3lake", "tuned")], f"D3 reading the Iceberg copy of the customer master instead of Oracle (engine speed without the Oracle hop). Expected {d3x}. Production size: {timing(pt, 'd3lake')}"),
        (f"D3 federated - parallel Oracle read (N={par['n']})", par["sql"],
         f"RFD UC2 / D3, tuned SQL with the Oracle read split into {par['n']} customer_id ranges (UNION ALL; each range pushed down, "
         f"the {par['n']} JDBC reads run in parallel). Expected {d3x}. Federal-trino, 10 workers: warm median {par['wall_median_s']:.2f} s, "
         f"cold {par['cold_s']:.2f} s; single Oracle read {par['single_s']:.2f} s, lake copy {par['lake_s']:.2f} s ({par['file']})"),
        ("D4 heavy - BEFORE", d4_trino, f"RFD UC3 / D4 (default). Expected {d4x}. BEFORE at 32 vCPU: {timing(tb, 'd4')}"),
        ("D4 heavy - AFTER", d4_trino, f"RFD UC3 / D4. No Trino session property was kept by the tuning, so AFTER = the same SQL and defaults. Expected {d4x}. Production size: {timing(pt, 'd4')}"),
        ("D4 on the materialized view (pre-aggregation, labelled)", rb.D4_MV, "RFD UC3 / D4 acceleration: reads iceberg.rsingh_spend_anl_fed.mv_d4_monthly (refreshed by run_rfd2b.py mv). Expected 8,640 rows in about 1 s. Not an engine result (rfd2b_bench_20261213_050815.json)"),
        ("UC2 four-source federation", uc2, "RFD UC2 Phase 1: Hive + Oracle + Iceberg gold + MySQL in one query (rows_uc2_four_source.csv, BENCHMARK Phase 1)"),
        ("Governance - Oracle customer_profile (run as analyst and manager)", gov_oracle, "RFD UC6: analyst sees email hashed, card last 4, only customer 51 (US); manager sees clear values, 6 customers (governance_after_federal_trino_20261214_230312.json)"),
        ("Governance - lake customer_dim (run as analyst and manager)", "SELECT * FROM (" + gov_lake.replace("rsingh_spend_anl_fed.", "iceberg.rsingh_spend_anl_fed.") + ") x", "RFD UC6: analyst sees hashed name and email, masked mobile and card, year-only onboard date, US row only (customer 51); manager clear (governance_after_federal_trino_20261214_230312.json)"),
        ("D6 consumption per user (durable query log)", d6, "RFD UC3 / D6: per user and source from iceberg.rsingh_spend_anl_fed.trino_query_log (run capture_query_log.py first)"),
        ("Validation counts", validation, "RFD UC1: txn_fact 2,000,000,002; Oracle customer_profile 2,000,000; MySQL merchant_master 50,000; crm_interactions 300,000"),
    ]
    for i, ln in enumerate(stories, 1):
        cells = [c.strip() for c in ln.strip("|").split("|")]
        sql = cells[-1].strip("`").replace("FROM txn_fact", "FROM iceberg.rsingh_spend_anl_fed.txn_fact")
        T.append((f"Data story {i}: {cells[1][:60]}", sql, f"Planted story {i}: {cells[1]} ({cells[2]}); DATA_STORIES.md"))
    I = [
        ("D3 direct - BEFORE", rb.D3_IMPALA, f"RFD D5 direct engine (lake copy of the customer master). Expected {d3x}. BEFORE at 32 vCPU: {timing(ib, 'd3')}"),
        ("D3 direct - AFTER", "SET MT_DOP=16;\nSET ENABLE_TUPLE_CACHE=0;\n" + tr.SQL[("impala", "d3", "tuned")], f"Tuned SQL + MT_DOP=16. Expected {d3x}. Production size (10 executors): {timing(pi, 'd3')}"),
        ("D4 direct - BEFORE", "SET ENABLE_TUPLE_CACHE=0;\n" + rb.D4, f"Expected {d4x}. BEFORE at 32 vCPU: {timing(ib, 'd4')}"),
        ("D4 direct - AFTER", "SET MT_DOP=16;\nSET ENABLE_TUPLE_CACHE=0;\n" + rb.D4, f"MT_DOP=16. Expected {d4x}. Production size (10 executors): {timing(pi, 'd4')}"),
        ("Governance - lake customer_dim (run as analyst and manager)", gov_lake, "RFD UC6 on Impala: analyst sees hashed name and email (SHA-256), masked mobile and card, year-only onboard date, customer 51 only; manager clear"),
    ]
    H = [
        ("D3 direct - BEFORE", "SET hive.query.results.cache.enabled=false;\n" + rb.D3_DIRECT, f"RFD D5 direct engine. Expected {d3x}. BEFORE at 32 vCPU: {timing(hb, 'd3')}"),
        ("D3 direct - AFTER", "SET hive.query.results.cache.enabled=false;\n" + tr.SQL[("hive", "d3", "tuned")], f"Tuned SQL (anchored window). Expected {d3x}. AFTER at 32 vCPU: {timing(ha, 'd3')}"),
        ("D4 direct - BEFORE", "SET hive.query.results.cache.enabled=false;\n" + rb.D4, f"Expected {d4x}. BEFORE at 32 vCPU: {timing(hb, 'd4')}"),
        ("D4 direct - AFTER", "SET hive.query.results.cache.enabled=false;\n" + rb.D4, f"No Hive setting was kept by the tuning: AFTER = same SQL. Expected {d4x}. AFTER at 32 vCPU: {timing(ha, 'd4')}"),
    ]
    return {"trino": T, "impala": I, "hive": H}


TEMPLATES = Path(__file__).resolve().parent / "templates"
NOW = "2026-12-14T18:30:00.000"


def template(dialect: str) -> dict | None:
    """A saved query exported from that warehouse's Hue (Documents > Export), with its result cleared. When
    present, every saved query for that editor is built from it, so the connector, dialect and compute match
    what that Hue writes."""
    p = TEMPLATES / f"{dialect}_export.json"
    return json.loads(p.read_text())[0] if p.exists() else None


def doc(pk: int, name: str, desc: str, sql: str, dialect: str, parent: str) -> dict:
    uid = str(uuid.uuid5(NS, f"{dialect}:{name}"))
    sid = str(uuid.uuid5(NS, f"snip:{dialect}:{name}"))
    t = template(dialect)
    if t:
        data = json.loads(t["fields"]["data"])
        snippet = copy.deepcopy(data["snippets"][0])
        snippet |= {"id": sid, "statement": sql, "statement_raw": sql, "statementsList": [sql], "database": "iceberg.rsingh_spend_anl_fed"}
        snippet["result"]["id"] = str(uuid.uuid5(NS, f"res:{dialect}:{name}"))
        data |= {"name": name, "description": desc, "uuid": uid, "id": pk, "isSaved": True, "directoryUuid": parent,
                 "snippets": [snippet], "selectedSnippet": dialect}
    else:
        snippet = {"id": sid, "type": dialect, "status": "ready", "statementType": "text",
                   "statement": sql, "statement_raw": sql, "database": "rsingh_spend_anl_fed", "properties": {"settings": []},
                   "variables": [], "result": {}, "showLogs": True}
        data = {"name": name, "description": desc, "type": f"query-{dialect}", "uuid": uid, "isSaved": True,
                "snippets": [snippet], "sessions": [], "id": pk, "directoryUuid": parent}
    return {"model": "desktop.document2", "pk": pk, "fields": {
        "owner": [OWNER], "name": name, "description": desc, "uuid": uid, "type": f"query-{dialect}",
        "connector": None, "data": json.dumps(data), "extra": "", "search": sql[:500], "last_modified": NOW, "version": 1,
        "is_history": False, "is_managed": False, "is_trashed": False, "parent_directory": [parent, 1, False], "dependencies": []}}


def main() -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    qs = queries()
    steps = ["# Hue saved queries for the RFD PoC demo", "",
             "The CDW Hue REST API does not accept the workload user's password (`/api/v1/token/auth` -> HTTP 401;",
             "Hue signs in through Knox SSO), so the queries are delivered as import files. Generated by",
             "`federation/rfd/hue/build_hue_import.py` from the SQL files and the evidence (runtimes are measured).", "",
             "## Import (once per Hue: federal-trino, federal-impala-1, federal-hive-1)", "",
             "1. Open the warehouse's Hue (CDW > the Virtual Warehouse > Hue), signed in as rsingh.",
             "2. Left menu > Documents (or Editor > Saved Queries) > the import icon (Import) > choose the file:",
             "   `rfd_poc_trino.json` in the federal-trino Hue, `rfd_poc_impala.json` in the Impala Hue,",
             "   `rfd_poc_hive.json` in the Hive Hue. The queries land in the folder **RFD PoC**.",
             "3. If the import is refused (Hue versions differ in the document format): create a folder RFD PoC,",
             "   then for each file in `docs/hue/sql/<editor>/`: Editor > the right engine > paste > Save as the file name.",
             "4. Governance queries: run once as rsingh (manager) and once as federal02 (analyst, a private window).", ""]
    for editor, items in qs.items():
        parent = str(uuid.uuid5(NS, f"dir:{editor}"))
        docs = [{"model": "desktop.document2", "pk": 1, "fields": {
            "owner": [OWNER], "name": "RFD PoC", "description": "RFD PoC demo queries (federation/rfd)", "uuid": parent,
            "type": "directory", "connector": None, "data": "{}", "extra": "", "search": "", "last_modified": NOW, "version": 1,
            "is_history": False, "is_managed": False, "is_trashed": False,
            "parent_directory": (template(editor) or {}).get("fields", {}).get("parent_directory"), "dependencies": []}}]
        sqldir = OUT / "sql" / editor
        sqldir.mkdir(parents=True, exist_ok=True)
        steps += [f"## {editor}", "", "| Saved query | Description (RFD item, expected result and runtime, evidence) |", "|---|---|"]
        for i, (name, sql, desc) in enumerate(items, 2):
            docs.append(doc(i, name, desc, sql, editor, parent))
            fname = "".join(ch if ch.isalnum() or ch in "-_" else "_" for ch in name)[:80] + ".sql"
            (sqldir / fname).write_text(f"-- {name}\n-- {desc}\n{sql.strip()}\n")
            steps.append(f"| {name} | {desc} |")
        steps.append("")
        (OUT / f"rfd_poc_{editor}.json").write_text(json.dumps(docs, indent=1))
        print(f"{editor}: {len(items)} saved queries -> docs/hue/rfd_poc_{editor}.json")
    (OUT / "IMPORT_STEPS.md").write_text("\n".join(steps) + "\n")
    print("docs/hue/IMPORT_STEPS.md")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
