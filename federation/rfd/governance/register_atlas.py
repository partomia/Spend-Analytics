#!/usr/bin/env python3
"""
Register the RFD PoC Iceberg tables in Atlas, so Ranger tag policies can reach their columns.

Why: this environment's Atlas hook registers Hive/Parquet tables but not Iceberg tables (measured
2026-12-12: an Iceberg table created by Impala, by Hive or by Spark on CDE never appeared; a Parquet
table appeared in under 10 s; Spend's own Iceberg tables are not in Atlas either). Ranger matches
tags by resource path (database/table/column), not by table format, so this script creates the
hive_table / hive_column entities with the hook's own types and qualified names
('<db>.<table>[.<column>]@cm'). Ranger tagsync then maps tags on those columns to cm_hive
resources, which Impala/Hive and Trino's hive and iceberg catalogs all check.

Rerunnable: a table already in Atlas is kept; columns it lacks (added to the table since) are
created; nothing is deleted or changed. The column list is read live from Trino (DESCRIBE).

  .venv/bin/python federation/rfd/governance/register_atlas.py plan       # what is missing
  .venv/bin/python federation/rfd/governance/register_atlas.py register   # create what is missing
  .venv/bin/python federation/rfd/governance/register_atlas.py register --table txn_fact

Credentials: the workload user from .env (SPEND_IMPALA_USER / SPEND_IMPALA_PASSWORD). Never printed.
"""
from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path

import requests

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE.parents[1]))
from dotenv import load_dotenv  # noqa: E402

load_dotenv(HERE.parents[2] / ".env")
from run_uc2_uc3 import trino  # noqa: E402

GW = "https://federal-aw-dl-gateway.federal.dp5i-5vkq.cloudera.site/federal-aw-dl/cdp-proxy-api"
ATLAS = GW + "/atlas/api/atlas/v2"
DB, CLUSTER = "rsingh_spend_anl_fed", "cm"
TABLES = ["customer_dim", "txn_fact", "merchant_dim", "geo_dim", "category_dim"]


def session() -> requests.Session:
    s = requests.Session()
    s.auth = (os.environ["SPEND_IMPALA_USER"], os.environ["SPEND_IMPALA_PASSWORD"])
    s.headers["Accept"] = "application/json"
    return s


def qn(table: str, col: str | None = None) -> str:
    return f"{DB}.{table}.{col}@{CLUSTER}" if col else f"{DB}.{table}@{CLUSTER}"


def columns(table: str) -> list[tuple[str, str]]:
    cur = trino("iceberg", DB).cursor()
    cur.execute(f"DESCRIBE {table}")
    return [(r[0], r[1]) for r in cur.fetchall()]


def get_table(s, table: str) -> dict | None:
    r = s.get(ATLAS + "/entity/uniqueAttribute/type/hive_table",
              params={"attr:qualifiedName": qn(table), "minExtInfo": "true"}, timeout=60)
    return r.json() if r.status_code == 200 else None


def atlas_columns(tbl: dict) -> set[str]:
    cols = tbl["entity"].get("relationshipAttributes", {}).get("columns", []) or []
    return {c.get("displayText") for c in cols if c.get("entityStatus", "ACTIVE") == "ACTIVE"}


def _col(table: str, c: str, ty: str, i: int, table_ref: dict) -> dict:
    return {"typeName": "hive_column", "guid": str(-(i + 2)), "attributes": {
        "qualifiedName": qn(table, c), "name": c, "type": ty, "position": i,
        "owner": os.environ["SPEND_IMPALA_USER"]}, "relationshipAttributes": {"table": table_ref}}


def plan(s, tables: list[str]) -> dict[str, list[tuple[int, str, str]]]:
    """table -> missing (position, column, type); a table not in Atlas has all its columns missing."""
    out = {}
    for t in tables:
        live = columns(t)
        tbl = get_table(s, t)
        have = atlas_columns(tbl) if tbl else set()
        out[t] = [(i, c, ty) for i, (c, ty) in enumerate(live) if c not in have]
        state = "in Atlas" if tbl else "NOT in Atlas"
        print(f"{t}: {state}, {len(live)} columns live, {len(out[t])} to register")
    return out


def register(s, tables: list[str]) -> None:
    missing = plan(s, tables)
    db = s.get(ATLAS + "/entity/uniqueAttribute/type/hive_db", params={"attr:qualifiedName": f"{DB}@{CLUSTER}"},
               timeout=60).json()["entity"]
    for t in tables:
        tbl = get_table(s, t)
        if tbl and not missing[t]:
            continue
        if tbl:
            ref = {"typeName": "hive_table", "guid": tbl["entity"]["guid"]}
            ents = [_col(t, c, ty, i, ref) for i, c, ty in missing[t]]
        else:
            now = int(time.time() * 1000)
            ents = [{"typeName": "hive_table", "guid": "-1", "attributes": {
                "qualifiedName": qn(t), "name": t, "owner": os.environ["SPEND_IMPALA_USER"],
                "tableType": "EXTERNAL_TABLE", "temporary": False, "createTime": now, "lastAccessTime": now,
                "parameters": {"table_type": "ICEBERG", "registered_by": "federation/rfd/governance/register_atlas.py"},
                "comment": "RFD PoC Iceberg table (registered: the Atlas hook skips Iceberg tables here)"},
                "relationshipAttributes": {"db": {"typeName": "hive_db", "guid": db["guid"]}}}]
            ents += [_col(t, c, ty, i, {"typeName": "hive_table", "guid": "-1"}) for i, c, ty in missing[t]]
        r = s.post(ATLAS + "/entity/bulk", json={"entities": ents}, timeout=120)
        r.raise_for_status()
        made = len(r.json().get("mutatedEntities", {}).get("CREATE", []))
        print(f"register {t}: {made} entities created")


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["plan", "register"])
    ap.add_argument("--table", action="append", choices=TABLES, help="limit to this table (repeatable)")
    a = ap.parse_args()
    s = session()
    tables = a.table or TABLES
    plan(s, tables) if a.cmd == "plan" else register(s, tables)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
