#!/usr/bin/env python3
"""
RFD 2B step 3.1: governance by REUSE. Existing Atlas classifications + existing Ranger tag policies
(service cm_tag) are applied to the new tables' columns. No tag definition and no policy is created.

Why the register step exists: this environment's Atlas hook registers Hive/Parquet tables but not
Iceberg tables (measured 2026-12-12: an Iceberg table created by Impala, by Hive or by Spark on CDE
never appears; a Parquet table appears in under 10 s; Spend's own Iceberg tables are not in Atlas
either). Ranger matches tags by resource path (database/table/column), not by table format, so
the Iceberg tables are registered here with the same entity types and qualified names the hook
uses (hive_db / hive_table / hive_column, '<db>.<table>.<column>@cm'). Ranger tagsync then maps the
tags to the cm_hive resources, which both Impala/Hive and Trino's hive and iceberg catalogs check
(the Trino catalogs' ranger.service.name is the Hive service).

  .venv/bin/python federation/rfd/governance/apply_tags.py plan      # print what would change
  .venv/bin/python federation/rfd/governance/apply_tags.py register  # Atlas entities for the PoC tables
  .venv/bin/python federation/rfd/governance/apply_tags.py tag       # attach the reused tags
  .venv/bin/python federation/rfd/governance/apply_tags.py verify    # Atlas + Ranger tag store state
  .venv/bin/python federation/rfd/governance/apply_tags.py untag     # remove only the tags added here

Credentials: the workload user from .env (SPEND_IMPALA_USER / SPEND_IMPALA_PASSWORD).
"""
from __future__ import annotations

import json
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
RANGER = GW + "/ranger/service"
DB, CLUSTER = "rsingh_spend_anl_fed", "cm"
TABLES = ["customer_dim", "txn_fact", "merchant_dim", "geo_dim", "category_dim"]

# column -> existing classification (and the existing cm_tag policy that then applies)
TAGS = {
    ("customer_dim", "email"): "PII_HASH",           # policy PII_HASH: hive/trino MASK_HASH
    ("customer_dim", "full_name"): "PII_HASH",
    ("customer_dim", "credit_card"): "dp_creditcard",  # policy dp_creditcard: hive/trino MASK_SHOW_FIRST_4
    ("customer_dim", "mobile"): "PII_LAST_4",         # policy PII_LAST_4: hive/trino MASK_SHOW_LAST_4
    ("customer_dim", "onboard_date"): "PII_YEAR",     # policy PII_YEAR: hive/trino CUSTOM (year only)
}
# Not tagged, with the reason (reported in GOVERNANCE.md): txn_fact.amount_inr as FINANCIAL. No
# FINANCIAL classification exists; the only financial one, MCC_SENSITIVE_FINANCIAL, belongs to another
# project and its policy covers Hive only (MASK_NULL), so it would hide amounts in Impala but not Trino.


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


def get_table(s, table: str):
    r = s.get(ATLAS + "/entity/uniqueAttribute/type/hive_table",
              params={"attr:qualifiedName": qn(table), "minExtInfo": "true"}, timeout=60)
    return r.json() if r.status_code == 200 else None


def register(s) -> None:
    db = s.get(ATLAS + "/entity/uniqueAttribute/type/hive_db", params={"attr:qualifiedName": f"{DB}@{CLUSTER}"},
               timeout=60).json()["entity"]
    for t in TABLES:
        if get_table(s, t):
            print(f"register {t}: already in Atlas")
            continue
        now = int(time.time() * 1000)
        tbl = {"typeName": "hive_table", "guid": "-1", "attributes": {
            "qualifiedName": qn(t), "name": t, "owner": os.environ["SPEND_IMPALA_USER"], "tableType": "EXTERNAL_TABLE",
            "temporary": False, "createTime": now, "lastAccessTime": now,
            "parameters": {"table_type": "ICEBERG", "registered_by": "federation/rfd/governance/apply_tags.py"},
            "comment": "RFD PoC Iceberg table (registered: the Atlas hook skips Iceberg tables here)"},
            "relationshipAttributes": {"db": {"typeName": "hive_db", "guid": db["guid"]}}}
        cols = [{"typeName": "hive_column", "guid": str(-(i + 2)), "attributes": {
            "qualifiedName": qn(t, c), "name": c, "type": ty, "position": i, "owner": os.environ["SPEND_IMPALA_USER"]},
            "relationshipAttributes": {"table": {"typeName": "hive_table", "guid": "-1"}}}
            for i, (c, ty) in enumerate(columns(t))]
        r = s.post(ATLAS + "/entity/bulk", json={"entities": [tbl] + cols}, timeout=120)
        r.raise_for_status()
        print(f"register {t}: {len(cols)} columns -> {len(r.json().get('mutatedEntities', {}).get('CREATE', []))} created")


def col_guid(s, table: str, col: str) -> str:
    r = s.get(ATLAS + "/entity/uniqueAttribute/type/hive_column", params={"attr:qualifiedName": qn(table, col)},
              timeout=60)
    r.raise_for_status()
    return r.json()["entity"]["guid"]


def tag(s) -> None:
    for (t, c), cls in TAGS.items():
        g = col_guid(s, t, c)
        have = [x["typeName"] for x in s.get(f"{ATLAS}/entity/guid/{g}/classifications", timeout=60).json().get("list", [])]
        if cls in have:
            print(f"tag {t}.{c}: {cls} already")
            continue
        body = {"typeName": cls, "propagate": False}
        if cls.startswith("dp_"):                       # profiler tags carry a mandatory status ('accepted' as the
            body["attributes"] = {"status": "accepted"}  # profiler sets after review)
        r = s.post(f"{ATLAS}/entity/guid/{g}/classifications", json=[body], timeout=60)
        r.raise_for_status()
        print(f"tag {t}.{c}: + {cls}")


def untag(s) -> None:
    for (t, c), cls in TAGS.items():
        g = col_guid(s, t, c)
        r = s.delete(f"{ATLAS}/entity/guid/{g}/classification/{cls}", timeout=60)
        print(f"untag {t}.{c}: - {cls} ({r.status_code})")


def verify(s) -> dict:
    out = {"atlas": {}, "ranger_tag_store": {}}
    for (t, c), cls in TAGS.items():
        try:
            g = col_guid(s, t, c)
            out["atlas"][f"{t}.{c}"] = [x["typeName"] for x in
                                        s.get(f"{ATLAS}/entity/guid/{g}/classifications", timeout=60).json().get("list", [])]
        except requests.HTTPError:
            out["atlas"][f"{t}.{c}"] = "not registered"
    # Ranger tag store: resources of cm_hive that carry tags (what the plugins download)
    r = s.get(f"{RANGER}/tags/resources", params={"serviceName": "cm_hive"}, timeout=120)
    if r.ok:
        for res in r.json():
            el = res.get("resourceElements", {})
            if el.get("database", {}).get("values") == [DB]:
                key = f"{el.get('table', {}).get('values')}.{el.get('column', {}).get('values')}"
                out["ranger_tag_store"][key] = res.get("id")
    else:
        out["ranger_tag_store"] = f"HTTP {r.status_code}"
    print(json.dumps(out, indent=1))
    return out


def main() -> int:
    cmd = sys.argv[1] if len(sys.argv) > 1 else "plan"
    s = session()
    if cmd == "plan":
        for t in TABLES:
            print(f"{t}: {'in Atlas' if get_table(s, t) else 'NOT in Atlas -> register'}")
        for (t, c), cls in TAGS.items():
            print(f"  {t}.{c} -> {cls}")
    elif cmd in ("register", "tag", "untag", "verify"):
        {"register": register, "tag": tag, "untag": untag, "verify": verify}[cmd](s)
    else:
        raise SystemExit(__doc__)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
