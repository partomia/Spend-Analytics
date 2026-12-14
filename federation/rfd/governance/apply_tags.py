#!/usr/bin/env python3
"""
RFD 2B step 3.1: governance by REUSE. Existing Atlas classifications + existing Ranger tag policies
(service cm_tag) are applied to the new tables' columns. One exception, added on Ravi's request
(2026-12-13): no reusable financial tag existed, so RFD_FINANCIAL (new classification) and its cm_tag
policy rsingh-rfd-mask-financial (governance/tag_policy_financial.json) are created by "newtag".

Why the register step exists: this environment's Atlas hook registers Hive/Parquet tables but not
Iceberg tables (measured 2026-12-12: an Iceberg table created by Impala, by Hive or by Spark on CDE
never appears; a Parquet table appears in under 10 s; Spend's own Iceberg tables are not in Atlas
either). Ranger matches tags by resource path (database/table/column), not by table format, so
the Iceberg tables are registered here with the same entity types and qualified names the hook
uses (hive_db / hive_table / hive_column, '<db>.<table>.<column>@cm'). Ranger tagsync then maps the
tags to the cm_hive resources, which both Impala/Hive and Trino's hive and iceberg catalogs check
(the Trino catalogs' ranger.service.name is the Hive service).

  .venv/bin/python federation/rfd/governance/apply_tags.py plan      # print what would change
  .venv/bin/python federation/rfd/governance/apply_tags.py register  # = register_atlas.py register
  .venv/bin/python federation/rfd/governance/apply_tags.py newtag    # create RFD_FINANCIAL + its cm_tag policy
  .venv/bin/python federation/rfd/governance/apply_tags.py tag       # attach the tags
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
sys.path.insert(0, str(HERE))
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
}
# Removed 2026-12-14 (Ravi, POC_CLOSURE A4); `remove` takes them off, with a rollback file first:
#   onboard_date / PII_YEAR: the shared policy's Hive expression fails in Trino; replaced for the PoC by
#     cm_trino rsingh-rfd-mask-onboard-year (ranger/12_mask_onboard_year.json); the shared policy is unchanged
#   amount_inr / RFD_FINANCIAL: NULL amounts made the analyst's D3 and dashboards unusable; the tag, its
#     cm_tag policy rsingh-rfd-mask-financial and the classification are removed
REMOVED = {
    ("customer_dim", "onboard_date"): "PII_YEAR",
    ("txn_fact", "amount_inr"): "RFD_FINANCIAL",
}
NEW_TAG = {"name": "RFD_FINANCIAL", "description": "RFD PoC: financial amounts (masked for analysts)",
           "superTypes": [], "attributeDefs": []}
TAG_POLICY = HERE / "tag_policy_financial.json"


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
    """Delegates to register_atlas.py (rerunnable: creates only missing tables and columns)."""
    import register_atlas
    register_atlas.register(s, TABLES)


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


def newtag(s) -> None:
    have = {c["name"] for c in s.get(ATLAS + "/types/typedefs", params={"type": "classification"},
                                     timeout=60).json()["classificationDefs"]}
    if NEW_TAG["name"] in have:
        print(f"newtag {NEW_TAG['name']}: already in Atlas")
    else:
        r = s.post(ATLAS + "/types/typedefs", json={"classificationDefs": [NEW_TAG]}, timeout=60)
        r.raise_for_status()
        print(f"newtag {NEW_TAG['name']}: created in Atlas")
    pol = json.loads(TAG_POLICY.read_text())
    api = RANGER + "/public/v2/api"
    cur = {p["name"]: p for p in s.get(f"{api}/service/cm_tag/policy", timeout=60).json()}.get(pol["name"])
    r = (s.put(f"{api}/policy/{cur['id']}", json={**pol, "id": cur["id"]}, timeout=60) if cur
         else s.post(f"{api}/policy", json=pol, timeout=60))
    print(f"{'update' if cur else 'create'} {pol['name']}: HTTP {r.status_code} {'' if r.ok else r.text[:300]}")
    r.raise_for_status()


def untag(s) -> None:
    for (t, c), cls in TAGS.items():
        g = col_guid(s, t, c)
        r = s.delete(f"{ATLAS}/entity/guid/{g}/classification/{cls}", timeout=60)
        print(f"untag {t}.{c}: - {cls} ({r.status_code})")


def remove(s) -> None:
    """Rollback file first, then untag REMOVED, delete rsingh-rfd-mask-financial and the RFD_FINANCIAL type."""
    api = RANGER + "/public/v2/api"
    pol = {p["name"]: p for p in s.get(f"{api}/service/cm_tag/policy", timeout=60).json()}.get("rsingh-rfd-mask-financial")
    tdef = s.get(f"{ATLAS}/types/classificationdef/name/{NEW_TAG['name']}", timeout=60)
    back = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "column_tags": [{"table": t, "column": c, "classification": cls, "guid": col_guid(s, t, c)}
                            for (t, c), cls in REMOVED.items()],
            "cm_tag_policy": pol, "classification_def": tdef.json() if tdef.ok else None}
    p = HERE.parent / "evidence" / "rfd2b" / f"tags_removed_rollback_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json"
    p.write_text(json.dumps(back, indent=1))
    print(f"rollback file {p.relative_to(HERE.parents[2])}")
    for x in back["column_tags"]:
        r = s.delete(f"{ATLAS}/entity/guid/{x['guid']}/classification/{x['classification']}", timeout=60)
        print(f"untag {x['table']}.{x['column']}: - {x['classification']} (HTTP {r.status_code})")
    if pol:
        r = s.delete(f"{api}/policy/{pol['id']}", timeout=60)
        print(f"delete cm_tag policy {pol['name']}: HTTP {r.status_code}")
    if tdef.ok:
        r = s.delete(f"{ATLAS}/types/typedef/name/{NEW_TAG['name']}", timeout=60)
        print(f"delete classification {NEW_TAG['name']}: HTTP {r.status_code} {'' if r.ok else r.text[:200]}")


def verify(s) -> dict:
    out = {"atlas": {}, "ranger_tag_store": {}}
    for (t, c), cls in {**TAGS, **REMOVED}.items():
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
    elif cmd in ("register", "newtag", "tag", "untag", "verify", "remove"):
        {"register": register, "newtag": newtag, "tag": tag, "untag": untag, "verify": verify, "remove": remove}[cmd](s)
    else:
        raise SystemExit(__doc__)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
