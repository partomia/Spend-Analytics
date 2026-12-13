#!/usr/bin/env python3
"""
RFD 2B step 3.2: cm_trino resource policies for the Oracle and MySQL source tables (Atlas does not
reach them, so tags cannot). The policies are the JSON files in this folder; every name starts
"rsingh-rfd-". Dry run by default: it prints what it would create or update.

  .venv/bin/python federation/rfd/ranger/apply_policies.py            # plan only
  .venv/bin/python federation/rfd/ranger/apply_policies.py --apply    # create / update (needs Ravi's go)
  .venv/bin/python federation/rfd/ranger/apply_policies.py --remove   # delete the rsingh-rfd-* policies

Analyst = federal01 (stands in for analyst_a: masked, row-filtered, read-only on the two tables).
Manager = rsingh (stands in for manager_b: no mask item, sees clear values and all rows).
Credentials: the workload user from .env (SPEND_IMPALA_USER / SPEND_IMPALA_PASSWORD).
"""
from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import requests
from dotenv import load_dotenv

HERE = Path(__file__).resolve().parent
load_dotenv(HERE.parents[2] / ".env")
API = ("https://federal-aw-dl-gateway.federal.dp5i-5vkq.cloudera.site/federal-aw-dl/cdp-proxy-api"
       "/ranger/service/public/v2/api")


def main() -> int:
    mode = sys.argv[1] if len(sys.argv) > 1 else "--plan"
    s = requests.Session()
    s.auth = (os.environ["SPEND_IMPALA_USER"], os.environ["SPEND_IMPALA_PASSWORD"])
    existing = {p["name"]: p for p in s.get(f"{API}/service/cm_trino/policy", timeout=60).json()}
    for f in sorted(HERE.glob("*.json")):
        pol = json.loads(f.read_text())
        assert pol["name"].startswith("rsingh-rfd-"), f"{f.name}: policy name must start rsingh-rfd-"
        cur = existing.get(pol["name"])
        if mode == "--remove":
            if cur:
                r = s.delete(f"{API}/policy/{cur['id']}", timeout=60)
                print(f"delete {pol['name']}: HTTP {r.status_code}")
            continue
        action = "update" if cur else "create"
        if mode != "--apply":
            print(f"plan: {action} {pol['name']} ({f.name})")
            continue
        r = (s.put(f"{API}/policy/{cur['id']}", json={**pol, "id": cur["id"]}, timeout=60) if cur
             else s.post(f"{API}/policy", json=pol, timeout=60))
        print(f"{action} {pol['name']}: HTTP {r.status_code} {'' if r.ok else r.text[:300]}")
        if not r.ok:
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
