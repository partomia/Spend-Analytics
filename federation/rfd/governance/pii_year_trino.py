#!/usr/bin/env python3
"""
A4: fix the Trino side of the shared cm_tag policy PII_YEAR (id 186; created by rsingh 2026-09-30,
"PII_YEAR IndianBank"). Its trino:CUSTOM item used the Hive expression TRUNC({col}, 'YYYY'); Trino
returned the full date (measured 2026-12-14). Only that item's valueExpr changes, to
date_trunc('year', {col}); the hive and nestedstructure items are untouched.

  .venv/bin/python federation/rfd/governance/pii_year_trino.py apply      # saves a rollback JSON first
  .venv/bin/python federation/rfd/governance/pii_year_trino.py rollback <file>
"""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

import requests
from dotenv import load_dotenv

HERE = Path(__file__).resolve().parent
load_dotenv(HERE.parents[2] / ".env")
API = ("https://federal-aw-dl-gateway.federal.dp5i-5vkq.cloudera.site/federal-aw-dl/cdp-proxy-api"
       "/ranger/service/public/v2/api")
PID, NEW = 186, "date_trunc('year', {col})"


def main() -> int:
    s = requests.Session()
    s.auth = (os.environ["SPEND_IMPALA_USER"], os.environ["SPEND_IMPALA_PASSWORD"])
    if sys.argv[1:2] == ["rollback"]:
        p = json.loads(Path(sys.argv[2]).read_text())
        r = s.put(f"{API}/policy/{PID}", json=p, timeout=60)
        print(f"rollback PII_YEAR: HTTP {r.status_code}")
        return 0 if r.ok else 1
    p = s.get(f"{API}/policy/{PID}", timeout=60).json()
    assert p["name"] == "PII_YEAR"
    back = HERE.parent / "evidence" / "rfd2b" / f"pii_year_rollback_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json"
    back.write_text(json.dumps(p, indent=1))
    n = 0
    for item in p["dataMaskPolicyItems"]:
        info = item.get("dataMaskInfo", {})
        if info.get("dataMaskType") == "trino:CUSTOM":
            print(f"trino item for {item.get('users')}: {info.get('valueExpr')!r} -> {NEW!r}")
            info["valueExpr"] = NEW
            n += 1
    assert n == 1, f"expected one trino:CUSTOM item, found {n}"
    r = s.put(f"{API}/policy/{PID}", json=p, timeout=60)
    print(f"PII_YEAR: HTTP {r.status_code} {'' if r.ok else r.text[:300]}; rollback file {back.relative_to(HERE.parents[2])}")
    return 0 if r.ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
