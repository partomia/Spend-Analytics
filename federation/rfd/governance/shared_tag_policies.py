#!/usr/bin/env python3
"""
Add (or remove) the RFD analyst user in the four SHARED cm_tag masking policies that the PoC reuses:
PII_HASH, PII_LAST_4, PII_YEAR, dp_creditcard. Approved by Ravi on 2026-12-14 (these policies are
used by other projects as well).

Ranger allows one masking policy per tag, so a PoC copy is not possible. The only change made: the
analyst user is appended to each dataMaskPolicyItem whose users already include federal01 (the
existing masked test user). Nothing else in the policies is touched. Each policy is saved to
evidence/rfd2b/shared_tag_policies_backup_<UTC>.json before the change.

  .venv/bin/python federation/rfd/governance/shared_tag_policies.py plan
  .venv/bin/python federation/rfd/governance/shared_tag_policies.py add      # federal02 masked like federal01
  .venv/bin/python federation/rfd/governance/shared_tag_policies.py remove   # undo

Credentials: the workload user from .env (SPEND_IMPALA_USER / SPEND_IMPALA_PASSWORD). Never printed.
"""
from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import requests
from dotenv import load_dotenv

HERE = Path(__file__).resolve().parent
load_dotenv(HERE.parents[2] / ".env")
API = ("https://federal-aw-dl-gateway.federal.dp5i-5vkq.cloudera.site/federal-aw-dl/cdp-proxy-api"
       "/ranger/service/public/v2/api")
TAGS = ("PII_HASH", "PII_LAST_4", "PII_YEAR", "dp_creditcard")
ANCHOR = "federal01"
ANALYST = os.environ.get("FED_ANALYST_USER", "federal02")
EVIDENCE = HERE.parent / "evidence" / "rfd2b"


def main() -> int:
    cmd = sys.argv[1] if len(sys.argv) > 1 else "plan"
    assert cmd in ("plan", "add", "remove"), "usage: plan | add | remove"
    s = requests.Session()
    s.auth = (os.environ["SPEND_IMPALA_USER"], os.environ["SPEND_IMPALA_PASSWORD"])
    pols = [p for p in s.get(f"{API}/service/cm_tag/policy", timeout=60).json()
            if p["resources"].get("tag", {}).get("values", [None])[0] in TAGS]
    if cmd != "plan":
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        (EVIDENCE / f"shared_tag_policies_backup_{stamp}.json").write_text(json.dumps(pols, indent=1))
    for p in pols:
        changed = 0
        for item in p.get("dataMaskPolicyItems", []):
            users = item.get("users") or []
            if ANCHOR not in users:
                continue
            if cmd == "add" and ANALYST not in users:
                users.append(ANALYST); changed += 1
            elif cmd == "remove" and ANALYST in users:
                users.remove(ANALYST); changed += 1
            elif cmd == "plan":
                changed += ANALYST not in users
        if cmd == "plan" or not changed:
            print(f"{p['name']}: {changed} item(s) {'to change' if cmd == 'plan' else 'already as wanted'}")
            continue
        r = s.put(f"{API}/policy/{p['id']}", json=p, timeout=60)
        print(f"{cmd} {ANALYST} in {p['name']}: {changed} item(s), HTTP {r.status_code} {'' if r.ok else r.text[:300]}")
        if not r.ok:
            return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
