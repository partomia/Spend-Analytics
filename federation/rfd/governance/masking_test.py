#!/usr/bin/env python3
"""
RFD 2B step 3.3: the governance test. The same queries as the manager (rsingh, clear) and as the
analyst (federal02, masked / row-filtered), through Trino and Impala.

  lake    iceberg / Impala  customer_dim  (reused cm_tag tag policies: PII_HASH, dp_creditcard,
                                           PII_LAST_4, PII_YEAR)
  oracle  Trino only        customer_profile (new cm_trino policies: mask email / credit_card,
                                           row filter country_of_residence = 'US')
  amount  iceberg / Impala  txn_fact.amount_inr (new tag RFD_FINANCIAL, cm_tag policy
                                           rsingh-rfd-mask-financial: NULL for the analyst)

Before / after evidence: "before" is run with the rsingh-rfd-* masking and row-filter policies
removed (ranger/apply_policies.py --remove; the access grants stay, so the analyst can still log in
and read), "after" with them applied (--apply).

  .venv/bin/python federation/rfd/governance/masking_test.py before|after

Analyst credentials: FED_ANALYST_USER / FED_ANALYST_WORKLOAD_PASSWORD (the CDP workload password;
FED_ANALYST_PASSWORD as a fallback) in .env, never printed. Without them
only the manager side runs, and the output says so. Writes logs/governance_<label>_*.json.
"""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE.parent), str(HERE.parents[1])]
from dotenv import load_dotenv  # noqa: E402

load_dotenv(HERE.parents[2] / ".env")
from run_uc2_uc3 import IMPALA_HOST  # noqa: E402

IDS = "(1, 2, 3, 51, 1872705, 491875)"   # 51: the first US resident (row-filter test)
LAKE = (f"SELECT customer_id, full_name, email, mobile, credit_card, onboard_date FROM rsingh_spend_anl_fed.customer_dim "
        f"WHERE customer_id IN {IDS} ORDER BY customer_id")
ORACLE = (f"SELECT customer_id, full_name, email, credit_card, country_of_residence FROM oracle.fed_demo.customer_profile "
          f"WHERE customer_id IN {IDS} ORDER BY customer_id")
AMOUNT = ("SELECT txn_id, amount_inr FROM rsingh_spend_anl_fed.txn_fact "
          "WHERE txn_date = DATE '2024-01-15' ORDER BY txn_id LIMIT 3")
ORACLE_ROWS = ("SELECT country_of_residence, count(*) AS customers FROM oracle.fed_demo.customer_profile "
               "GROUP BY country_of_residence ORDER BY 2 DESC")


def users() -> dict[str, tuple[str, str]]:
    out = {"manager": (os.environ["TRINO_USER"], os.environ["TRINO_PASSWORD"])}
    pwd = os.environ.get("FED_ANALYST_WORKLOAD_PASSWORD") or os.environ.get("FED_ANALYST_PASSWORD")
    if os.environ.get("FED_ANALYST_USER") and pwd:
        out["analyst"] = (os.environ["FED_ANALYST_USER"], pwd)
    return out


def trino_as(user: str, pwd: str):
    import trino as tc
    from trino.auth import BasicAuthentication
    return tc.dbapi.connect(host=os.environ["TRINO_HOST"], port=int(os.environ["TRINO_PORT"]), http_scheme="https",
                            user=user, auth=BasicAuthentication(user, pwd), catalog="iceberg",
                            schema="rsingh_spend_anl_fed", request_timeout=600)


def impala_as(user: str, pwd: str):
    from impala.dbapi import connect
    return connect(host=IMPALA_HOST, port=443, use_ssl=True, use_http_transport=True, http_path="cliservice",
                   auth_mechanism="LDAP", user=user, password=pwd, timeout=600)


def run(conn, sql: str) -> dict:
    cur = conn.cursor()
    t = time.time()
    try:
        cur.execute(sql)
        rows = [[str(v) for v in r] for r in cur.fetchall()]
        return {"seconds": round(time.time() - t, 1), "cols": [d[0] for d in cur.description], "rows": rows}
    except Exception as ex:  # noqa: BLE001  (a denial is a result too)
        return {"seconds": round(time.time() - t, 1), "error": f"{type(ex).__name__}: {str(ex)[:300]}"}


def main() -> int:
    label = sys.argv[1] if len(sys.argv) > 1 else "after"
    us = users()
    out = {"label": label, "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "profiles": {}}
    if "analyst" not in us:
        out["note"] = "analyst credentials not in .env (FED_ANALYST_USER / FED_ANALYST_PASSWORD): manager side only"
    for role, (u, p) in us.items():
        t, i = trino_as(u, p), impala_as(u, p)
        out["profiles"][role] = {"user": u, "trino_lake": run(t, LAKE), "impala_lake": run(i, LAKE),
                                 "trino_amount": run(t, AMOUNT), "impala_amount": run(i, AMOUNT),
                                 "trino_oracle": run(t, ORACLE), "trino_oracle_rows": run(t, ORACLE_ROWS)}
    for role, r in out["profiles"].items():
        for k, v in r.items():
            if k == "user":
                continue
            print(f"[{role}] {k}: " + (v["error"] if "error" in v else f"{len(v['rows'])} rows, first {v['rows'][:2]}"))
    if "note" in out:
        print(out["note"])
    p = HERE.parent / "logs" / f"governance_{label}_{time.strftime('%Y%m%d_%H%M%S')}.json"
    p.write_text(json.dumps(out, indent=1))
    print(f"saved {p.relative_to(HERE.parents[2])}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
