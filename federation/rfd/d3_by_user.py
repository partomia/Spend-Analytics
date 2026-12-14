#!/usr/bin/env python3
"""
D6 / A4: D3 once as each test profile: Trino federated (Oracle hop), and Trino, Impala and Hive on the
lake copy of the customer master (customer_dim). Shows what each profile gets back (the analyst: Ranger row filter on Oracle
leaves US customers only; RFD_FINANCIAL nulls amount_inr, so spend sums are NULL) and puts each
profile's query in the engines' query logs for the per-user summary.

  .venv/bin/python federation/rfd/d3_by_user.py
Writes evidence/rfd2b/d3_by_user_<UTC>.json.
"""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE / "governance")]
from dotenv import load_dotenv  # noqa: E402

load_dotenv(HERE.parents[1] / ".env")
import masking_test as m  # noqa: E402
from run_rfd2b import D3, D3_DIRECT, D3_IMPALA, D3_LAKE  # noqa: E402
from run_uc2_uc3 import HIVE_HOST  # noqa: E402

PROFILES = {"manager": (os.environ["TRINO_USER"], os.environ["TRINO_PASSWORD"]),
            "analyst": (os.environ["FED_ANALYST_USER"], os.environ["FED_ANALYST_WORKLOAD_PASSWORD"])}


def hive_as(user: str, pwd: str):
    from impala.dbapi import connect
    c = connect(host=HIVE_HOST, port=443, use_ssl=True, use_http_transport=True, http_path="cliservice",
                auth_mechanism="LDAP", user=user, password=pwd, timeout=3600)
    c.cursor().execute("SET hive.query.results.cache.enabled=false")
    return c


def run(conn, sql: str) -> dict:
    cur = conn.cursor()
    t = time.time()
    try:
        cur.execute(sql)
        rows = cur.fetchall()
    except Exception as e:  # noqa: BLE001
        return {"error": f"{type(e).__name__}: {str(e)[:300]}", "seconds": round(time.time() - t, 1)}
    cols = [d[0] for d in cur.description]
    spend = [r[cols.index("spend_90d")] for r in rows]
    return {"seconds": round(time.time() - t, 1), "rows": len(rows),
            "query_id": getattr(cur, "query_id", None),
            "customers": sum(int(r[cols.index("customers")]) for r in rows),
            "spend_90d_sum": None if all(v is None for v in spend) else round(sum(float(v) for v in spend if v is not None), 2),
            "spend_90d_nulls": sum(v is None for v in spend),
            "residence": sorted({r[cols.index("residence")] for r in rows}),
            "first_rows": [[str(v) for v in r] for r in rows[:3]]}


def main() -> int:
    out = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "profiles": {}}
    for role, (u, p) in PROFILES.items():
        out["profiles"][role] = {"user": u, "trino_federated": run(m.trino_as(u, p), D3),
                                 "trino_lake_copy": run(m.trino_as(u, p), D3_LAKE),
                                 "impala_lake_copy": run(m.impala_as(u, p), D3_IMPALA),
                                 "hive_lake_copy": run(hive_as(u, p), D3_DIRECT)}
        for k, v in out["profiles"][role].items():
            if k != "user":
                print(role, k, {x: v.get(x) for x in ("seconds", "rows", "customers", "spend_90d_sum", "spend_90d_nulls", "residence", "error")})
    p = HERE / "evidence" / "rfd2b" / f"d3_by_user_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json"
    p.write_text(json.dumps(out, indent=1))
    print("saved", p.relative_to(HERE.parents[1]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
