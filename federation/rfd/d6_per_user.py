#!/usr/bin/env python3
"""
D6 per-user consumption: the RFD PoC's test profiles from the two durable query logs.

  Trino   iceberg.rsingh_spend_anl_fed.trino_query_log (capture_query_log.py; run it first)
  Impala  sys.impala_query_log (Impala's own log), restricted to queries on rsingh_spend_anl_fed:
          rsingh is also the Spend pipeline's workload user, whose queries are not PoC work

Per user (and, for Trino, per source: the REST API runs as rsingh with source rsingh-fed-api):
queries, total wall s, CPU s (Trino only: sys.impala_query_log has no CPU column), peak memory
(max of one query; Impala: the largest per-node peak), data read GB.

Profiles: manager = rsingh (also the PoC's service user), analyst = federal02.
  .venv/bin/python federation/rfd/d6_per_user.py      -> evidence/rfd2b/d6_per_user_<UTC>.json
"""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from dotenv import load_dotenv  # noqa: E402

load_dotenv(HERE.parents[1] / ".env")
from run_uc2_uc3 import IMPALA_HOST, trino  # noqa: E402

USERS = ("rsingh", "federal02")
ROLE = {"rsingh": "manager (and PoC service user)", "federal02": "analyst"}

TRINO_SQL = """
SELECT query_user, coalesce(source, '') AS source, count(*) AS queries,
       round(sum(wall_ms) / 1e3, 1) AS wall_s, round(sum(cpu_ms) / 1e3, 1) AS cpu_s,
       round(max(peak_user_memory_bytes) / 1e9, 3) AS peak_mem_gb,
       round(sum(physical_input_bytes) / 1e9, 2) AS read_gb,
       CAST(min(created) AS varchar) AS first_at, CAST(max(created) AS varchar) AS last_at
FROM iceberg.rsingh_spend_anl_fed.trino_query_log
WHERE query_user IN ('rsingh', 'federal02')
GROUP BY 1, 2 ORDER BY 1, 2
"""
IMPALA_SQL = """
SELECT db_user, count(*) AS queries, round(sum(total_time_ms) / 1e3, 1) AS wall_s,
       round(max(pernode_peak_mem_max) / 1e9, 3) AS peak_mem_gb, round(sum(bytes_read_total) / 1e9, 2) AS read_gb,
       CAST(min(start_time_utc) AS STRING) AS first_at, CAST(max(start_time_utc) AS STRING) AS last_at
FROM sys.impala_query_log
WHERE db_user IN ('rsingh', 'federal02') AND lower(tables_queried) LIKE '%rsingh_spend_anl_fed%'
GROUP BY db_user ORDER BY db_user
"""


def rows(cur, sql):
    cur.execute(sql)
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, [float(v) if hasattr(v, "as_tuple") else v for v in r])) for r in cur.fetchall()]


def main() -> int:
    from impala.dbapi import connect
    t = rows(trino("iceberg", "rsingh_spend_anl_fed").cursor(), TRINO_SQL)
    imp = connect(host=IMPALA_HOST, port=443, use_ssl=True, use_http_transport=True, http_path="cliservice",
                  auth_mechanism="LDAP", user=os.environ["SPEND_IMPALA_USER"],
                  password=os.environ["SPEND_IMPALA_PASSWORD"], timeout=600).cursor()
    i = rows(imp, IMPALA_SQL)
    out = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "roles": ROLE,
           "trino_by_user_source": t, "impala_by_user": i,
           "notes": ["Impala: sys.impala_query_log has no CPU column; CPU is n/a there",
                     "Impala rows are restricted to queries naming rsingh_spend_anl_fed",
                     "Trino rows cover what capture_query_log.py has captured (the coordinator keeps ~100 queries)"]}
    print("Trino:  user | source | queries | wall s | CPU s | peak mem GB | read GB | first | last")
    for r in t:
        print("  " + " | ".join(str(v) for v in r.values()))
    print("Impala: user | queries | wall s | peak mem GB (per node) | read GB | first | last")
    for r in i:
        print("  " + " | ".join(str(v) for v in r.values()))
    p = HERE / "evidence" / "rfd2b" / f"d6_per_user_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json"
    p.write_text(json.dumps(out, indent=1, default=str))
    print("saved", p.relative_to(HERE.parents[1]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
