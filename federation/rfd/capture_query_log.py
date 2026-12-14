#!/usr/bin/env python3
"""
D6: a durable Trino query log. The coordinator keeps only its last ~100 queries in
system.runtime.queries (measured 2026-12-14: 102 queries, the oldest about 25 h old), so benchmark
and demo queries fall out of it. This copies them into an Iceberg table:

  iceberg.rsingh_spend_anl_fed.trino_query_log    MERGE on query_id (rerunnable; a running query is
                                                  updated when it has finished)

From system.runtime.queries: query id, user, source, state, resource group, created / end times,
queued ms, error code. From the query info API (GET /v1/query/<id>, as the workload user, who can
see every user's queries): wall (elapsed) ms, CPU ms, peak user memory, physical input bytes,
processed rows. The query text is stored as a SHA-256 hash plus its first 200 characters.

Run it at the start and end of every benchmark or demo session:
  .venv/bin/python federation/rfd/capture_query_log.py
  .venv/bin/python federation/rfd/capture_query_log.py --summary    # per user, from the table
"""
from __future__ import annotations

import argparse
import hashlib
import os
import re
import sys
from pathlib import Path

import requests

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from dotenv import load_dotenv  # noqa: E402

load_dotenv(HERE.parents[1] / ".env")
from run_uc2_uc3 import trino  # noqa: E402

TABLE = "iceberg.rsingh_spend_anl_fed.trino_query_log"
DDL = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
  query_id varchar, query_user varchar, source varchar, state varchar, resource_group varchar,
  created timestamp(3) with time zone, end_time timestamp(3) with time zone,
  queued_ms bigint, wall_ms bigint, cpu_ms bigint, peak_user_memory_bytes bigint,
  physical_input_bytes bigint, processed_rows bigint, error_code varchar,
  query_sha256 varchar, query_prefix varchar, captured_at timestamp(3) with time zone)
WITH (format = 'PARQUET', partitioning = ARRAY['day(created)'])
"""
UNITS = {"ns": 1e-6, "us": 1e-3, "ms": 1, "s": 1e3, "m": 6e4, "h": 3.6e6, "d": 8.64e7}
SIZES = {"B": 1, "kB": 1024, "KB": 1024, "MB": 1024 ** 2, "GB": 1024 ** 3, "TB": 1024 ** 4, "PB": 1024 ** 5}


def ms(v: str | None) -> int | None:
    m = re.fullmatch(r"([\d.]+)\s*([a-z]+)", v or "")
    return round(float(m.group(1)) * UNITS[m.group(2)]) if m and m.group(2) in UNITS else None


def nbytes(v: str | None) -> int | None:
    m = re.fullmatch(r"([\d.]+)\s*([A-Za-z]+)", v or "")
    return round(float(m.group(1)) * SIZES[m.group(2)]) if m and m.group(2) in SIZES else None


def lit(v) -> str:
    if v is None:
        return "NULL"
    if isinstance(v, (int, float)):
        return str(v)
    return "'" + str(v).replace("'", "''") + "'"


def ts(v) -> str:
    return "NULL" if v is None else f"TIMESTAMP '{v.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]} UTC'"


def info(s: requests.Session, qid: str) -> dict:
    r = s.get(f"https://{os.environ['TRINO_HOST']}/v1/query/{qid}", timeout=60)
    if r.status_code != 200:
        return {}
    q = r.json().get("queryStats", {})
    return {"wall_ms": ms(q.get("elapsedTime")), "cpu_ms": ms(q.get("totalCpuTime")),
            "peak_user_memory_bytes": nbytes(q.get("peakUserMemoryReservation")),
            "physical_input_bytes": nbytes(q.get("physicalInputDataSize")),
            "processed_rows": q.get("processedInputPositions")}


def capture() -> int:
    cur = trino("iceberg", "rsingh_spend_anl_fed").cursor()
    cur.execute(DDL); cur.fetchall()
    cur.execute('SELECT query_id, "user", source, state, array_join(resource_group_id, \'.\'), created, "end", '
                'queued_time_ms, error_code, query FROM system.runtime.queries')
    rows = cur.fetchall()
    s = requests.Session()
    s.auth = (os.environ["TRINO_USER"], os.environ["TRINO_PASSWORD"])
    s.headers["X-Trino-User"] = os.environ["TRINO_USER"]
    vals = []
    for qid, user, src, state, rg, created, end, queued, err, text in rows:
        if TABLE.split(".")[-1] in (text or "") and "MERGE INTO" in (text or ""):
            continue   # this script's own writes
        i = info(s, qid)
        vals.append("(" + ", ".join([lit(qid), lit(user), lit(src), lit(state), lit(rg), ts(created), ts(end),
                                     lit(queued), lit(i.get("wall_ms")), lit(i.get("cpu_ms")),
                                     lit(i.get("peak_user_memory_bytes")), lit(i.get("physical_input_bytes")),
                                     lit(i.get("processed_rows")), lit(err),
                                     lit(hashlib.sha256((text or "").encode()).hexdigest()),
                                     lit((text or "")[:200])]) + ")")
    cols = ("query_id, query_user, source, state, resource_group, created, end_time, queued_ms, wall_ms, cpu_ms, "
            "peak_user_memory_bytes, physical_input_bytes, processed_rows, error_code, query_sha256, query_prefix")
    upd = ", ".join(f"{c} = s.{c}" for c in cols.split(", ")[1:])
    before = _count(cur)
    for k in range(0, len(vals), 100):
        cur.execute(f"MERGE INTO {TABLE} t USING (VALUES {', '.join(vals[k:k + 100])}) AS s({cols}) "
                    f"ON t.query_id = s.query_id "
                    f"WHEN MATCHED AND t.state <> s.state THEN UPDATE SET {upd}, captured_at = current_timestamp "
                    f"WHEN NOT MATCHED THEN INSERT ({cols}, captured_at) "
                    f"VALUES ({', '.join('s.' + c for c in cols.split(', '))}, current_timestamp)")
        cur.fetchall()
    after = _count(cur)
    print(f"captured {len(vals)} queries from the coordinator; {TABLE}: {before} -> {after} rows")
    return 0


def _count(cur) -> int:
    cur.execute(f"SELECT count(*) FROM {TABLE}")
    return cur.fetchall()[0][0]


def summary() -> int:
    cur = trino("iceberg", "rsingh_spend_anl_fed").cursor()
    cur.execute(f"""SELECT query_user, count(*), round(sum(wall_ms) / 1e3, 1), round(sum(cpu_ms) / 1e3, 1),
                           round(max(peak_user_memory_bytes) / 1e9, 2), round(sum(physical_input_bytes) / 1e9, 2),
                           min(created), max(created)
                    FROM {TABLE} GROUP BY 1 ORDER BY 1""")
    print("user | queries | wall s | CPU s | peak mem GB (max) | read GB | first | last")
    for r in cur.fetchall():
        print(" | ".join(str(x) for x in r))
    return 0


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--summary", action="store_true")
    a = ap.parse_args()
    raise SystemExit(summary() if a.summary else capture())
