#!/usr/bin/env python3
"""
D3 with a parallel live read from Oracle (a Trino query technique; no configuration change anywhere).

The Trino Oracle connector reads a table as one JDBC split and has no read-parallelism property. The query
itself can split the read: the Oracle side of tuned D3 becomes a UNION ALL of N branches, each
`customer_id BETWEEN a_i AND b_i` (contiguous ids 1..2,000,000, equal ranges). Trino pushes each range down
and plans each branch as its own source fragment, so the N JDBC reads can run on different workers.

  prove N     one run of the N-branch D3 as the manager and one as the analyst: per Oracle scan the pushed
              range, rows and splits, the scans' start/end times (overlap), the Oracle V$SQL delta, checksums
  time        D3 tuned (single Oracle read), N = 2, 4, 8, and D3 on the lake copy: 1 cold + 3 warm each, with
              docker stats (oracle container), vmstat (EC2 host), Oracle V$SQL, Trino CPU
Writes evidence/rfd2b/d3_parallel_oracle_<UTC>.json. Read-only on Oracle (V$ views, docker stats).
"""
from __future__ import annotations

import json
import os
import re
import sys
import time
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent)]
from dotenv import load_dotenv  # noqa: E402

load_dotenv(HERE.parents[1] / ".env", override=True)
import source_diag as sd  # noqa: E402
import tune_rfd2b as tr  # noqa: E402
from run_uc2_uc3 import duration_s, size_bytes, trino, trino_info  # noqa: E402

EV = HERE / "evidence" / "rfd2b"
ORA = "JOIN oracle.fed_demo.customer_profile p ON p.customer_id = t.customer_id"
TOTAL = 2_000_000
LAKE = tr.D3T.replace("oracle.fed_demo.customer_profile", "iceberg.rsingh_spend_anl_fed.customer_dim")


def ranges(n: int) -> list[tuple[int, int]]:
    w = TOTAL // n
    return [(i * w + 1, TOTAL if i == n - 1 else (i + 1) * w) for i in range(n)]


def d3p(n: int) -> str:
    br = [f"SELECT customer_id, segment, home_state, country_of_residence FROM oracle.fed_demo.customer_profile "
          f"WHERE customer_id BETWEEN {a} AND {b}" for a, b in ranges(n)]
    return tr.D3T.replace(ORA, "JOIN (\n    " + "\n    UNION ALL\n    ".join(br) + "\n) p ON p.customer_id = t.customer_id")


def analyst():
    import trino as t
    from trino.auth import BasicAuthentication
    u, p = os.environ["FED_ANALYST_USER"], os.environ["FED_ANALYST_WORKLOAD_PASSWORD"]
    return t.dbapi.connect(host=os.environ["TRINO_HOST"], port=int(os.environ.get("TRINO_PORT", 443)), http_scheme="https",
                           user=u, auth=BasicAuthentication(u, p), catalog="iceberg", schema="rsingh_spend_anl_fed")


def oracle_scans(qid: str) -> list[dict]:
    """Every Oracle scan of the query: pushed range, rows, splits, and its task's start/end (ms since epoch)."""
    qi = trino_info(qid)
    out = []
    for s in qi["stages"]["stages"]:
        plan = json.dumps(s.get("plan", {}))
        if '"catalogHandle": "oracle:' not in plan:
            continue
        rng = [decode_ranges(x) for x in re.findall(r'"sortedRanges": "([A-Za-z0-9+/=]+)"', plan)]
        ops = [o for o in s["stageStats"]["operatorSummaries"] if o["operatorType"] in ("ScanFilterAndProjectOperator", "TableScanOperator")]
        starts, ends = [], []
        for t in s.get("tasks", []):
            st = t.get("stats", {})
            for k, sink in (("firstStartTime", starts), ("lastEndTime", ends)):
                v = st.get(k)
                if v:
                    from datetime import datetime
                    sink.append(datetime.fromisoformat(v.replace("Z", "+00:00")).timestamp())
        o = ops[0] if ops else {}
        out.append({"stage": s["stageId"], "pushed_range": rng[0] if rng else None,
                    "constraint_in_plan": '"constraint": {"columnDomains": [{' in plan,
                    "rows": o.get("inputPositions"), "bytes": size_bytes(o.get("inputDataSize", "0B")),
                    "splits": o.get("totalDrivers"), "scan_wall_s": round(duration_s(o.get("getOutputWall", "0s")) + duration_s(o.get("addInputWall", "0s")), 3),
                    "start": min(starts) if starts else None, "end": max(ends) if ends else None})
    return out


def decode_ranges(b64: str) -> list[int]:
    """A Trino sortable domain's sortedRanges (a serialized LONG_ARRAY block: name, position count, null flag,
    then the bounds as longs; decimal(12,0) is a short decimal, so the longs are the values)."""
    import base64
    import struct
    b = base64.b64decode(b64)
    nlen = struct.unpack_from("<i", b, 0)[0]
    assert b[4:4 + nlen] == b"LONG_ARRAY"
    pos = 4 + nlen
    count = struct.unpack_from("<i", b, pos)[0]
    pos += 4
    has_nulls = b[pos]
    pos += 1
    assert has_nulls == 0
    return list(struct.unpack_from(f"<{count}q", b, pos))


def overlap(scans) -> dict:
    s = [x for x in scans if x["start"] and x["end"]]
    if not s:
        return {"scans_with_times": 0, "span_all_scans_s": None}
    if len(s) == 1:
        return {"scans_with_times": 1, "span_all_scans_s": round(s[0]["end"] - s[0]["start"], 2),
                "sum_of_scan_durations_s": round(s[0]["end"] - s[0]["start"], 2)}
    span = max(x["end"] for x in s) - min(x["start"] for x in s)
    return {"scans_with_times": len(s), "latest_start_before_earliest_end": max(x["start"] for x in s) < min(x["end"] for x in s),
            "span_all_scans_s": round(span, 2), "sum_of_scan_durations_s": round(sum(x["end"] - x["start"] for x in s), 2)}


def run_one(conn, sql, label):
    c = conn.cursor()
    t0 = time.time()
    c.execute(sql)
    rows = c.fetchall()
    wall = time.time() - t0
    qi = trino_info(c.query_id)
    cols = [d[0] for d in c.description]
    return {"label": label, "query_id": c.query_id, "wall_s": round(wall, 2), "rows": len(rows),
            "elapsed_s": duration_s(qi["queryStats"]["elapsedTime"]), "trino_cpu_s": duration_s(qi["queryStats"]["totalCpuTime"]),
            "checksum": tr.checksum("d3", cols, rows), "t0": int(t0), "t1": int(time.time())}


def prove(n: int) -> dict:
    ref = tr.reference()["d3"]
    sql = d3p(n)
    vb = sd.oracle_vsql()
    m = run_one(trino("iceberg", "rsingh_spend_anl_fed"), sql, f"N={n} manager")
    va = sd.oracle_vsql()
    m["oracle_scans"] = oracle_scans(m["query_id"])
    m["overlap"] = overlap(m["oracle_scans"])
    m["checksum_equal"] = tr.same(m["checksum"], ref)
    m["oracle_vsql_delta"] = sd.delta(vb, va, "sql_id", ["executions", "elapsed_us", "cpu_us", "rows", "fetches"])
    single = run_one(analyst(), tr.D3T, "analyst, single read")
    par = run_one(analyst(), sql, f"analyst, N={n}")
    return {"n": n, "ranges": ranges(n), "manager": m,
            "analyst": {"single_rows": single["rows"], "parallel_rows": par["rows"],
                        "checksum_equal_to_single": tr.same(par["checksum"], single["checksum"])}}


def main() -> int:
    mode = sys.argv[1]
    if mode == "prove":
        out = prove(int(sys.argv[2]))
        p = EV / f"d3_parallel_oracle_prove_N{sys.argv[2]}_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json"
        p.write_text(json.dumps(out, indent=1, default=str))
        m = out["manager"]
        print(json.dumps({"n": out["n"], "rows": m["rows"], "wall_s": m["wall_s"], "checksum_equal": m["checksum_equal"],
                          "overlap": m["overlap"], "analyst": out["analyst"]}, default=str))
        for s in m["oracle_scans"]:
            print("  scan stage", s["stage"], "range", s["pushed_range"], "rows", s["rows"], "splits", s["splits"], "wall", s["scan_wall_s"])
        for v in m["oracle_vsql_delta"]:
            print("  V$SQL", v["sql_id"], "exec", v["executions"], "rows", v["rows"], "elapsed s", round(v["elapsed_us"] / 1e6, 2),
                  "cpu s", round(v["cpu_us"] / 1e6, 2), "|", v["sql"][:140])
        print("saved", p.relative_to(HERE.parents[1]))
    if mode == "time":
        ref = tr.reference()["d3"]
        variants = [("D3 tuned, single Oracle read", 1, tr.D3T), ("D3, parallel Oracle read", 2, d3p(2)),
                    ("D3, parallel Oracle read", 4, d3p(4)), ("D3, parallel Oracle read", 8, d3p(8)),
                    ("D3 on the lake copy (floor)", 0, LAKE)]
        out = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "warehouse": "federal-trino (10 workers)",
               "method": "1 cold + 3 warm per variant, data cache on, no suspend; docker stats (oracle container, 100% = one core) "
                         "and vmstat (EC2 host, % of its 2 vCPU) sampled about every second", "runs": []}
        conn = trino("iceberg", "rsingh_spend_anl_fed")
        with sd.Sampler() as smp:
            for label, n, sql in variants:
                for i in range(1, 5):
                    r = run_one(conn, sql, label)
                    r |= {"n": n, "run": i, "checksum_equal": tr.same(r["checksum"], ref)}
                    if n:
                        r["oracle_scans"] = oracle_scans(r["query_id"])
                        r["overlap"] = overlap(r["oracle_scans"])
                    out["runs"].append(r)
                    print(f"{label} N={n} run {i}: {r['wall_s']} s, checksum {r['checksum_equal']}"
                          + (f", Oracle scans span {r['overlap'].get('span_all_scans_s')} s" if n else ""), flush=True)
            time.sleep(2)
        for r in out["runs"]:
            w = smp.window(r["t0"], r["t1"])
            ora = next((v for k, v in w["containers"].items() if "oracle" in k), {})
            r["oracle_cpu_pct_one_core_max"] = ora.get("cpu_pct_max")
            r["host_cpu_pct_max"] = w["host_cpu_pct_max"]
        summ = []
        lake = median(r["wall_s"] for r in out["runs"] if r["n"] == 0 and r["run"] > 1)
        for label, n, _ in variants:
            rs = [r for r in out["runs"] if r["n"] == n and r["label"] == label]
            warm = [r for r in rs if r["run"] > 1]
            wm = median(r["wall_s"] for r in warm)
            om = [r["oracle_cpu_pct_one_core_max"] for r in rs if r.get("oracle_cpu_pct_one_core_max") is not None]
            summ.append({"variant": label, "n": n if n else "-", "wall_median_s": round(wm, 2), "cold_s": rs[0]["wall_s"],
                         "warm_min_s": min(r["wall_s"] for r in warm), "warm_max_s": max(r["wall_s"] for r in warm),
                         "live_read_cost_s": round(wm - lake, 2) if n else None,
                         "oracle_scan_span_median_s": round(median(r["overlap"]["span_all_scans_s"] for r in warm if r["overlap"]["span_all_scans_s"] is not None), 2) if n else None,
                         "oracle_branch_scan_median_s": round(median(s["scan_wall_s"] for r in warm for s in r["oracle_scans"]), 2) if n else None,
                         "oracle_cpu_peak_pct_one_core": max(om) if om else None,
                         "oracle_cpu_peak_pct_host": round(max(om) / 2, 1) if om else None,
                         "host_cpu_peak_pct": max((r["host_cpu_pct_max"] for r in rs if r["host_cpu_pct_max"] is not None), default=None),
                         "trino_cpu_median_s": round(median(r["trino_cpu_s"] for r in warm), 1),
                         "checksum_equal": all(r["checksum_equal"] for r in rs)})
        out["summary"] = summ
        p = EV / f"d3_parallel_oracle_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json"
        p.write_text(json.dumps(out, indent=1, default=str))
        for s in summ:
            print(json.dumps(s))
        print("saved", p.relative_to(HERE.parents[1]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
