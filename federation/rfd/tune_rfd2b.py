#!/usr/bin/env python3
"""
POC_TUNING step 2: measure D3 and D4 per engine with {default, tuned} SQL x {default, tuned} settings.

  cell    a grid cell: cycle the warehouse (suspend, start: empty caches), then D3 x rounds and D4 x rounds
          (run 1 cold, the rest warm; the median is reported), as in BENCHMARK.md
  single  one run (labelled "single run"): attribution of one change at a time, warm, no cycle

  .venv/bin/python federation/rfd/tune_rfd2b.py cell   --engine trino --sql default --settings default
  .venv/bin/python federation/rfd/tune_rfd2b.py single --engine trino --query d4 --sql tuned --set task_concurrency=16

Settings ("default" = as configured, plus the benchmark's own fixed choices: Hive results cache off,
Impala tuple cache off; "tuned" = TUNED[engine], or --set k=v pairs for a single run):
  trino   session properties          impala  SET <option>=<value>          hive  SET <name>=<value>

Every run records: the engine, the query, the SQL variant and its SHA-256, the settings, the wall time,
CPU, data read, peak memory, rows, and the result checksum (row count and rounded column sums). A
checksum that differs from the default-SQL checksum of the same query marks the run INVALID.
Writes evidence/rfd2b/tuning_<engine>_<kind>_<UTC>.json. Oracle CPU (EC2 host, via ssh) is sampled
during Trino D3 runs with --oracle-cpu.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
import threading
import time
from datetime import datetime
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent)]
from dotenv import load_dotenv  # noqa: E402

load_dotenv(HERE.parents[1] / ".env")
import run_rfd2b as rb  # noqa: E402
from run_uc2_uc3 import (FED, HIVE_HOST, duration_s, hs2, run_impala, size_bytes,  # noqa: E402
                         trino_info)

EV = HERE / "evidence" / "rfd2b"

# ---------------------------------------------------------------- SQL variants (same rules as run_rfd2b)
D3T = rb.sql_of("d3_federated_tuned.sql")
# lever 3 (d4_heavy_preagg_REJECTED.sql) was reverted: slower and a different avg_amt checksum,
# so the tuned SQL of D4 is the original D4
D4T = rb.D4


def d3_direct(s: str) -> str:
    return s.replace("oracle.fed_demo.customer_profile", f"{FED}.customer_dim").replace(f"iceberg.{FED}.", f"{FED}.")


SQL = {
    ("trino", "d3", "default"): rb.D3, ("trino", "d3", "tuned"): D3T,
    ("hive", "d3", "default"): rb.D3_DIRECT, ("hive", "d3", "tuned"): d3_direct(D3T),
    ("impala", "d3", "default"): rb.D3_IMPALA, ("impala", "d3", "tuned"): d3_direct(D3T),
    ("trino", "d4", "default"): rb.D4, ("trino", "d4", "tuned"): D4T,
    # caching session: tuned D3 on Trino reading the lake copy instead of Oracle (engine speed vs the Oracle hop)
    ("trino", "d3lake", "tuned"): D3T.replace("oracle.fed_demo.customer_profile", f"iceberg.{FED}.customer_dim"),
    ("hive", "d4", "default"): rb.D4, ("hive", "d4", "tuned"): D4T,
    ("impala", "d4", "default"): rb.D4, ("impala", "d4", "tuned"): D4T,
}
assert "max(txn_date)" not in SQL[("impala", "d3", "tuned")] and "INTERVAL" not in SQL[("impala", "d3", "tuned")]

# ---------------------------------------------------------------- settings
BASE = {"hive": {"hive.query.results.cache.enabled": "false", "hive.tez.exec.print.summary": "true"},
        "impala": {"ENABLE_TUPLE_CACHE": "0"}, "trino": {}}
TUNED = {  # filled from the single-run attribution (TUNING.md); only changes that helped stay
    "trino": {},   # levers 4 (task_concurrency=16) and 8 (join_distribution_type=BROADCAST) gave no gain in 3-round cells
    "impala": {"MT_DOP": "16"},
    "hive": {},
}


def sha(s: str) -> str:
    return hashlib.sha256(s.encode()).hexdigest()[:16]


# ---------------------------------------------------------------- checksums
def _f(v):
    return float(v) if v is not None else 0.0


def checksum(q: str, cols: list[str], rows: list) -> dict:
    ix = {c.split(".")[-1].lower(): i for i, c in enumerate(cols)}
    col = lambda r, c: r[ix[c]]  # noqa: E731
    if q == "d3":
        return {"rows": len(rows), "customers": int(sum(int(col(r, "customers")) for r in rows)),
                "txns": int(sum(int(col(r, "txns")) for r in rows)),
                "spend_90d": round(sum(_f(col(r, "spend_90d")) for r in rows), 0),
                "avg_categories_used": round(sum(round(_f(col(r, "avg_categories_used")), 1) for r in rows), 1)}
    return {"rows": len(rows), "txn_cnt": int(sum(int(col(r, "txn_cnt")) for r in rows)),
            "total_amt": round(sum(_f(col(r, "total_amt")) for r in rows), 0),
            "cashback_amt": round(sum(_f(col(r, "cashback_amt")) for r in rows), 0),
            "avg_amt": round(sum(round(_f(col(r, "avg_amt")), 1) for r in rows), 0),
            "avg_risk": round(sum(round(_f(col(r, "avg_risk")), 3) for r in rows), 1),
            "rank_sum": int(sum(int(col(r, "rank_in_zone_month")) for r in rows)),
            "zone_month_total": round(sum(_f(col(r, "zone_month_total")) for r in rows), -3)}


# ---------------------------------------------------------------- engine runs
def run_trino_s(sql: str, props: dict) -> dict:
    import os
    import trino as tc
    from trino.auth import BasicAuthentication
    u = os.environ["TRINO_USER"]
    conn = tc.dbapi.connect(host=os.environ["TRINO_HOST"], port=int(os.environ["TRINO_PORT"]), http_scheme="https",
                            user=u, auth=BasicAuthentication(u, os.environ["TRINO_PASSWORD"]), catalog="iceberg",
                            schema=FED, request_timeout=1800, session_properties=props or None, source="rsingh-rfd-tuning")
    cur = conn.cursor()
    t = time.time()
    cur.execute(sql)
    rows = cur.fetchall()
    wall = time.time() - t
    qs = trino_info(cur.query_id)["queryStats"]
    cache = ext = 0
    for op in qs.get("operatorSummaries", []):
        cm = op.get("connectorMetrics") or {}
        cache += (cm.get("bytesReadFromCache") or {}).get("total", 0)
        ext += (cm.get("bytesReadExternally") or {}).get("total", 0)
    return {"query_id": cur.query_id, "wall_s": wall, "rows": rows, "cols": [d[0] for d in cur.description],
            "engine_elapsed_s": duration_s(qs["elapsedTime"]), "scanned_bytes": size_bytes(qs["physicalInputDataSize"]),
            "cpu_s": duration_s(qs["totalCpuTime"]), "peak_mem_bytes": size_bytes(qs["peakUserMemoryReservation"]),
            "cache_hit_bytes": cache, "cache_miss_bytes": ext, "spill_bytes": size_bytes(qs.get("spilledDataSize") or "0B")}


def run_hive_s(sql: str, sets: dict) -> dict:
    import re
    cur = hs2(HIVE_HOST).cursor()
    for k, v in sets.items():
        cur.execute(f"SET {k}={v}")
    t = time.time()
    cur.execute(sql)
    rows = cur.fetchall()
    wall = time.time() - t
    raw = cur.get_log()
    log = "\n".join(raw) if isinstance(raw, list) else str(raw)
    (rb.LOGS / f"hive_log_{datetime.now():%Y%m%d_%H%M%S}.txt").write_text(log)
    s3 = re.search(r"S3A_BYTES_READ: (\d+)", log)
    cpu = re.search(r"EXECUTOR_CPU_NS: (\d+)", log)
    qid = re.search(r"Query ID = (\S+)", log)
    spill = re.search(r"SPILLED_RECORDS: (\d+)", log)
    return {"query_id": qid.group(1) if qid else None, "wall_s": wall, "rows": rows,
            "spill_records": int(spill.group(1)) if spill else None,
            "cols": [d[0].split(".")[-1] for d in cur.description],
            "scanned_bytes": float(s3.group(1)) if s3 else None, "cpu_s": int(cpu.group(1)) / 1e9 if cpu else None,
            "peak_mem_bytes": None}


def run_impala_c(sql: str, options: dict) -> dict:
    import re
    r = run_impala(sql, options)
    prof = sorted(rb.LOGS.glob("impala_profile_*.txt"))[-1].read_text()
    tot = lambda name: sum(int(x) for x in re.findall(name + r": [^(\n]*\((\d+)\)", prof))  # noqa: E731
    hit, miss = tot("DataCacheHitBytes"), tot("DataCacheMissBytes")
    r.update({"cache_hit_ratio": round(hit / (hit + miss), 4) if hit + miss else None,
              "cache_hit_bytes_profile": hit, "cache_miss_bytes_profile": miss, "spill_bytes": tot("ScratchBytesWritten")})
    return r


def run_one(engine: str, sql: str, settings: dict) -> dict:
    if engine == "trino":
        return run_trino_s(sql, settings)
    if engine == "impala":
        return run_impala_c(sql, settings)
    return run_hive_s(sql, settings)


class OracleCpu:
    """Samples the EC2 host's CPU (vmstat, 1 s) while a query runs: user+system % of the 2 vCPU."""

    def __init__(self):
        self.samples: list[int] = []
        self.proc = None

    def __enter__(self):
        import os
        import subprocess
        import ec2
        cmd = ["ssh", "-i", os.path.expanduser(ec2.env("FED_EC2_KEY")), "-o", "StrictHostKeyChecking=accept-new",
               "-o", "BatchMode=yes", "-o", "ConnectTimeout=20", f"{ec2.env('FED_EC2_USER')}@{ec2.env('FED_EC2_HOST')}",
               "vmstat 1 600"]
        self.proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        threading.Thread(target=self._read, daemon=True).start()
        time.sleep(2)
        return self

    def _read(self):
        for ln in self.proc.stdout:
            p = ln.split()
            if len(p) >= 15 and p[12].isdigit():
                self.samples.append(int(p[12]) + int(p[13]))

    def __exit__(self, *a):
        if self.proc:
            self.proc.terminate()

    def summary(self) -> dict:
        s = self.samples[1:]
        return {"samples": len(s), "max_pct": max(s) if s else None, "avg_pct": round(sum(s) / len(s), 1) if s else None}


def measure(engine: str, q: str, sql_v: str, settings: dict, oracle_cpu: bool = False) -> dict:
    sql = SQL[(engine, q, sql_v)]
    full = {**BASE[engine], **settings}
    if oracle_cpu and engine == "trino" and q == "d3":
        with OracleCpu() as oc:
            r = run_one(engine, sql, full)
        ocpu = oc.summary()
    else:
        r, ocpu = run_one(engine, sql, full), None
    rec = {"engine": engine, "query": q, "sql": sql_v, "sql_sha": sha(sql), "settings": full,
           "query_id": r.get("query_id"), "wall_s": round(r["wall_s"], 2), "engine_elapsed_s": r.get("engine_elapsed_s"),
           "cpu_s": r.get("cpu_s"), "scanned_bytes": r.get("scanned_bytes"), "peak_mem_bytes": r.get("peak_mem_bytes"),
           "row_count": len(r["rows"]), "checksum": checksum("d3" if q == "d3lake" else q, r["cols"], r["rows"]),
           **{k: r.get(k) for k in ("cache_hit_bytes", "cache_miss_bytes", "cache_hit_ratio", "cache_hit_bytes_profile",
                                    "cache_miss_bytes_profile", "spill_bytes", "spill_records") if r.get(k) is not None},
           "at": datetime.utcnow().isoformat() + "Z"}
    if ocpu:
        rec["oracle_host_cpu"] = ocpu
    return rec


TOL = {"avg_amt": 0.01, "avg_risk": 0.001}   # per row: AVG(decimal) and AVG(double) round differently per engine


def same(a: dict, b: dict) -> bool:
    """Equal checksums: every field exact, except the per-row averages, which may differ by one rounding
    unit per row (Hive and Trino give the original D4 avg_amt sums 44,904,208 and 44,904,212)."""
    if a.keys() != b.keys():
        return False
    return all(abs(a[k] - b[k]) <= TOL[k] * a["rows"] if k in TOL else a[k] == b[k] for k in a)


def reference() -> dict:
    """The default-SQL checksum of each query: the earliest default-SQL run saved (any engine)."""
    runs = []
    for f in EV.glob("tuning_*.json"):
        runs += [r for r in json.loads(f.read_text()).get("runs", []) if r.get("sql") == "default" and "checksum" in r]
    ref = {}
    for r in sorted(runs, key=lambda r: r["at"]):
        ref.setdefault(r["query"], r["checksum"])
    return ref


def save(engine: str, kind: str, out: dict, prefix: str = "tuning") -> Path:
    p = EV / f"{prefix}_{engine}_{kind}_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json"
    p.write_text(json.dumps(out, indent=1, default=str))
    return p


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("kind", choices=["cell", "single"])
    ap.add_argument("--engine", required=True, choices=["hive", "impala", "trino"])
    ap.add_argument("--sql", default="default", choices=["default", "tuned"])
    ap.add_argument("--settings", default="default", choices=["default", "tuned"])
    ap.add_argument("--set", action="append", default=[], help="k=v (single runs: the change under test)")
    ap.add_argument("--query", action="append", choices=["d3", "d4", "d3lake"])
    ap.add_argument("--prefix", default="tuning", help="evidence file prefix: tuning, nocache, cache, resultcache")
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--no-cycle", action="store_true")
    ap.add_argument("--oracle-cpu", action="store_true")
    ap.add_argument("--label", default="")
    a = ap.parse_args()
    settings = dict(TUNED[a.engine]) if a.settings == "tuned" else {}
    settings.update(dict(kv.split("=", 1) for kv in a.set))
    queries = a.query or ["d3", "d4"]
    out = {"kind": a.kind, "label": a.label, "engine": a.engine, "sql": a.sql, "settings_variant": a.settings,
           "settings": {**BASE[a.engine], **settings}, "started": datetime.utcnow().isoformat() + "Z",
           "sizes_before": rb.sizes(), "cycle": None, "runs": []}
    if a.kind == "cell" and not a.no_cycle:
        out["cycle"] = rb.cycle(a.engine)
    ref = reference()
    rounds = a.rounds if a.kind == "cell" else 1
    for q in queries:
        for rnd in range(1, rounds + 1):
            print(f"{a.engine} {q} sql={a.sql} settings={settings or 'default'} run {rnd}: {time.strftime('%H:%M:%S')}",
                  flush=True)
            try:
                r = measure(a.engine, q, a.sql, settings, a.oracle_cpu)
            except Exception as e:  # noqa: BLE001
                out["runs"].append({"engine": a.engine, "query": q, "sql": a.sql, "run": rnd,
                                    "error": f"{type(e).__name__}: {str(e)[:300]}"})
                print("  FAILED", out["runs"][-1]["error"], flush=True)
                continue
            r |= {"run": rnd, "cold": a.kind == "cell" and rnd == 1 and not a.no_cycle,
                  "single_run": a.kind == "single"}
            qref = "d3" if q == "d3lake" else q
            if qref in ref and not same(r["checksum"], ref[qref]):
                r["INVALID"] = f"checksum differs from the default-SQL reference {ref[q]}"
            ref.setdefault(q, r["checksum"]) if a.sql == "default" else None
            out["runs"].append(r)
            gb = (r["scanned_bytes"] or 0) / 1e9
            hit = r.get("cache_hit_ratio")
            if r.get("cache_hit_bytes") is not None and (r["cache_hit_bytes"] + r["cache_miss_bytes"]):
                hit = round(r["cache_hit_bytes"] / (r["cache_hit_bytes"] + r["cache_miss_bytes"]), 4)
            print(f"  {r['wall_s']:.1f} s, CPU {r['cpu_s']}, read {gb:.2f} GB, rows {r['row_count']}, cache hit {hit}, "
                  f"spill {r.get('spill_bytes', r.get('spill_records'))}"
                  f"{'  INVALID' if 'INVALID' in r else ''}{'  oracle cpu ' + str(r['oracle_host_cpu']) if 'oracle_host_cpu' in r else ''}",
                  flush=True)
    out["sizes_after"] = rb.sizes()
    for q in queries:
        w = [r["wall_s"] for r in out["runs"] if r.get("query") == q and "wall_s" in r]
        if w:
            out.setdefault("median_wall_s", {})[q] = round(median(w), 2)
    p = save(a.engine, a.kind, out, a.prefix)
    print("saved", p.relative_to(HERE.parents[1]), "medians", out.get("median_wall_s"))
    return 1 if any("INVALID" in r or "error" in r for r in out["runs"]) else 0


if __name__ == "__main__":
    raise SystemExit(main())
