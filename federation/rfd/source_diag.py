#!/usr/bin/env python3
"""
Source-side diagnosis of the live reads (Oracle, MySQL) on federal-trino. Read-only: no configuration change
anywhere; Oracle and MySQL are only queried (V$SQL, performance_schema) and observed (docker stats, vmstat);
passwords go to sqlplus / mysql on stdin (federation/ec2.py), never on a command line.

  1. snapshot Oracle V$SQL (statements on CUSTOMER_PROFILE*) and MySQL statement digests (crm_interactions)
  2. sample the oracle and mysql containers (docker stats) and the EC2 host (vmstat 1) during the runs
  3. tuned D3 x3 (Oracle) and the UC2 four-source query x3 (Oracle + MySQL; D3 reads no MySQL), warm;
     per run, each JDBC scan from the Trino query info: wall, blocked, rows, bytes, drivers (splits), the
     pushed constraint and columns
  4. snapshot again: per-statement deltas = the source's own execution time, CPU, rows, fetches
  5. trivial queries x10 through each catalog (oracle, mysql, iceberg): median latency
  6. regions (CDW environment, EC2 instance)
Writes evidence/rfd2b/source_diag_<UTC>.json.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import threading
import time
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent)]
from dotenv import load_dotenv  # noqa: E402

load_dotenv(HERE.parents[1] / ".env", override=True)
import ec2  # noqa: E402
import run_rfd2b as rb  # noqa: E402
import tune_rfd2b as tr  # noqa: E402
from run_uc2_uc3 import duration_s, size_bytes, trino, trino_info  # noqa: E402

EV = HERE / "evidence" / "rfd2b"
UC2 = rb.statements(HERE / "uc2_federated.sql")["uc2_four_source"]


def oracle_vsql() -> list[dict]:
    p = ec2.sqlplus("SET PAGESIZE 0 LINESIZE 400 FEEDBACK OFF HEADING OFF COLSEP '|'\n"
                    "SELECT sql_id || '|' || child_number || '|' || executions || '|' || elapsed_time || '|' || cpu_time || '|' || "
                    "rows_processed || '|' || fetches || '|' || REPLACE(SUBSTR(sql_text, 1, 300), '|', '/') FROM v$sql "
                    "WHERE UPPER(sql_text) LIKE '%CUSTOMER_PROFILE%' AND UPPER(sql_text) NOT LIKE '%V$SQL%';")
    out = []
    for ln in p.stdout.splitlines():
        parts = ln.strip().split("|", 7)
        if len(parts) == 8 and parts[2].strip().isdigit():
            out.append({"sql_id": parts[0].strip(), "child": parts[1].strip(), "executions": int(parts[2]), "elapsed_us": int(parts[3]),
                        "cpu_us": int(parts[4]), "rows": int(parts[5]), "fetches": int(parts[6]), "sql": parts[7].strip()})
    return out


def mysql_digests() -> list[dict]:
    p = ec2.mysql("SELECT DIGEST, COUNT_STAR, SUM_TIMER_WAIT, SUM_ROWS_SENT, SUM_ROWS_EXAMINED, SUM_CPU_TIME, LEFT(DIGEST_TEXT, 300) "
                  "FROM performance_schema.events_statements_summary_by_digest WHERE DIGEST_TEXT LIKE '%crm_interactions%';")
    out = []
    for ln in p.stdout.splitlines()[1:]:
        c = ln.split("\t")
        if len(c) >= 7:
            out.append({"digest": c[0], "count": int(c[1]), "timer_wait_ps": int(c[2]), "rows_sent": int(c[3]),
                        "rows_examined": int(c[4]), "cpu_ps": int(c[5]) if c[5].isdigit() else None, "sql": c[6]})
    return out


def delta(before: list[dict], after: list[dict], key: str, fields: list[str]) -> list[dict]:
    b = {(r[key], r.get("child")): r for r in before}
    out = []
    for r in after:
        o = b.get((r[key], r.get("child")), {f: 0 for f in fields})
        d = {f: r[f] - o.get(f, 0) for f in fields if r.get(f) is not None}
        if d.get(fields[0], 0) > 0:
            out.append({key: r[key], "sql": r["sql"], **d})
    return out


class Sampler:
    """docker stats (oracle and mysql containers) and vmstat on the EC2 host, about once a second."""

    def __init__(self):
        self.docker, self.host, self.procs = [], [], []

    def _ssh(self, cmd):
        return subprocess.Popen(["ssh", "-i", os.path.expanduser(ec2.env("FED_EC2_KEY")), "-o", "BatchMode=yes",
                                 "-o", "StrictHostKeyChecking=accept-new", f"{ec2.env('FED_EC2_USER')}@{ec2.env('FED_EC2_HOST')}", cmd],
                                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)

    def __enter__(self):
        names = f"{ec2.env('FED_ORACLE_CONTAINER')} {ec2.env('FED_MYSQL_CONTAINER')}"
        self.procs.append(self._ssh("while true; do sudo docker stats --no-stream --format "
                                    "'{{.Name}};{{.CPUPerc}};{{.MemUsage}};{{.NetIO}}' " + names + " | sed \"s/^/$(date +%s);/\"; sleep 1; done"))
        self.procs.append(self._ssh("vmstat -n 1 | awk '{print strftime(\"%s\"), $0; fflush()}'"))
        threading.Thread(target=self._read, args=(self.procs[0], self.docker), daemon=True).start()
        threading.Thread(target=self._read, args=(self.procs[1], self.host), daemon=True).start()
        time.sleep(3)
        return self

    @staticmethod
    def _read(p, sink):
        for ln in p.stdout:
            sink.append(ln.strip())

    def __exit__(self, *a):
        for p in self.procs:
            p.terminate()

    def window(self, t0, t1) -> dict:
        def num(x):
            m = re.match(r"([\d.]+)\s*([kKMG]?i?B)?", x.strip())
            if not m:
                return None
            v = float(m.group(1))
            u = (m.group(2) or "B").upper().replace("I", "")
            return v * {"B": 1, "KB": 1e3, "MB": 1e6, "GB": 1e9}.get(u, 1)
        per = {}
        for ln in self.docker:
            p = ln.split(";")
            if len(p) == 5 and t0 - 1 <= int(p[0]) <= t1 + 1:
                net_in, net_out = [num(x) for x in p[4].split("/")]
                per.setdefault(p[1], []).append({"cpu_pct": float(p[2].rstrip("%")), "mem": p[3].split("/")[0].strip(),
                                                 "net_in": net_in, "net_out": net_out})
        dock = {}
        for n, v in per.items():
            dock[n] = {"samples": len(v), "cpu_pct_max": max(x["cpu_pct"] for x in v),
                       "cpu_pct_avg": round(sum(x["cpu_pct"] for x in v) / len(v), 1),
                       "mem_last": v[-1]["mem"],
                       "net_out_bytes_during": (v[-1]["net_out"] or 0) - (v[0]["net_out"] or 0),
                       "net_in_bytes_during": (v[-1]["net_in"] or 0) - (v[0]["net_in"] or 0)}
        hc = []
        for ln in self.host:
            p = ln.split()
            if len(p) >= 16 and p[0].isdigit() and t0 <= int(p[0]) <= t1 and p[13].isdigit():
                hc.append(int(p[13]) + int(p[14]))
        return {"containers": dock, "host_cpu_pct_max": max(hc) if hc else None,
                "host_cpu_pct_avg": round(sum(hc) / len(hc), 1) if hc else None, "host_samples": len(hc)}


def jdbc_scans(qid: str) -> list[dict]:
    qi = trino_info(qid)
    out = []
    for s in qi["stages"]["stages"]:
        plan = json.dumps(s.get("plan", {}))
        for cat in ("oracle", "mysql"):
            if f'"catalogHandle": "{cat}:' not in plan:
                continue
            m = re.search(r'"schemaTableName": \{"schema": "([^"]+)", "table": "([^"]+)"\}', plan)
            cons = re.search(r'"constraint": (\{"columnDomains": \[[^\]]*\]\})', plan)
            cols = re.findall(r'"columnName": "([A-Za-z_0-9]+)"', plan)
            for o in s["stageStats"]["operatorSummaries"]:
                if o["operatorType"] in ("ScanFilterAndProjectOperator", "TableScanOperator"):
                    out.append({"catalog": cat, "table": f"{m.group(1)}.{m.group(2)}" if m else None,
                                "constraint_pushed": cons.group(1) if cons else None, "columns": sorted(set(cols)),
                                "scan_wall_s": round(duration_s(o["getOutputWall"]) + duration_s(o["addInputWall"]), 3),
                                "blocked_s": duration_s(o["blockedWall"]), "rows": o["inputPositions"],
                                "bytes": size_bytes(o["inputDataSize"]), "drivers_splits": o["totalDrivers"],
                                "stage_scheduled_s": duration_s(s["stageStats"]["totalScheduledTime"])})
    return out


def run(sql: str, label: str) -> dict:
    c = trino("iceberg", "rsingh_spend_anl_fed").cursor()
    t0 = time.time()
    c.execute(sql)
    rows = c.fetchall()
    wall = time.time() - t0
    qs = trino_info(c.query_id)["queryStats"]
    return {"label": label, "query_id": c.query_id, "rows": len(rows), "wall_s": round(wall, 2),
            "elapsed_s": duration_s(qs["elapsedTime"]), "t0": int(t0), "t1": int(time.time()), "scans": jdbc_scans(c.query_id)}


def latency() -> dict:
    tests = {
        "oracle": ["SELECT * FROM TABLE(oracle.system.query(query => 'SELECT 1 FROM dual'))",
                   "SELECT customer_id FROM oracle.fed_demo.customer_profile WHERE customer_id = 1"],
        "mysql": ["SELECT * FROM TABLE(mysql.system.query(query => 'SELECT 1'))",
                  "SELECT merchant_id FROM mysql.fed_demo.merchant_master WHERE merchant_id = 1"],
        "iceberg": ["SELECT category FROM iceberg.rsingh_spend_anl_fed.category_dim LIMIT 1"],
    }
    out = {}
    for cat, cands in tests.items():
        for sql in cands:
            walls, elapsed, err = [], [], None
            for _ in range(10):
                c = trino().cursor()
                t = time.time()
                try:
                    c.execute(sql)
                    c.fetchall()
                except Exception as e:  # noqa: BLE001
                    err = f"{type(e).__name__}: {str(e)[:120]}"
                    break
                walls.append(time.time() - t)
                elapsed.append(duration_s(trino_info(c.query_id)["queryStats"]["elapsedTime"]))
            if err is None:
                out[cat] = {"sql": sql, "runs": len(walls), "client_wall_median_ms": round(1000 * median(walls), 1),
                            "trino_elapsed_median_ms": round(1000 * median(elapsed), 1)}
                break
            out.setdefault("errors", {})[f"{cat}: {sql[:40]}"] = err
    return out


def regions() -> dict:
    p = ec2.ssh("TOKEN=$(curl -s -X PUT http://169.254.169.254/latest/api/token -H 'X-aws-ec2-metadata-token-ttl-seconds: 60'); "
                "for k in placement/region placement/availability-zone instance-type local-ipv4; do "
                "echo $k=$(curl -s -H \"X-aws-ec2-metadata-token: $TOKEN\" http://169.254.169.254/latest/meta-data/$k); done; nproc; "
                "free -g | awk '/Mem/{print \"mem_gb=\"$2}'", timeout=60)
    ec = dict(ln.split("=", 1) for ln in p.stdout.splitlines() if "=" in ln)
    ec["nproc"] = next((ln for ln in p.stdout.splitlines() if ln.strip().isdigit()), None)
    env = json.loads(subprocess.run(["cdp", "environments", "describe-environment", "--environment-name", "federal-cdp-env"],
                                    capture_output=True, text=True).stdout or "{}").get("environment", {})
    return {"ec2": ec, "cdw_environment_region": env.get("region"), "cdw_environment": env.get("environmentName")}


def main() -> int:
    out = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "warehouse": "federal-trino", "regions": regions()}
    print("regions:", out["regions"], flush=True)
    ob, mb = oracle_vsql(), mysql_digests()
    runs = []
    with Sampler() as smp:
        for i in range(3):
            runs.append(run(tr.D3T, f"D3 tuned #{i + 1}"))
            print(runs[-1]["label"], runs[-1]["wall_s"], "s", [(s["table"], s["scan_wall_s"], s["rows"]) for s in runs[-1]["scans"]], flush=True)
        for i in range(3):
            runs.append(run(UC2, f"UC2 four-source #{i + 1}"))
            print(runs[-1]["label"], runs[-1]["wall_s"], "s", [(s["table"], s["scan_wall_s"], s["rows"]) for s in runs[-1]["scans"]], flush=True)
        time.sleep(2)
    for r in runs:
        r["source_load"] = smp.window(r["t0"], r["t1"])
    oa, ma = oracle_vsql(), mysql_digests()
    out["runs"] = runs
    out["oracle_vsql_delta"] = delta(ob, oa, "sql_id", ["executions", "elapsed_us", "cpu_us", "rows", "fetches"])
    out["mysql_digest_delta"] = delta(mb, ma, "digest", ["count", "timer_wait_ps", "rows_sent", "rows_examined", "cpu_ps"])
    out["latency"] = latency()
    out["notes"] = {"docker_cpu_pct": "docker stats CPU %: 100% = one full core; the EC2 host has the vCPU count in regions.ec2.nproc",
                    "sampling": "docker stats --no-stream every ~1 s (each sample takes about 1-2 s); vmstat 1 for the host"}
    p = EV / f"source_diag_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json"
    p.write_text(json.dumps(out, indent=1, default=str))
    print("oracle V$SQL delta:", json.dumps(out["oracle_vsql_delta"])[:900])
    print("mysql digest delta:", json.dumps(out["mysql_digest_delta"])[:600])
    print("latency:", out["latency"])
    print("saved", p.relative_to(HERE.parents[1]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
