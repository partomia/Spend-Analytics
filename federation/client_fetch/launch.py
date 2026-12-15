#!/usr/bin/env python3
"""
Client fetch benchmark launcher (no timing happens here; the client host is the CAI job).

  .venv/bin/python federation/client_fetch/launch.py run       upload, run the CAI job, collect
  .venv/bin/python federation/client_fetch/launch.py collect   read the latest results only

CAI project: the PoC project (rsingh-fed-api). The Simba jar must already be at drivers/TrinoJDBC42.jar there
(uploaded by Ravi; EULA-licensed, never in git). Job: 4 vCPU / 16 GB, the PoC models' runtime.
Results: federation/client_fetch/evidence/client_fetch_<run_id>.json. Secrets from .env, never printed.
"""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path
from statistics import median
from urllib.parse import quote

import requests

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(ROOT / "federation/rfd"), str(ROOT / "federation")]
from dotenv import load_dotenv  # noqa: E402

load_dotenv(ROOT / ".env", override=True)
from ci.cai_jobs import RUNTIME  # noqa: E402
from ci.setup_cai import Workbench, find_project  # noqa: E402

HERE = Path(__file__).resolve().parent
EV = HERE / "evidence"
PROJECT, JOB = "rsingh-fed-api", "client-fetch"
wb = Workbench(os.environ["SPEND_CAI_HOST"], os.environ["SPEND_CAI_API_KEY"])
PID = find_project(wb, PROJECT)["id"]
H = {"Authorization": f"Bearer {os.environ['SPEND_CAI_API_KEY']}"}


def log(m):
    print(time.strftime("%H:%M:%S", time.gmtime()), m, flush=True)


def files(path):
    r = requests.get(f"{wb.base}/projects/{PID}/files/{quote(path, safe='')}", headers=H, timeout=60)
    return r.json().get("files", []) if r.ok else None


def upload(local: Path, path: str):
    requests.delete(f"{wb.base}/projects/{PID}/files/{quote(path, safe='')}", headers=H, timeout=60)
    r = requests.post(f"{wb.base}/projects/{PID}/files", files={path: (local.name, local.read_bytes())}, headers=H, timeout=120)
    r.raise_for_status()
    log(f"uploaded {path}")


def run():
    jar = files("drivers")
    if not jar or not any(f["path"] == "TrinoJDBC42.jar" for f in jar):
        raise SystemExit("drivers/TrinoJDBC42.jar is not in the CAI project yet")
    import subprocess
    import tempfile
    build = Path(tempfile.mkdtemp(prefix="cfb_"))     # the class only; the jar never enters the repo
    subprocess.run(["javac", "--release", "8", "-cp", os.environ["CFB_DRIVER_JAR"], "-d", str(build), str(HERE / "FetchBench.java")], check=True)
    for f in ("FetchBench.java", "run_fetch.py"):
        upload(HERE / f, f"federation/client_fetch/{f}")
    upload(build / "FetchBench.class", "federation/client_fetch/FetchBench.class")
    jobs = {j["name"]: j for j in wb("GET", f"/projects/{PID}/jobs", params={"page_size": 100}).get("jobs", [])}
    job = jobs.get(JOB) or wb("POST", f"/projects/{PID}/jobs", body={
        "name": JOB, "script": "federation/client_fetch/run_fetch.py", "cpu": 4, "memory": 16,
        "runtime_identifier": RUNTIME, "arguments": "", "kill_on_timeout": True, "timeout": 3600})
    env = {k: os.environ[k] for k in ("TRINO_HOST", "TRINO_PORT", "TRINO_USER", "TRINO_PASSWORD")}
    r = wb("POST", f"/projects/{PID}/jobs/{job['id']}/runs", body={"environment": env})
    log(f"job {JOB} run {r['id']} started (4 vCPU / 16 GB)")
    t0, st = time.time(), ""
    while time.time() - t0 < 3600:
        st = wb("GET", f"/projects/{PID}/jobs/{job['id']}/runs/{r['id']}").get("status", "")
        if st.upper().replace("ENGINE_", "") in ("SUCCEEDED", "FAILED", "TIMEDOUT", "STOPPED"):
            break
        time.sleep(20)
    log(f"job run: {st} after {int(time.time() - t0)} s")
    collect()


def parallel():
    """N parallel connections (N = 4, 8): upload, run the CAI job in parallel mode, collect."""
    import subprocess
    import tempfile
    build = Path(tempfile.mkdtemp(prefix="cfbp_"))
    subprocess.run(["javac", "--release", "8", "-d", str(build), str(HERE / "ParallelFetch.java")], check=True)   # java.sql only
    for f in ("ParallelFetch.java", "run_fetch.py"):
        upload(HERE / f, f"federation/client_fetch/{f}")
    upload(build / "ParallelFetch.class", "federation/client_fetch/ParallelFetch.class")
    jobs = {j["name"]: j for j in wb("GET", f"/projects/{PID}/jobs", params={"page_size": 100}).get("jobs", [])}
    job = jobs[JOB]
    env = {k: os.environ[k] for k in ("TRINO_HOST", "TRINO_PORT", "TRINO_USER", "TRINO_PASSWORD")} | {"CFB_MODE": "parallel", "CFB_NS": os.environ.get("CFB_NS", "4,8")}
    r = wb("POST", f"/projects/{PID}/jobs/{job['id']}/runs", body={"environment": env})
    log(f"job {JOB} run {r['id']} started, parallel mode")
    t0, st = time.time(), ""
    while time.time() - t0 < 3600:
        st = wb("GET", f"/projects/{PID}/jobs/{job['id']}/runs/{r['id']}").get("status", "")
        if st.upper().replace("ENGINE_", "") in ("SUCCEEDED", "FAILED", "TIMEDOUT", "STOPPED"):
            break
        time.sleep(20)
    log(f"job run: {st} after {int(time.time() - t0)} s")
    collect_parallel()


def collect_parallel():
    from run_uc2_uc3 import trino
    c = trino("iceberg", "rsingh_spend_anl_fed").cursor()
    c.execute("SELECT max(run_id) FROM iceberg.rsingh_spend_anl_fed.bench_fetch_results WHERE kind IN ('prun', 'error')")
    rid = c.fetchall()[0][0]
    c.execute(f"SELECT kind, payload FROM iceberg.rsingh_spend_anl_fed.bench_fetch_results WHERE run_id = '{rid}'")
    rows = c.fetchall()
    for k, p in rows:
        if k == "error":
            log("job error:\n" + p)
    runs = [json.loads(p) for k, p in rows if k == "prun"]
    penv = next((json.loads(p) for k, p in rows if k == "penv"), {})
    table = json.loads((EV / "table_bench_fetch_1m.json").read_text())
    summary = []
    for n in sorted({r["n"] for r in runs}):
        rs = sorted((r for r in runs if r["n"] == n and "wall_s" in r), key=lambda r: r["run"])
        warm = rs[1:]
        bad = [r["run"] for r in rs if r["rows"] != table["rows"] or r["checksum"] != table["checksum_sum_amount_inr"]]
        w_med = median(r["wall_s"] for r in warm)
        stream_mb = [table["avg_text_bytes_per_row"] * s["rows"] / 1e6 / s["s"] for r in warm for s in r["slices"]]
        cc = [r["coordinator_cpu"] for r in warm if r["coordinator_cpu"]["samples"]]
        summary.append({"label": f"{n} parallel connections", "n": n, "rows": rs[0]["rows"],
                        "cold_wall_s": round(rs[0]["wall_s"], 2), "wall_min_s": round(min(r["wall_s"] for r in warm), 2),
                        "wall_median_s": round(w_med, 2), "wall_max_s": round(max(r["wall_s"] for r in warm), 2),
                        "rows_per_s": round(table["rows"] / w_med), "mb_per_s_text": round(table["total_text_mb"] / w_med, 1),
                        "per_stream_mb_per_s_median": round(median(stream_mb), 1),
                        "slice_rows": [s["rows"] for s in rs[0]["slices"]],
                        "client_cpu_pct_one_core_median": round(median(r["client_cpu_pct_of_one_core"] for r in warm), 1),
                        "client_cpu_pct_host_median": round(median(r["client_cpu_pct_of_host"] for r in warm), 1),
                        "coordinator_process_cpu_max_pct": max((x["process_load_max_pct"] for x in cc), default=None),
                        "coordinator_process_cpu_avg_pct": round(median(x["process_load_avg_pct"] for x in cc), 1) if cc else None,
                        "coordinator_processors": cc[0]["processors"] if cc else None,
                        "all_runs_1m_rows_and_checksum": not bad, "bad_runs": bad})
    out = {"run_id": rid, "collected_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "kind": "N parallel connections",
           "environment": penv, "summary": summary, "runs": runs}
    p = EV / f"client_fetch_parallel_{rid}.json"
    p.write_text(json.dumps(out, indent=1, default=str))
    for s in summary:
        log(json.dumps(s))
    log(f"saved {p.relative_to(ROOT)}")


def collect():
    from run_uc2_uc3 import trino
    c = trino("iceberg", "rsingh_spend_anl_fed").cursor()
    c.execute("SELECT max(run_id) FROM iceberg.rsingh_spend_anl_fed.bench_fetch_results")
    rid = c.fetchall()[0][0]
    c.execute(f"SELECT kind, payload FROM iceberg.rsingh_spend_anl_fed.bench_fetch_results WHERE run_id = '{rid}'")
    rows = c.fetchall()
    errs = [p for k, p in rows if k == "error"]
    if errs:
        log("job error:\n" + errs[-1])
        return
    env = next(json.loads(p) for k, p in rows if k == "env")
    runs = [json.loads(p) for k, p in rows if k == "run"]
    table = json.loads((EV / "table_bench_fetch_1m.json").read_text())
    spool_on_server = env.get("server_spooling_probe", {}).get("spooling_enabled_on_server")
    summary = []
    for label in dict.fromkeys(r["label"] for r in runs if r.get("timed", True) and "run" in r):
        rs = sorted((r for r in runs if r.get("label") == label and "run" in r), key=lambda r: r["run"])
        bad = [r["run"] for r in rs if r["rows"] != table["rows"] or r["checksum"] != table["checksum_sum_amount_inr"]]
        warm = [r["execute_to_last_row_s"] for r in rs[1:]]
        f_med = median(warm)
        spool_req = "EnableSpooling=1" in r["settings"]["url_properties"] if (r := rs[0]) else False
        summary.append({
            "client": "CAI job (same environment and region)", "driver": rs[0].get("driver"), "setting": label,
            "settings": rs[0]["settings"], "rows": rs[0]["rows"], "columns": len(table["columns"]),
            "bytes_per_row_text": table["avg_text_bytes_per_row"],
            "protocol_used": "spooling" if (spool_req and spool_on_server) else "direct",
            "encoding": "json (direct protocol)" if not (spool_req and spool_on_server) else "negotiated",
            "cold_start_s": round(rs[0]["first_row_s"], 2), "cold_full_fetch_s": round(rs[0]["execute_to_last_row_s"], 2),
            "fetch_min_s": round(min(warm), 2), "fetch_median_s": round(f_med, 2), "fetch_max_s": round(max(warm), 2),
            "rows_per_s": round(table["rows"] / f_med), "mb_per_s_text": round(table["total_text_mb"] / f_med, 1),
            "warm_first_row_median_s": round(median(r["first_row_s"] for r in rs[1:]), 2),
            "server_elapsed_median_s": _m(rs[1:], "elapsed_s"), "server_queued_median_s": _m(rs[1:], "queued_s"),
            "server_planning_median_s": _m(rs[1:], "planning_s"), "server_execution_median_s": _m(rs[1:], "execution_s"),
            "server_blocked_on_client_median_s": _m(rs[1:], "output_blocked_on_client_s"),
            "client_cpu_pct_one_core_median": round(median(r["client_cpu_pct_of_one_core"] for r in rs[1:]), 1),
            "client_cpu_pct_host_median": round(median(r["client_cpu_pct_of_host"] for r in rs[1:]), 1),
            "all_runs_1m_rows_and_checksum": not bad, "bad_runs": bad})
    out = {"run_id": rid, "collected_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "table": table, "environment": env,
           "summary": summary, "runs": runs}
    EV.mkdir(parents=True, exist_ok=True)
    p = EV / f"client_fetch_{rid}.json"
    p.write_text(json.dumps(out, indent=1, default=str))
    for s in summary:
        log(json.dumps({k: s[k] for k in ("setting", "protocol_used", "cold_start_s", "fetch_median_s", "rows_per_s", "mb_per_s_text",
                                           "server_elapsed_median_s", "server_blocked_on_client_median_s", "client_cpu_pct_one_core_median",
                                           "all_runs_1m_rows_and_checksum")}))
    log(f"environment: {json.dumps({k: v for k, v in env.items() if k != 'server_spooling_probe'})}")
    log(f"server spooling probe: {env.get('server_spooling_probe')}")
    LOCAL_SHA = "fb9ad5c669232e945f9ec07f1aae598ecae9fa0bdd0a0b1d173cd7083c34c8ce"   # TrinoJDBC42.jar from the Cloudera zip
    dj = env.get("driver_jar", {})
    out["environment"]["driver_jar_matches_local"] = dj.get("sha256") == LOCAL_SHA and dj.get("bytes") == 5749364
    p.write_text(json.dumps(out, indent=1, default=str))
    log(f"driver jar in CAI: {dj.get('bytes')} bytes, sha256 matches the local file: {out['environment']['driver_jar_matches_local']}")
    probe = [r for r in runs if not r.get("timed", True)]
    if probe:
        log(f"driver-log protocol (EnableSpooling=1, logged run): {json.dumps(probe[0].get('driver_log_protocol'))[:900]}")
    errs = [r for r in runs if "error" in r]
    if errs:
        log(f"errors: {json.dumps(errs)[:800]}")
    log(f"saved {p.relative_to(ROOT)}")


def _m(rs, k):
    v = [r["server"].get(k) for r in rs if r.get("server", {}).get(k) is not None]
    return round(median(v), 2) if v else None


if __name__ == "__main__":
    {"run": run, "collect": collect, "parallel": parallel, "collect-parallel": collect_parallel}[sys.argv[1]]()
