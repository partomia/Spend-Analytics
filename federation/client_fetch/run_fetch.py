"""
Client fetch benchmark, run as a CAI job (the client host: same environment and region as the warehouse).

  1. Java: use the runtime's; if there is none, install a JDK into /tmp for this session only (install-jdk).
  2. Compile FetchBench.java against the Simba Trino JDBC driver (TrinoJDBC42.jar, next to this file).
  3. Every setting: 1 cold + 5 warm runs in one JVM (run 1 is the JVM's first connection).
  4. Server side, per run: the query (found by the tag in its SQL) from system.runtime.queries and /v1/query/{id}:
     queued, analysis, planning, execution, elapsed time, and the output stage's time blocked on the client.
  5. Results -> iceberg.rsingh_spend_anl_fed.bench_fetch_results (one row per run, JSON), read back from outside:
     the CAI API here lists project files but does not return their content.
TRINO_HOST / TRINO_PORT / TRINO_USER / TRINO_PASSWORD come from the job run's environment; never printed.
"""
import json
import os
import platform
import subprocess
import sys
import time

HERE = os.path.join(os.getcwd(), "federation/client_fetch")
SETTINGS = [  # label, fetch size (0 = driver default), extra URL properties; timed, no driver logging
    ("default", 0, "EnableSpooling=0"),
    ("fetchsize_10000", 10000, "EnableSpooling=0"),
    ("fetchsize_100000", 100000, "EnableSpooling=0"),
    ("spooling_on", 0, "EnableSpooling=1"),
]
# not timed: one run with the driver log on, to record which protocol the driver actually used
PROTOCOL_PROBE = ("spooling_on_logged", 0, "EnableSpooling=1;LogLevel=6;LogPath=/tmp/simba_log")
JAR = os.path.join(os.getcwd(), "drivers", "TrinoJDBC42.jar")   # uploaded to the CAI project (verified size and sha256); EULA-licensed, never in git
RUNS = 6
RUN_ID = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())


def java_home():
    try:
        out = subprocess.run(["java", "-XshowSettings:properties", "-version"], capture_output=True, text=True).stderr
        jh = next(ln.split("=", 1)[1].strip() for ln in out.splitlines() if "java.home =" in ln)
        return jh, "runtime"
    except (FileNotFoundError, StopIteration):
        subprocess.run([sys.executable, "-m", "pip", "install", "-q", "install-jdk==1.1.0"], check=True)
        import jdk
        path = jdk.install("21", path="/tmp/jdk")
        return path, "installed in /tmp for this session (Temurin 21, install-jdk)"


def trino():
    import trino as t
    from trino.auth import BasicAuthentication
    return t.dbapi.connect(host=os.environ["TRINO_HOST"], port=int(os.environ.get("TRINO_PORT", 443)), http_scheme="https",
                           user=os.environ["TRINO_USER"], auth=BasicAuthentication(os.environ["TRINO_USER"], os.environ["TRINO_PASSWORD"]),
                           catalog="iceberg", schema="rsingh_spend_anl_fed")


def dur(s):
    if s is None:
        return None
    for u, f in (("ns", 1e-9), ("us", 1e-6), ("ms", 1e-3), ("s", 1), ("m", 60), ("h", 3600), ("d", 86400)):
        if s.endswith(u) and s[:-len(u)].replace(".", "", 1).isdigit():
            return float(s[:-len(u)]) * f
    return None


def server_stats(tag):
    import requests
    cur = trino().cursor()
    cur.execute(f"SELECT query_id FROM system.runtime.queries WHERE query LIKE '%{tag}%' AND query NOT LIKE '%system.runtime%'")
    qid = (cur.fetchall() or [[None]])[0][0]
    if not qid:
        return {"query_id": None}
    u, p = os.environ["TRINO_USER"], os.environ["TRINO_PASSWORD"]
    qi = requests.get(f"https://{os.environ['TRINO_HOST']}:{os.environ.get('TRINO_PORT', 443)}/v1/query/{qid}",
                      auth=(u, p), headers={"X-Trino-User": u}, timeout=60).json()
    qs = qi.get("queryStats", {})
    root = (qi.get("stages") or {}).get("stages", [{}])[0].get("stageStats", {})
    return {"query_id": qid, "state": qi.get("state"), "queued_s": dur(qs.get("queuedTime")), "analysis_s": dur(qs.get("analysisTime")),
            "planning_s": dur(qs.get("planningTime")), "execution_s": dur(qs.get("executionTime")),
            "elapsed_s": dur(qs.get("elapsedTime")), "output_blocked_on_client_s": dur(root.get("outputBlockedTime")),
            "server_cpu_s": dur(qs.get("totalCpuTime")), "output_rows": qs.get("outputPositions"),
            "output_bytes": qs.get("outputDataSize")}


def spooling_probe():
    """Read-only: one small SELECT that advertises the spooling encodings; does the server answer in spooled segments?"""
    import requests
    u, p = os.environ["TRINO_USER"], os.environ["TRINO_PASSWORD"]
    base = f"https://{os.environ['TRINO_HOST']}:{os.environ.get('TRINO_PORT', 443)}"
    r = requests.post(f"{base}/v1/statement", data="SELECT * FROM iceberg.rsingh_spend_anl_fed.category_dim",
                      headers={"X-Trino-User": u, "X-Trino-Query-Data-Encoding": "json+zstd,json+lz4,json"}, auth=(u, p), timeout=60).json()
    kinds = set()
    while True:
        d = r.get("data")
        if isinstance(d, dict):
            kinds.add("spooled:" + str(d.get("encoding")))
        elif d:
            kinds.add("inline")
        if "nextUri" not in r:
            break
        r = requests.get(r["nextUri"], auth=(u, p), headers={"X-Trino-User": u}, timeout=60).json()
    return {"answer": sorted(kinds), "spooling_enabled_on_server": any(k.startswith("spooled") for k in kinds)}


def driver_log_protocol():
    """Protocol the driver used, from its own log (LogLevel=6): spooling segments, encoding header, or fallback."""
    import glob
    txt = ""
    for f in glob.glob("/tmp/simba_log/*"):
        try:
            txt += open(f, errors="ignore").read()
        except OSError:
            pass
    low = txt.lower()
    lines = [ln.strip()[:240] for ln in txt.splitlines() if any(k in ln.lower() for k in ("spool", "segment", "encoding", "fallback", "direct"))]
    return {"log_bytes": len(txt), "mentions_spool": low.count("spool"), "mentions_segment": low.count("segment"),
            "mentions_fallback_or_direct": low.count("fallback") + low.count("direct protocol"),
            "sample_lines": [ln.replace(os.environ["TRINO_PASSWORD"], "***") for ln in lines[:12]]}


def main():
    jh, java_src = java_home()
    java, javac = os.path.join(jh, "bin", "java"), os.path.join(jh, "bin", "javac")
    build = "/tmp/cfb_build"
    os.makedirs(build, exist_ok=True)
    jar = JAR
    if os.path.exists(javac):
        subprocess.run([javac, "-d", build, "-cp", jar, os.path.join(HERE, "FetchBench.java")], check=True)
        env_info_compile = "compiled in the session"
    else:   # the runtime's Java is a JRE (no javac): use the class compiled for Java 8 and uploaded with the source
        import shutil
        shutil.copy(os.path.join(HERE, "FetchBench.class"), build)
        env_info_compile = "FetchBench.class compiled for Java 8 (javac --release 8), uploaded with the source"
    trust = f"SSLTrustStorePath={jh}/lib/security/cacerts;SSLTrustStorePwd=changeit"
    ver = subprocess.run([java, "-version"], capture_output=True, text=True).stderr.splitlines()[0]
    env_info = {"java": ver, "java_source": java_src, "harness": env_info_compile, "java_home": jh, "python": platform.python_version(),
                "runtime": os.environ.get("ML_RUNTIME_EDITION", "") + " " + os.environ.get("ML_RUNTIME_FULL_VERSION", ""),
                "runtime_kernel": os.environ.get("ML_RUNTIME_KERNEL", ""), "cpu_request": os.environ.get("CDSW_CPU_MILLICORES"),
                "memory_request_mb": os.environ.get("CDSW_MEMORY_MB"), "nproc": os.cpu_count()}
    try:
        env_info["meminfo_total_gb"] = round(int(open("/proc/meminfo").readline().split()[1]) / 1e6, 1)
        env_info["cgroup_cpu_max"] = open("/sys/fs/cgroup/cpu.max").read().strip() if os.path.exists("/sys/fs/cgroup/cpu.max") else None
    except OSError:
        pass
    import hashlib
    env_info["driver_jar"] = {"path": "drivers/TrinoJDBC42.jar", "bytes": os.path.getsize(jar),
                              "sha256": hashlib.sha256(open(jar, "rb").read()).hexdigest()}
    results = []
    env_info["server_spooling_probe"] = spooling_probe()
    for label, fs, extra in SETTINGS + [PROTOCOL_PROBE]:
        ex = ";".join(x for x in (trust, extra) if x)
        p = subprocess.run([java, "-cp", f"{jar}:{build}", "FetchBench", label, str(1 if label == PROTOCOL_PROBE[0] else RUNS), str(fs), ex],
                           capture_output=True, text=True, timeout=1800, env=os.environ)
        lines = [json.loads(ln) for ln in p.stdout.splitlines() if ln.startswith("{")]
        host = next((x["host"] for x in lines if "host" in x), None)
        runs = [x for x in lines if "run" in x]
        if p.returncode != 0 and not runs:
            results.append({"label": label, "error": p.stderr[-800:].replace(os.environ["TRINO_PASSWORD"], "***")})
            continue
        proto = driver_log_protocol() if label == PROTOCOL_PROBE[0] else None
        for r in runs:
            r["server"] = server_stats(r["tag"])
            r["settings"] = {"fetch_size": fs, "url_properties": extra or "(driver defaults)"}
            r["driver"] = "Simba Trino JDBC 2.1.8.1007"
            r["timed"] = label != PROTOCOL_PROBE[0]
            if proto:
                r["driver_log_protocol"] = proto
            results.append(r)
        env_info["java_host_view"] = host
    cur = trino().cursor()
    cur.execute("CREATE TABLE IF NOT EXISTS iceberg.rsingh_spend_anl_fed.bench_fetch_results (run_id varchar, kind varchar, payload varchar)")
    cur.fetchall()
    rows = [("env", json.dumps(env_info))] + [("run", json.dumps(r)) for r in results]
    for kind, payload in rows:
        cur.execute("INSERT INTO iceberg.rsingh_spend_anl_fed.bench_fetch_results VALUES (?, ?, ?)", (RUN_ID, kind, payload))
        cur.fetchall()
    print("run_id", RUN_ID, "results", len(results))


def coordinator_sampler(stop, samples):
    """Coordinator CPU from its /v1/status (read-only), every 0.5 s: process and system CPU load, 0-1 of its processors."""
    import requests
    u, p = os.environ["TRINO_USER"], os.environ["TRINO_PASSWORD"]
    url = f"https://{os.environ['TRINO_HOST']}:{os.environ.get('TRINO_PORT', 443)}/v1/status"
    s_ = requests.Session()
    while not stop.is_set():
        try:
            d = s_.get(url, auth=(u, p), headers={"X-Trino-User": u}, timeout=10).json()
            samples.append((int(time.time() * 1000), d.get("processCpuLoad"), d.get("systemCpuLoad"), d.get("processors")))
        except Exception:  # noqa: BLE001
            pass
        time.sleep(0.5)


def parallel():
    """N parallel connections (N = 4, 8), each a disjoint slice; 1 cold + 5 warm per N; coordinator CPU sampled."""
    import shutil
    import threading
    jh, java_src = java_home()
    java = os.path.join(jh, "bin", "java")
    build = "/tmp/cfb_build"
    os.makedirs(build, exist_ok=True)
    shutil.copy(os.path.join(HERE, "ParallelFetch.class"), build)
    trust = f"SSLTrustStorePath={jh}/lib/security/cacerts;SSLTrustStorePwd=changeit;EnableSpooling=0"
    record("penv", json.dumps({"java": subprocess.run([java, "-version"], capture_output=True, text=True).stderr.splitlines()[0],
                               "java_source": java_src, "cpu_request": os.environ.get("CDSW_CPU_MILLICORES"),
                               "memory_request_mb": os.environ.get("CDSW_MEMORY_MB")}))
    for n in [int(x) for x in os.environ.get("CFB_NS", "4,8").split(",")]:
        stop, samples = threading.Event(), []
        th = threading.Thread(target=coordinator_sampler, args=(stop, samples), daemon=True)
        th.start()
        p = subprocess.run([java, "-cp", f"{JAR}:{build}", "ParallelFetch", str(n), str(RUNS), trust],
                           capture_output=True, text=True, timeout=1800, env=os.environ)
        stop.set()
        th.join(5)
        runs = [json.loads(ln) for ln in p.stdout.splitlines() if ln.startswith("{")]
        if not runs:
            record("error", f"N={n}: " + p.stderr[-1500:].replace(os.environ["TRINO_PASSWORD"], "***"))
            continue
        for r in runs:
            w = [x for x in samples if r.get("start_epoch_ms", 0) <= x[0] <= r.get("end_epoch_ms", 0) and x[1] is not None]
            r["coordinator_cpu"] = {"samples": len(w), "processors": w[0][3] if w else None,
                                    "process_load_max_pct": round(100 * max(x[1] for x in w), 1) if w else None,
                                    "process_load_avg_pct": round(100 * sum(x[1] for x in w) / len(w), 1) if w else None,
                                    "system_load_max_pct": round(100 * max(x[2] for x in w), 1) if w else None}
            record("prun", json.dumps(r))


def record(kind, payload):
    cur = trino().cursor()
    cur.execute("CREATE TABLE IF NOT EXISTS iceberg.rsingh_spend_anl_fed.bench_fetch_results (run_id varchar, kind varchar, payload varchar)")
    cur.fetchall()
    cur.execute("INSERT INTO iceberg.rsingh_spend_anl_fed.bench_fetch_results VALUES (?, ?, ?)", (RUN_ID, kind, payload))
    cur.fetchall()


if __name__ == "__main__":
    import traceback
    try:
        record("stage", "started")
        parallel() if os.environ.get("CFB_MODE") == "parallel" else main()
    except Exception:  # noqa: BLE001  the job log is not readable through the API: the error goes to the results table
        record("error", traceback.format_exc()[-3000:].replace(os.environ.get("TRINO_PASSWORD", "\0"), "***"))
        raise
