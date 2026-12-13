"""RFD Phase 2: rerun UC2 (federated) and UC3 (heavy query on Hive, Impala, Trino) and print the comparison.

    .venv/bin/python federation/rfd/run_uc2_uc3.py setup     # the lake dims UC3 joins (once; Hive Parquet via Trino)
    .venv/bin/python federation/rfd/run_uc2_uc3.py uc2       # both UC2 statements through Trino
    .venv/bin/python federation/rfd/run_uc2_uc3.py uc3       # Step A-C: hive, impala, trino cold/warm, trino iceberg
    .venv/bin/python federation/rfd/run_uc2_uc3.py uc3 --engines trino_cold,trino_warm
    .venv/bin/python federation/rfd/run_uc2_uc3.py stepd     # Step D: per-query and per-user Trino usage today
    .venv/bin/python federation/rfd/run_uc2_uc3.py all       # uc2, uc3, stepd
    .venv/bin/python federation/rfd/run_uc2_uc3.py bench --rounds 3   # validation: 3 rounds of UC3 x 4 engines + UC2
    .venv/bin/python federation/rfd/run_uc2_uc3.py report    # the comparison table from the saved runs (latest per engine)

Metrics per engine, as each engine reports them:
  - Trino: the query info API (/v1/query/<id>): elapsed, totalCpuTime, physicalInputDataSize,
    peakUserMemoryReservation (cluster-wide).
  - Impala: the query profile: TotalBytesRead, TotalCpuTime, and the sum of "Per Node Peak Memory Usage".
  - Hive (Tez on LLAP): the operation log (hive.tez.exec.print.summary): S3A_BYTES_READ and EXECUTOR_CPU_NS;
    Hive reports no per-query peak memory. The results cache is turned off for the run.
Wall time is measured at the client (execute + fetch of all rows) for every engine. Nothing is tuned:
no statistics are computed and no engine settings changed beyond turning off Hive's results cache.
Each run writes its numbers to federation/rfd/logs/phase2_<what>_<timestamp>.json.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
from datetime import datetime
from pathlib import Path

import requests

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE))
from phase1_spend import ZONES  # noqa: E402
from trino_smoke import connect as trino_connect  # noqa: E402

FED = "rsingh_spend_anl_fed"
CDW = "dw-federal-cdp-env.dp5i-5vkq.cloudera.site"
HIVE_HOST, IMPALA_HOST = f"hs2-federal-hive-1.{CDW}", f"coordinator-federal-impala-1.{CDW}"
LOGS = HERE / "logs"
ENGINES = ["hive", "impala", "trino_cold", "trino_warm", "trino_iceberg"]


# ---------------------------------------------------------------- connections

def trino(catalog: str | None = None, schema: str | None = None):
    """A Trino connection; catalog and schema must be given at connect time (setting them later has no effect)."""
    if not catalog:
        return trino_connect()
    import trino as trino_client
    from trino.auth import BasicAuthentication

    user = os.environ["TRINO_USER"]
    return trino_client.dbapi.connect(host=os.environ["TRINO_HOST"], port=int(os.environ["TRINO_PORT"]),
                                      http_scheme=os.environ.get("TRINO_HTTP_SCHEME", "https"), user=user,
                                      auth=BasicAuthentication(user, os.environ["TRINO_PASSWORD"]),
                                      catalog=catalog, schema=schema, request_timeout=900)


def hs2(host: str):
    from impala.dbapi import connect

    return connect(host=host, port=443, use_ssl=True, use_http_transport=True, http_path="cliservice",
                   auth_mechanism="LDAP", user=os.environ["SPEND_IMPALA_USER"],
                   password=os.environ["SPEND_IMPALA_PASSWORD"], timeout=3600)


def trino_info(query_id: str) -> dict:
    u = os.environ["TRINO_USER"]
    r = requests.get(f"{os.environ.get('TRINO_HTTP_SCHEME', 'https')}://{os.environ['TRINO_HOST']}:"
                     f"{os.environ['TRINO_PORT']}/v1/query/{query_id}", auth=(u, os.environ["TRINO_PASSWORD"]),
                     timeout=120)
    r.raise_for_status()
    return r.json()


UNITS = {"B": 1, "kB": 1e3, "KB": 1e3, "MB": 1e6, "GB": 1e9, "TB": 1e12, "PB": 1e15}


def size_bytes(s: str) -> float:
    """Trino DataSize ('214421729B', '1.2GB') to bytes."""
    m = re.fullmatch(r"([\d.]+)\s*([kKMGTP]?B)", str(s).strip())
    return float(m.group(1)) * UNITS[m.group(2)] if m else float("nan")


def duration_s(s: str) -> float:
    """Trino Duration ('36.18s', '2.27m', '512.00ms', '1.00h', '3.00us', '0.00ns') to seconds."""
    m = re.fullmatch(r"([\d.]+)\s*(ns|us|ms|s|m|h|d)", str(s).strip())
    if not m:
        return float("nan")
    return float(m.group(1)) * {"ns": 1e-9, "us": 1e-6, "ms": 1e-3, "s": 1, "m": 60, "h": 3600, "d": 86400}[m.group(2)]


def impala_duration_s(s: str) -> float:
    """Impala profile time ('1h2m3s456ms', '7s809ms', '36.394ms', '0.000ns') to seconds."""
    total = 0.0
    for v, u in re.findall(r"([\d.]+)(h|ms|m|s|us|ns)", s):
        total += float(v) * {"h": 3600, "m": 60, "s": 1, "ms": 1e-3, "us": 1e-6, "ns": 1e-9}[u]
    return total


def impala_size_bytes(s: str) -> float:
    m = re.match(r"([\d.]+)\s*(B|KB|MB|GB|TB)", s.strip())
    return float(m.group(1)) * {"B": 1, "KB": 1024, "MB": 1024**2, "GB": 1024**3, "TB": 1024**4}[m.group(2)] if m else 0.0


# ---------------------------------------------------------------- runs

def checksum(rows: list, cols: list[str]) -> dict:
    """Result fingerprint to compare engines: row count and the rounded sum of total_amt / txn_cnt."""
    i_amt, i_cnt = cols.index("total_amt"), cols.index("txn_cnt")
    return {"rows": len(rows), "sum_total_amt": round(sum(float(r[i_amt]) for r in rows)),
            "sum_txn_cnt": int(sum(int(r[i_cnt]) for r in rows))}


def run_trino(sql: str, catalog: str | None = None, schema: str | None = None) -> dict:
    cur = trino(catalog, schema).cursor()
    t = time.time()
    cur.execute(sql)
    rows = cur.fetchall()
    wall = time.time() - t
    cols = [d[0] for d in cur.description]
    qs = trino_info(cur.query_id)["queryStats"]
    return {"query_id": cur.query_id, "wall_s": wall, "rows": rows, "cols": cols,
            "engine_elapsed_s": duration_s(qs["elapsedTime"]),
            "scanned_bytes": size_bytes(qs["physicalInputDataSize"]),
            "cpu_s": duration_s(qs["totalCpuTime"]),
            "peak_mem_bytes": size_bytes(qs["peakUserMemoryReservation"]),
            "input_rows": qs.get("physicalInputPositions") or qs.get("processedInputPositions")}


def run_impala(sql: str, options: dict | None = None) -> dict:
    cur = hs2(IMPALA_HOST).cursor()
    for k, v in (options or {}).items():                 # e.g. {"ENABLE_TUPLE_CACHE": "0"}
        cur.execute(f"SET {k}={v}")
    t = time.time()
    cur.execute(sql)
    rows = cur.fetchall()
    wall = time.time() - t
    cols = [d[0].split(".")[-1] for d in cur.description]
    prof = cur.get_profile()
    (LOGS / f"impala_profile_{datetime.now():%Y%m%d_%H%M%S}.txt").write_text(prof)
    body = prof.split("Execution Profile", 1)[1] if "Execution Profile" in prof else prof
    cpu = re.search(r"- TotalCpuTime: (\S+)", body)
    read = re.search(r"- TotalBytesRead: [^(]*\((\d+)\)", body)
    peak_line = next((l for l in prof.splitlines() if "Per Node Peak Memory Usage" in l), "")
    peaks = [impala_size_bytes(x) for x in re.findall(r"\(([\d.]+ [KMGT]?B)\)", peak_line)]
    qid = re.search(r"Query \(id=([0-9a-f:]+)\)", prof)
    missing = [l.strip() for l in prof.splitlines() if "missing relevant table" in l]
    return {"query_id": qid.group(1) if qid else None, "wall_s": wall, "rows": rows, "cols": cols,
            "scanned_bytes": float(read.group(1)) if read else float("nan"),
            "cpu_s": impala_duration_s(cpu.group(1)) if cpu else float("nan"),
            "peak_mem_bytes": sum(peaks) if peaks else float("nan"),
            "peak_mem_max_node_bytes": max(peaks) if peaks else float("nan"),
            "nodes": len(peaks), "stats_warning": missing[:1]}


def run_hive(sql: str) -> dict:
    cur = hs2(HIVE_HOST).cursor()
    for s in ("SET hive.query.results.cache.enabled=false", "SET hive.tez.exec.print.summary=true"):
        cur.execute(s)
    t = time.time()
    cur.execute(sql)
    rows = cur.fetchall()
    wall = time.time() - t
    cols = [d[0].split(".")[-1] for d in cur.description]
    raw = cur.get_log()                                  # once: a second call can return only newer lines
    log = "\n".join(raw) if isinstance(raw, list) else str(raw)
    (LOGS / f"hive_log_{datetime.now():%Y%m%d_%H%M%S}.txt").write_text(log)
    s3 = re.search(r"S3A_BYTES_READ: (\d+)", log)
    cpu = re.search(r"EXECUTOR_CPU_NS: (\d+)", log)
    qid = re.search(r"Query ID = (\S+)", log) or re.search(r"queryId=(\S+)", log)
    return {"query_id": qid.group(1) if qid else None, "wall_s": wall, "rows": rows, "cols": cols,
            "scanned_bytes": float(s3.group(1)) if s3 else float("nan"),
            "cpu_s": int(cpu.group(1)) / 1e9 if cpu else float("nan"),
            "peak_mem_bytes": float("nan")}


# ---------------------------------------------------------------- setup

def setup() -> int:
    cur = trino("hive", FED).cursor()
    zones = ", ".join(f"('{s}', '{z}')" for z, states in ZONES.items() for s in states)
    stmts = {
        "p1_customer_dim": ("SELECT cif, segment, support_tier, home_state, zone AS zone_name, country_of_residence "
                         "FROM oracle.fed_demo.customer_profile_p1"),
        "category_map": ("SELECT merchant_key, category FROM iceberg.rsingh_spend_anl_ref.merchant_category_map"),
        "zone_dim": f"SELECT * FROM (VALUES {zones}) AS t (state_name, zone_name)",
    }
    for name, body in stmts.items():
        cur.execute(f"DROP TABLE IF EXISTS hive.{FED}.{name}")
        cur.fetchall()
        cur.execute(f"CREATE TABLE hive.{FED}.{name} WITH (format = 'PARQUET') AS {body}")
        print(f"hive.{FED}.{name}: {cur.fetchall()[0][0]:,} rows", flush=True)
    ic = hs2(IMPALA_HOST).cursor()
    for name in list(stmts) + ["spend_event_1b"]:
        ic.execute(f"INVALIDATE METADATA {FED}.{name}")
    print("impala: metadata invalidated for the dims and spend_event_1b", flush=True)
    return 0


# ---------------------------------------------------------------- UC2

def statements(path: Path) -> dict[str, str]:
    out, name, buf = {}, None, []
    for line in path.read_text().splitlines():
        m = re.match(r"--\s*name:\s*(\S+)", line)
        if m:
            if name:
                out[name] = "\n".join(buf).strip().rstrip(";")
            name, buf = m.group(1), []
        elif name:
            buf.append(line)
    if name:
        out[name] = "\n".join(buf).strip().rstrip(";")
    return out


def uc2() -> dict:
    res = {}
    for name, sql in statements(HERE / "uc2_federated.sql").items():
        r = run_trino(sql)
        res[name] = {k: v for k, v in r.items() if k not in ("rows", "cols")} | {"row_count": len(r["rows"])}
        print(f"{name}: {r['wall_s']:.1f} s wall ({r['engine_elapsed_s']:.1f} s in Trino), {len(r['rows'])} rows, "
              f"physical input {r['scanned_bytes'] / 1e9:.2f} GB ({r['input_rows']:,} rows), "
              f"CPU {r['cpu_s']:.1f} s, peak memory {r['peak_mem_bytes'] / 1e9:.2f} GB, query {r['query_id']}",
              flush=True)
        for row in r["rows"][:6]:
            print("   ", dict(zip(r["cols"], row)), flush=True)
    return res


# ---------------------------------------------------------------- UC3

def uc3(engines: list[str]) -> dict:
    sql = (HERE / "uc3_heavy.sql").read_text()
    sql = "\n".join(l for l in sql.splitlines() if not l.lstrip().startswith("--")).strip().rstrip(";")
    ice_sql = sql.replace(f"{FED}.spend_event_1b s", f"iceberg.{FED}.spend_event_1b_ice s")
    assert ice_sql != sql
    runners = {
        "hive": lambda: run_hive(sql),
        "impala": lambda: run_impala(sql),
        "trino_cold": lambda: run_trino(sql, "hive", FED),
        "trino_warm": lambda: run_trino(sql, "hive", FED),
        "trino_iceberg": lambda: run_trino(ice_sql, "hive", FED),
    }
    res = {}
    for e in engines:
        print(f"{e}: started {time.strftime('%H:%M:%S')}", flush=True)
        try:
            r = runners[e]()
        except Exception as ex:                                      # report and go on to the next engine
            res[e] = {"error": f"{type(ex).__name__}: {str(ex)[:400]}"}
            print(f"{e}: FAILED {res[e]['error']}", flush=True)
            continue
        r["checksum"] = checksum(r.pop("rows"), r.pop("cols"))
        res[e] = r
        print(f"{e}: {r['wall_s']:.1f} s, {r['scanned_bytes'] / 1e9:.2f} GB scanned, CPU {r['cpu_s']:.1f} s, "
              f"result {r['checksum']}", flush=True)
    table(res)
    return res


def fmt(v, scale=1.0, nd=1):
    return "n/a" if v is None or v != v else f"{v / scale:,.{nd}f}"


def table(res: dict) -> None:
    base = res.get("hive", {}).get("wall_s")
    print("\n| Engine | Run | Wall s | Scanned GB | CPU s | Peak memory GB | Speed-up vs Hive | Rows | Result matches Hive |")
    print("|---|---|---:|---:|---:|---:|---:|---:|---|")
    labels = {"hive": ("Hive VW (LLAP)", "direct"), "impala": ("Impala VW", "direct"),
              "trino_cold": ("Trino", "cold, Hive Parquet"), "trino_warm": ("Trino", "warm, Hive Parquet"),
              "trino_iceberg": ("Trino", "Iceberg copy")}
    ref = res.get("hive", {}).get("checksum")
    for e, r in res.items():
        eng, run = labels[e]
        if "error" in r:
            print(f"| {eng} | {run} | failed: {r['error'][:80]} | | | | | | |")
            continue
        sp = f"{base / r['wall_s']:.1f}x" if base else "n/a"
        same = "n/a" if not ref else ("yes" if r["checksum"] == ref else
                                      ("yes (amount within 0.0001%)" if r["checksum"]["rows"] == ref["rows"]
                                       and r["checksum"]["sum_txn_cnt"] == ref["sum_txn_cnt"]
                                       and abs(r["checksum"]["sum_total_amt"] - ref["sum_total_amt"])
                                       <= 1e-6 * abs(ref["sum_total_amt"]) else "NO"))
        print(f"| {eng} | {run} | {fmt(r['wall_s'])} | {fmt(r['scanned_bytes'], 1e9, 2)} | {fmt(r['cpu_s'])} | "
              f"{fmt(r['peak_mem_bytes'], 1e9, 2)} | {sp} | {r['checksum']['rows']:,} | {same} |")


# ---------------------------------------------------------------- repeat runs (validation)

BENCH = ["hive", "impala", "trino_hive", "trino_iceberg"]
LABEL = {"hive": "Hive VW, direct", "impala": "Impala VW, direct", "trino_hive": "Trino, Hive Parquet",
         "trino_iceberg": "Trino, Iceberg copy", "uc2_two_source": "UC2 two-source (Trino)",
         "uc2_four_source": "UC2 four-source (Trino)"}


def write_rows(name: str, cols: list[str], rows: list) -> None:
    import csv

    with open(LOGS / f"rows_{name}.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(cols)
        w.writerows(rows)


def bench(rounds: int, engines: list[str]) -> dict:
    """Rounds x (UC3 on each engine, then both UC2 statements). Round 1's result sets go to logs/rows_<name>.csv."""
    sql = (HERE / "uc3_heavy.sql").read_text()
    sql = "\n".join(l for l in sql.splitlines() if not l.lstrip().startswith("--")).strip().rstrip(";")
    ice_sql = sql.replace(f"{FED}.spend_event_1b s", f"iceberg.{FED}.spend_event_1b_ice s")
    runners = {"hive": lambda: run_hive(sql), "impala": lambda: run_impala(sql),
               "trino_hive": lambda: run_trino(sql, "hive", FED),
               "trino_iceberg": lambda: run_trino(ice_sql, "hive", FED)}
    for name, s in statements(HERE / "uc2_federated.sql").items():
        runners[name] = (lambda s=s: run_trino(s))
    runs: dict[str, list] = {}
    for rnd in range(1, rounds + 1):
        for e in engines + [n for n in runners if n.startswith("uc2")]:
            print(f"round {rnd} {e}: started {time.strftime('%H:%M:%S')}", flush=True)
            try:
                r = runners[e]()
            except Exception as ex:
                runs.setdefault(e, []).append({"round": rnd, "error": f"{type(ex).__name__}: {str(ex)[:300]}"})
                print(f"round {rnd} {e}: FAILED {runs[e][-1]['error']}", flush=True)
                continue
            rows, cols = r.pop("rows"), r.pop("cols")
            if rnd == 1:
                write_rows(e, cols, rows)
            r |= {"round": rnd, "row_count": len(rows)}
            if not e.startswith("uc2"):
                r["checksum"] = checksum(rows, cols)
            runs.setdefault(e, []).append(r)
            print(f"round {rnd} {e}: {r['wall_s']:.1f} s, {r['scanned_bytes'] / 1e9:.2f} GB, CPU {r['cpu_s']:.1f} s, "
                  f"{len(rows):,} rows", flush=True)
    summary(runs)
    return runs


def summary(runs: dict) -> None:
    from statistics import median

    ok = {e: [r for r in rs if "error" not in r] for e, rs in runs.items()}
    hive = median([r["wall_s"] for r in ok.get("hive", [])]) if ok.get("hive") else None
    print("\n| Engine / query | Runs | Wall s median (min-max) | Scanned GB | CPU s median | Peak memory GB median "
          "| Speed-up vs Hive (median) | Rows |")
    print("|---|---:|---|---:|---:|---:|---:|---:|")
    for e, rs in ok.items():
        if not rs:
            print(f"| {LABEL.get(e, e)} | 0 | all failed | | | | | |")
            continue
        w = [r["wall_s"] for r in rs]
        sp = f"{hive / median(w):.2f}x" if hive and not e.startswith("uc2") else "-"
        print(f"| {LABEL.get(e, e)} | {len(rs)} | {median(w):.1f} ({min(w):.1f}-{max(w):.1f}) | "
              f"{fmt(median([r['scanned_bytes'] for r in rs]), 1e9, 2)} | {fmt(median([r['cpu_s'] for r in rs]))} | "
              f"{fmt(median([r['peak_mem_bytes'] for r in rs]), 1e9, 2)} | {sp} | {rs[0]['row_count']:,} |")


# ---------------------------------------------------------------- Step D

def stepd(query_ids: list[str]) -> dict:
    cur = trino().cursor()
    out = {"queries": [], "users": []}
    print("\nPer query (Trino query info API):")
    print("| Query | State | Elapsed s | CPU s | Peak user memory GB | Physical input GB |")
    print("|---|---|---:|---:|---:|---:|")
    for qid in query_ids:
        try:
            info = trino_info(qid)
        except Exception as ex:
            print(f"| {qid} | not retained ({type(ex).__name__}) | | | | |")
            continue
        qs = info["queryStats"]
        row = {"query_id": qid, "state": info["state"], "elapsed_s": duration_s(qs["elapsedTime"]),
               "cpu_s": duration_s(qs["totalCpuTime"]), "peak_mem_gb": size_bytes(qs["peakUserMemoryReservation"]) / 1e9,
               "input_gb": size_bytes(qs["physicalInputDataSize"]) / 1e9}
        out["queries"].append(row)
        print(f"| {qid} | {row['state']} | {row['elapsed_s']:.1f} | {row['cpu_s']:.1f} | {row['peak_mem_gb']:.2f} | "
              f"{row['input_gb']:.2f} |")
    # today, in the coordinator's time zone; system.runtime.queries holds what the coordinator still retains
    cur.execute("""SELECT "user", count(*) AS queries, count_if(state = 'FINISHED') AS finished,
                          count_if(state = 'FAILED') AS failed,
                          round(sum(to_milliseconds("end" - started)) / 1000.0, 1) AS wall_s,
                          min(created) AS first_query, max(created) AS last_query
                   FROM system.runtime.queries
                   WHERE created >= CAST(current_date AS timestamp)
                   GROUP BY 1 ORDER BY 2 DESC""")
    cols = [d[0] for d in cur.description]
    rows = cur.fetchall()
    # CPU and peak memory per user: from the info API, for each retained query of today
    cur.execute("""SELECT "user", query_id FROM system.runtime.queries
                   WHERE created >= CAST(current_date AS timestamp) AND state IN ('FINISHED', 'FAILED')""")
    cpu, peak = {}, {}
    for user, qid in cur.fetchall():
        try:
            qs = trino_info(qid)["queryStats"]
        except Exception:
            continue
        cpu[user] = cpu.get(user, 0.0) + duration_s(qs["totalCpuTime"])
        peak[user] = max(peak.get(user, 0.0), size_bytes(qs["peakUserMemoryReservation"]) / 1e9)
    print("\nPer user, today (system.runtime.queries; CPU and peak memory from the query info API):")
    print("| User | Queries | Finished | Failed | Wall s (sum) | CPU s (sum) | Largest peak memory GB | First | Last |")
    print("|---|---:|---:|---:|---:|---:|---:|---|---|")
    for r in rows:
        d = dict(zip(cols, r))
        d["cpu_s"], d["max_peak_gb"] = round(cpu.get(d["user"], 0.0), 1), round(peak.get(d["user"], 0.0), 2)
        out["users"].append({k: str(v) for k, v in d.items()})
        print(f"| {d['user']} | {d['queries']} | {d['finished']} | {d['failed']} | {float(d['wall_s'] or 0):,.1f} | {d['cpu_s']} | "
              f"{d['max_peak_gb']} | {str(d['first_query'])[:19]} | {str(d['last_query'])[:19]} |")
    return out


# ---------------------------------------------------------------- main

def save(what: str, data: dict) -> None:
    LOGS.mkdir(exist_ok=True)
    p = LOGS / f"phase2_{what}_{datetime.now():%Y%m%d_%H%M%S}.json"
    p.write_text(json.dumps(data, indent=2, default=str))
    print(f"\nsaved {p.relative_to(HERE.parents[1])}")


def report() -> int:
    """Step C from the saved runs: the latest successful result per engine."""
    latest = {}
    for f in sorted(LOGS.glob("phase2_uc3_*.json")) + sorted(LOGS.glob("phase2_all_*.json")):
        for e, r in json.loads(f.read_text()).get("uc3", {}).items():
            if "error" not in r:
                latest[e] = r | {"file": f.name}
    res = {e: latest[e] for e in ENGINES if e in latest}
    table(res)
    hive = res.get("hive", {}).get("wall_s")
    if hive:
        for e, r in res.items():
            if e != "hive":
                sp = hive / r["wall_s"]
                print(f"{e}: {sp:.2f}x vs Hive direct" + ("" if sp >= 10 else f", {10 / sp:.1f}x short of 10x"))
    return 0


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("what", choices=["setup", "uc2", "uc3", "stepd", "all", "report", "bench"])
    p.add_argument("--engines", default=",".join(ENGINES))
    p.add_argument("--queries", default="", help="stepd: Trino query ids (default: those of this run)")
    p.add_argument("--rounds", type=int, default=3, help="bench: rounds")
    a = p.parse_args(argv)
    LOGS.mkdir(exist_ok=True)
    if a.what == "setup":
        return setup()
    if a.what == "report":
        return report()
    if a.what == "bench":
        eng = BENCH if a.engines == ",".join(ENGINES) else a.engines.split(",")
        runs = bench(a.rounds, eng)
        qids = [r["query_id"] for e, rs in runs.items() if e not in ("hive", "impala") for r in rs if "query_id" in r]
        save("bench", {"runs": runs, "stepd": stepd(qids)})
        return 0
    data, qids = {}, [q for q in a.queries.split(",") if q]
    if a.what in ("uc2", "all"):
        data["uc2"] = uc2()
        qids += [r["query_id"] for r in data["uc2"].values()]
    if a.what in ("uc3", "all"):
        data["uc3"] = uc3(a.engines.split(","))
        qids += [r["query_id"] for e, r in data["uc3"].items() if e.startswith("trino") and "query_id" in r]
    if a.what in ("stepd", "all"):
        data["stepd"] = stepd(qids)
    save(a.what, data)
    return 0


if __name__ == "__main__":
    sys.exit(main())
