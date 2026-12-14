#!/usr/bin/env python3
"""
RFD 2B step 5.3: the D3 / D4 benchmark. Hive and Impala direct vs Trino, 3 runs each, median reported.

Per engine: cycle the warehouse (suspend, start: empties the data caches), then D3 x3 and D4 x3, in
that order (run 1 of D3 is cold; D4 reads 24 months, of which D3 touched 3, so D4 run 1 is mostly cold).

  hive            D3 direct (Oracle table swapped for its Iceberg copy) and D4, Hive VW
  impala          the same SQL on the Impala VW (D3: INTERVAL literal adapted, see d3_federated.sql)
  trino           D3 federated (Iceberg + Oracle) and D4, Trino VW (iceberg catalog)
  trino_lake      D3 with the Iceberg customer_dim instead of Oracle: the cost of the Oracle hop
  trino_mv        optional acceleration, labelled as such: D4's monthly aggregate as an Iceberg
                  materialized view (refresh timed separately), the window functions on top of it

  .venv/bin/python federation/rfd/run_rfd2b.py bench --engines hive impala trino [--no-cycle]
  .venv/bin/python federation/rfd/run_rfd2b.py mv          # create/refresh the MV and time it
  .venv/bin/python federation/rfd/run_rfd2b.py report      # tables from the saved runs
Every run records wall, scanned bytes, CPU, peak memory, and the warehouse sizes at that time.
"""
from __future__ import annotations

import argparse
import json
import subprocess
import time
from datetime import datetime
from pathlib import Path
from statistics import median

import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent))
from dotenv import load_dotenv  # noqa: E402

load_dotenv(HERE.parents[1] / ".env")
from run_uc2_uc3 import FED, IMPALA_HOST, LOGS, hs2, run_hive, run_impala, run_trino, statements, stepd, trino  # noqa: E402

CLUSTER = "env-jjwgzn"
VW = {"hive": "compute-1795671915-kvqz", "impala": "impala-1795670345-2pbx", "trino": "trino-1797268153-ztlh"}   # federal-trino (10 workers) since 2026-12-14; federal-trino-1 was trino-1795671924-kqnz
MV = f"iceberg.{FED}.mv_d4_monthly"
NOCACHE = {"ENABLE_TUPLE_CACHE": "0"}


def sql_of(name: str) -> str:
    s = (HERE / name).read_text()
    return "\n".join(l for l in s.splitlines() if not l.lstrip().startswith("--")).strip().rstrip(";")


D3 = sql_of("d3_federated.sql")
D3_DIRECT = (D3.replace("oracle.fed_demo.customer_profile", f"{FED}.customer_dim")
             .replace(f"iceberg.{FED}.", f"{FED}."))
D3_IMPALA = D3_DIRECT.replace("INTERVAL '90' DAY", "INTERVAL 90 DAY")
D3_LAKE = D3.replace("oracle.fed_demo.customer_profile", f"iceberg.{FED}.customer_dim")
D4 = sql_of("d4_heavy.sql")
assert D3_DIRECT != D3 and D3_IMPALA != D3_DIRECT and D3_LAKE != D3
MONTHLY = D4.split("WITH monthly AS (", 1)[1].split("\n)\nSELECT", 1)[0]
D4_MV = "WITH monthly AS (SELECT * FROM " + MV + ")\nSELECT" + D4.split("\n)\nSELECT", 1)[1]

RUNNERS = {
    "hive": {"d3": lambda: run_hive(D3_DIRECT), "d4": lambda: run_hive(D4)},
    "impala": {"d3": lambda: run_impala(D3_IMPALA), "d4": lambda: run_impala(D4)},
    # CDW Impala here sets ENABLE_TUPLE_CACHE=1: a repeat of D4 is served from the tuple cache (measured
    # 2026-12-12: 1.2 s, 0 bytes read, NumTupleCacheHits 1). This variant executes every run.
    "impala_nocache": {"d3": lambda: run_impala(D3_IMPALA, NOCACHE), "d4": lambda: run_impala(D4, NOCACHE)},
    "trino": {"d3": lambda: run_trino(D3, "iceberg", FED), "d4": lambda: run_trino(D4, "iceberg", FED)},
    "trino_lake": {"d3": lambda: run_trino(D3_LAKE, "iceberg", FED)},
    "trino_mv": {"d4": lambda: run_trino(D4_MV, "iceberg", FED)},
}
LABEL = {"hive": "Hive direct (Hive VW)", "impala": "Impala direct (Impala VW), tuple cache on (as configured)",
         "impala_nocache": "Impala direct (Impala VW), tuple cache off",
         "trino": "Trino (federation platform)", "trino_lake": "Trino, lake only (no Oracle hop)",
         "trino_mv": "Trino + materialized view (acceleration, labelled)"}


def cdp(*args: str) -> dict:
    p = subprocess.run(["cdp", "dw", *args], capture_output=True, text=True, timeout=300)
    if p.returncode != 0:
        raise RuntimeError(f"cdp dw {args[0]}: rc={p.returncode} {p.stderr.strip()[-300:]}")
    return json.loads(p.stdout) if p.stdout.strip() else {}


def vw_state(engine: str) -> dict:
    v = cdp("describe-vw", "--cluster-id", CLUSTER, "--vw-id", VW[engine])["vw"]
    a, r = v.get("autoscalingOptions") or {}, v.get("replicaStatus") or {}
    return {"status": v.get("status"), "node_count": v.get("nodeCount"), "min_groups": a.get("minClusters"),
            "max_groups": a.get("maxClusters"), "executors_ready": r.get("readyExecutorReplicas"),
            "executors_total": r.get("totalExecutorReplicas")}


def sizes() -> dict:
    out = {e: vw_state(e) for e in ("hive", "impala", "trino")}
    try:                                                   # Trino workers from the coordinator itself
        cur = trino().cursor()
        cur.execute("SELECT count(*) FROM system.runtime.nodes WHERE coordinator = false AND state = 'active'")
        out["trino"]["workers_active"] = cur.fetchall()[0][0]
    except Exception as ex:  # noqa: BLE001
        out["trino"]["workers_active"] = f"n/a ({type(ex).__name__})"
    return out


def wait_for(engine: str, want: str, timeout_s: int = 1800) -> float:
    """Two consecutive readings in the wanted state (a suspend drains executors first; one early
    reading is not enough, measured 2026-12-12: Impala took ~30 s from 10 executors to Stopped)."""
    t0, hits = time.time(), 0
    while time.time() - t0 < timeout_s:
        s = vw_state(engine)
        ready = want != "Running" or engine == "trino" or (s["executors_ready"] or 0) >= (s["executors_total"] or 1)
        hits = hits + 1 if s["status"] == want and ready else 0
        if hits >= 2:
            return time.time() - t0
        time.sleep(15)
    raise TimeoutError(f"{engine} not {want} after {timeout_s}s")


def start(engine: str) -> None:
    for attempt in range(10):
        try:
            cdp("start-vw", "--cluster-id", CLUSTER, "--vw-id", VW[engine])
            return
        except RuntimeError as ex:                     # still draining: CDW refuses the start on status
            if "in status" not in str(ex) or attempt == 9:
                raise
            time.sleep(30)


def probe(engine: str) -> float:
    """First successful trivial query after the start: the warehouse is serving."""
    t0 = time.time()
    while True:
        try:
            {"hive": run_hive, "impala": run_impala}.get(engine, lambda s: run_trino(s))("SELECT 1")
            return time.time() - t0
        except Exception:  # noqa: BLE001
            if time.time() - t0 > 900:
                raise
            time.sleep(15)


def cycle(engine: str) -> dict:
    """Suspend, then start, the warehouse: its local caches (data cache, file cache) start empty."""
    print(f"cycle {engine}: suspend {time.strftime('%H:%M:%S')}", flush=True)
    cdp("suspend-vw", "--cluster-id", CLUSTER, "--vw-id", VW[engine])
    down = wait_for(engine, "Stopped")
    start(engine)
    up = wait_for(engine, "Running")
    serve = probe(engine)
    r = {"suspend_s": round(down), "start_s": round(up), "first_query_s": round(serve)}
    print(f"cycle {engine}: {r}", flush=True)
    return r


def bench(engines: list[str], rounds: int, do_cycle: bool) -> dict:
    out = {"started": datetime.utcnow().isoformat() + "Z", "sizes_before": sizes(), "cycles": {}, "runs": {}}
    print(json.dumps(out["sizes_before"]), flush=True)
    for e in engines:
        base = e.split("_")[0]
        if do_cycle and base in VW and e not in ("trino_lake", "trino_mv"):   # those follow trino, warm
            out["cycles"][e] = cycle(base)
        for q in ("d3", "d4"):
            if q not in RUNNERS[e]:
                continue
            for rnd in range(1, rounds + 1):
                key = f"{e}:{q}"
                print(f"{key} run {rnd}: started {time.strftime('%H:%M:%S')}", flush=True)
                try:
                    r = RUNNERS[e][q]()
                except Exception as ex:  # noqa: BLE001
                    out["runs"].setdefault(key, []).append({"run": rnd, "error": f"{type(ex).__name__}: {str(ex)[:400]}"})
                    print(f"{key} run {rnd}: FAILED {out['runs'][key][-1]['error']}", flush=True)
                    continue
                rows = r.pop("rows")
                r.pop("cols")
                r |= {"run": rnd, "cold": rnd == 1, "row_count": len(rows), "at": datetime.utcnow().isoformat() + "Z"}
                out["runs"].setdefault(key, []).append(r)
                print(f"{key} run {rnd}: {r['wall_s']:.1f} s, {r['scanned_bytes'] / 1e9:.2f} GB, CPU {r['cpu_s']:.1f} s, "
                      f"peak {r['peak_mem_bytes'] / 1e9:.2f} GB, {len(rows):,} rows", flush=True)
                save_partial(out)
    out["sizes_after"] = sizes()
    save(out)
    table(out)
    return out


_PATH: list[Path] = []


def save_partial(out: dict) -> None:
    if not _PATH:
        _PATH.append(LOGS / f"rfd2b_bench_{datetime.now():%Y%m%d_%H%M%S}.json")
    _PATH[0].write_text(json.dumps(out, indent=1, default=str))


def save(out: dict) -> None:
    save_partial(out)
    print(f"saved {_PATH[0].relative_to(HERE.parents[1])}", flush=True)


def fmt(v, scale=1.0, nd=1) -> str:
    return "n/a" if v is None or v != v else f"{v / scale:,.{nd}f}"


def table(out: dict) -> None:
    runs = {k: [r for r in v if "error" not in r] for k, v in out["runs"].items()}
    med = {k: median([r["wall_s"] for r in v]) for k, v in runs.items() if v}
    for q in ("d3", "d4"):
        print(f"\n{q.upper()}\n| Engine | Runs | Cold s (run 1) | Warm s (median 2-3) | Median s (3 runs) | Scanned GB | CPU s | "
              f"Peak memory GB | vs Hive | vs Impala (tuple cache off) | Rows |")
        print("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|")
        for k, v in runs.items():
            e, qq = k.split(":")
            if qq != q or not v:
                continue
            cold = [r["wall_s"] for r in v if r["run"] == 1]
            warm = [r["wall_s"] for r in v if r["run"] > 1]
            m = med[k]
            vs = [f"{med[f'{b}:{q}'] / m:.2f}x" if f"{b}:{q}" in med else "-" for b in ("hive", "impala_nocache")]
            print(f"| {LABEL.get(e, e)} | {len(v)} | {fmt(cold[0] if cold else None)} | {fmt(median(warm) if warm else None)} | "
                  f"{m:.1f} | {fmt(median([r['scanned_bytes'] for r in v]), 1e9, 2)} | {fmt(median([r['cpu_s'] for r in v]))} | "
                  f"{fmt(median([r['peak_mem_bytes'] for r in v]), 1e9, 2)} | {vs[0]} | {vs[1]} | {v[0]['row_count']:,} |")


def mv() -> int:
    cur = trino("iceberg", FED).cursor()
    for s in ("SET SESSION retry_policy = 'NONE'",):
        cur.execute(s)
        cur.fetchall()
    t = time.time()
    cur.execute(f"CREATE MATERIALIZED VIEW IF NOT EXISTS {MV} AS\n{MONTHLY}")
    cur.fetchall()
    create_s = time.time() - t
    t = time.time()
    cur.execute(f"REFRESH MATERIALIZED VIEW {MV}")
    cur.fetchall()
    refresh_s = time.time() - t
    cur.execute(f"SELECT count(*) FROM {MV}")
    n = cur.fetchall()[0][0]
    r = {"mv": MV, "create_s": round(create_s, 1), "refresh_s": round(refresh_s, 1), "rows": n,
         "at": datetime.utcnow().isoformat() + "Z"}
    print(json.dumps(r))
    (LOGS / f"rfd2b_mv_{datetime.now():%Y%m%d_%H%M%S}.json").write_text(json.dumps(r, indent=1))
    return 0


def d6() -> int:
    """D6: d6_consumption.sql on Trino and Impala, plus CPU / peak memory of the benchmark's Trino queries
    from the coordinator's query info API (run_uc2_uc3.stepd). Hive: Tez counters in the bench JSON."""
    out = {"at": datetime.utcnow().isoformat() + "Z", "sql": {}}
    for name, sql in statements(HERE / "d6_consumption.sql").items():
        sql = "\n".join(l for l in sql.splitlines() if not l.lstrip().startswith("--"))
        cur = trino().cursor() if name.startswith("trino") else hs2(IMPALA_HOST).cursor()
        cur.execute(sql)
        rows = cur.fetchall()
        cols = [d[0].split(".")[-1] for d in cur.description]
        out["sql"][name] = {"cols": cols, "rows": [[str(v) for v in r] for r in rows]}
        print(f"\n{name} ({len(rows)} rows)\n| " + " | ".join(cols) + " |\n|" + "---|" * len(cols))
        for r in rows[:15]:
            print("| " + " | ".join(str(v)[:60] for v in r) + " |")
    qids = []
    for f in sorted(LOGS.glob("rfd2b_bench_*.json")):
        for k, v in json.loads(f.read_text()).get("runs", {}).items():
            if k.startswith("trino"):
                qids += [r["query_id"] for r in v if r.get("query_id")]
    out["trino_query_info"] = stepd(qids)
    p = LOGS / f"rfd2b_d6_{datetime.now():%Y%m%d_%H%M%S}.json"
    p.write_text(json.dumps(out, indent=1, default=str))
    print(f"saved {p.relative_to(HERE.parents[1])}")
    return 0


def report() -> int:
    files = sorted(LOGS.glob("rfd2b_bench_*.json"))
    merged = {"runs": {}}
    for f in files:                                        # the latest file that has a key wins for that key
        for k, v in json.loads(f.read_text()).get("runs", {}).items():
            if any("error" not in r for r in v):
                merged["runs"][k] = v
    table(merged)
    return 0


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("cmd", choices=["bench", "mv", "report", "sizes", "d6"])
    p.add_argument("--engines", nargs="+", default=["hive", "impala", "trino", "trino_lake", "trino_mv"])
    p.add_argument("--rounds", type=int, default=3)
    p.add_argument("--no-cycle", action="store_true")
    a = p.parse_args()
    if a.cmd == "sizes":
        print(json.dumps(sizes(), indent=1))
        return 0
    return {"bench": lambda: (bench(a.engines, a.rounds, not a.no_cycle), 0)[1], "mv": mv, "report": report, "d6": d6}[a.cmd]()


if __name__ == "__main__":
    raise SystemExit(main())
