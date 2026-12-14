#!/usr/bin/env python3
"""
POC_TUNING: BEFORE and AFTER from the grid-cell files (no re-measurement).

  BEFORE = cell (default SQL, default settings) per engine
  AFTER  = cell (tuned SQL, the settings kept after attribution): Trino and Hive kept no setting change,
           so their AFTER is the (tuned SQL, default settings) cell; Impala's is (tuned SQL, MT_DOP=16)
Writes evidence/rfd2b/before_<UTC>.json, after_<UTC>.json and grid_<UTC>.json; prints the summary.
"""
from __future__ import annotations

import json
import time
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
EV = HERE / "evidence" / "rfd2b"
import sys  # noqa: E402
sys.path[:0] = [str(HERE), str(HERE.parent)]
from tune_rfd2b import reference, same, TUNED  # noqa: E402

BENCH_1212 = {("hive", "d3"): 74.6, ("hive", "d4"): 188.9, ("impala", "d3"): 16.3, ("impala", "d4"): 229.3,
              ("trino", "d3"): 8.9, ("trino", "d4"): 80.0}   # BENCHMARK.md medians (2026-12-12; Impala tuple cache off)


def cells() -> list[dict]:
    out = []
    for f in sorted(EV.glob("tuning_*_cell_*.json")):
        d = json.loads(f.read_text())
        d["file"] = f.name
        out.append(d)
    return out


def stat(runs, k):
    v = [r[k] for r in runs if r.get(k) is not None]
    return round(median(v), 2) if v else None


def summarise(d: dict) -> dict:
    s = {"file": d["file"], "engine": d["engine"], "sql": d["sql"], "settings": d["settings"], "label": d.get("label"),
         "sizes": d["sizes_before"].get(d["engine"]), "queries": {}}
    for q in ("d3", "d4"):
        runs = [r for r in d["runs"] if r.get("query") == q and "wall_s" in r]
        s["queries"][q] = {"runs": len(runs), "cold_s": runs[0]["wall_s"] if runs else None,
                           "median_s": stat(runs, "wall_s"), "cpu_s": stat(runs, "cpu_s"),
                           "read_gb": None if stat(runs, "scanned_bytes") is None else round(stat(runs, "scanned_bytes") / 1e9, 2),
                           "cold_read_gb": round(runs[0]["scanned_bytes"] / 1e9, 2) if runs and runs[0].get("scanned_bytes") is not None else None,
                           "peak_gb": None if stat(runs, "peak_mem_bytes") is None else round(stat(runs, "peak_mem_bytes") / 1e9, 2),
                           "sql_sha": runs[0]["sql_sha"] if runs else None, "checksum": runs[0]["checksum"] if runs else None}
    return s


def main() -> int:
    ref = reference()
    grid = [summarise(d) for d in cells()]
    def pick(engine, sql, tuned_settings: bool):
        want = {**{"hive": {"hive.query.results.cache.enabled": "false", "hive.tez.exec.print.summary": "true"},
                   "impala": {"ENABLE_TUPLE_CACHE": "0"}, "trino": {}}[engine], **(TUNED[engine] if tuned_settings else {})}
        c = [g for g in grid if g["engine"] == engine and g["sql"] == sql and g["settings"] == want]
        return c[-1] if c else None
    before = {e: pick(e, "default", False) for e in ("hive", "impala", "trino")}
    after = {e: pick(e, "tuned", True) for e in ("hive", "impala", "trino")}
    for name, sel in (("before", before), ("after", after)):
        (EV / f"{name}_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json").write_text(json.dumps(
            {"definition": __doc__.split("\n")[3 if name == "before" else 4].strip(), "kept_tuned_settings": TUNED,
             "reference_checksums": ref, "cells": sel}, indent=1, default=str))
    (EV / f"grid_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json").write_text(json.dumps(grid, indent=1, default=str))
    eq = all(same(c["queries"][q]["checksum"], ref[q]) for sel in (before, after) for c in sel.values() for q in ("d3", "d4"))
    print("checksums equal across engines and BEFORE/AFTER:", eq)
    print("\nengine query | 12-12 median | BEFORE median (cold) | AFTER median (cold) | gain | CPU s B/A | read GB B/A | peak GB B/A")
    for e in ("hive", "impala", "trino"):
        for q in ("d3", "d4"):
            b, a = before[e]["queries"][q], after[e]["queries"][q]
            drift = (b["median_s"] / BENCH_1212[(e, q)] - 1) * 100
            print(f"{e} {q} | {BENCH_1212[(e, q)]} | {b['median_s']} ({b['cold_s']}) drift {drift:+.1f}% | {a['median_s']} ({a['cold_s']}) | "
                  f"{b['median_s'] / a['median_s']:.2f}x | {b['cpu_s']}/{a['cpu_s']} | {b['read_gb']}/{a['read_gb']} (cold {b['cold_read_gb']}/{a['cold_read_gb']}) | {b['peak_gb']}/{a['peak_gb']}")
    print("\nratios (Trino faster by x; <1 = Trino slower)")
    for q in ("d3", "d4"):
        for base in ("hive", "impala"):
            tb, ta = before["trino"]["queries"][q]["median_s"], after["trino"]["queries"][q]["median_s"]
            bb, ba = before[base]["queries"][q]["median_s"], after[base]["queries"][q]["median_s"]
            print(f"{q} Trino vs {base}: BEFORE/BEFORE {bb / tb:.2f}x | AFTER/AFTER {ba / ta:.2f}x | "
                  f"Trino AFTER vs {base} BEFORE {bb / ta:.2f}x")
    print("\ngrid medians (D3, D4):")
    for g in grid:
        print(f"  {g['engine']:6} sql={g['sql']:7} settings={ {k: v for k, v in g['settings'].items() if k not in ('hive.query.results.cache.enabled','hive.tez.exec.print.summary','ENABLE_TUPLE_CACHE')} } "
              f"d3 {g['queries']['d3']['median_s']} d4 {g['queries']['d4']['median_s']}  ({g['file']})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
