#!/usr/bin/env python3
"""
Caching session 3b: the data cache hit % of every BEFORE and AFTER run, from the saved query profiles.
Read-only (no query is run).

  Impala  DataCacheHitBytes / (Hit + Miss) from the run's profile (logs/impala_profile_*.txt, matched by
          query id). The profile repeats the counters in its averaged and per-instance sections, so the
          bytes are double counted; the ratio is not.
  Hive    LLAP IO cache counters (LLAP IO Summary, LLAPCACHE_* file system counters) from the run's
          HiveServer2 log (logs/hive_log_*.txt, matched by query id); plus S3A_BYTES_READ. Where the LLAP
          counters are zero for these Iceberg reads, the hit % is derived: 1 - S3 bytes read / S3 bytes
          read by the cold run of the same cell (labelled "derived").
  Trino   bytesReadFromCache / (bytesReadFromCache + bytesReadExternally) from the query info, recorded by
          tune_rfd2b.py only since the caching session; earlier runs have no cache metric (the coordinator
          keeps no history across its restarts).

  .venv/bin/python federation/rfd/cache_hits.py      -> evidence/rfd2b/cache_hits_<UTC>.json
"""
from __future__ import annotations

import glob
import json
import re
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
EV, LOGS = HERE / "evidence" / "rfd2b", HERE / "logs"


def impala_profiles() -> dict[str, str]:
    out = {}
    for f in glob.glob(str(LOGS / "impala_profile_*.txt")):
        txt = Path(f).read_text()
        m = re.search(r"Query \(id=([0-9a-f:]+)\)", txt)
        if m:
            out[m.group(1)] = f
    return out


def hive_logs() -> dict[str, str]:
    out = {}
    for f in glob.glob(str(LOGS / "hive_log_*.txt")):
        m = re.search(r"Query ID = (\S+)", Path(f).read_text())
        if m:
            out[m.group(1)] = f
    return out


def impala_hit(path: str) -> dict:
    txt = Path(path).read_text()
    tot = lambda n: sum(int(x) for x in re.findall(n + r": [^(\n]*\((\d+)\)", txt))  # noqa: E731
    hit, miss = tot("DataCacheHitBytes"), tot("DataCacheMissBytes")
    return {"hit_pct": round(100 * hit / (hit + miss), 1) if hit + miss else None, "source": Path(path).name,
            "method": "DataCacheHitBytes / (Hit + Miss)"}


def hive_counters(path: str) -> dict:
    txt = Path(path).read_text()
    s3 = re.search(r"S3A_BYTES_READ: (\d+)", txt)
    llap_read = re.search(r"LLAPCACHE_BYTES_READ: (\d+)", txt)
    io = re.findall(r"Map \d+\s+(\d+)\s+(\d+)\s+(\d+)\s+(\S+)\s+(\S+)\s+\S+", txt.split("LLAP IO Summary", 1)[-1][:2000])
    return {"s3_bytes": int(s3.group(1)) if s3 else None, "llapcache_bytes_read": int(llap_read.group(1)) if llap_read else None,
            "llap_io_summary": io[:3], "source": Path(path).name}


def main() -> int:
    ip, hl = impala_profiles(), hive_logs()
    sel = {}
    for name in ("before", "after"):
        f = sorted(EV.glob(f"{name}_*.json"))[-1]
        sel[name] = (f.name, json.loads(f.read_text())["cells"])
    out = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "doc": __doc__.strip().split("\n\n")[1], "runs": []}
    for name, (fname, cells) in sel.items():
        for eng, c in cells.items():
            cell = json.loads((EV / c["file"]).read_text())
            for q in ("d3", "d4"):
                runs = [r for r in cell["runs"] if r.get("query") == q and "wall_s" in r]
                cold_s3 = None
                for r in runs:
                    rec = {"set": name, "engine": eng, "query": q, "run": r["run"], "cold": r["run"] == 1,
                           "wall_s": r["wall_s"], "query_id": r.get("query_id"), "cell_file": c["file"]}
                    if eng == "impala":
                        p = ip.get(r.get("query_id"))
                        rec |= impala_hit(p) if p else {"hit_pct": None, "source": "profile missing"}
                    elif eng == "hive":
                        p = hl.get(r.get("query_id"))
                        if not p:
                            rec |= {"hit_pct": None, "source": "log missing"}
                        else:
                            h = hive_counters(p)
                            if r["run"] == 1:
                                cold_s3 = h["s3_bytes"]
                            llap_zero = not h["llapcache_bytes_read"]
                            derived = (round(100 * (1 - h["s3_bytes"] / cold_s3), 1)
                                       if cold_s3 and h["s3_bytes"] is not None and r["run"] > 1 else None)
                            rec |= h | {"hit_pct": derived, "method": "derived: 1 - S3 bytes / cold-run S3 bytes"
                                        + (" (LLAP IO cache counters are zero for these reads)" if llap_zero else "")}
                    else:
                        if r.get("cache_hit_bytes") is not None:
                            t = r["cache_hit_bytes"] + r["cache_miss_bytes"]
                            rec |= {"hit_pct": round(100 * r["cache_hit_bytes"] / t, 1) if t else None,
                                    "method": "bytesReadFromCache / (+ bytesReadExternally)"}
                        else:
                            rec |= {"hit_pct": None, "source": "not recorded (cache metrics captured only since the caching session)"}
                    out["runs"].append(rec)
    p = EV / f"cache_hits_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json"
    p.write_text(json.dumps(out, indent=1))
    for r in out["runs"]:
        print(f"{r['set']:6} {r['engine']:6} {r['query']} run {r['run']}{' cold' if r['cold'] else '     '} {r['wall_s']:7.1f} s  "
              f"hit {r['hit_pct'] if r['hit_pct'] is not None else '-':>5}  {r.get('source', '')} {r.get('method', '')[:60]}"
              + (f"  s3={r.get('s3_bytes')} llapcache={r.get('llapcache_bytes_read')}" if r["engine"] == "hive" else ""))
    print("saved", p.relative_to(HERE.parents[1]))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
