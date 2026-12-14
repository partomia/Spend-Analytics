#!/usr/bin/env python3
"""
D7 load test from the laptop: 1, 5, 10 and 20 concurrent callers, 60 s each, against fed-spend-api.
Each caller loops: send, wait for the answer, send again (closed loop). Requests rotate over the
six zones so Trino cannot reuse one plan's data in a pattern the demo would not have.

Per level: p50 / p95 / p99 client latency, throughput (completed requests / s), error rate, and
Trino's queued time per query (from the response's server.queued_ms). A request still running at
60 s is waited for and counted. Raw per-request results: evidence/rfd2b/d7_load_<UTC>.json.

  .venv/bin/python federation/rfd/api/d7_load.py [--levels 1 5 10 20] [--seconds 60]
"""
from __future__ import annotations

import argparse
import json
import sys
import threading
import time
from pathlib import Path
from statistics import median

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from d7_call import EVIDENCE, ROOT, call, endpoint, session  # noqa: E402

ZONES = ("South", "West", "North", "East", "Central", "North-East")


def pct(xs: list[float], p: float) -> float | None:
    if not xs:
        return None
    xs = sorted(xs)
    k = (len(xs) - 1) * p
    lo, hi = int(k), min(int(k) + 1, len(xs) - 1)
    return round(xs[lo] + (xs[hi] - xs[lo]) * (k - lo), 2)


def level(url: str, key: str, n: int, seconds: int) -> dict:
    res, lock, stop_at = [], threading.Lock(), time.time() + seconds

    def worker(i: int):
        s, j = session(), 0
        while time.time() < stop_at:
            req = {"zone": ZONES[(i + j) % len(ZONES)], "min_spend": 500}
            t0 = time.time()
            try:
                code, secs, body = call(s, url, key, req, timeout=600)
                err = None if code == 200 and "error" not in body else (body.get("error") or f"HTTP {code}")
            except Exception as e:  # noqa: BLE001
                code, secs, body, err = None, time.time() - t0, {}, f"{type(e).__name__}: {str(e)[:150]}"
            with lock:
                res.append({"caller": i, "start": round(t0, 3), "latency_s": round(secs, 3), "http": code,
                            "error": err, "trino_query_id": body.get("trino_query_id"),
                            "server": body.get("server"), "row_count": body.get("row_count")})
            j += 1

    t0 = time.time()
    th = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for t in th:
        t.start()
    for t in th:
        t.join()
    span = time.time() - t0
    ok = [r for r in res if not r["error"]]
    lat = [r["latency_s"] for r in ok]
    q = [r["server"]["queued_ms"] / 1000 for r in ok if r.get("server") and r["server"].get("queued_ms") is not None]
    el = [r["server"]["elapsed_ms"] / 1000 for r in ok if r.get("server") and r["server"].get("elapsed_ms") is not None]
    summ = {"callers": n, "duration_s": round(span, 1), "requests": len(res), "ok": len(ok),
            "errors": len(res) - len(ok), "error_rate": round((len(res) - len(ok)) / len(res), 3) if res else None,
            "throughput_rps": round(len(ok) / span, 3), "p50_s": pct(lat, .5), "p95_s": pct(lat, .95),
            "p99_s": pct(lat, .99), "trino_queued_median_s": round(median(q), 2) if q else None,
            "trino_queued_max_s": round(max(q), 2) if q else None,
            "trino_elapsed_median_s": round(median(el), 2) if el else None}
    print(json.dumps(summ), flush=True)
    return {"summary": summ, "requests": res}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--levels", nargs="+", type=int, default=[1, 5, 10, 20])
    ap.add_argument("--seconds", type=int, default=60)
    a = ap.parse_args()
    url, key = endpoint()
    out = {"started": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "url": url, "seconds": a.seconds,
           "levels": {}}
    for n in a.levels:
        out["levels"][str(n)] = level(url, key, n, a.seconds)
        time.sleep(10)
    out["ended"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    p = EVIDENCE / f"d7_load_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json"
    p.write_text(json.dumps(out, indent=1, default=str))
    print("saved", p.relative_to(ROOT))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
