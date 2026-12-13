#!/usr/bin/env python3
"""RFD 2B: the benchmark queries return the same answer on every engine (row count + rounded sums).
  .venv/bin/python federation/rfd/rfd2b_checksums.py     -> logs/rfd2b_checksums_*.json"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path[:0] = [str(HERE), str(HERE.parent)]
from run_rfd2b import D3, D3_DIRECT, D3_IMPALA, D4, D4_MV, FED  # noqa: E402
from run_uc2_uc3 import run_hive, run_impala, run_trino  # noqa: E402


def fp(r: dict, amt: str, cnt: str) -> dict:
    c = r["cols"]
    a, n = c.index(amt), c.index(cnt)
    return {"rows": len(r["rows"]), f"sum_{amt}": round(sum(float(x[a]) for x in r["rows"]), 0),
            f"sum_{cnt}": int(sum(int(x[n]) for x in r["rows"])), "wall_s": round(r["wall_s"], 1)}


out = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "d3": {}, "d4": {}}
out["d3"]["trino_federated"] = fp(run_trino(D3, "iceberg", FED), "spend_90d", "txns")
out["d3"]["impala"] = fp(run_impala(D3_IMPALA), "spend_90d", "txns")
out["d3"]["hive"] = fp(run_hive(D3_DIRECT), "spend_90d", "txns")
out["d4"]["trino_mv"] = fp(run_trino(D4_MV, "iceberg", FED), "total_amt", "txn_cnt")
out["d4"]["impala"] = fp(run_impala(D4), "total_amt", "txn_cnt")
out["d4"]["hive"] = fp(run_hive(D4), "total_amt", "txn_cnt")
for q in ("d3", "d4"):
    vals = {k: {kk: vv for kk, vv in v.items() if kk != "wall_s"} for k, v in out[q].items()}
    out[q]["equal"] = len({json.dumps(v, sort_keys=True) for v in vals.values()}) == 1
print(json.dumps(out, indent=1))
(HERE / "logs" / f"rfd2b_checksums_{time.strftime('%Y%m%d_%H%M%S')}.json").write_text(json.dumps(out, indent=1))
