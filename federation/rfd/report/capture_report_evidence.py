#!/usr/bin/env python3
"""
Evidence the benchmark report needs that no earlier run saved (rerunnable; each writes a new file):

  samples   D3 and D4 on Trino as the manager: first 10 rows, row count, column sums
            -> evidence/rfd2b/report_samples_<UTC>.json
  rbac      the analyst selecting a table outside its grants (oracle.fed_demo.customer_profile_p1)
            -> evidence/rfd2b/rbac_denial_<UTC>.json
  d7local   the D7 function (federation/rfd/api/predict.py) run locally against Trino with the two
            parameter sets -> evidence/rfd2b/d7_params_local_<UTC>.json

  .venv/bin/python federation/rfd/report/capture_report_evidence.py samples rbac d7local
"""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
RFD = ROOT / "federation/rfd"
sys.path[:0] = [str(RFD), str(RFD / "governance"), str(RFD / "api")]
from dotenv import load_dotenv  # noqa: E402

load_dotenv(ROOT / ".env")
EV = RFD / "evidence/rfd2b"
STAMP = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())


def _num(v):
    return float(v) if hasattr(v, "as_tuple") else v


def samples() -> None:
    from run_rfd2b import D3, D4
    from run_uc2_uc3 import trino
    out = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "engine": "trino", "user": os.environ["TRINO_USER"]}
    for name, sql in (("d3", D3), ("d4", D4)):
        cur = trino("iceberg", "rsingh_spend_anl_fed").cursor()
        t = time.time()
        cur.execute(sql)
        rows = [[_num(v) for v in r] for r in cur.fetchall()]
        cols = [d[0] for d in cur.description]
        sums = {c: round(sum(r[i] for r in rows if isinstance(r[i], (int, float))), 2)
                for i, c in enumerate(cols) if any(isinstance(r[i], (int, float)) for r in rows)}
        out[name] = {"seconds": round(time.time() - t, 1), "query_id": cur.query_id, "columns": cols,
                     "row_count": len(rows), "column_sums": sums, "first_10": rows[:10]}
        print(name, len(rows), "rows", out[name]["seconds"], "s")
    (EV / f"report_samples_{STAMP}.json").write_text(json.dumps(out, indent=1, default=str))


def rbac() -> None:
    import masking_test as m
    u, p = os.environ["FED_ANALYST_USER"], os.environ["FED_ANALYST_WORKLOAD_PASSWORD"]
    out = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "user": u, "tests": {}}
    for k, q in (("outside_grant", "SELECT count(*) FROM oracle.fed_demo.customer_profile_p1"),
                 ("granted", "SELECT count(*) FROM oracle.fed_demo.customer_profile")):
        out["tests"][k] = {"sql": q, **m.run(m.trino_as(u, p), q)}
        print(k, out["tests"][k].get("rows") or out["tests"][k].get("error"))
    (EV / f"rbac_denial_{STAMP}.json").write_text(json.dumps(out, indent=1))


def d7local() -> None:
    import predict
    out = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "where": "laptop, predict.predict() against Trino",
           "calls": []}
    for req in ({"zone": "South", "min_spend": 500}, {"zone": "West", "min_spend": 5000}):
        r = predict.predict(req)
        rows = r.get("rows", [])
        out["calls"].append({"request": req, **{k: v for k, v in r.items() if k != "rows"}, "first_rows": rows[:5],
                             "customers": sum(x[4] for x in rows), "spend_90d_sum": round(sum(x[6] for x in rows), 2)})
        print(req, r.get("row_count"), r.get("trino_query_id"))
    (EV / f"d7_params_local_{STAMP}.json").write_text(json.dumps(out, indent=1, default=str))


if __name__ == "__main__":
    for cmd in sys.argv[1:] or ["samples", "rbac", "d7local"]:
        {"samples": samples, "rbac": rbac, "d7local": d7local}[cmd]()
