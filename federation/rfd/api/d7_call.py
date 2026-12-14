#!/usr/bin/env python3
"""
D7: call the REST API (CAI model fed-spend-api) once and print the response, without the rows.

  .venv/bin/python federation/rfd/api/d7_call.py '{"zone": "South", "min_spend": 500}'
  .venv/bin/python federation/rfd/api/d7_call.py --params      # the two-call parameter demo -> evidence

Auth (both required by CAI): the model's access key (read from the CAI API with SPEND_CAI_API_KEY)
and a CAI API key: FED_API_KEY in .env, else SUBL_CAI_API_KEY (Ravi, 2026-12-14). Neither is printed.
"""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from dotenv import load_dotenv  # noqa: E402

load_dotenv(ROOT / ".env")
from ci.setup_cai import Workbench, find_project  # noqa: E402

EVIDENCE = ROOT / "federation/rfd/evidence/rfd2b"


def endpoint() -> tuple[str, str]:
    wb = Workbench(os.environ["SPEND_CAI_HOST"], os.environ["SPEND_CAI_API_KEY"])
    p = find_project(wb, "rsingh-fed-api")
    m = next(m for m in wb("GET", f"/projects/{p['id']}/models", params={"page_size": 100})["models"]
             if m["name"] == "fed-spend-api")
    m = wb("GET", f"/projects/{p['id']}/models/{m['id']}")
    return f"https://modelservice.{wb.base.split('://', 1)[1].split('/', 1)[0]}/model", m["access_key"]


def call(session: requests.Session, url: str, key: str, req: dict, timeout: int = 300) -> tuple[int, float, dict]:
    t = time.time()
    r = session.post(url, json={"accessKey": key, "request": req}, timeout=timeout)
    secs = time.time() - t
    try:
        body = r.json()
    except ValueError:
        body = {"text": r.text[:300]}
    return r.status_code, secs, body.get("response", body)


def session() -> requests.Session:
    s = requests.Session()
    # FED_API_KEY if set; otherwise SUBL_CAI_API_KEY (Ravi, 2026-12-14: use that key for the D7 calls)
    s.headers["Authorization"] = f"Bearer {os.environ.get('FED_API_KEY') or os.environ['SUBL_CAI_API_KEY']}"
    return s


def main() -> int:
    url, key = endpoint()
    s = session()
    if sys.argv[1:2] == ["--params"]:
        out = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "url": url, "calls": []}
        for req in ({"zone": "South", "min_spend": 500}, {"zone": "West", "min_spend": 5000}):
            code, secs, body = call(s, url, key, req)
            rows = body.get("rows", [])
            out["calls"].append({"request": req, "http": code, "client_s": round(secs, 2),
                                 **{k: v for k, v in body.items() if k != "rows"},
                                 "first_rows": rows[:10],
                                 "customers": sum(r[4] for r in rows) if rows else None,
                                 "spend_90d_sum": round(sum(r[6] for r in rows if r[6] is not None), 2) if rows else None})
            c = out["calls"][-1]
            print(json.dumps({k: c.get(k) for k in ("request", "http", "client_s", "trino_query_id", "row_count",
                                                    "customers", "spend_90d_sum", "server")}, default=str))
        p = EVIDENCE / f"d7_params_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json"
        p.write_text(json.dumps(out, indent=1, default=str))
        print("saved", p.relative_to(ROOT))
        return 0
    code, secs, body = call(s, url, key, json.loads(sys.argv[1]) if len(sys.argv) > 1 else {})
    print(code, f"{secs:.2f} s")
    print(json.dumps({k: v for k, v in body.items() if k != "rows"} | {"first_rows": body.get("rows", [])[:3]},
                     indent=1, default=str))
    return 0 if code == 200 else 1


if __name__ == "__main__":
    raise SystemExit(main())
