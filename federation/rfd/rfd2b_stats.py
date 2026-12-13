#!/usr/bin/env python3
"""
RFD 2B step 2.5: table and column statistics on the five PoC tables, on each engine, timed.

  Impala  COMPUTE STATS <t>                                    (HMS table + column stats)
  Hive    ANALYZE TABLE <t> COMPUTE STATISTICS [FOR COLUMNS]   (table, then column stats)
  Trino   ANALYZE <t>                                          (Iceberg NDV statistics, puffin file)

Run one engine at a time (Hive and Trino may both commit statistics to the same Iceberg table).
No compaction: the full load averages 394 MB per file (rule: rewrite only below 128 MB).

  .venv/bin/python federation/rfd/rfd2b_stats.py impala|hive|trino|all
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
sys.path.insert(0, str(HERE.parent))
from dotenv import load_dotenv  # noqa: E402

load_dotenv(HERE.parents[1] / ".env")
from run_uc2_uc3 import FED, HIVE_HOST, IMPALA_HOST, hs2, trino  # noqa: E402

TABLES = ["geo_dim", "category_dim", "merchant_dim", "customer_dim", "txn_fact"]


def stmts(engine: str, t: str) -> list[str]:
    return {"impala": [f"COMPUTE STATS {FED}.{t}"],
            "hive": [f"ANALYZE TABLE {FED}.{t} COMPUTE STATISTICS",
                     f"ANALYZE TABLE {FED}.{t} COMPUTE STATISTICS FOR COLUMNS"],
            "trino": [f"ANALYZE {t}"]}[engine]


def run(engine: str) -> list[dict]:
    cur = (trino("iceberg", FED) if engine == "trino" else hs2(IMPALA_HOST if engine == "impala" else HIVE_HOST)).cursor()
    out = []
    for t in TABLES:
        for sql in stmts(engine, t):
            t0 = time.time()
            cur.execute(sql)
            try:
                cur.fetchall()
            except Exception:  # noqa: BLE001  (DDL with no result set on HS2)
                pass
            r = {"engine": engine, "table": t, "stmt": sql, "seconds": round(time.time() - t0, 1)}
            print(json.dumps(r), flush=True)
            out.append(r)
    return out


def main() -> int:
    which = sys.argv[1] if len(sys.argv) > 1 else "all"
    res = []
    for e in (["impala", "trino", "hive"] if which == "all" else [which]):
        res += run(e)
    (HERE / "logs" / f"rfd2b_stats_{which}_{time.strftime('%Y%m%d_%H%M%S')}.json").write_text(json.dumps(res, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
