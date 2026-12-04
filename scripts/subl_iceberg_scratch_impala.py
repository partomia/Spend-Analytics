"""Phase 4a scratch test (B3): read the scratch tables from CDW Impala after each Spark phase.

  set -a; source .env; set +a
  python scripts/subl_iceberg_scratch_impala.py after-merge
  python scripts/subl_iceberg_scratch_impala.py after-maintain
  python scripts/subl_iceberg_scratch_impala.py after-drop     (both tables gone)

Prints count(*), sum(amount) and a full-scan aggregate per table, cold (right after
INVALIDATE METADATA) and warm, so the times compare merge-on-read with copy-on-write.
"""

from __future__ import annotations

import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

DB = "rsingh_spend_anl_subl_ref"
TABLES = ("scratch_mor", "scratch_cow")
# sum(amount) alone can be answered from file stats; grouping by account forces every row to be read
SCAN = ("SELECT count(*) n, sum(amount) s, count(DISTINCT account_id) a, "
        "sum(CASE WHEN status = 'updated' THEN 1 ELSE 0 END) u FROM {t}")


def main() -> int:
    from spend.storage import get_storage

    label = sys.argv[1] if len(sys.argv) > 1 else "read"
    s = get_storage("impala")
    present = set(s.query(f"SHOW TABLES IN {DB}")["name"])
    for name in TABLES:
        t = f"{DB}.{name}"
        if name not in present:
            print("IMPALA " + json.dumps({"label": label, "table": t, "exists": False}))
            continue
        s.execute(f"INVALIDATE METADATA {t}")
        out = {"label": label, "table": t, "exists": True}
        for run in ("cold", "warm"):
            t0 = time.time()
            r = s.query(SCAN.format(t=t)).iloc[0]
            out[run] = {"s": round(time.time() - t0, 2), "rows": int(r["n"]), "sum_amount": float(r["s"]),
                        "accounts": int(r["a"]), "updated": int(r["u"])}
        print("IMPALA " + json.dumps(out), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
