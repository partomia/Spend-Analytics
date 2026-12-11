"""Run federation/demo_queries.sql through Trino: each query once, with its runtime and row count.

    .venv/bin/python federation/run_demo.py [--only 1,3] [--show 10]

For the EXPLAINs, the lines of the plan that show what reaches MySQL and Oracle are printed.
"""

from __future__ import annotations

import argparse
import re
import sys
import time
from pathlib import Path

from trino_smoke import connect

PUSHDOWN = re.compile(r"TableScan|ScanFilter|TableHandle|constraint|query=|table = |filterPredicate|"
                      r"(mysql|oracle):", re.I)


def queries(path: Path) -> list[tuple[str, str]]:
    out = []
    for block in re.split(r"^-- name: ", path.read_text(), flags=re.M)[1:]:
        name, _, sql = block.partition("\n")
        out.append((name.strip(), sql.strip().rstrip(";")))
    return out


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--only", help="comma-separated query numbers, e.g. 1,4a")
    p.add_argument("--show", type=int, default=8, help="result rows to print")
    a = p.parse_args(argv)
    cur = connect().cursor()
    rc, summary = 0, []
    for name, sql in queries(Path(__file__).with_name("demo_queries.sql")):
        if a.only and name.split(".")[0] not in a.only.split(","):
            continue
        t = time.time()
        try:
            cur.execute(sql)
            rows = cur.fetchall()
        except Exception as e:
            print(f"\n## {name}: FAILED {str(e).splitlines()[0][:300]}")
            summary.append((name, "FAILED", "", ""))
            rc = 1
            continue
        secs = time.time() - t
        print(f"\n## {name}: {len(rows)} rows in {secs:.1f} s")
        if name.split(" ")[1].upper() == "EXPLAIN":
            for line in rows[0][0].splitlines():
                if PUSHDOWN.search(line) and ("mysql" in line or "oracle" in line or "iceberg" in line):
                    print("  ", line.strip()[:400])
        else:
            print("  ", [d[0] for d in cur.description])
            for r in rows[:a.show]:
                print("  ", [str(v)[:24] for v in r])
        summary.append((name, "ok", f"{secs:.1f} s", len(rows)))
    print("\n| query | result | runtime | rows |\n|---|---|---:|---:|")
    for s in summary:
        print("| " + " | ".join(str(x) for x in s) + " |")
    return rc


if __name__ == "__main__":
    sys.exit(main())
