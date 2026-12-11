"""Step 2: the largest Iceberg tables across rsingh_spend_anl_* schemas, from the current snapshot's
summary (total-records, total-files-size), not count(*). Metadata reads only.

    .venv/bin/python federation/size_inventory.py [--top 10]
"""

from __future__ import annotations

import argparse
import sys

from trino_smoke import ICE, connect

LIMIT_ROWS = 2_000_000_000


def inventory(cur) -> list[dict]:
    cur.execute(f"SELECT table_schema, table_name FROM {ICE}.information_schema.tables "
                "WHERE table_schema LIKE 'rsingh_spend_anl%' AND table_type = 'BASE TABLE'")
    tables = cur.fetchall()
    cur.execute(f"SELECT table_schema, table_name, count(*) FROM {ICE}.information_schema.columns "
                "WHERE table_schema LIKE 'rsingh_spend_anl%' GROUP BY 1, 2")
    ncols = {(s, t): n for s, t, n in cur.fetchall()}
    out = []
    for s, t in tables:
        try:
            cur.execute(f'SELECT summary FROM {ICE}."{s}"."{t}$snapshots" ORDER BY committed_at DESC LIMIT 1')
            r = cur.fetchall()
        except Exception as e:                       # a view or a non-Iceberg table
            print(f"skip {s}.{t}: {str(e).splitlines()[0][:120]}", file=sys.stderr)
            continue
        summ = r[0][0] if r else {}
        n = lambda k: int(summ.get(k, 0) or 0)  # noqa: E731
        out.append({"table": f"{s}.{t}", "records": n("total-records"), "pos_deletes": n("total-position-deletes"),
                    "bytes": n("total-files-size"), "columns": ncols.get((s, t))})
    return sorted(out, key=lambda x: -x["records"])


def live_rows(cur, table: str) -> int:
    """count(*): total-records ignores merge-on-read deletes, and total-position-deletes can include
    deletes against rows no longer live, so neither summary figure is the live count on its own."""
    cur.execute(f"SELECT count(*) FROM {ICE}.{table}")
    return cur.fetchall()[0][0]


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--top", type=int, default=10)
    a = p.parse_args(argv)
    cur = connect().cursor()
    rows = inventory(cur)
    print(f"{len(rows)} Iceberg tables in rsingh_spend_anl_* schemas\n")
    print("| table | total-records | position deletes | live rows (count(*)) | on disk (total-files-size) | columns |\n"
          "|---|---:|---:|---:|---:|---:|")
    for r in rows[:a.top]:
        print(f"| {r['table']} | {r['records']:,} | {r['pos_deletes']:,} | {live_rows(cur, r['table']):,} | "
              f"{r['bytes'] / 1e9:.2f} GB | {r['columns']} |")
    near = [r["table"] for r in rows if r["records"] >= LIMIT_ROWS / 2]
    print(f"\nwithin 50% of {LIMIT_ROWS:,} rows: {', '.join(near) if near else 'none'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
