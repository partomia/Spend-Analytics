"""RFD Phase 1, Source A: 1B+ rows of card and UPI spend as Hive Parquet, and the same as Iceberg.

    .venv/bin/python federation/rfd/phase1_spend.py hive [--batches 0,1,2,3]   # CTAS + INSERTs, 8 copies each
    .venv/bin/python federation/rfd/phase1_spend.py iceberg [--batches ...]     # the Iceberg copy, from the Hive table
    .venv/bin/python federation/rfd/phase1_spend.py stats                       # rows, files, GB per table

hive.rsingh_spend_anl_fed.spend_event_1b = iceberg.rsingh_spend_anl_silver.spend_event x sequence(0, 31)
(32 copies, about 1.04B rows), Parquet (Snappy, readable by Hive and Impala), partitioned by txn_month
('YYYY-MM'; a Hive partition column must be the last column). Batch b holds copy_no 8b..8b+7. The source
Spend tables are only read. Each batch prints its runtime and Trino query id; a batch already present
(by copy_no) is skipped, so a rerun resumes.
"""

from __future__ import annotations

import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from trino_smoke import connect  # noqa: E402

FED = "rsingh_spend_anl_fed"
HIVE_T = f"hive.{FED}.spend_event_1b"
ICE_T = f"iceberg.{FED}.spend_event_1b_ice"
COPIES, BATCHES = 32, 4
PER = COPIES // BATCHES

# the bank's six zones; the data has 17 states and none in the North-East, so that zone is empty
ZONES = {
    "North": ["Delhi", "Chandigarh", "Haryana", "Punjab", "Himachal Pradesh", "Jammu and Kashmir",
              "Uttar Pradesh", "Uttarakhand", "Rajasthan"],
    "South": ["Tamil Nadu", "Karnataka", "Kerala", "Telangana", "Andhra Pradesh", "Puducherry"],
    "East": ["West Bengal", "Odisha", "Bihar", "Jharkhand"],
    "West": ["Maharashtra", "Gujarat", "Goa"],
    "Central": ["Madhya Pradesh", "Chhattisgarh"],
    "North-East": ["Assam", "Meghalaya", "Manipur", "Mizoram", "Nagaland", "Tripura", "Arunachal Pradesh",
                   "Sikkim"],
}


def zone_case(col: str) -> str:
    whens = " ".join(f"WHEN {col} IN ({', '.join(repr(s) for s in states)}) THEN '{z}'"
                     for z, states in ZONES.items())
    return f"CASE {whens} ELSE 'Other' END"


def source_select(lo: int, hi: int) -> str:
    return f"""
SELECT e.event_id || '-' || CAST(c.copy_no AS varchar) AS event_id,
       e.cif, e.account_id, e.txn_date, e.amount, e.channel, e.merchant_key,
       COALESCE(m.category, 'UNMAPPED') AS category,
       e.event_state, e.event_city, e.event_city_tier,
       {zone_case('e.event_state')} AS zone,
       c.copy_no,
       format_datetime(CAST(e.txn_date AS timestamp), 'yyyy-MM') AS txn_month
FROM iceberg.rsingh_spend_anl_silver.spend_event e
CROSS JOIN UNNEST(sequence({lo}, {hi})) AS c (copy_no)
LEFT JOIN iceberg.rsingh_spend_anl_ref.merchant_category_map m ON m.merchant_key = e.merchant_key"""


def run(cur, sql: str):
    t = time.time()
    cur.execute(sql)
    out = cur.fetchall()
    return out, time.time() - t, cur.query_id


def exists(cur, table: str) -> bool:
    cat, sch, tab = table.split(".")
    cur.execute(f"SELECT count(*) FROM {cat}.information_schema.tables "
                f"WHERE table_schema = '{sch}' AND table_name = '{tab}'")
    return cur.fetchall()[0][0] > 0


def present_copies(cur, table: str) -> set[int]:
    if not exists(cur, table):
        return set()
    cur.execute(f"SELECT DISTINCT copy_no FROM {table}")
    return {r[0] for r in cur.fetchall()}


def build(target: str, batches: list[int]) -> int:
    cur = connect().cursor()
    run(cur, f"CREATE SCHEMA IF NOT EXISTS hive.{FED}")
    if target == "hive":
        table, props = HIVE_T, "format = 'PARQUET', partitioned_by = ARRAY['txn_month']"
        run(cur, "SET SESSION hive.compression_codec = 'SNAPPY'")
    else:
        # Trino 481's Iceberg connector takes the codec as a table property, not a session property
        table, props = ICE_T, "format = 'PARQUET', compression_codec = 'SNAPPY', partitioning = ARRAY['txn_month']"
    have = present_copies(cur, table)
    for b in batches:
        lo, hi = b * PER, b * PER + PER - 1
        if set(range(lo, hi + 1)) <= have:
            print(f"{target} batch {b} (copy_no {lo}-{hi}): already present, skipped", flush=True)
            continue
        if have & set(range(lo, hi + 1)):
            print(f"{target} batch {b}: partly present; delete copy_no {lo}-{hi} first", flush=True)
            return 1
        body = source_select(lo, hi) if target == "hive" else \
            f"SELECT * FROM {HIVE_T} WHERE copy_no BETWEEN {lo} AND {hi}"
        sql = (f"INSERT INTO {table} {body}" if exists(cur, table)
               else f"CREATE TABLE {table} WITH ({props}) AS {body}")
        print(f"{target} batch {b} (copy_no {lo}-{hi}): started {time.strftime('%H:%M:%S')}", flush=True)
        out, secs, qid = run(cur, sql)
        print(f"{target} batch {b} (copy_no {lo}-{hi}): {out[0][0]:,} rows in {secs / 60:.1f} min "
              f"({out[0][0] / secs:,.0f} rows/s), query {qid}", flush=True)
        have |= set(range(lo, hi + 1))
    return 0


def stats() -> int:
    cur = connect().cursor()
    for table in (HIVE_T, ICE_T):
        if not exists(cur, table):
            print(f"{table}: not created")
            continue
        out, secs, _ = run(cur, f"SELECT count(*), count(DISTINCT copy_no), count(DISTINCT txn_month), "
                                f"min(txn_date), max(txn_date) FROM {table}")
        n, copies, months, lo, hi = out[0]
        if table == HIVE_T:
            f, _, _ = run(cur, f'SELECT count(*), sum(sz) FROM (SELECT "$path", max("$file_size") sz '
                               f'FROM {table} GROUP BY 1)')
        else:
            cat, sch, tab = table.split(".")
            f, _, _ = run(cur, f'SELECT count(*), sum(file_size_in_bytes) FROM {cat}.{sch}."{tab}$files"')
        files, size = f[0]
        print(f"{table}: {n:,} rows, {copies} copies, {months} months ({lo}..{hi}), {files:,} files, "
              f"{size / 1e9:.2f} GB ({size / n:.1f} bytes/row)", flush=True)
    return 0


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("what", choices=["hive", "iceberg", "stats"])
    p.add_argument("--batches", default=",".join(str(b) for b in range(BATCHES)))
    a = p.parse_args(argv)
    if a.what == "stats":
        return stats()
    return build(a.what, [int(b) for b in a.batches.split(",")])


if __name__ == "__main__":
    sys.exit(main())
