"""Trino federation smoke test: Iceberg (this project) + MySQL + Oracle through federal-trino (federal-trino-1 until 2026-12-14).

    .venv/bin/python federation/trino_smoke.py            # visibility, reads, the 3-catalog join
    .venv/bin/python federation/trino_smoke.py --write    # also the 100,000-row CTAS write test

Settings from .env: TRINO_HOST, TRINO_PORT, TRINO_USER, TRINO_PASSWORD, TRINO_HTTP_SCHEME and the
TRINO_CATALOG_* / FED_MYSQL_DB / FED_ORACLE_APP_USER names. Writes only to mysql.<fed_demo> and
oracle.<fed_demo>; Iceberg is read-only.
"""

from __future__ import annotations

import argparse
import os
import sys
import time
import warnings
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env", override=False)
warnings.filterwarnings("ignore")

ICE = os.environ.get("TRINO_CATALOG_ICEBERG", "iceberg")
MY = os.environ.get("TRINO_CATALOG_MYSQL", "mysql")
ORA = os.environ.get("TRINO_CATALOG_ORACLE", "oracle")
MY_DB = os.environ.get("FED_MYSQL_DB", "fed_demo").lower()
ORA_DB = os.environ.get("FED_ORACLE_APP_USER", "FED_DEMO").lower()
WRITE_ROWS = 100_000


def connect():
    import trino
    from trino.auth import BasicAuthentication

    user = os.environ["TRINO_USER"]
    return trino.dbapi.connect(host=os.environ["TRINO_HOST"], port=int(os.environ["TRINO_PORT"]),
                               http_scheme=os.environ.get("TRINO_HTTP_SCHEME", "https"), user=user,
                               auth=BasicAuthentication(user, os.environ["TRINO_PASSWORD"]),
                               catalog=ICE, request_timeout=900)


class Checks:
    def __init__(self, conn):
        self.cur, self.rows = conn.cursor(), []

    def q(self, sql: str):
        t = time.time()
        self.cur.execute(sql)
        out = self.cur.fetchall()
        return out, time.time() - t

    def check(self, name: str, fn) -> bool:
        try:
            ok, evidence = fn()
        except Exception as e:                     # the error is the evidence
            ok, evidence = False, f"{type(e).__name__}: {str(e).splitlines()[0][:300]}"
        self.rows.append((name, "PASS" if ok else "FAIL", evidence))
        print(f"{'PASS' if ok else 'FAIL'} | {name} | {evidence}", flush=True)
        return ok


def main(argv=None) -> int:
    args = argparse.ArgumentParser()
    args.add_argument("--write", action="store_true", help="the CTAS write test into MySQL and Oracle")
    a = args.parse_args(argv)
    c = Checks(connect())
    # direct writes, no temporary table: the transactional path needs LOCK on FED_DEMO's tables (ORA-41900)
    # (and that is incompatible with the cluster's query retries, so they are off for this session)
    c.q("SET SESSION retry_policy = 'NONE'")
    c.q(f"SET SESSION {ORA}.non_transactional_insert = true")

    def version():
        r, s = c.q("SELECT node_version FROM system.runtime.nodes LIMIT 1")
        cats = [x[0] for x in c.q("SHOW CATALOGS")[0]]
        return {ICE, MY, ORA} <= set(cats), f"Trino {r[0][0]}; catalogs {', '.join(cats)}"
    c.check("connect", version)

    def schemas(cat, want):
        def f():
            names = sorted(x[0] for x in c.q(f"SHOW SCHEMAS FROM {cat}")[0])
            return want in names, f"{want} {'visible' if want in names else 'NOT visible'}; schemas: {', '.join(names)}"
        return f
    vis = [c.check(f"SHOW SCHEMAS FROM {MY}", schemas(MY, MY_DB)),
           c.check(f"SHOW SCHEMAS FROM {ORA}", schemas(ORA, ORA_DB))]

    def read(fq):
        def f():
            r, s = c.q(f"SELECT * FROM {fq} ORDER BY id")
            return len(r) == 3, f"{len(r)} rows in {s:.1f} s: {r}"
        return f
    reads = [c.check(f"SELECT {MY}.{MY_DB}.smoke", read(f"{MY}.{MY_DB}.smoke")),
             c.check(f"SELECT {ORA}.{ORA_DB}.smoke", read(f"{ORA}.{ORA_DB}.smoke"))]

    def join():
        r, s = c.q(f"""
            WITH c AS (SELECT cif, row_number() OVER (ORDER BY cif) AS rn
                       FROM {ICE}.rsingh_spend_anl_silver.customer ORDER BY cif LIMIT 3)
            SELECT c.rn, c.cif, m.name AS mysql_name, o.name AS oracle_name
            FROM c JOIN {MY}.{MY_DB}.smoke m ON m.id = c.rn JOIN {ORA}.{ORA_DB}.smoke o ON o.id = c.rn
            ORDER BY c.rn""")
        return len(r) > 0, f"{len(r)} rows in {s:.1f} s: {r}"
    fed = c.check("3-catalog join (iceberg customer x mysql smoke x oracle smoke)", join)

    if a.write:
        # CREATE TABLE then INSERT ... SELECT: a CTAS into Oracle fails with ORA-01031 for TRINO_DEMO;
        # the Oracle connector cannot create a timestamp(6) with time zone column, hence the cast
        cols = "event_id, cif, account_id, CAST(txn_ts AS timestamp(6)), txn_date, CAST(amount AS decimal(18,2)), channel"
        ddl = ("(event_id varchar(64), cif varchar(32), account_id varchar(32), txn_ts timestamp(6), "
               "txn_date date, amount decimal(18,2), channel varchar(16))")

        def write(cat, db):
            def f():
                fq = f"{cat}.{db}.trino_write"
                c.q(f"DROP TABLE IF EXISTS {fq}")
                c.q(f"CREATE TABLE {fq} {ddl}")
                _, s = c.q(f"INSERT INTO {fq} SELECT {cols} FROM {ICE}.rsingh_spend_anl_silver.spend_event "
                           f"LIMIT {WRITE_ROWS}")
                n = c.q(f"SELECT count(*) FROM {fq}")[0][0][0]
                return n == WRITE_ROWS, f"{n:,} rows in {s:.1f} s = {n / s:,.0f} rows/s"
            return f
        c.check(f"write: INSERT {MY}.{MY_DB}.trino_write", write(MY, MY_DB))
        c.check(f"write: INSERT {ORA}.{ORA_DB}.trino_write", write(ORA, ORA_DB))

    print("\n| check | result | evidence |\n|---|---|---|")
    for n, r, e in c.rows:
        print(f"| {n} | {r} | {e} |")
    return 0 if all(r == "PASS" for _, r, _ in c.rows) and all(vis) and all(reads) and fed else 1


if __name__ == "__main__":
    sys.exit(main())
