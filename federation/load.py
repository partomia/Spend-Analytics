"""Load the federation demo tables through Trino (INSERT ... SELECT, streamed: nothing staged on disk).

    .venv/bin/python federation/load.py ddl [--drop]              # create the two tables natively
    .venv/bin/python federation/load.py test                      # 1,000,000 rows into each, then emptied
    .venv/bin/python federation/load.py load mysql [--max-rows N] # month by month, newest first
    .venv/bin/python federation/load.py load oracle [--max-rows N]
    .venv/bin/python federation/load.py replicate --copies K      # MySQL: copy_no 1..K inside MySQL
    .venv/bin/python federation/load.py sizes

MySQL fed_demo.cbs_txn <- iceberg rsingh_spend_anl_silver.spend_event (primary key event_id, copy_no).
Oracle FED_DEMO.SWITCH_SETTLEMENT <- iceberg rsingh_spend_anl_subl_silver.settlement_line (key stl_line_id).
The Iceberg tables are only read. Every chunk is followed by a disk check: a load stops as soon as
the EC2 root disk has less than MIN_FREE of its size free.
"""

from __future__ import annotations

import argparse
import sys
import time
from datetime import date

import ec2
from trino_smoke import ICE, MY, MY_DB, ORA, ORA_DB, connect

MIN_FREE = 0.15
DATA_DIR = "/var/lib/docker/volumes/mysql-data/_data"

MYSQL_DDL = f"""CREATE TABLE IF NOT EXISTS {MY_DB}.cbs_txn (
  event_id VARCHAR(16) NOT NULL, copy_no INT NOT NULL DEFAULT 0, cif VARCHAR(12), account_id VARCHAR(16),
  txn_ts DATETIME(6), txn_date DATE, amount DECIMAL(18,2), channel VARCHAR(12), merchant_key VARCHAR(48),
  payee_vpa VARCHAR(40), card_type VARCHAR(8), PRIMARY KEY (event_id, copy_no)
) ENGINE=InnoDB;"""
# secondary indexes are built after a load: maintaining them row by row ran at 2,536 rows/s
# (txn_date, channel, amount) plus the primary key InnoDB appends covers the demo's date queries: without
# amount, a week's aggregate made one random primary-key read per row and took 380 s
MYSQL_INDEXES = (f"ALTER TABLE {MY_DB}.cbs_txn ADD KEY ix_cbs_date_channel (txn_date, channel, amount), "
                 "ADD KEY ix_cbs_cif (cif), ALGORITHM=INPLACE, LOCK=NONE;")
ORACLE_DDL = """CREATE TABLE switch_settlement (
  stl_line_id VARCHAR2(32) NOT NULL, stl_file VARCHAR2(16), ext_ref VARCHAR2(32), amount NUMBER(18,2),
  settle_date DATE, txn_date DATE, cycle NUMBER(4), batch_id VARCHAR2(32), network VARCHAR2(12),
  channel VARCHAR2(16));"""
# the primary key too is built after the load: random-order key inserts fell to 5,697 rows/s once the
# index outgrew memory on this I/O-bound host
ORACLE_INDEXES = """ALTER TABLE switch_settlement ADD CONSTRAINT pk_switch_settlement PRIMARY KEY (stl_line_id);
CREATE INDEX ix_stl_ext_ref ON switch_settlement (ext_ref);
CREATE INDEX ix_stl_date_channel ON switch_settlement (settle_date, channel);"""
# demo container only: a bigger buffer pool, and no fsync per commit while loading (restored by untune)
MYSQL_TUNE = ("SET GLOBAL innodb_buffer_pool_size = 1610612736; SET GLOBAL innodb_flush_log_at_trx_commit = 2; "
              "SET GLOBAL sync_binlog = 0; SET GLOBAL innodb_redo_log_capacity = 2147483648;")
MYSQL_UNTUNE = ("SET GLOBAL innodb_flush_log_at_trx_commit = 1; SET GLOBAL sync_binlog = 1; "
                "PURGE BINARY LOGS BEFORE NOW();")

SPEC = {
    "mysql": {"target": f"{MY}.{MY_DB}.cbs_txn", "source": f"{ICE}.rsingh_spend_anl_silver.spend_event",
              "date": "txn_date",
              "cols": "event_id, copy_no, cif, account_id, txn_ts, txn_date, amount, channel, merchant_key, "
                      "payee_vpa, card_type",
              "select": "event_id, 0, cif, account_id, CAST(txn_ts AS timestamp(6)), txn_date, "
                        "CAST(amount AS decimal(18,2)), channel, merchant_key, payee_vpa, card_type"},
    "oracle": {"target": f"{ORA}.{ORA_DB}.switch_settlement",
               "source": f"{ICE}.rsingh_spend_anl_subl_silver.settlement_line", "date": "settle_date",
               "cols": "stl_line_id, stl_file, ext_ref, amount, settle_date, txn_date, cycle, batch_id, network, "
                       "channel",
               "select": "stl_line_id, stl_file, ext_ref, amount, settle_date, txn_date, cycle, batch_id, "
                         "network, channel"},
}


def session(cur) -> None:
    """Direct writes (no temporary table, which needs LOCK on Oracle: ORA-41900); that is incompatible
    with the cluster's query retries, so they are off for this session."""
    for s in ("SET SESSION retry_policy = 'NONE'", f"SET SESSION {ORA}.non_transactional_insert = true",
              f"SET SESSION {MY}.non_transactional_insert = true"):
        cur.execute(s)
        cur.fetchall()


def q(cur, sql):
    t = time.time()
    cur.execute(sql)
    return cur.fetchall(), time.time() - t


def disk() -> dict:
    out = ec2.ssh("df -B1 --output=size,avail / | tail -1").stdout.split()
    size, avail = int(out[0]), int(out[1])
    return {"size": size, "avail": avail, "free": avail / size}


def df_h() -> str:
    return ec2.ssh("df -h / | tail -1").stdout.strip()


def table_bytes(db: str) -> int:
    if db == "mysql":
        p = ec2.ssh(f"sudo du -b {DATA_DIR}/{MY_DB}/cbs_txn.ibd")
        return int(p.stdout.split()[0]) if p.returncode == 0 else 0
    p = ec2.sqlplus("SET HEADING OFF FEEDBACK OFF\nSELECT NVL(SUM(bytes), 0) FROM user_segments WHERE segment_name = "
                    "'SWITCH_SETTLEMENT' OR segment_name IN (SELECT index_name FROM user_indexes WHERE table_name = "
                    "'SWITCH_SETTLEMENT');", ec2.env("FED_ORACLE_APP_USER"), ec2.env("FED_ORACLE_APP_PASSWORD"))
    return int(p.stdout.split()[-1])


def rows(cur, db: str) -> int:
    return q(cur, f"SELECT count(*) FROM {SPEC[db]['target']}")[0][0][0]


def ddl(drop: bool) -> int:
    if drop:
        ec2.show(ec2.mysql(f"DROP TABLE IF EXISTS {MY_DB}.cbs_txn;"))
        ec2.show(ec2.sqlplus("DROP TABLE switch_settlement PURGE;", ec2.env("FED_ORACLE_APP_USER"),
                             ec2.env("FED_ORACLE_APP_PASSWORD")))
    rc = ec2.show(ec2.mysql(MYSQL_DDL))
    p = ec2.sqlplus(ORACLE_DDL, ec2.env("FED_ORACLE_APP_USER"), ec2.env("FED_ORACLE_APP_PASSWORD"))
    if "ORA-00955" in p.stdout:                        # already exists
        print("SWITCH_SETTLEMENT exists")
        return rc
    return rc or ec2.show(p)


def empty(db: str) -> None:
    if db == "mysql":
        ec2.mysql(f"TRUNCATE TABLE {MY_DB}.cbs_txn;")
    else:
        ec2.sqlplus("TRUNCATE TABLE switch_settlement DROP STORAGE;", ec2.env("FED_ORACLE_APP_USER"),
                    ec2.env("FED_ORACLE_APP_PASSWORD"))


def tune(on: bool) -> int:
    return ec2.show(ec2.mysql(MYSQL_TUNE if on else MYSQL_UNTUNE))


def index(db: str) -> float:
    t = time.time()
    p = (ec2.mysql(MYSQL_INDEXES, timeout=7200) if db == "mysql" else
         ec2.sqlplus(ORACLE_INDEXES, ec2.env("FED_ORACLE_APP_USER"), ec2.env("FED_ORACLE_APP_PASSWORD"), 7200))
    if p.returncode:
        ec2.show(p)
        raise RuntimeError(f"{db}: index build failed")
    return time.time() - t


def test(n: int = 1_000_000) -> int:
    """n rows into each fresh table, the secondary indexes built after; then the tables are recreated."""
    ddl(drop=True)
    tune(True)
    cur = connect().cursor()
    session(cur)
    for db, s in SPEC.items():
        _, secs = q(cur, f"INSERT INTO {s['target']} ({s['cols']}) SELECT {s['select']} FROM {s['source']} "
                         f"ORDER BY {s['date']} DESC LIMIT {n}")
        isecs = index(db)
        got, b = rows(cur, db), table_bytes(db)
        src = q(cur, f"SELECT count(*) FROM {s['source']}")[0][0][0]
        bpr, rate = b / got, got / (secs + isecs)
        print(f"{db}: {got:,} rows inserted in {secs:.1f} s ({got / secs:,.0f} rows/s), indexes {isecs:.1f} s: "
              f"{rate:,.0f} rows/s overall; {b / 1e6:.1f} MB on disk = {bpr:.0f} bytes/row")
        print(f"  full table {src:,} rows: {src / rate / 60:.0f} min, {src * bpr / 1e9:.1f} GB; "
              f"2,000,000,000 rows: {2e9 / rate / 3600:.1f} h, {2e9 * bpr / 1e9:.0f} GB"
              + (f"; within 10 GB: {int(10e9 / bpr):,} rows" if db == "oracle" else ""), flush=True)
    tune(False)
    ddl(drop=True)
    d = disk()
    print(f"disk: {d['avail'] / 1e9:.1f} GB free of {d['size'] / 1e9:.1f} GB ({d['free']:.0%})")
    return 0


def months(cur, s) -> list[date]:
    r, _ = q(cur, f"SELECT DISTINCT date_trunc('month', {s['date']}) FROM {s['source']} ORDER BY 1 DESC")
    return [x[0] for x in r]


def month_chunks(cur, s) -> list[tuple[str, str]]:
    out = []
    for m in months(cur, s):
        nxt = date(m.year + (m.month == 12), m.month % 12 + 1, 1)
        out.append((f"{m:%Y-%m}", f"{s['date']} >= DATE '{m}' AND {s['date']} < DATE '{nxt}'"))
    return out


def key_chunks(cur, s, key: str, target_rows: int = 900_000) -> list[tuple[str, str]]:
    """Ascending ranges of key, packed from its 3-character prefixes: each chunk lands at the end of
    InnoDB's clustered index, so its working set stays in the buffer pool (month chunks insert at random
    key positions, and fell to 5,065 rows/s once the table outgrew memory)."""
    r, _ = q(cur, f"SELECT substr({key}, 1, 3), count(*) FROM {s['source']} GROUP BY 1 ORDER BY 1")
    bins, cur_bin, n = [], [], 0
    for p, c in r:
        if cur_bin and n + c > target_rows:
            bins.append(cur_bin)
            cur_bin, n = [], 0
        cur_bin.append(p)
        n += c
    bins.append(cur_bin)
    out = []
    for i, b in enumerate(bins):
        hi = bins[i + 1][0] if i + 1 < len(bins) else None
        out.append((f"{b[0]}..{b[-1]}", f"{key} >= '{b[0]}'" + (f" AND {key} < '{hi}'" if hi else "")))
    return out


def topup(cur, s, label: str, where: str) -> int:
    """MySQL key chunk: per txn_date, Iceberg against MySQL; a date MySQL lacks is inserted, a date it
    holds in part is deleted and reinserted. Returns the rows inserted."""
    src = dict(q(cur, f"SELECT CAST(txn_date AS varchar), count(*) FROM {s['source']} WHERE {where} GROUP BY 1")[0])
    p = ec2.mysql(f"SELECT txn_date, COUNT(*) FROM {MY_DB}.cbs_txn WHERE {where} GROUP BY 1;")
    have = {ln.split("\t")[0]: int(ln.split("\t")[1]) for ln in p.stdout.splitlines()[1:]}
    bad = sorted(d for d in src if have.get(d, 0) != src[d])
    extra = sorted(d for d in have if d not in src)
    if extra:
        print(f"mysql: {label} has dates not in the source: {extra[:5]}", flush=True)
    part = [d for d in bad if have.get(d)]
    if part:
        dates = ", ".join(f"'{d}'" for d in part)
        ec2.mysql(f"DELETE FROM {MY_DB}.cbs_txn WHERE {where} AND txn_date IN ({dates});", timeout=3600)
    if not bad:
        return 0
    dates = ", ".join(f"DATE '{d}'" for d in bad)
    _, secs = q(cur, f"INSERT INTO {s['target']} ({s['cols']}) SELECT {s['select']} FROM {s['source']} "
                     f"WHERE {where} AND txn_date IN ({dates})")
    n = sum(src[d] for d in bad)
    print(f"mysql: {label} topped up {n:,} rows on {len(bad)} date(s) ({bad[0]}..{bad[-1]}; {len(part)} partial) "
          f"in {secs:.0f} s", flush=True)
    return n


def load(db: str, max_rows: int | None, by_key: bool = False) -> int:
    s, cur = SPEC[db], connect().cursor()
    session(cur)
    if db == "mysql":
        tune(True)
    d0, t0, loaded = disk(), time.time(), rows(cur, db)
    print(f"{db}: before {df_h()}; {loaded:,} rows already", flush=True)
    chunks = key_chunks(cur, s, s["cols"].split(",")[0]) if by_key else month_chunks(cur, s)
    for label, where in chunks:
        n = q(cur, f"SELECT count(*) FROM {s['source']} WHERE {where}")[0][0][0]
        if max_rows is not None and loaded + n > max_rows:
            print(f"{db}: {label} ({n:,} rows) would pass --max-rows {max_rows:,}; stopping", flush=True)
            break
        if by_key and db == "mysql":
            # natively: Trino does not push a varchar range down to MySQL, and would read the whole table
            have = int(ec2.mysql(f"SELECT COUNT(*) FROM {MY_DB}.cbs_txn WHERE {where};").stdout.split()[-1])
            if have == n:
                print(f"{db}: {label} already loaded, skipped", flush=True)
                continue
            if have:
                # the source gained days since this chunk was loaded (the nightly run appends), or an insert
                # was interrupted: load only the dates whose counts differ
                n = topup(cur, s, label, where)
                loaded += n
                continue
        elif q(cur, f"SELECT count(*) FROM {s['target']} WHERE {where}")[0][0][0]:
            print(f"{db}: {label} already loaded, skipped", flush=True)
            continue
        _, secs = q(cur, f"INSERT INTO {s['target']} ({s['cols']}) SELECT {s['select']} FROM {s['source']} "
                         f"WHERE {where}")
        loaded += n
        d = disk()
        print(f"{db}: {label} {n:,} rows in {secs:.0f} s ({n / secs:,.0f} rows/s); total {loaded:,}; "
              f"disk free {d['avail'] / 1e9:.1f} GB ({d['free']:.0%})", flush=True)
        if d["free"] < MIN_FREE:
            print(f"{db}: free disk below {MIN_FREE:.0%}: stopped", flush=True)
            break
    print(f"{db}: insert done in {(time.time() - t0) / 60:.1f} min; building the secondary indexes", flush=True)
    print(f"{db}: indexes built in {index(db) / 60:.1f} min", flush=True)
    if db == "mysql":
        tune(False)
    secs, b = time.time() - t0, table_bytes(db)
    total = rows(cur, db)
    print(f"{db}: done, {total:,} rows, {b / 1e9:.2f} GB ({b / max(total, 1):.0f} bytes/row), {secs / 60:.1f} min; "
          f"after {df_h()} (used {(d0['avail'] - disk()['avail']) / 1e9:.1f} GB)", flush=True)
    return 0


def replicate(copies: int) -> int:
    """copy_no 1..copies of the copy_no = 0 base, inside MySQL, one copy per statement."""
    cols = SPEC["mysql"]["cols"].replace("copy_no, ", "")
    d0 = disk()
    print(f"replicate: before {df_h()}", flush=True)
    for k in range(1, copies + 1):
        t = time.time()
        p = ec2.mysql(f"SET SESSION unique_checks = 0; INSERT IGNORE INTO {MY_DB}.cbs_txn (copy_no, {cols}) "
                      f"SELECT {k}, {cols} FROM {MY_DB}.cbs_txn WHERE copy_no = 0; SELECT ROW_COUNT();",
                      timeout=7200)
        if p.returncode:
            return ec2.show(p)
        d = disk()
        print(f"replicate: copy {k} {p.stdout.split()[-1]} rows in {time.time() - t:.0f} s; disk free "
              f"{d['avail'] / 1e9:.1f} GB ({d['free']:.0%})", flush=True)
        if d["free"] < MIN_FREE:
            print(f"replicate: free disk below {MIN_FREE:.0%}: stopped", flush=True)
            break
    print(f"replicate: after {df_h()} (used {(d0['avail'] - disk()['avail']) / 1e9:.1f} GB)")
    return 0


def sizes() -> int:
    cur = connect().cursor()
    for db in SPEC:
        n, b = rows(cur, db), table_bytes(db)
        print(f"{SPEC[db]['target']}: {n:,} rows, {b / 1e9:.2f} GB ({b / max(n, 1):.0f} bytes/row)")
    print(df_h())
    return 0


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("ddl").add_argument("--drop", action="store_true")
    sub.add_parser("test")
    lp = sub.add_parser("load")
    lp.add_argument("db", choices=list(SPEC))
    lp.add_argument("--max-rows", type=int)
    lp.add_argument("--by-key", action="store_true", help="ascending primary-key ranges instead of months")
    sub.add_parser("replicate").add_argument("--copies", type=int, required=True)
    sub.add_parser("sizes")
    a = p.parse_args(argv)
    if a.cmd == "ddl":
        return ddl(a.drop)
    if a.cmd == "test":
        return test()
    if a.cmd == "load":
        return load(a.db, a.max_rows, a.by_key)
    if a.cmd == "replicate":
        return replicate(a.copies)
    return sizes()


if __name__ == "__main__":
    sys.exit(main())
