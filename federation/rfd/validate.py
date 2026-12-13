"""Validate RFD Phase 1 (the data) and Phase 2 (UC2, UC3 results), and capture the evidence for the deck.

    .venv/bin/python federation/rfd/validate.py p1         # Phase 1 checks
    .venv/bin/python federation/rfd/validate.py p2         # Phase 2 checks (needs logs/rows_*.csv from `run_uc2_uc3.py bench`)
    .venv/bin/python federation/rfd/validate.py evidence   # DESCRIBE / SHOW CREATE / stats / EXPLAIN from each engine

Every check prints PASS or FAIL with expected and actual values, and the run writes
federation/rfd/evidence/validation_<phase>.md (and .json). The Phase 2 checks recompute UC2 and UC3
independently from the 32.5M-row source (iceberg silver.spend_event, x32) with the source customer and
category tables and a separate zone mapping, so they test both the 1B-row table and the queries.
Card numbers are checked, never printed. S3 bucket names are masked in the evidence files.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import re
import sys
import time
from collections import defaultdict
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE))
import ec2  # noqa: E402
import phase1_sources as p1s  # noqa: E402
from phase1_spend import ZONES  # noqa: E402
from run_uc2_uc3 import FED, IMPALA_HOST, HIVE_HOST, hs2, statements, trino, trino_info  # noqa: E402

EVID = HERE / "evidence"
LOGS = HERE / "logs"
SRC = "iceberg.rsingh_spend_anl_silver.spend_event"
COPIES = 32
REL = 1e-9                       # relative tolerance for double sums (engines add in different orders)


class Report:
    def __init__(self, phase: str):
        self.phase, self.rows = phase, []

    def check(self, cid: str, name: str, expected, actual, ok: bool | None = None, note: str = ""):
        ok = (expected == actual) if ok is None else ok
        self.rows.append({"id": cid, "check": name, "expected": str(expected), "actual": str(actual),
                          "result": "PASS" if ok else "FAIL", "note": note})
        print(f"{'PASS' if ok else 'FAIL'} {cid} {name}: expected {expected}, actual {actual}"
              + (f" ({note})" if note else ""), flush=True)
        return ok

    def save(self):
        EVID.mkdir(exist_ok=True)
        (EVID / f"validation_{self.phase}.json").write_text(json.dumps(self.rows, indent=1))
        n_fail = sum(r["result"] == "FAIL" for r in self.rows)
        md = [f"# Validation, {self.phase} ({datetime.now():%Y-%m-%d %H:%M} IST)", "",
              f"{len(self.rows)} checks, {len(self.rows) - n_fail} PASS, {n_fail} FAIL.", "",
              "| ID | Check | Expected | Actual | Result | Note |", "|---|---|---|---|---|---|"]
        md += [f"| {r['id']} | {r['check']} | {r['expected']} | {r['actual']} | {r['result']} | {r['note']} |"
               for r in self.rows]
        (EVID / f"validation_{self.phase}.md").write_text("\n".join(md) + "\n")
        print(f"\n{len(self.rows)} checks, {n_fail} failed; wrote {EVID.relative_to(HERE.parents[1])}/validation_{self.phase}.md")
        return 1 if n_fail else 0


def q(cur, sql):
    cur.execute(sql)
    return cur.fetchall()


def close(a, b, rel=REL) -> bool:
    a, b = float(a), float(b)
    return math.isclose(a, b, rel_tol=rel, abs_tol=1e-6)


def zone_case(col: str) -> str:
    """The zone mapping, written again from ZONES (the validation does not read the 1B table's zone column)."""
    return "CASE " + " ".join(f"WHEN {col} IN ({', '.join(repr(s) for s in st)}) THEN '{z}'"
                              for z, st in ZONES.items()) + " ELSE 'Other' END"


def mysql_app(sql: str):
    c = ec2.env("FED_MYSQL_CONTAINER")
    cmd = ("IFS= read -r MYSQL_PWD; export MYSQL_PWD; sudo --preserve-env=MYSQL_PWD docker exec -i -e MYSQL_PWD "
           f"{c} mysql -u{ec2.env('FED_MYSQL_APP_USER')} --batch -N {ec2.env('FED_MYSQL_DB')}")
    return ec2.ssh(cmd, ec2.env("FED_MYSQL_APP_PASSWORD") + "\n" + sql, timeout=900)


def sqlplus_app(sql: str):
    return ec2.sqlplus("SET HEADING OFF FEEDBACK OFF PAGESIZE 0\n" + sql, ec2.env("FED_ORACLE_APP_USER"),
                       ec2.env("FED_ORACLE_APP_PASSWORD"))


def lines(p) -> list[str]:
    return [x.strip() for x in p.stdout.splitlines() if x.strip()]


# ================================================================ Phase 1

def phase1() -> int:
    R, cur = Report("phase1"), trino().cursor()
    H, I = f"hive.{FED}.spend_event_1b", f"iceberg.{FED}.spend_event_1b_ice"

    # ---- Source A, Hive Parquet
    src_n, src_amt, src_ids = q(cur, f"SELECT count(*), sum(amount), count(DISTINCT event_id) FROM {SRC}")[0]
    R.check("A1", "source event_id is unique", src_n, src_ids)
    bad = q(cur, f"SELECT count_if(regexp_like(event_id, '-[0-9]+$')) FROM {SRC}")[0][0]
    R.check("A2", "no source event_id ends in -<digits> (so event_id||'-'||copy_no cannot collide)", 0, bad)
    n, amt = q(cur, f"SELECT count(*), sum(amount) FROM {H}")[0]
    R.check("A3", "hive rows = 32 x source rows", COPIES * src_n, n)
    R.check("A4", "hive sum(amount) = 32 x source", round(COPIES * src_amt, 2), round(amt, 2), close(amt, COPIES * src_amt))
    per_copy = q(cur, f"SELECT copy_no, count(*) FROM {H} GROUP BY 1 ORDER BY 1")
    R.check("A5", "32 copies (0..31), each with exactly the source row count",
            f"32 x {src_n:,}", f"{len(per_copy)} copies, counts {sorted({c for _, c in per_copy})}",
            [c for c, _ in per_copy] == list(range(32)) and {c for _, c in per_copy} == {src_n})
    badid = q(cur, f"SELECT count_if(event_id <> regexp_replace(event_id, '-[0-9]+$', '') || '-' || CAST(copy_no AS varchar)) FROM {H}")[0][0]
    R.check("A6", "every event_id ends in -<its copy_no>", 0, badid)
    one = q(cur, f"SELECT count(*), count(DISTINCT event_id) FROM {H} WHERE copy_no = 7")[0]
    R.check("A7", "event_id unique within a copy (copy 7)", one[0], one[1])
    srcm = {m: (c, a) for m, c, a in q(cur, f"SELECT format_datetime(CAST(txn_date AS timestamp), 'yyyy-MM'), count(*), sum(amount) FROM {SRC} GROUP BY 1")}
    hm = {m: (c, a) for m, c, a in q(cur, f"SELECT txn_month, count(*), sum(amount) FROM {H} GROUP BY 1")}
    okm = set(srcm) == set(hm) and all(hm[m][0] == COPIES * srcm[m][0] and close(hm[m][1], COPIES * srcm[m][1]) for m in srcm)
    R.check("A8", "per month: rows and amount = 32 x source, all months", f"{len(srcm)} months", f"{len(hm)} months match" if okm else "mismatch", okm)
    wrong_month = q(cur, f"SELECT count_if(txn_month <> format_datetime(CAST(txn_date AS timestamp), 'yyyy-MM')) FROM {H}")[0][0]
    R.check("A9", "txn_month partition matches txn_date on every row", 0, wrong_month)
    # category and zone: copy 0 against a fresh join of the source (by event_id)
    mism = q(cur, f"""SELECT count(*), count_if(h.category IS DISTINCT FROM COALESCE(m.category, 'UNMAPPED')),
                             count_if(h.zone IS DISTINCT FROM {zone_case('e.event_state')}),
                             count_if(h.amount <> e.amount OR h.cif <> e.cif OR h.txn_date <> e.txn_date
                                      OR h.channel IS DISTINCT FROM e.channel OR h.event_state IS DISTINCT FROM e.event_state)
                      FROM {H} h JOIN {SRC} e ON h.event_id = e.event_id || '-0'
                      LEFT JOIN iceberg.rsingh_spend_anl_ref.merchant_category_map m ON m.merchant_key = e.merchant_key
                      WHERE h.copy_no = 0""")[0]
    R.check("A10", "copy 0 joins 1:1 to the source on event_id", src_n, mism[0])
    R.check("A11", "category = the map's category (UNMAPPED when none), copy 0", 0, mism[1])
    R.check("A12", "zone = the state's zone, copy 0", 0, mism[2])
    R.check("A13", "amount, cif, date, channel, state equal the source, copy 0", 0, mism[3])
    dist = q(cur, f"SELECT count(*) FROM (SELECT category, zone, count(DISTINCT cnt) d FROM (SELECT category, zone, copy_no, count(*) cnt FROM {H} GROUP BY 1, 2, 3) GROUP BY 1, 2) WHERE d > 1")[0][0]
    R.check("A14", "every copy has the same category x zone counts", 0, dist)
    other = q(cur, f"SELECT count_if(zone = 'Other'), count_if(zone = 'North-East'), count(DISTINCT zone) FROM {H}")[0]
    R.check("A15", "no unmapped state (zone 'Other')", 0, other[0], note=f"{other[2]} zones present; North-East rows: {other[1]} (no North-East state in the data)")
    parts = q(cur, f'SELECT count(*) FROM hive.{FED}."spend_event_1b$partitions"')[0][0]
    R.check("A16", "hive partitions (txn_month)", len(srcm), parts)
    files, size = q(cur, f'SELECT count(*), sum(sz) FROM (SELECT "$path", max("$file_size") sz FROM {H} GROUP BY 1)')[0]
    R.check("A17", "hive files / bytes on S3", "Parquet files", f"{files} files, {size / 1e9:.2f} GB", True)

    # ---- Iceberg copy
    im = {m: (c, a) for m, c, a in q(cur, f"SELECT txn_month, count(*), sum(amount) FROM {I} GROUP BY 1")}
    oki = set(im) == set(hm) and all(im[m][0] == hm[m][0] and close(im[m][1], hm[m][1]) for m in hm)
    R.check("B1", "iceberg = hive per month (rows and amount)", f"{len(hm)} months", f"{len(im)} months match" if oki else "mismatch", oki)
    snap = q(cur, f'SELECT summary[\'total-records\'], summary[\'total-data-files\'], summary[\'total-files-size\'] FROM iceberg.{FED}."spend_event_1b_ice$snapshots" ORDER BY committed_at DESC LIMIT 1')[0]
    R.check("B2", "iceberg snapshot total-records", f"{n:,}", f"{int(snap[0]):,}", int(snap[0]) == n,
            note=f"{snap[1]} data files, {int(snap[2]) / 1e9:.2f} GB")
    ids = q(cur, f"SELECT count(*) FROM (SELECT copy_no FROM {I} GROUP BY 1)")[0][0]
    R.check("B3", "iceberg has all 32 copies", 32, ids)
    ex = q(cur, f"""SELECT count(*) FROM (SELECT event_id, amount, category, zone FROM {H} WHERE copy_no = 31 AND txn_month = '2026-12'
                     EXCEPT SELECT event_id, amount, category, zone FROM {I} WHERE copy_no = 31 AND txn_month = '2026-12')""")[0][0]
    R.check("B4", "row-level: hive EXCEPT iceberg is empty (copy 31, 2026-12)", 0, ex)

    # ---- readable by the direct engines
    for name, host in (("Hive VW", HIVE_HOST), ("Impala VW", IMPALA_HOST)):
        try:
            c = hs2(host).cursor()
            if name == "Impala VW":
                c.execute(f"INVALIDATE METADATA {FED}.spend_event_1b_ice")
            c.execute(f"SELECT count(*) FROM {FED}.spend_event_1b")
            v = c.fetchall()[0][0]
            R.check("C1" if name == "Hive VW" else "C2", f"{name} reads spend_event_1b", f"{n:,}", f"{v:,}", v == n)
            c.execute(f"SELECT count(*) FROM {FED}.spend_event_1b_ice")
            v = c.fetchall()[0][0]
            R.check("C3" if name == "Hive VW" else "C4", f"{name} reads spend_event_1b_ice (Iceberg)", f"{n:,}", f"{v:,}", v == n)
        except Exception as e:
            R.check("C1" if name == "Hive VW" else "C2", f"{name} reads the 1B tables", "readable", f"{type(e).__name__}: {str(e)[:160]}", False)

    # ---- Source B, Oracle customer master: every row regenerated and compared
    cust = p1s.customers()
    expect = {c["cif"]: p1s.profile(c) for c in cust}
    cols = p1s.COLS
    got = {}
    for r in q(cur, f"SELECT {', '.join(cols)} FROM oracle.fed_demo.customer_profile_p1"):
        d = dict(zip(cols, r))
        d["city_tier"] = int(d["city_tier"]) if d["city_tier"] is not None else None
        d["onboarded_on"] = d["onboarded_on"].date().isoformat() if isinstance(d["onboarded_on"], datetime) else (
            d["onboarded_on"].isoformat() if isinstance(d["onboarded_on"], date) else "")
        got[d["cif"]] = d
    R.check("D1", "Oracle rows = silver.customer rows", len(expect), len(got))
    diff = sum(1 for k, v in expect.items() if got.get(k) != {**v, "city_tier": int(v["city_tier"]) if v["city_tier"] is not None else None})
    R.check("D2", "every Oracle row equals the deterministic generator's row (all 14 columns)", 0, diff)
    cards = [v["credit_card"] for v in got.values()]
    R.check("D3", "credit_card: 16 digits on test BIN 400000xx", len(cards), sum(bool(re.fullmatch(r"400000\d{10}", c)) for c in cards))
    R.check("D4", "credit_card passes Luhn", len(cards), sum(p1s.luhn_ok(c) for c in cards))
    R.check("D5", "email on example.com", len(got), sum(v["email"].endswith("@example.com") for v in got.values()))
    nri_in = sum(v["segment"] == "NRI" and v["country_of_residence"] == "IN" for v in got.values())
    non_nri_out = sum(v["segment"] != "NRI" and v["country_of_residence"] != "IN" for v in got.values())
    us = sum(v["country_of_residence"] == "US" for v in got.values())
    R.check("D6", "country: IN unless NRI; NRI never IN", "0 / 0", f"{non_nri_out} / {nri_in}", nri_in == 0 and non_nri_out == 0, note=f"US rows: {us:,}")
    nat = lines(sqlplus_app("SELECT COUNT(*) || ' ' || COUNT(DISTINCT cif) FROM customer_profile_p1;\n"
                            "SELECT constraint_type || ':' || constraint_name FROM user_constraints WHERE table_name = 'CUSTOMER_PROFILE_P1' AND constraint_type = 'P';\n"
                            "SELECT ROUND(SUM(bytes)/1e6, 1) FROM user_segments WHERE segment_name IN ('CUSTOMER_PROFILE_P1','PK_CUSTOMER_PROFILE_P1','IX_CP1_COUNTRY');"))
    R.check("D7", "native (as FED_DEMO): rows and distinct cif; primary key", f"{len(expect)} {len(expect)}; P:PK_CUSTOMER_PROFILE_P1",
            "; ".join(nat[:2]), nat[:2] == [f"{len(expect)} {len(expect)}", "P:PK_CUSTOMER_PROFILE_P1"], note=f"{nat[2] if len(nat) > 2 else '?'} MB with indexes")
    gb = lines(ec2.sqlplus("SET HEADING OFF FEEDBACK OFF PAGESIZE 0\nSELECT ROUND(SUM(bytes)/1e9, 2) FROM dba_segments WHERE owner NOT IN (SELECT username FROM dba_users WHERE oracle_maintained = 'Y');"))
    R.check("D8", "Oracle user data under 11.5 GB", "< 11.5 GB", f"{gb[-1]} GB", float(gb[-1]) < 11.5)

    # ---- Source C, MySQL CRM interactions: every row regenerated and compared
    start, end = q(cur, f"SELECT min(txn_date), max(txn_date) FROM {SRC}")[0]
    gen = p1s.interactions(sorted(c["cif"] for c in cust), start, end)
    rows = q(cur, "SELECT interaction_id, cif, ts, channel, topic, note, resolved FROM mysql.fed_demo.crm_interactions")
    gotc = {r[0]: (r[0], r[1], r[2].strftime("%Y-%m-%d %H:%M:%S"), r[3], r[4], r[5], int(r[6])) for r in rows}
    R.check("E1", "MySQL rows", len(gen), len(gotc))
    R.check("E2", "every MySQL row equals the seeded generator's row (all 7 columns)", 0, sum(1 for g in gen if gotc.get(g[0]) != g))
    orphan = q(cur, "SELECT count(*) FROM mysql.fed_demo.crm_interactions i LEFT JOIN oracle.fed_demo.customer_profile_p1 p ON p.cif = i.cif WHERE p.cif IS NULL")[0][0]
    R.check("E3", "every interaction's cif exists in the Oracle customer master (federated anti-join)", 0, orphan)
    dom = q(cur, "SELECT count(DISTINCT channel), count(DISTINCT topic), count_if(resolved = 0), min(ts), max(ts) FROM mysql.fed_demo.crm_interactions")[0]
    R.check("E4", "4 channels, 5 topics, ts within the spend range", f"4, 5, {start}..{end}", f"{dom[0]}, {dom[1]}, {dom[3]:%Y-%m-%d}..{dom[4]:%Y-%m-%d}",
            dom[0] == 4 and dom[1] == 5 and dom[3].date() >= start and dom[4].date() <= end, note=f"{dom[2]:,} unresolved")
    idx = lines(mysql_app("SELECT GROUP_CONCAT(DISTINCT index_name ORDER BY index_name) FROM information_schema.statistics "
                          "WHERE table_schema = DATABASE() AND table_name = 'crm_interactions';\n"
                          "SELECT COUNT(*), COUNT(DISTINCT interaction_id) FROM crm_interactions;"))
    R.check("E5", "native (as fed_demo): indexes on cif and ts, primary key; rows unique", "PRIMARY,ix_crm_cif,ix_crm_ts; 300000 300000",
            "; ".join(idx).replace("\t", " "),   # compare as a set: MySQL's collation decides the order
            len(idx) == 2 and set(idx[0].split(",")) == {"PRIMARY", "ix_crm_cif", "ix_crm_ts"} and idx[1] == "300000\t300000")
    sz = ec2.ssh(f"sudo docker exec {ec2.env('FED_MYSQL_CONTAINER')} stat -c %s /var/lib/mysql/fed_demo/crm_interactions.ibd").stdout.strip()
    R.check("E6", "crm_interactions under 1 GB on disk", "< 1 GB", f"{int(sz) / 1e6:.1f} MB", int(sz) < 1e9)
    df = ec2.ssh("df -B1 --output=size,avail / | tail -1").stdout.split()
    R.check("E7", "EC2 root disk above the 15% free floor", ">= 15% free", f"{int(df[1]) / int(df[0]):.1%} free ({int(df[1]) / 1e9:.1f} GB)", int(df[1]) / int(df[0]) >= 0.15)
    return R.save()


# ================================================================ Phase 2

def read_csv(name: str) -> tuple[list[str], list[list[str]]]:
    with open(LOGS / f"rows_{name}.csv") as f:
        r = list(csv.reader(f))
    return r[0], r[1:]


def phase2() -> int:
    R, cur = Report("phase2"), trino().cursor()
    max_d = q(cur, f"SELECT max(txn_date) FROM {SRC}")[0][0]
    lo = q(cur, f"SELECT DATE '{max_d}' - INTERVAL '90' DAY")[0][0]
    days = q(cur, f"SELECT count(DISTINCT txn_date), min(txn_date), max(txn_date) FROM {SRC} WHERE txn_date > DATE '{lo}'")[0]
    R.check("W1", "UC2 rolling window: 90 days after max(txn_date) - 90", "90 days", f"{days[0]} days, {days[1]}..{days[2]}", days[0] == 90)
    cats = "('GROCERY', 'DINING', 'TRAVEL', 'ELECTRONICS', 'APPAREL')"
    # per (cif, category) on the SOURCE, x32; zone from the state again; segment from silver.customer
    base = f"""SELECT e.cif, COALESCE(m.category, 'UNMAPPED') AS category, {COPIES} * sum(e.amount) AS spend, {COPIES} * count(*) AS txns
               FROM {SRC} e LEFT JOIN iceberg.rsingh_spend_anl_ref.merchant_category_map m ON m.merchant_key = e.merchant_key
               WHERE e.txn_date > DATE '{lo}' AND {zone_case('e.event_state')} = 'South' AND COALESCE(m.category, 'UNMAPPED') IN {cats}
               GROUP BY 1, 2"""
    seg = dict(q(cur, "SELECT cif, segment FROM iceberg.rsingh_spend_anl_silver.customer"))
    per = q(cur, base)
    cust_tot = defaultdict(float)
    for cif, _, s, _ in per:
        cust_tot[cif] += s
    tier = {c: "PLATINUM" if t >= 5_000_000 else "GOLD" if t >= 1_500_000 else "SILVER" for c, t in cust_tot.items()}
    exp = defaultdict(lambda: [set(), 0, 0.0, 0])
    for cif, cat, s, t in per:
        k = ("South", cat, seg[cif], tier[cif])
        exp[k][0].add(cif); exp[k][1] += t; exp[k][2] += s; exp[k][3] += 1
    cols, got = read_csv("uc2_two_source")
    gk = {tuple(r[:4]): r for r in got}
    R.check("U1", "UC2 two-source: row count vs independent recompute", len(exp), len(got))
    bad = 0
    for k, (cifs, t, s, n) in exp.items():
        r = gk.get(k)
        if not r or int(r[4]) != len(cifs) or int(r[5]) != t or not close(r[6], round(s, 2), 1e-9) or not close(r[7], round(s / n, 2), 1e-8):
            bad += 1
    R.check("U2", "UC2 two-source: every row (customers, txns, spend, avg) equals the recompute", 0, bad)
    # four-source: + persona (Iceberg) + open tickets (MySQL, counted natively over ssh)
    lr = q(cur, "SELECT max(run_date) FROM iceberg.rsingh_spend_anl_gold.customer_persona")[0][0]
    pu = q(cur, f"SELECT count(*), count(DISTINCT cif) FROM iceberg.rsingh_spend_anl_gold.customer_persona WHERE run_date = DATE '{lr}'")[0]
    R.check("U3", "persona: one row per customer in the latest run (no fan-out in the join)", pu[0], pu[1], note=f"run_date {lr}")
    persona = dict(q(cur, f"SELECT cif, persona_name FROM iceberg.rsingh_spend_anl_gold.customer_persona WHERE run_date = DATE '{lr}'"))
    tk = {}
    for line in lines(mysql_app(f"SELECT cif, COUNT(*) FROM crm_interactions WHERE resolved = 0 AND ts > '{lo} 00:00:00' GROUP BY cif;")):
        c, n = line.split("\t")
        tk[c] = int(n)
    exp4 = defaultdict(lambda: [0, 0.0, 0, 0])
    for cif, t in cust_tot.items():
        k = (tier[cif], seg[cif], persona.get(cif, "UNPROFILED"))
        e = exp4[k]
        e[0] += 1; e[1] += t
        if cif in tk:
            e[2] += 1; e[3] += tk[cif]
    cols4, got4 = read_csv("uc2_four_source")
    g4 = {tuple(r[:3]): r for r in got4}
    R.check("U4", "UC2 four-source: row count vs independent recompute", len(exp4), len(got4))
    bad4 = sum(1 for k, (n, s, w, o) in exp4.items()
               if not (r := g4.get(k)) or int(r[3]) != n or not close(r[4], round(s, 2), 1e-9) or int(r[5]) != w or int(r[6]) != o)
    R.check("U5", "UC2 four-source: every row (customers, spend, open tickets) equals the recompute", 0, bad4,
            note="open tickets counted natively in MySQL as fed_demo")

    # ---- UC3: independent aggregate from the source x32, then the window functions in Python
    agg = q(cur, f"""SELECT c.segment, {zone_case('e.event_state')} AS zone_name, COALESCE(m.category, 'UNMAPPED') AS category,
                            format_datetime(CAST(e.txn_date AS timestamp), 'yyyy-MM') AS txn_month,
                            {COPIES} * sum(e.amount), avg(e.amount), {COPIES} * count(*)
                     FROM {SRC} e JOIN iceberg.rsingh_spend_anl_silver.customer c ON c.cif = e.cif
                     LEFT JOIN iceberg.rsingh_spend_anl_ref.merchant_category_map m ON m.merchant_key = e.merchant_key
                     GROUP BY 1, 2, 3, 4""")
    ex3 = {tuple(r[:4]): {"total_amt": r[4], "avg_amt": r[5], "txn_cnt": r[6]} for r in agg}
    by_zm, by_szc = defaultdict(list), defaultdict(list)
    for k, v in ex3.items():
        by_zm[(k[1], k[3])].append((v["total_amt"], k))
        by_szc[(k[0], k[1], k[2])].append((k[3], k))
    for grp in by_zm.values():
        tot = sum(a for a, _ in grp)
        for a, k in grp:
            ex3[k]["rank"] = 1 + sum(1 for b, _ in grp if b > a)
            ex3[k]["zone_total"] = tot
    for grp in by_szc.values():
        grp.sort()
        for i, (_, k) in enumerate(grp):
            win = [ex3[g[1]]["total_amt"] for g in grp[max(0, i - 2): i + 1]]
            ex3[k]["mavg"] = sum(win) / len(win)
    R.check("V1", "UC3 recompute: groups = 4 segments x 5 zones x 15 categories x 21 months", 6300, len(ex3))
    for eng in ("hive", "impala", "trino_hive", "trino_iceberg"):
        try:
            cols, rows = read_csv(eng)
        except FileNotFoundError:
            R.check(f"V-{eng}", f"UC3 {eng}: result file", "logs/rows_{eng}.csv", "missing", False)
            continue
        ix = {c: i for i, c in enumerate(cols)}
        bad, worst = 0, 0.0
        for r in rows:
            k = (r[ix["segment"]], r[ix["zone_name"]], r[ix["category"]], r[ix["txn_month"]])
            e = ex3.get(k)
            ok = e is not None and int(r[ix["txn_cnt"]]) == e["txn_cnt"] and int(r[ix["rank_in_zone_month"]]) == e["rank"] \
                and all(close(r[ix[c]], e[f]) for c, f in (("total_amt", "total_amt"), ("avg_amt", "avg_amt"),
                                                            ("moving_avg_3m", "mavg"), ("zone_month_total", "zone_total")))
            if e is not None:
                worst = max(worst, abs(float(r[ix["total_amt"]]) - e["total_amt"]) / max(1.0, abs(e["total_amt"])))
            bad += not ok
        R.check(f"V-{eng}", f"UC3 {eng}: all rows (sums, avg, rank, 3-month moving avg, zone total) equal the recompute",
                f"0 of {len(ex3)} differ", f"{bad} of {len(rows)} differ", bad == 0 and len(rows) == len(ex3),
                note=f"largest relative difference in total_amt {worst:.1e}")
    # ---- performance runs: every round succeeded and results stable across rounds
    benches = sorted(LOGS.glob("phase2_bench_*.json"))
    if benches:
        runs = json.loads(benches[-1].read_text())["runs"]
        for e, rs in runs.items():
            okr = [r for r in rs if "error" not in r]
            stable = len({json.dumps(r.get("checksum", r.get("row_count")), sort_keys=True) for r in okr}) == 1
            R.check(f"R-{e}", f"{e}: all rounds succeeded with the same result", f"{len(rs)} rounds", f"{len(okr)} ok, stable={stable}",
                    len(okr) == len(rs) and stable, note=benches[-1].name)
    return R.save()


# ================================================================ evidence

def mask(s: str) -> str:
    return re.sub(r"(s3a?://)[^/'\s]+", r"\1<bucket>", s)


def write(name: str, text: str) -> None:
    EVID.mkdir(exist_ok=True)
    (EVID / name).write_text(mask(text).rstrip() + "\n")
    print(f"wrote evidence/{name} ({len(text.splitlines())} lines)", flush=True)


def table_text(cur, sql: str) -> str:
    cur.execute(sql)
    rows = cur.fetchall()
    cols = [d[0] for d in cur.description]
    if len(cols) == 1:
        return "\n".join(str(r[0]) for r in rows)
    return "\n".join([" | ".join(cols)] + [" | ".join(str(v) for v in r) for r in rows])


def impala_exec_summary(profile: str) -> str:
    """The ExecSummary table: from its header to the first line that is not an operator row."""
    out, on = [], False
    for line in profile.splitlines():
        if "ExecSummary:" in line:
            on = True
            continue
        if on:
            if line.strip() and (re.match(r"^\s*(Operator|-{10,}|[|\s-]*[A-Z]?\d+:|[|\s-]*F\d+:)", line)):
                out.append(line.rstrip())
            elif out:
                break
    return "\n".join(out) or "not found"


def evidence() -> int:
    cur = trino().cursor()
    out = []
    for t in (f"hive.{FED}.spend_event_1b", f"iceberg.{FED}.spend_event_1b_ice", "oracle.fed_demo.customer_profile_p1",
              "mysql.fed_demo.crm_interactions", f"hive.{FED}.p1_customer_dim", f"hive.{FED}.category_map", f"hive.{FED}.zone_dim"):
        out += [f"-- SHOW CREATE TABLE {t}", table_text(cur, f"SHOW CREATE TABLE {t}"), ""]
    write("trino_show_create.txt", "\n".join(out))
    out = []
    for t in (f"hive.{FED}.spend_event_1b", f"iceberg.{FED}.spend_event_1b_ice", "oracle.fed_demo.customer_profile_p1",
              "mysql.fed_demo.crm_interactions"):
        out += [f"-- DESCRIBE {t}", table_text(cur, f"DESCRIBE {t}"), "", f"-- SHOW STATS FOR {t}",
                table_text(cur, f"SHOW STATS FOR {t}"), ""]
    out += ["-- hive partitions", table_text(cur, f'SELECT txn_month FROM hive.{FED}."spend_event_1b$partitions" ORDER BY 1'), "",
            "-- iceberg partitions", table_text(cur, f'SELECT partition.txn_month, record_count, file_count, total_size FROM iceberg.{FED}."spend_event_1b_ice$partitions" ORDER BY 1'), "",
            "-- iceberg snapshots", table_text(cur, f'SELECT committed_at, snapshot_id, operation, summary[\'added-records\'] AS added, summary[\'total-records\'] AS total FROM iceberg.{FED}."spend_event_1b_ice$snapshots" ORDER BY committed_at')]
    write("trino_describe_stats.txt", "\n".join(out))
    # native DDL
    p = ec2.sqlplus("SET LONG 20000 LONGCHUNKSIZE 20000 PAGESIZE 0 LINESIZE 200 HEADING OFF FEEDBACK OFF\n"
                    "DESC FED_DEMO.CUSTOMER_PROFILE_P1\n"
                    "SELECT index_name || ' (' || LISTAGG(column_name, ', ') WITHIN GROUP (ORDER BY column_position) || ')' FROM dba_ind_columns "
                    "WHERE table_owner = 'FED_DEMO' AND table_name = 'CUSTOMER_PROFILE_P1' GROUP BY index_name;\n"
                    "SELECT 'num_rows=' || num_rows || ' blocks=' || blocks || ' last_analyzed=' || TO_CHAR(last_analyzed, 'YYYY-MM-DD HH24:MI') FROM dba_tables WHERE owner = 'FED_DEMO' AND table_name = 'CUSTOMER_PROFILE_P1';")
    write("oracle_native.txt", "-- Oracle (sqlplus in the container)\n" + p.stdout)
    p = mysql_app("SHOW CREATE TABLE crm_interactions\\G\nSHOW INDEX FROM crm_interactions;\n"
                  "SELECT table_rows, data_length, index_length FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'crm_interactions';")
    write("mysql_native.txt", "-- MySQL (mysql client in the container, as fed_demo)\n" + p.stdout)
    # direct engines: table stats and DESCRIBE
    ic = hs2(IMPALA_HOST).cursor()
    ic.execute(f"SHOW TABLE STATS {FED}.spend_event_1b")
    rows = ic.fetchall()
    cols = [d[0] for d in ic.description]
    write("impala_table_stats.txt", "-- Impala: SHOW TABLE STATS rsingh_spend_anl_fed.spend_event_1b\n" +
          "\n".join([" | ".join(cols)] + [" | ".join(str(v) for v in r) for r in rows]))
    hc = hs2(HIVE_HOST).cursor()
    hc.execute(f"DESCRIBE FORMATTED {FED}.spend_event_1b")
    write("hive_describe_formatted.txt", "-- Hive: DESCRIBE FORMATTED rsingh_spend_anl_fed.spend_event_1b\n" +
          "\n".join(" | ".join(str(v or "").strip() for v in r) for r in hc.fetchall()))
    # EXPLAIN: Trino (distributed plan and EXPLAIN ANALYZE), Impala, Hive
    uc2 = statements(HERE / "uc2_federated.sql")
    uc3 = "\n".join(l for l in (HERE / "uc3_heavy.sql").read_text().splitlines() if not l.lstrip().startswith("--")).strip().rstrip(";")
    for name, sql in uc2.items():
        write(f"trino_explain_{name}.txt", f"-- EXPLAIN (TYPE DISTRIBUTED) {name}\n" + table_text(cur, f"EXPLAIN (TYPE DISTRIBUTED) {sql}"))
        t = time.time()
        txt = table_text(cur, f"EXPLAIN ANALYZE {sql}")
        write(f"trino_explain_analyze_{name}.txt", f"-- EXPLAIN ANALYZE {name} ({time.time() - t:.1f} s)\n" + txt)
    tc = trino("hive", FED).cursor()
    write("trino_explain_uc3.txt", "-- EXPLAIN (TYPE DISTRIBUTED) uc3 (catalog hive)\n" + table_text(tc, f"EXPLAIN (TYPE DISTRIBUTED) {uc3}"))
    t = time.time()
    txt = table_text(tc, f"EXPLAIN ANALYZE {uc3}")
    write("trino_explain_analyze_uc3.txt", f"-- EXPLAIN ANALYZE uc3 on Hive Parquet ({time.time() - t:.1f} s)\n" + txt)
    ic.execute(f"EXPLAIN {uc3}")
    write("impala_explain_uc3.txt", "-- Impala EXPLAIN uc3 (EXPLAIN_LEVEL default)\n" + "\n".join(r[0] for r in ic.fetchall()))
    hc.execute(f"EXPLAIN {uc3}")
    write("hive_explain_uc3.txt", "-- Hive EXPLAIN uc3\n" + "\n".join(str(r[0]) for r in hc.fetchall()))
    # the run-time summaries the bench saved: Impala ExecSummary, Hive Tez vertex summary
    prof = sorted(LOGS.glob("impala_profile_*.txt"))
    if prof:
        p = prof[-1].read_text()
        write("impala_exec_summary_uc3.txt", f"-- Impala ExecSummary, {prof[-1].name}\n" + impala_exec_summary(p))
    hl = sorted(LOGS.glob("hive_log_*.txt"))
    if hl:
        keep = [l for l in hl[-1].read_text().splitlines() if re.search(
            r"Query Execution Summary|Compile Query|Run DAG|VERTICES|Map \d|Reducer \d|S3A_BYTES_READ|EXECUTOR_CPU_NS|NODE_TOTAL_COUNT|TOTAL_LAUNCHED_TASKS", l)]
        write("hive_tez_summary_uc3.txt", f"-- Hive (Tez on LLAP) run summary, {hl[-1].name}\n" + "\n".join(keep))
    return 0


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("what", choices=["p1", "p2", "evidence"])
    a = p.parse_args(argv)
    return {"p1": phase1, "p2": phase2, "evidence": evidence}[a.what]()


if __name__ == "__main__":
    sys.exit(main())
