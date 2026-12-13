"""RFD Phase 1, Sources B and C: the Oracle customer master and the MySQL CRM interactions (synthetic).

    .venv/bin/python federation/rfd/phase1_sources.py oracle    # FED_DEMO.CUSTOMER_PROFILE_P1, about 197k rows
    .venv/bin/python federation/rfd/phase1_sources.py mysql     # fed_demo.crm_interactions, 300k rows
    .venv/bin/python federation/rfd/phase1_sources.py sizes     # rows and size of both, Oracle user data, EC2 disk

CUSTOMER_PROFILE: one row per iceberg rsingh_spend_anl_silver.customer, keeping its segment, home_state,
home_city, city_tier, age_band, income_band, onboarded_on; zone is mapped from home_state; the synthetic
attributes (full_name, email, credit_card, country_of_residence, support_tier) come from sha256(cif), so a
rerun gives the same rows. credit_card is a 16-digit number on the test BIN 400000xx that passes Luhn;
email is name-based on example.com; country is IN except for the NRI segment (US, GB, AE, SG, CA).
Loaded with sqlldr (direct path) from a CSV streamed into the container over ssh and deleted after.

crm_interactions: 300,000 rows (seeded) over the spend date range, cif drawn from the customer master,
channel (call, email, branch, app), topic (card block, UPI failure, KYC, loan, charges) and a templated
complaint, neutral or compliment note, so sentiment varies. Loaded with multi-row INSERTs over stdin,
indexes on cif and ts. No sentiment label is stored: UC5 has to infer it from the note.

Passwords go on stdin only (ec2.py). Writes only to Oracle FED_DEMO and MySQL fed_demo.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import random
import sys
import time
from datetime import date, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
sys.path.insert(0, str(Path(__file__).resolve().parent))
import ec2  # noqa: E402
from phase1_spend import ZONES  # noqa: E402
from trino_smoke import connect  # noqa: E402

STATE_ZONE = {s: z for z, states in ZONES.items() for s in states}
CRM_ROWS, SEED = 300_000, 20261212
ORA_TABLE = "FED_DEMO.CUSTOMER_PROFILE_P1"
FIRST = ["Aarav", "Vivaan", "Aditya", "Arjun", "Sai", "Reyansh", "Ishaan", "Kabir", "Rohan", "Vikram", "Rahul",
         "Karan", "Nikhil", "Siddharth", "Manish", "Suresh", "Ramesh", "Anil", "Deepak", "Imran", "Farhan",
         "Joseph", "Harpreet", "Gurpreet", "Ananya", "Diya", "Saanvi", "Aadhya", "Kavya", "Priya", "Neha", "Pooja",
         "Sneha", "Divya", "Lakshmi", "Meera", "Anjali", "Fatima", "Ayesha", "Sunita", "Rekha", "Nandini",
         "Shreya", "Ritu", "Swati", "Mary", "Simran", "Jaspreet"]
LAST = ["Sharma", "Verma", "Gupta", "Singh", "Kumar", "Patel", "Shah", "Mehta", "Iyer", "Nair", "Menon", "Reddy",
        "Rao", "Naidu", "Pillai", "Das", "Banerjee", "Chatterjee", "Mukherjee", "Ghosh", "Bose", "Sen", "Mishra",
        "Pandey", "Tiwari", "Joshi", "Kulkarni", "Deshpande", "Patil", "Jadhav", "Khan", "Ahmed", "Qureshi",
        "D'Souza", "Fernandes", "Gill", "Sandhu", "Bhatia", "Malhotra", "Kapoor", "Agarwal", "Jain", "Chauhan",
        "Yadav", "Thakur", "Hegde", "Shetty", "Kaur"]
NRI_COUNTRIES = ["US", "GB", "AE", "SG", "CA"]


def h(cif: str, salt: str) -> int:
    return int.from_bytes(hashlib.sha256(f"{salt}:{cif}".encode()).digest()[:8], "big")


def luhn_complete(digits15: str) -> str:
    total = 0
    for i, d in enumerate(reversed(digits15)):          # the check digit will sit to the right
        n = int(d)
        if i % 2 == 0:
            n *= 2
            n -= 9 if n > 9 else 0
        total += n
    return digits15 + str((10 - total % 10) % 10)


def luhn_ok(number: str) -> bool:
    total = 0
    for i, d in enumerate(reversed(number)):
        n = int(d)
        if i % 2 == 1:
            n *= 2
            n -= 9 if n > 9 else 0
        total += n
    return total % 10 == 0


def profile(c: dict) -> dict:
    cif = c["cif"]
    first, last = FIRST[h(cif, "first") % len(FIRST)], LAST[h(cif, "last") % len(LAST)]
    local = f"{first}.{last}".lower().replace("'", "")
    card = luhn_complete(f"400000{h(cif, 'bin') % 100:02d}{h(cif, 'pan') % 10**7:07d}")
    seg = c["segment"]
    country = NRI_COUNTRIES[h(cif, "country") % len(NRI_COUNTRIES)] if seg == "NRI" else "IN"
    r = h(cif, "tier") % 100
    tier = ("PREMIER" if r < 60 else "PRIORITY") if seg in ("AFFLUENT", "NRI") else \
           ("PRIORITY" if r < 40 else "STANDARD") if seg == "SME_OWNER" else ("PRIORITY" if r < 5 else "STANDARD")
    return {"cif": cif, "full_name": f"{first} {last}", "segment": seg, "home_state": c["home_state"],
            "home_city": c["home_city"], "city_tier": c["city_tier"],
            "zone": STATE_ZONE.get(c["home_state"], "Other"), "country_of_residence": country,
            "email": f"{local}{h(cif, 'mail') % 1000:03d}@example.com", "credit_card": card,
            "support_tier": tier, "age_band": c["age_band"], "income_band": c["income_band"],
            "onboarded_on": c["onboarded_on"].isoformat() if c["onboarded_on"] else ""}


COLS = ["cif", "full_name", "segment", "home_state", "home_city", "city_tier", "zone", "country_of_residence",
        "email", "credit_card", "support_tier", "age_band", "income_band", "onboarded_on"]
ORA_DDL = f"""CREATE TABLE {ORA_TABLE} (
  CIF VARCHAR2(20) NOT NULL, FULL_NAME VARCHAR2(80), SEGMENT VARCHAR2(20), HOME_STATE VARCHAR2(40),
  HOME_CITY VARCHAR2(60), CITY_TIER NUMBER(2), ZONE VARCHAR2(12), COUNTRY_OF_RESIDENCE VARCHAR2(2),
  EMAIL VARCHAR2(120), CREDIT_CARD VARCHAR2(16), SUPPORT_TIER VARCHAR2(12), AGE_BAND VARCHAR2(20),
  INCOME_BAND VARCHAR2(20), ONBOARDED_ON DATE) TABLESPACE USERS;"""
ORA_CTL = f"""LOAD DATA
INFILE '/tmp/customer_profile.csv'
APPEND INTO TABLE {ORA_TABLE}
FIELDS TERMINATED BY ',' OPTIONALLY ENCLOSED BY '"' TRAILING NULLCOLS
({', '.join(c.upper() if c != 'onboarded_on' else 'ONBOARDED_ON DATE "YYYY-MM-DD"' for c in COLS)})
"""


def customers() -> list[dict]:
    cur = connect().cursor()
    cur.execute("SELECT cif, segment, home_state, home_city, city_tier, age_band, income_band, onboarded_on "
                "FROM iceberg.rsingh_spend_anl_silver.customer ORDER BY cif")
    names = [d[0] for d in cur.description]
    return [dict(zip(names, r)) for r in cur.fetchall()]


def checked(p, what: str):
    if p.returncode != 0:
        tail = "\n".join(x for x in (p.stdout + p.stderr).splitlines()[-15:] if "post-quantum" not in x)
        raise SystemExit(f"{what} failed (rc {p.returncode}):\n{tail}")
    return p


def load_oracle() -> int:
    t0 = time.time()
    rows = [profile(c) for c in customers()]
    bad = [r["cif"] for r in rows if not luhn_ok(r["credit_card"])]
    assert not bad, f"Luhn failed for {len(bad)} cards"
    print(f"generated {len(rows):,} profiles in {time.time() - t0:.1f} s; all cards pass Luhn", flush=True)
    buf = io.StringIO()
    csv.writer(buf, lineterminator="\n").writerows([[r[c] for c in COLS] for r in rows])
    c = ec2.env("FED_ORACLE_CONTAINER")
    checked(ec2.sqlplus(f"BEGIN EXECUTE IMMEDIATE 'DROP TABLE {ORA_TABLE} PURGE'; "
                        "EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;\n/\n" + ORA_DDL),
            "create CUSTOMER_PROFILE")
    checked(ec2.ssh(f"sudo docker exec -i {c} sh -c 'cat > /tmp/customer_profile.csv'", buf.getvalue()), "copy csv")
    checked(ec2.ssh(f"sudo docker exec -i {c} sh -c 'cat > /tmp/customer_profile.ctl'", ORA_CTL), "copy ctl")
    t = time.time()
    # sqlldr prompts for the username when userid is not given; the user/password@service line goes on stdin
    login = f'{ec2.env("FED_ORACLE_ADMIN_USER")}/"{ec2.env("FED_ORACLE_SYSTEM_PASSWORD")}"@{ec2.env("FED_ORACLE_CONNECT")}'
    p = ec2.ssh(f"sudo docker exec -i {c} sqlldr control=/tmp/customer_profile.ctl log=/tmp/customer_profile.log "
                "bad=/tmp/customer_profile.bad direct=true silent=header,feedback", login + "\n", timeout=900)
    secs = time.time() - t
    log = ec2.ssh(f"sudo docker exec {c} sh -c 'grep -E \"Rows successfully|not loaded\" /tmp/customer_profile.log; "
                  "rm -f /tmp/customer_profile.csv /tmp/customer_profile.bad'").stdout.strip()
    print(f"sqlldr rc {p.returncode} in {secs:.1f} s:\n{log}", flush=True)
    checked(ec2.sqlplus(f"ALTER TABLE {ORA_TABLE} ADD CONSTRAINT PK_CUSTOMER_PROFILE_P1 PRIMARY KEY (CIF);\n"
                        f"CREATE INDEX FED_DEMO.IX_CP1_COUNTRY ON {ORA_TABLE} (COUNTRY_OF_RESIDENCE);\n"
                        f"EXEC DBMS_STATS.GATHER_TABLE_STATS('FED_DEMO', 'CUSTOMER_PROFILE_P1');"), "keys and stats")
    return 0 if p.returncode == 0 else 1


CHANNELS = ["call", "email", "branch", "app"]
TOPICS = ["card block", "UPI failure", "KYC", "loan", "charges"]
NOTES = {
    "complaint": [
        "Customer is very unhappy: {t} issue still not fixed after {n} days. Threatened to close the account.",
        "Frustrated caller, {t} problem for the third time this month. Asked for escalation to the branch manager.",
        "Angry about the {t} delay. Says the service is terrible and nobody called back.",
        "Complaint: {t}. Money debited but not credited, waiting {n} days. Very poor experience.",
        "Customer upset with repeated {t} failures, wants a refund of the charges and a written apology.",
    ],
    "neutral": [
        "Customer asked about {t}. Shared the process and the documents needed.",
        "Query on {t}; explained the timeline of {n} working days. No further action.",
        "Routine follow-up on {t}. Customer will visit the branch next week.",
        "Customer requested the status of the {t} request. Status shared.",
    ],
    "compliment": [
        "Customer thanked the team for resolving the {t} issue quickly. Very happy with the service.",
        "Great experience: {t} handled within {n} hours. Customer praised the agent.",
        "Customer appreciated the quick {t} support and said they will recommend the bank.",
        "Happy customer, {t} sorted on the first call. Excellent help from the branch.",
    ],
}


def interactions(cifs: list[str], start: date, end: date) -> list[tuple]:
    rnd = random.Random(SEED)
    span = int((datetime.combine(end, datetime.min.time()) - datetime.combine(start, datetime.min.time()))
               .total_seconds()) + 86_399
    base = datetime.combine(start, datetime.min.time())
    out = []
    for i in range(1, CRM_ROWS + 1):
        topic = rnd.choices(TOPICS, weights=[15, 35, 15, 15, 20])[0]
        mood = rnd.choices(["complaint", "neutral", "compliment"], weights=[45, 30, 25])[0]
        resolved = rnd.random() < {"complaint": 0.45, "neutral": 0.85, "compliment": 0.98}[mood]
        note = rnd.choice(NOTES[mood]).format(t=topic, n=rnd.randint(2, 15))
        ts = base + timedelta(seconds=rnd.randrange(span))
        out.append((f"INT{i:07d}", rnd.choice(cifs), ts.strftime("%Y-%m-%d %H:%M:%S"),
                    rnd.choices(CHANNELS, weights=[40, 20, 15, 25])[0], topic, note, int(resolved)))
    return out


MY_DDL = """DROP TABLE IF EXISTS fed_demo.crm_interactions;
CREATE TABLE fed_demo.crm_interactions (
  interaction_id VARCHAR(12) NOT NULL PRIMARY KEY, cif VARCHAR(20) NOT NULL, ts DATETIME NOT NULL,
  channel VARCHAR(10) NOT NULL, topic VARCHAR(20) NOT NULL, note VARCHAR(300) NOT NULL, resolved BOOLEAN NOT NULL
) ENGINE=InnoDB;"""


def sql_str(v) -> str:
    return "'" + str(v).replace("\\", "\\\\").replace("'", "''") + "'" if isinstance(v, str) else str(v)


def load_mysql() -> int:
    cur = connect().cursor()
    cur.execute("SELECT cif FROM iceberg.rsingh_spend_anl_silver.customer ORDER BY cif")
    cifs = [r[0] for r in cur.fetchall()]
    cur.execute("SELECT min(txn_date), max(txn_date) FROM iceberg.rsingh_spend_anl_silver.spend_event")
    start, end = cur.fetchall()[0]
    rows = interactions(cifs, start, end)
    print(f"generated {len(rows):,} interactions for {len(set(r[1] for r in rows)):,} customers, {start}..{end}",
          flush=True)
    checked(ec2.mysql(MY_DDL), "create crm_interactions")
    t = time.time()
    for k in range(0, len(rows), 50_000):                         # 50k rows per ssh call, 2,000 per INSERT
        chunk = rows[k:k + 50_000]
        stmts = ["INSERT INTO fed_demo.crm_interactions VALUES " +
                 ",".join("(" + ",".join(sql_str(v) for v in r) + ")" for r in chunk[j:j + 2000]) + ";"
                 for j in range(0, len(chunk), 2000)]
        checked(ec2.mysql("SET autocommit=0;\n" + "\n".join(stmts) + "\nCOMMIT;", timeout=900), f"insert {k}")
    secs = time.time() - t
    t2 = time.time()
    checked(ec2.mysql("ALTER TABLE fed_demo.crm_interactions ADD INDEX ix_crm_cif (cif), ADD INDEX ix_crm_ts (ts);"
                      "\nANALYZE TABLE fed_demo.crm_interactions;"), "indexes")
    print(f"inserted {len(rows):,} rows in {secs:.1f} s ({len(rows) / secs:,.0f} rows/s); indexes {time.time() - t2:.1f} s",
          flush=True)
    return 0


def sizes() -> int:
    p = ec2.sqlplus("SET HEADING OFF FEEDBACK OFF\n"
                    f"SELECT 'oracle rows ' || COUNT(*) FROM {ORA_TABLE};\n"
                    "SELECT 'oracle profile MB ' || ROUND(SUM(bytes)/1e6, 1) FROM dba_segments WHERE owner = 'FED_DEMO' "
                    "AND (segment_name = 'CUSTOMER_PROFILE_P1' OR segment_name IN (SELECT index_name FROM dba_indexes "
                    "WHERE table_owner = 'FED_DEMO' AND table_name = 'CUSTOMER_PROFILE_P1'));\n"
                    "SELECT 'oracle user data GB ' || ROUND(SUM(bytes)/1e9, 2) FROM dba_segments WHERE owner NOT IN "
                    "(SELECT username FROM dba_users WHERE oracle_maintained = 'Y');\n"
                    f"SELECT 'oracle country ' || country_of_residence || ' ' || COUNT(*) FROM {ORA_TABLE} "
                    "GROUP BY country_of_residence ORDER BY 1;")
    print("\n".join(x.strip() for x in p.stdout.splitlines() if x.strip()))
    c = ec2.env("FED_MYSQL_CONTAINER")
    p = ec2.mysql("SELECT CONCAT('mysql rows ', COUNT(*)) FROM fed_demo.crm_interactions;"
                  "SELECT CONCAT('mysql ', topic, ' unresolved ', SUM(NOT resolved), ' of ', COUNT(*)) "
                  "FROM fed_demo.crm_interactions GROUP BY topic;", extra="-N")
    print(p.stdout.strip())
    print("mysql crm_interactions.ibd bytes:",
          ec2.ssh(f"sudo docker exec {c} sh -c 'stat -c %s /var/lib/mysql/fed_demo/crm_interactions.ibd'").stdout.strip())
    print("EC2 /:", ec2.ssh("df -h / | tail -1").stdout.strip())
    return 0


def main(argv=None) -> int:
    p = argparse.ArgumentParser()
    p.add_argument("what", choices=["oracle", "mysql", "sizes"])
    a = p.parse_args(argv)
    return {"oracle": load_oracle, "mysql": load_mysql, "sizes": sizes}[a.what]()


if __name__ == "__main__":
    sys.exit(main())
