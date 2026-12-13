#!/usr/bin/env python3
"""
RFD 2B step 1: place the dimensions in the source systems, from the Iceberg dims, through Trino.

  oracle  FED_DEMO.CUSTOMER_PROFILE   <- iceberg rsingh_spend_anl_fed.customer_dim  (2,000,000 rows)
  mysql   fed_demo.merchant_master    <- iceberg rsingh_spend_anl_fed.merchant_dim  (50,000 rows)

The tables are created natively (as the app users, so types and keys are the source system's own),
then filled by a Trino INSERT ... SELECT across catalogs, then keyed, indexed and analysed. Guards:
Oracle user data must stay under 11.5 GB and the EC2 disk at 15% free or more (checked before and
after). The Phase 1 table was renamed CUSTOMER_PROFILE_P1 and is not touched.

  .venv/bin/python federation/rfd/load_rfd2b_sources.py oracle|mysql|both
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
import ec2  # noqa: E402
from run_uc2_uc3 import trino  # noqa: E402
from validate import lines, mysql_app, sqlplus_app  # noqa: E402

FED = "rsingh_spend_anl_fed"
ORA_DDL = """WHENEVER SQLERROR EXIT FAILURE
BEGIN EXECUTE IMMEDIATE 'DROP TABLE CUSTOMER_PROFILE PURGE'; EXCEPTION WHEN OTHERS THEN NULL; END;
/
CREATE TABLE CUSTOMER_PROFILE (
  CUSTOMER_ID NUMBER(12) NOT NULL, FULL_NAME VARCHAR2(80), SEGMENT VARCHAR2(12), HOME_STATE VARCHAR2(40),
  HOME_CITY VARCHAR2(40), CITY_TIER NUMBER(2), ZONE VARCHAR2(12), AGE_BAND VARCHAR2(8), INCOME_BAND VARCHAR2(12),
  KYC_LEVEL VARCHAR2(12), ONBOARD_DATE DATE, COUNTRY_OF_RESIDENCE VARCHAR2(2), EMAIL VARCHAR2(120),
  MOBILE VARCHAR2(16), CREDIT_CARD VARCHAR2(16), SUPPORT_TIER VARCHAR2(12));
"""
ORA_POST = """WHENEVER SQLERROR EXIT FAILURE
ALTER TABLE CUSTOMER_PROFILE ADD CONSTRAINT PK_CUSTOMER_PROFILE PRIMARY KEY (CUSTOMER_ID);
CREATE INDEX IX_CP_ZONE ON CUSTOMER_PROFILE (ZONE);
CREATE INDEX IX_CP_COUNTRY ON CUSTOMER_PROFILE (COUNTRY_OF_RESIDENCE);
EXEC DBMS_STATS.GATHER_TABLE_STATS(USER, 'CUSTOMER_PROFILE');
"""
MY_DDL = """DROP TABLE IF EXISTS merchant_master;
CREATE TABLE merchant_master (
  merchant_id BIGINT NOT NULL, name VARCHAR(80), category VARCHAR(20), mcc INT, city VARCHAR(40),
  state VARCHAR(40), is_online TINYINT(1), acquirer VARCHAR(16)) ENGINE=InnoDB;
"""
MY_POST = """ALTER TABLE merchant_master ADD PRIMARY KEY (merchant_id), ADD INDEX ix_mm_category (category);
ANALYZE TABLE merchant_master;
"""


def checked(p, what: str):
    if p.returncode != 0:
        raise SystemExit(f"{what}: rc={p.returncode} {p.stderr.strip()[-300:]} {p.stdout.strip()[-300:]}")
    return p


def guards() -> dict:
    out = ec2.ssh("df -B1 --output=size,avail / | tail -1").stdout.split()
    free = int(out[1]) / int(out[0])
    ora = float(lines(ec2.sqlplus(
        "SET HEADING OFF FEEDBACK OFF\nSELECT ROUND(SUM(bytes)/1024/1024/1024, 3) FROM dba_segments WHERE owner IN "
        "(SELECT username FROM dba_users WHERE oracle_maintained = 'N');", ec2.env("FED_ORACLE_ADMIN_USER"),
        ec2.env("FED_ORACLE_SYSTEM_PASSWORD")))[-1])
    g = {"ec2_free_pct": round(free * 100, 1), "oracle_user_gb": ora}
    print("guards:", g, flush=True)
    if free < 0.15 or ora > 11.5:
        raise SystemExit(f"guard breached: {g}")
    return g


def tsession(cur) -> None:
    for s in ("SET SESSION retry_policy = 'NONE'", "SET SESSION oracle.non_transactional_insert = true",
              "SET SESSION mysql.non_transactional_insert = true"):
        cur.execute(s)
        cur.fetchall()


def load(kind: str) -> dict:
    before = guards()
    cur = trino().cursor()
    tsession(cur)
    if kind == "oracle":
        checked(sqlplus_app(ORA_DDL), "oracle DDL")
        sql = (f"INSERT INTO oracle.fed_demo.customer_profile SELECT customer_id, full_name, segment, home_state, "
               f"home_city, city_tier, zone, age_band, income_band, kyc_level, onboard_date, country_of_residence, "
               f"email, mobile, credit_card, support_tier FROM iceberg.{FED}.customer_dim")
    else:
        checked(mysql_app(MY_DDL), "mysql DDL")
        sql = (f"INSERT INTO mysql.fed_demo.merchant_master SELECT merchant_id, name, category, mcc, city, state, "
               f"CAST(CASE WHEN is_online THEN 1 ELSE 0 END AS tinyint), acquirer FROM iceberg.{FED}.merchant_dim")
    t = time.time()
    cur.execute(sql)
    n = cur.fetchall()[0][0]
    load_s = time.time() - t
    t = time.time()
    checked(sqlplus_app(ORA_POST) if kind == "oracle" else mysql_app(MY_POST), f"{kind} keys and stats")
    post_s = time.time() - t
    tgt = "oracle.fed_demo.customer_profile" if kind == "oracle" else "mysql.fed_demo.merchant_master"
    src = f"iceberg.{FED}.customer_dim" if kind == "oracle" else f"iceberg.{FED}.merchant_dim"
    cur.execute(f"SELECT (SELECT count(*) FROM {tgt}), (SELECT count(*) FROM {src})")
    tgt_n, src_n = cur.fetchall()[0]
    after = guards()
    r = {"kind": kind, "rows_inserted": n, "target_rows": tgt_n, "source_rows": src_n, "insert_s": round(load_s, 1),
         "rows_per_s": round(n / load_s), "keys_stats_s": round(post_s, 1), "before": before, "after": after}
    print(json.dumps(r), flush=True)
    return r


def main() -> int:
    which = sys.argv[1] if len(sys.argv) > 1 else "both"
    out = [load(k) for k in (["oracle", "mysql"] if which == "both" else [which])]
    (HERE / "logs" / f"rfd2b_sources_{time.strftime('%Y%m%d_%H%M%S')}.json").write_text(json.dumps(out, indent=1))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
