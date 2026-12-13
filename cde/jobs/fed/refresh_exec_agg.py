"""
RFD PoC: refresh the Executive dashboard's pre-aggregate (CDE job rsingh-spend-anl-fed-agg-refresh).

  rsingh_spend_anl_fed.agg_zone_category_monthly
      month x zone x state x category (+ category_group) x channel:
      txns, success_txns, failed_txns, amount_inr (successful spend)

The same columns and grain as the Trino view v_zone_category_monthly (federation/rfd/rfd_views.sql),
so the CDV dataset "RFD PoC - Zone category monthly" can read either. At most 36 x 42 x 16 x 6 rows
(about 145k) instead of 2B: a pre-aggregate, labelled as one in docs/RFD_CDV_DASHBOARD.md. It is
only as fresh as its last refresh.

Skip when nothing changed: the current snapshot ids of txn_fact and category_dim are stored in the
table property rfd.source_snapshots; when they match, the job exits without reading the fact table.
--force rebuilds regardless.

Schedule: 06:00 UTC daily, outside the Spend (21:00) and sub-ledger (01:00) nightly window.
"""
from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession

DB = "rsingh_spend_anl_fed"
AGG = f"{DB}.agg_zone_category_monthly"
SOURCES = ("txn_fact", "category_dim")

DDL = f"""
CREATE TABLE IF NOT EXISTS {AGG} (
  month_start DATE, zone STRING, state STRING, category STRING, category_group STRING, channel STRING,
  txns BIGINT, success_txns BIGINT, failed_txns BIGINT, amount_inr DOUBLE)
USING iceberg
COMMENT 'RFD PoC pre-aggregate of txn_fact for the Executive dashboard; cde/jobs/fed/refresh_exec_agg.py'
TBLPROPERTIES ('format-version'='2')
"""

AGG_SQL = f"""
SELECT trunc(t.txn_date, 'MM')                                                  AS month_start,
       t.zone, t.state, t.category, c.category_group, t.channel,
       count(*)                                                                 AS txns,
       sum(CASE WHEN t.status = 'SUCCESS' THEN 1 ELSE 0 END)                    AS success_txns,
       sum(CASE WHEN t.status = 'FAILED' THEN 1 ELSE 0 END)                     AS failed_txns,
       CAST(sum(CASE WHEN t.status = 'SUCCESS' THEN t.amount_inr END) AS DOUBLE) AS amount_inr
FROM {DB}.txn_fact t
JOIN {DB}.category_dim c ON c.category = t.category
GROUP BY 1, 2, 3, 4, 5, 6
"""


def snapshots(spark: SparkSession) -> dict[str, int]:
    out = {}
    for t in SOURCES:
        row = spark.sql(f"SELECT snapshot_id FROM {DB}.{t}.snapshots ORDER BY committed_at DESC LIMIT 1").first()
        out[t] = int(row[0]) if row else None
    return out


def stored(spark: SparkSession) -> dict | None:
    props = {r[0]: r[1] for r in spark.sql(f"SHOW TBLPROPERTIES {AGG}").collect()}
    raw = props.get("rfd.source_snapshots")
    return json.loads(raw) if raw else None


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--force", action="store_true", help="rebuild even when the sources are unchanged")
    a = ap.parse_args()
    spark = (SparkSession.builder.appName("rsingh-spend-anl-fed-agg-refresh")
             .config("spark.sql.sources.partitionOverwriteMode", "static").getOrCreate())
    spark.sql(DDL)
    now = snapshots(spark)
    before = stored(spark)
    if before == now and not a.force:
        print(f"skip: sources unchanged since the last refresh {json.dumps(now)}")
        return 0
    t0 = time.time()
    spark.sql(f"INSERT OVERWRITE {AGG} {AGG_SQL}")
    secs = round(time.time() - t0, 1)
    rows = spark.table(AGG).count()
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    spark.sql(f"ALTER TABLE {AGG} SET TBLPROPERTIES ('rfd.source_snapshots'='{json.dumps(now)}', "
              f"'rfd.refreshed_at'='{stamp}', 'rfd.refresh_seconds'='{secs}')")
    print(f"refreshed {AGG}: {rows} rows in {secs} s from {json.dumps(now)} (was {json.dumps(before)})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
