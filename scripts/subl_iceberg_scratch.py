"""Phase 4a scratch test (B3): Iceberg v2 MERGE in both write modes, read back from Impala.

Two tables in <prefix>_subl_ref, identical but for write.{merge,update,delete}.mode:
  scratch_mor  merge-on-read  (MERGE writes position delete files)
  scratch_cow  copy-on-write  (MERGE rewrites the data files it touches)

Phases, run in order with the Impala reads between them (scripts/subl_iceberg_scratch_impala.py):
  merge     create both tables, load the same base rows, run one MERGE (updates, deletes, inserts),
            print MERGE time, row count, sum(amount) and the data / delete file counts
  maintain  rewrite_data_files, rewrite_position_delete_files, expire_snapshots; same printout
  drop      DROP TABLE ... PURGE for both

  cde spark submit scripts/subl_iceberg_scratch.py --arg=merge     (on CDE, spark_catalog)
  python scripts/subl_iceberg_scratch.py merge --local /tmp/wh     (laptop dry run, local Iceberg)
"""

from __future__ import annotations

import argparse
import json
import time

MODES = {"mor": "merge-on-read", "cow": "copy-on-write"}
BASE_ROWS = 10_000_000
DAYS = 30


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("phase", choices=["merge", "maintain", "drop"])
    p.add_argument("--db-prefix", default="rsingh_spend_anl")
    p.add_argument("--rows", type=int, default=BASE_ROWS)
    p.add_argument("--order", default="mor,cow", help="mode order for merge (the first pays the warm-up)")
    p.add_argument("--local", help="local Iceberg warehouse (laptop dry run) instead of CDE's spark_catalog")
    return p.parse_args(argv)


def session(local: str | None):
    if local:
        import sys
        from pathlib import Path
        sys.path.insert(0, str(Path(__file__).resolve().parent))
        from run_cde_local import local_spark
        return local_spark(Path(local), driver_memory="4g"), "local"
    from pyspark.sql import SparkSession
    return SparkSession.builder.appName("subl-iceberg-scratch").getOrCreate(), "spark_catalog"


def stats(spark, name: str) -> dict:
    r = spark.sql(f"SELECT count(*) n, round(sum(amount), 2) s, count(DISTINCT account_id) a, "
                  f"sum(CASE WHEN status = 'updated' THEN 1 ELSE 0 END) u FROM {name}").first()
    files = spark.sql(f"SELECT content, count(*) c FROM {name}.all_files GROUP BY content").collect()
    live = {row["content"]: row["c"]
            for row in spark.sql(f"SELECT content, count(*) c FROM {name}.files GROUP BY content").collect()}
    snaps = spark.sql(f"SELECT count(*) c FROM {name}.snapshots").first()["c"]
    return {"rows": r["n"], "sum_amount": float(r["s"]), "accounts": r["a"], "updated": r["u"] or 0,
            "data_files": live.get(0, 0),
            "delete_files": live.get(1, 0) + live.get(2, 0), "files_all_snapshots": sum(f["c"] for f in files),
            "snapshots": snaps}


def report(phase: str, mode: str, name: str, **kw) -> None:
    print("SCRATCH " + json.dumps({"phase": phase, "mode": mode, "table": name, **kw}, default=str), flush=True)


def merge(spark, db: str, rows: int, order: list[str]) -> None:
    from pyspark.sql import functions as F
    base = (spark.range(rows).select(
        F.col("id").alias("line_id"),
        F.date_add(F.lit("2026-11-01").cast("date"), (F.col("id") % DAYS).cast("int")).alias("posting_date"),
        (F.col("id") % 5000).cast("string").alias("account_id"),
        ((F.col("id") * 7919 % 100000) / 100).cast("decimal(18,2)").alias("amount"),
        F.lit("base").alias("status")))
    # 2% updates and 0.5% deletes spread over every day, plus 1% new lines on the last day:
    # the shape of a daily journal / balance MERGE
    upd = base.where(F.col("line_id") % 50 == 1).select(
        "line_id", "posting_date", "account_id", (F.col("amount") + 1).cast("decimal(18,2)").alias("amount"),
        F.lit("U").alias("op"))
    dele = base.where(F.col("line_id") % 200 == 3).select("line_id", "posting_date", "account_id", "amount",
                                                          F.lit("D").alias("op"))
    ins = spark.range(rows, rows + rows // 100).select(
        F.col("id").alias("line_id"), F.date_add(F.lit("2026-11-01").cast("date"), DAYS - 1).alias("posting_date"),
        (F.col("id") % 5000).cast("string").alias("account_id"),
        ((F.col("id") * 7919 % 100000) / 100).cast("decimal(18,2)").alias("amount"), F.lit("I").alias("op"))
    upd.unionByName(dele).unionByName(ins).createOrReplaceTempView("scratch_src")
    base.createOrReplaceTempView("scratch_base")
    for mode in order:
        wm = MODES[mode]
        name = f"{db}.scratch_{mode}"
        spark.sql(f"DROP TABLE IF EXISTS {name} PURGE")
        spark.sql(f"""CREATE TABLE {name} (line_id BIGINT, posting_date DATE, account_id STRING,
                      amount DECIMAL(18,2), status STRING) USING iceberg PARTITIONED BY (posting_date)
                      TBLPROPERTIES ('format-version'='2', 'write.merge.mode'='{wm}',
                      'write.update.mode'='{wm}', 'write.delete.mode'='{wm}')""")
        t0 = time.time()
        spark.sql(f"INSERT INTO {name} SELECT * FROM scratch_base")
        load_s = time.time() - t0
        before = stats(spark, name)
        t0 = time.time()
        spark.sql(f"""MERGE INTO {name} t USING scratch_src s ON t.line_id = s.line_id
                      WHEN MATCHED AND s.op = 'D' THEN DELETE
                      WHEN MATCHED THEN UPDATE SET amount = s.amount, status = 'updated'
                      WHEN NOT MATCHED THEN INSERT (line_id, posting_date, account_id, amount, status)
                           VALUES (s.line_id, s.posting_date, s.account_id, s.amount, 'inserted')""")
        merge_s = time.time() - t0
        report("merge", mode, name, load_s=round(load_s, 1), merge_s=round(merge_s, 1), before=before,
               after=stats(spark, name))


def maintain(spark, db: str, catalog: str) -> None:
    for mode in MODES:
        name = f"{db}.scratch_{mode}"
        out, t0 = {}, time.time()
        r = spark.sql(f"CALL {catalog}.system.rewrite_data_files(table => '{name}', "
                      "options => map('rewrite-all', 'true'))").first()
        out["rewrite_data_files"] = r.asDict()
        r = spark.sql(f"CALL {catalog}.system.rewrite_position_delete_files(table => '{name}', "
                      "options => map('rewrite-all', 'true'))").first()
        out["rewrite_position_delete_files"] = r.asDict()
        ts = spark.sql(f"SELECT max(committed_at) t FROM {name}.snapshots").first()["t"]
        r = spark.sql(f"CALL {catalog}.system.expire_snapshots(table => '{name}', "
                      f"older_than => TIMESTAMP '{ts}', retain_last => 1)").first()
        out["expire_snapshots"] = r.asDict()
        report("maintain", mode, name, maintain_s=round(time.time() - t0, 1), procedures=out,
               after=stats(spark, name))


def drop(spark, db: str) -> None:
    for mode in MODES:
        name = f"{db}.scratch_{mode}"
        spark.sql(f"DROP TABLE IF EXISTS {name} PURGE")
        report("drop", mode, name, exists=spark.catalog.tableExists(name))


def main(argv=None) -> int:
    args = parse_args(argv)
    spark, catalog = session(args.local)
    db = f"{args.db_prefix}_subl_ref"
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db}") if args.local else None
    if args.phase == "merge":
        merge(spark, db, args.rows, args.order.split(","))
    elif args.phase == "maintain":
        maintain(spark, db, catalog)
    else:
        drop(spark, db)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
