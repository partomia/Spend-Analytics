#!/usr/bin/env python3
"""
Run the sub-ledger CDE jobs on a laptop against the local Iceberg (Hadoop) catalog, the way
scripts/run_cde_local.py runs Spend's. They read Spend's local silver, ref and bronze (never
written) and write only <prefix>_subl_*.

  python scripts/run_subl_local.py legs journal checks --as-of 2026-09-25
  python scripts/run_subl_local.py checks
  python scripts/run_subl_local.py verify --as-of 2026-09-25 --prefix-as-of 2026-06-29

Stages, in DAG order: legs (generate_legs), journal (build_journal), checks (hard DQ checks 1, 3
and 4 plus the suspense count); and verify, which runs legs + journal as of --prefix-as-of, then
as of --as-of twice, and checks with Iceberg time travel that
  - the second --as-of run reproduces every row of the first (run ids aside), and
  - every row dated <= --prefix-as-of is the same in the --as-of run (adding days changes no
    earlier row).
verify leaves the tables as of --as-of. Spend's data must exist (run_cde_local.py); it is never
regenerated here.
"""

from __future__ import annotations

import argparse
import importlib.util
import sys
import time
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT), str(ROOT / "scripts")]

from run_cde_local import local_spark  # noqa: E402

JOBS = ROOT / "cde" / "jobs" / "subledger"
# table -> the date column that orders it, for the prefix comparison
VERIFY_TABLES = {"generated_leg": "value_date", "journal_line": "posting_date", "card_account": "issued_on",
                 "onus_vpa_account": "first_txn_date"}


def load_job(name: str):
    """As run_cde_local.load_job, from cde/jobs/subledger."""
    spec = importlib.util.spec_from_file_location(f"subl_{name[:-3]}", JOBS / name)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    try:
        spec.loader.exec_module(module)
    finally:
        del sys.modules[spec.name]
    return module


def run_legs_journal(spark, as_of: str | None) -> dict:
    args = ["--as-of", as_of] if as_of else []
    legs = load_job("generate_legs.py").main(args, spark=spark)
    journal = load_job("build_journal.py").main(["--run-id", legs["run_id"]], spark=spark)
    return {"legs": legs, "journal": journal}


def run_checks(spark, as_of: date | None) -> bool:
    from pyspark.sql import functions as F

    from subledger import checks, config
    jl = spark.table(config.table("journal_line"))
    as_of = as_of or jl.agg(F.max("posting_date")).first()[0]
    ok = True
    for r in checks.run_all(jl, spark.table(config.table("src_spend_event")), as_of):
        print(f"{'PASS' if r['passed'] else 'FAIL'}  {r['check']}: {r['detail']}", flush=True)
        ok &= r["passed"]
    return ok


def _snapshots(spark) -> dict[str, int]:
    from subledger import config, spark_io
    return {t: spark_io.current_snapshot(spark, config.table(t))[0] for t in VERIFY_TABLES}


def _diff(spark, table: str, a: int, b: int, upto: date | None = None) -> tuple[int, int]:
    """Rows only in snapshot a, rows only in snapshot b (run columns excluded)."""
    from subledger import config, schema, spark_io
    cols = ", ".join(c for c, _ in schema.TABLES[table] if c not in spark_io.RUN_COLUMNS)
    where = f"WHERE {VERIFY_TABLES[table]} <= DATE'{upto}'" if upto else ""
    q = lambda sid: f"SELECT {cols} FROM {config.table(table)} VERSION AS OF {sid} {where}"  # noqa: E731
    only_a = spark.sql(f"{q(a)} EXCEPT ALL {q(b)}").count()
    only_b = spark.sql(f"{q(b)} EXCEPT ALL {q(a)}").count()
    return only_a, only_b


def verify(spark, as_of: str, prefix_as_of: str) -> bool:
    ok = True
    print(f"\n--- verify: run as of {prefix_as_of}", flush=True)
    run_legs_journal(spark, prefix_as_of)
    snap_a = _snapshots(spark)
    print(f"\n--- verify: run as of {as_of}", flush=True)
    run_legs_journal(spark, as_of)
    snap_b = _snapshots(spark)
    print(f"\n--- verify: rerun as of {as_of}", flush=True)
    run_legs_journal(spark, as_of)
    snap_c = _snapshots(spark)
    for t in VERIFY_TABLES:
        a, b = _diff(spark, t, snap_b[t], snap_c[t])
        same = a == 0 and b == 0
        print(f"{'PASS' if same else 'FAIL'}  rerun as of {as_of} reproduces {t}: {a} rows only in the first run, "
              f"{b} only in the rerun{'' if snap_b[t] != snap_c[t] else ' (no new snapshot)'}", flush=True)
        ok &= same
        a, b = _diff(spark, t, snap_a[t], snap_c[t], date.fromisoformat(prefix_as_of))
        same = a == 0 and b == 0
        print(f"{'PASS' if same else 'FAIL'}  {t} rows dated <= {prefix_as_of} unchanged by the run as of {as_of}: "
              f"{a} only before, {b} only after", flush=True)
        ok &= same
    return ok


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("stages", nargs="+", choices=["legs", "journal", "checks", "verify"])
    p.add_argument("--as-of", default=None)
    p.add_argument("--prefix-as-of", default=None, help="verify: the earlier as_of")
    p.add_argument("--run-id", default=None, help="journal: the generate_legs run to post (default: latest)")
    p.add_argument("--warehouse", default=str(ROOT / "data" / "warehouse"))
    p.add_argument("--driver-memory", default="8g")
    args = p.parse_args()
    if "verify" in args.stages and not (args.as_of and args.prefix_as_of):
        sys.exit("verify needs --as-of and --prefix-as-of")

    spark = local_spark(Path(args.warehouse), args.driver_memory)
    spark.sparkContext.setLogLevel("WARN")
    jvm = spark.sparkContext._jvm
    jvm.org.apache.logging.log4j.core.config.Configurator.setLevel(
        "org.apache.iceberg.hadoop.HadoopTableOperations", jvm.org.apache.logging.log4j.Level.ERROR)
    ok = True
    try:
        for stage in args.stages:
            print(f"\n=== {stage} ===", flush=True)
            started = time.time()
            if stage == "legs":
                load_job("generate_legs.py").main(["--as-of", args.as_of] if args.as_of else [], spark=spark)
            elif stage == "journal":
                job_args = (["--run-id", args.run_id] if args.run_id else []) + (
                    ["--as-of", args.as_of] if args.as_of and not args.run_id else [])
                load_job("build_journal.py").main(job_args, spark=spark)
            elif stage == "checks":
                ok &= run_checks(spark, date.fromisoformat(args.as_of) if args.as_of else None)
            elif stage == "verify":
                ok &= verify(spark, args.as_of, args.prefix_as_of)
            print(f"--- {stage} took {time.time() - started:.0f}s", flush=True)
    finally:
        spark.stop()
    if not ok:
        sys.exit("one or more checks failed")


if __name__ == "__main__":
    main()
