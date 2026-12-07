#!/usr/bin/env python3
"""
Run the sub-ledger CDE jobs on a laptop against the local Iceberg (Hadoop) catalog, the way
scripts/run_cde_local.py runs Spend's. They read Spend's local silver, ref and bronze (never
written) and write only <prefix>_subl_*.

  python scripts/run_subl_local.py legs settlement ops journal balances gl recon candidates dq evaluate \
      --as-of 2026-09-25
  python scripts/run_subl_local.py dq
  python scripts/run_subl_local.py verify --smoke --as-of 2026-09-25 --prefix-as-of 2026-06-29   # after each fix
  python scripts/run_subl_local.py verify --full --as-of 2026-09-25 --prefix-as-of 2026-06-29    # before a commit
  python scripts/run_subl_local.py verify-incremental --smoke --as-of 2026-09-25 --prefix-as-of 2026-09-24

R35: the laptop runs unit tests and smoke runs. --sample (default 0.10) keeps a keyed share of
Spend's customers (sha256(seed, cif)) with their accounts, events, cards and ATM transactions,
and writes the <prefix>_subl_*_smoke databases and artifacts/subledger_smoke, never the full
book's; a smoke gate never registers a model (score uses the full book's champion). --sample 1, or
verify --full, runs the full book.

Phase 5 stages (the pandas CAI jobs of cai/subledger/jobs, reading through local Spark SQL, R44):
train (train_models), gate (evaluate_models: the gate against the answer key, MLflow and the
registry, subl_model_run) and score (score_breaks: the champion on the as_of break queue).

Stages, in DAG order: legs (generate_legs), settlement (generate_settlement), ops
(generate_ops_actions: the simulated reconciliation team, R19), journal (build_journal), balances (build_balances), gl (gl_rollup), recon (reconcile_rules), candidates
(match_candidates), trainset (build_training_set: the model's training and scoring sets, R44), dq (dq_check_subl: the hard checks, results in subl_ref.dq_results; `checks`
is an alias), evaluate (subledger/evaluation.py against the answer key, with the close-rate
guard); and verify, which runs legs .. candidates and score as of --prefix-as-of, then as of
--as-of twice, and checks with Iceberg time travel that
  - the second --as-of run reproduces every row of the first (run ids aside), including the
    as_of partition of the recon and score snapshots (same as_of, same output, R32), and
  - every row dated <= --prefix-as-of of the prefix-stable tables is the same in the --as-of run
    (adding days changes no earlier row).
verify leaves the tables as of --as-of. Spend's data must exist (run_cde_local.py); it is never
regenerated here.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import sys
import time
from datetime import date
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(ROOT), str(ROOT / "scripts")]

from run_cde_local import local_spark  # noqa: E402

JOBS = ROOT / "cde" / "jobs" / "subledger"
CAI_JOBS = ROOT / "cai" / "subledger" / "jobs"
# Phase 5 (R23-R27): the CAI jobs, run here on the local Spark; never deployed from this script
CAI_STAGES = {"train": "train_models.py", "gate": "evaluate_models.py", "score": "score_breaks.py"}
STAGE_JOBS = {"settlement": "generate_settlement.py", "ops": "generate_ops_actions.py", "journal": "build_journal.py", "balances": "build_balances.py",
              "gl": "gl_rollup.py", "recon": "reconcile_rules.py", "candidates": "match_candidates.py",
              "trainset": "build_training_set.py"}
PIPELINE = ("settlement", "ops", "journal", "balances", "gl", "recon", "candidates", "trainset")
# recon and score snapshots (R17, R32): compared on the as_of partition, rerun only
SNAPSHOT_TABLES = ("recon_match", "break_queue", "match_candidate", "match_features",
                   "match_training_labelled", "match_scoring_set", "model_match", "break_triage")


def load_job(name: str, folder: Path = JOBS):
    """As run_cde_local.load_job, from cde/jobs/subledger (or cai/subledger/jobs)."""
    spec = importlib.util.spec_from_file_location(f"subl_{name[:-3]}", folder / name)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    try:
        spec.loader.exec_module(module)
    finally:
        del sys.modules[spec.name]
    return module


def verify_tables() -> dict:
    """table -> the date column that orders it, for the prefix comparison (None: compared whole).
    The settlement tables come from generate_settlement, the only job besides evaluation that may
    name the answer key."""
    return {"generated_leg": "value_date", "journal_line": "posting_date", "card_account": "issued_on",
            "onus_vpa_account": "first_txn_date", "atm_custodian": None,
            "account_balance_daily": "balance_date", "card_account_balance_daily": "balance_date",
            "trial_balance_daily": "balance_date", "ops_resolution": "action_date",
            "recon_match_exact": "matched_on", **load_job("generate_settlement.py").VERIFY_TABLES}


def run_trainset(spark, job_args: list[str]) -> dict:
    """build_training_set as the cluster runs it (R45): one backfill run per month of the lookback,
    then the nightly run, which writes the labelled and scoring snapshots."""
    from subledger import spark_io, training_set
    job = load_job(STAGE_JOBS["trainset"])
    a = job.parse_args(job_args)
    as_of, run_id = spark_io.resolve_run(spark, date.fromisoformat(a.as_of) if a.as_of else None, a.run_id)
    from pyspark.sql import functions as F

    from subledger import config
    book = spark.table(config.table("journal_line")).agg(F.min("posting_date")).first()[0]
    for m in training_set.months(max(training_set.lookback_start(as_of), book), as_of):
        job.main(["--run-id", run_id, "--break-month", m], spark=spark)
        spark.catalog.clearCache()
    return job.main(["--run-id", run_id], spark=spark)


def run_stage(spark, stage: str, job_args: list[str]) -> dict:
    if stage == "trainset":
        return run_trainset(spark, job_args)
    return load_job(STAGE_JOBS[stage]).main(job_args, spark=spark)


def run_pipeline(spark, as_of: str | None) -> dict:
    """legs, then settlement .. candidates on the legs run."""
    out = {"legs": load_job("generate_legs.py").main(["--as-of", as_of] if as_of else [], spark=spark)}
    # the jobs hand over through tables; one session runs verify's three pipelines, so free their caches
    spark.catalog.clearCache()
    for stage in PIPELINE:
        out[stage] = run_stage(spark, stage, ["--run-id", out["legs"]["run_id"]])
        spark.catalog.clearCache()
    # R32: the champion on the as_of queue, part of the same-as_of check
    out["score"] = load_job(CAI_STAGES["score"], CAI_JOBS).main(["--run-id", out["legs"]["run_id"]], spark=spark)
    spark.catalog.clearCache()
    return out


def run_dq(spark, as_of: str | None, run_id: str | None) -> bool:
    job = load_job("dq_check_subl.py")
    args = (["--run-id", run_id] if run_id else []) + (["--as-of", as_of] if as_of and not run_id else [])
    results = job.main(args, spark=spark)
    for r in results:
        seen = r["observed_value"] if r["observed_value"] is not None else (
            f"{r['unexpected_count']} unexpected of {r['element_count']}")
        tag = "PASS" if r["success"] else "FAIL"
        print(f"{tag}  [{r['severity']}] {r['check_name']}: {seen}", flush=True)
    return not job.blocking_failures(results)


def run_evaluate(spark, as_of: str | None, run_id: str | None) -> bool:
    from subledger import evaluation, spark_io

    d, _ = spark_io.resolve_run(spark, date.fromisoformat(as_of) if as_of else None, run_id)
    report = evaluation.run(spark, d)
    print(json.dumps(report, indent=2, default=str), flush=True)
    guard = report["close_rate_guard"]
    if guard["triggered"]:
        print(f"CLOSE-RATE GUARD: rules close rate {guard['close_rate']} outside {guard['range']}: review before "
              f"committing", flush=True)
    return True


def _snapshots(spark, tables) -> dict[str, int]:
    from subledger import config, spark_io
    return {t: spark_io.current_snapshot(spark, config.table(t))[0] for t in tables}


def _diff(spark, table: str, a: int, b: int, where: str = "") -> tuple[int, int]:
    """Rows only in snapshot a, rows only in snapshot b (run columns excluded)."""
    from subledger import config, schema, spark_io
    cols = ", ".join(c for c, _ in schema.TABLES[table] if c not in spark_io.RUN_COLUMNS)
    q = lambda sid: f"SELECT {cols} FROM {config.table(table)} VERSION AS OF {sid} {where}"  # noqa: E731
    only_a = spark.sql(f"{q(a)} EXCEPT ALL {q(b)}").count()
    only_b = spark.sql(f"{q(b)} EXCEPT ALL {q(a)}").count()
    return only_a, only_b


def verify(spark, as_of: str, prefix_as_of: str) -> bool:
    ok = True
    tables = verify_tables()
    print(f"\n--- verify: run as of {prefix_as_of}", flush=True)
    run_pipeline(spark, prefix_as_of)
    snap_a = _snapshots(spark, tables)
    print(f"\n--- verify: run as of {as_of}", flush=True)
    run_pipeline(spark, as_of)
    snap_b = _snapshots(spark, [*tables, *SNAPSHOT_TABLES])
    print(f"\n--- verify: rerun as of {as_of}", flush=True)
    run_pipeline(spark, as_of)
    snap_c = _snapshots(spark, [*tables, *SNAPSHOT_TABLES])
    for t in [*tables, *SNAPSHOT_TABLES]:
        where = f"WHERE as_of = DATE'{as_of}'" if t in SNAPSHOT_TABLES else ""
        a, b = _diff(spark, t, snap_b[t], snap_c[t], where)
        same = a == 0 and b == 0
        part = " (as_of partition)" if where else ""
        print(f"{'PASS' if same else 'FAIL'}  rerun as of {as_of} reproduces {t}{part}:"
              f" {a} rows only in the first run, {b} only in the rerun"
              f"{'' if snap_b[t] != snap_c[t] else ' (no new snapshot)'}", flush=True)
        ok &= same
    for t, col in tables.items():
        where = f"WHERE {col} <= DATE'{prefix_as_of}'" if col else ""
        a, b = _diff(spark, t, snap_a[t], snap_c[t], where)
        same = a == 0 and b == 0
        scope = f"rows with {col} <= {prefix_as_of}" if col else "all rows"
        print(f"{'PASS' if same else 'FAIL'}  {t} {scope} unchanged by the run as of {as_of}: "
              f"{a} only before, {b} only after", flush=True)
        ok &= same
    return ok


def verify_incremental(spark, as_of: str, prefix_as_of: str) -> bool:
    """Phase 4c: settlement in full as of --prefix-as-of, then incremental as of --as-of, gives the
    same rows (run ids aside) as a full rebuild as of --as-of."""
    stl = load_job("generate_settlement.py")
    legs = load_job("generate_legs.py")
    tables = [*stl.WINDOW]

    def settle(d: str, mode: str) -> dict:
        run_id = legs.main(["--as-of", d], spark=spark)["run_id"]
        spark.catalog.clearCache()
        out = stl.main(["--run-id", run_id, "--mode", mode], spark=spark)
        spark.catalog.clearCache()
        print(f"settlement as of {d}: {out['mode']} (since {out['since']})", flush=True)
        return out

    print(f"\n--- verify-incremental: full as of {prefix_as_of}, incremental then full as of {as_of}", flush=True)
    settle(prefix_as_of, "full")
    inc = settle(as_of, "incremental")
    snap_i = _snapshots(spark, tables)
    settle(as_of, "full")
    snap_f = _snapshots(spark, tables)
    ok = inc["mode"] == "incremental"
    for t in tables:
        a, b = _diff(spark, t, snap_i[t], snap_f[t])
        same = a == 0 and b == 0
        print(f"{'PASS' if same else 'FAIL'}  {t}: incremental as of {as_of} = full rebuild: {a} rows only in the "
              f"incremental, {b} only in the full{'' if snap_i[t] != snap_f[t] else ' (no new snapshot)'}", flush=True)
        ok &= same
    return ok


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("stages", nargs="+", choices=["legs", *STAGE_JOBS, *CAI_STAGES, "dq", "checks", "evaluate", "verify",
                                                 "verify-incremental"])
    p.add_argument("--as-of", default=None)
    p.add_argument("--prefix-as-of", default=None, help="verify: the earlier as_of")
    p.add_argument("--run-id", default=None, help="settlement .. evaluate: the generate_legs run (default: latest)")
    p.add_argument("--warehouse", default=str(ROOT / "data" / "warehouse"))
    p.add_argument("--driver-memory", default="8g")
    p.add_argument("--sample", type=float, default=0.10,
                   help="share of Spend's customers read, keyed on cif (R35; default 0.10, 1 = the full book); "
                        "a sample writes the <prefix>_subl_*_smoke databases")
    mode = p.add_mutually_exclusive_group()
    mode.add_argument("--smoke", action="store_true", help="verify on the --sample (minutes; after each fix)")
    mode.add_argument("--full", action="store_true", help="verify on the full book (once before a commit)")
    args = p.parse_args()
    verifying = {"verify", "verify-incremental"} & set(args.stages)
    if verifying and not (args.as_of and args.prefix_as_of):
        sys.exit("verify needs --as-of and --prefix-as-of")
    if verifying and not (args.smoke or args.full):
        sys.exit("verify needs --smoke (the sample) or --full (the full book)")
    if not 0 < args.sample <= 1:
        sys.exit("--sample must be in (0, 1]")
    fraction = 1.0 if args.full else args.sample
    os.environ["SUBL_SAMPLE_FRACTION"] = str(fraction)   # read by subledger.config before its first use
    from subledger import config
    print(f"sample {fraction:g} of customers: sub-ledger databases {config.settings()['databases']['bronze']} ...",
          flush=True)

    spark = local_spark(Path(args.warehouse), args.driver_memory)
    spark.sparkContext.setLogLevel("WARN")
    jvm = spark.sparkContext._jvm
    jvm.org.apache.logging.log4j.core.config.Configurator.setLevel(
        "org.apache.iceberg.hadoop.HadoopTableOperations", jvm.org.apache.logging.log4j.Level.ERROR)
    ok, run_id = True, args.run_id
    try:
        for stage in args.stages:
            print(f"\n=== {stage} ===", flush=True)
            started = time.time()
            if stage == "legs":
                run_id = load_job("generate_legs.py").main(["--as-of", args.as_of] if args.as_of else [],
                                                           spark=spark)["run_id"]
            elif stage in STAGE_JOBS:
                job_args = (["--run-id", run_id] if run_id else []) + (
                    ["--as-of", args.as_of] if args.as_of and not run_id else [])
                run_stage(spark, stage, job_args)
            elif stage in CAI_STAGES:
                job_args = (["--run-id", run_id] if run_id else []) + (
                    ["--as-of", args.as_of] if args.as_of and not run_id else [])
                ok &= load_job(CAI_STAGES[stage], CAI_JOBS).main(job_args, spark=spark).get("ok", True)
            elif stage in ("dq", "checks"):
                ok &= run_dq(spark, args.as_of, run_id)
            elif stage == "evaluate":
                ok &= run_evaluate(spark, args.as_of, run_id)
            elif stage == "verify":
                ok &= verify(spark, args.as_of, args.prefix_as_of)
            elif stage == "verify-incremental":
                ok &= verify_incremental(spark, args.as_of, args.prefix_as_of)
            print(f"--- {stage} took {time.time() - started:.0f}s", flush=True)
    finally:
        spark.stop()
    if not ok:
        sys.exit("one or more checks failed")


if __name__ == "__main__":
    main()
