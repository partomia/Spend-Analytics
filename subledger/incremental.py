"""Incremental writes (Phase 4c, docs/SUBLEDGER_SIZING.md).

Prefix stability (Decision 42, R17) means a row dated on or before the previous as_of never changes
when a later as_of runs. A stage can then recompute only the inputs that can still produce a row
dated after its tables' high-water mark (the lookback window), and replace just those rows: a DELETE
of the rows dated after the mark, then an append. Both prune by the tables' month partitions.

The high-water mark is read from the stage's own tables (the earliest of their latest dates), not
from the previous run, so a missed night or a run that stopped between two writes is recomputed
from where its tables really end. A full rebuild stays available (--mode full) and runs weekly,
when the run date (not the as_of) is incremental.full_rebuild_weekday.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from subledger import config, spark_io

logger = logging.getLogger(__name__)

MODES = ("auto", "full", "incremental")


def settlement_window_days() -> int:
    """Days before the first new date whose items can still settle in it: a chargeback's recovery
    line is the latest (chargeback_days_max + chargeback_recovery_days_max after the card spend);
    the timing lag and a day of margin cover every other line, leg and answer-key row."""
    s = config.settings()["settlement"]
    return (int(s["chargeback_days_max"]) + int(s["chargeback_recovery_days_max"])
            + int(s["timing_lag_days_max"]) + 1)


def high_water(spark: SparkSession, table: str, col: str, where: Column | None = None) -> date | None:
    """The latest `col` in the table (None: no table or no rows)."""
    name = config.table(table)
    if not spark.catalog.tableExists(name):
        return None
    df = spark.table(name)
    return (df.where(where) if where is not None else df).agg(F.max(col)).first()[0]


def previous_version(spark: SparkSession, as_of: date) -> str | None:
    """generator.version of the latest run before as_of (None: no earlier run or not recorded)."""
    row = (spark.table(config.table("source_snapshot")).where(F.col("as_of") < F.lit(as_of))
           .orderBy(F.col("as_of").desc(), F.col("pinned_at").desc()).select("generator_version").first())
    return None if row is None else row[0]


def choose(requested: str, as_of: date, marks: dict[str, date | None], prev_version: str | None,
           settings: dict | None = None, run_date: date | None = None) -> tuple[str, date | None, str]:
    """(mode, since, reason). since is the high-water mark the incremental run rewrites after.
    run_date: the day the run is for (the DAG's run date; default today, UTC), whose weekday picks
    the weekly full rebuild. --mode incremental refuses (SystemExit) where auto falls back to a
    full rebuild."""
    if requested not in MODES:
        raise ValueError(f"mode {requested!r}: one of {MODES}")
    if requested == "full":
        return "full", None, "--mode full"
    s = settings or config.settings()
    inc = s.get("incremental") or {}
    version = str(s["generator"]["version"])

    def full(reason: str) -> tuple[str, None, str]:
        if requested == "incremental":
            raise SystemExit(f"--mode incremental refused: {reason}; run --mode full")
        return "full", None, reason

    if requested == "auto":
        if not inc.get("enabled"):
            return "full", None, "incremental.enabled is off"
        run_date = run_date or datetime.now(timezone.utc).date()
        if run_date.strftime("%A").lower() == str(inc.get("full_rebuild_weekday", "")).lower():
            return "full", None, f"weekly full rebuild (run date {run_date} is a {run_date:%A})"
    if prev_version is not None and str(prev_version) != version:
        return full(f"generator.version {version} differs from the previous run's {prev_version}")
    missing = sorted(t for t, d in marks.items() if d is None)
    if missing:
        return full(f"no rows yet in {', '.join(missing)}")
    ahead = sorted(t for t, d in marks.items() if d > as_of)
    if ahead:
        return full(f"{', '.join(ahead)} already hold rows after {as_of}")
    since = min(marks.values())
    return "incremental", since, f"rows dated after {since}"


def resolve(spark: SparkSession, requested: str, as_of: date, marks: dict[str, date | None],
            run_date: date | None = None) -> tuple[str, date | None, str]:
    mode, since, reason = choose(requested, as_of, marks, previous_version(spark, as_of), run_date=run_date)
    logger.info("mode %s as of %s: %s (high-water marks %s)", mode, as_of, reason,
                {t: str(d) for t, d in marks.items()})
    return mode, since, reason


def window_start(since: date, days: int) -> date:
    """The first date whose inputs are recomputed for rows dated after since."""
    return since + timedelta(days=1) - timedelta(days=days)


def write_window(spark: SparkSession, df: DataFrame, table: str, col: str, since: date,
                 scope: str | None = None) -> None:
    """Replace the rows dated after since (and in scope, a predicate on alias t) with df's."""
    target = config.table(table)
    spark_io.sync_columns(spark, target, table)
    pred = f"t.{col} > DATE'{since}'" + (f" AND ({scope})" if scope else "")
    spark.sql(f"DELETE FROM {target} t WHERE {pred}")
    spark_io.conform(df.where(F.col(col) > F.lit(since)), table).writeTo(target).append()
    logger.info("replaced the rows of %s with %s > %s", target, col, since)
