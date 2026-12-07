"""Writing sub-ledger tables and pinning the Spend sources (Spark, CDE and run_subl_local.py).

Writes follow build_gold_features.bootstrap_or_merge: the first run creates the Iceberg table
(partitioned as subledger/schema.py PARTITION says), later runs MERGE on the natural keys
(schema.MERGE_KEYS), update only rows whose values changed and, for tables rebuilt in full,
delete the rows the run no longer produces. Run ids are not compared, so a rerun that produces
the same rows commits no change.
"""

from __future__ import annotations

import logging
from datetime import date, datetime, timedelta, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from subledger import config, schema
from subledger.gold_reader import retention_predicate  # noqa: F401  (re-exported)

logger = logging.getLogger(__name__)

RUN_COLUMNS = {"run_id", "created_run_id", "assigned_run_id", "pinned_at"}
# key in config tables -> what the sub-ledger reads (schema.SOURCE_CONTRACT names the columns)
SOURCES = ("src_spend_event", "src_account", "src_customer", "src_card_master", "src_atm_txn",
           "src_atm_location", "src_pincode_geo", "src_calendar_weekly")
# how long a pinned Spend snapshot must survive (R36): a rerun or replay of a run up to a week old
PIN_RETENTION_DAYS = 7


def conform(df: DataFrame, table: str) -> DataFrame:
    """The table's columns, in schema order and types."""
    return df.select(*[F.col(c).cast(schema.SPARK_TYPE[t]).alias(c) for c, t in schema.TABLES[table]])


def _partition_sql(table: str) -> str:
    part = schema.PARTITION[table]
    if not part:
        return ""
    transform, col = part
    return f"PARTITIONED BY ({col if transform == 'identity' else f'{transform}s({col})'})"


def _tblproperties(table: str) -> str:
    mode = schema.write_mode(table)
    return ("TBLPROPERTIES ('format-version'='2', "
            + ", ".join(f"'write.{op}.mode'='{mode}'" for op in ("merge", "update", "delete")) + ")")


def sync_columns(spark: SparkSession, target: str, table: str) -> None:
    """Bring an existing table's columns to schema.py's."""
    have = set(spark.table(target).columns)
    added = [(c, t) for c, t in schema.TABLES[table] if c not in have]
    if added:   # additive schema change: new columns, NULL in existing rows
        spark.sql(f"ALTER TABLE {target} ADD COLUMNS ("
                  + ", ".join(f"{c} {schema.SPARK_TYPE[t]}" for c, t in added) + ")")
        logger.info("added columns %s to %s", [c for c, _ in added], target)
    gone = sorted(have - {c for c, _ in schema.TABLES[table]})
    if gone:    # a column schema.py no longer has: dropped, so no row keeps its old values
        spark.sql(f"ALTER TABLE {target} DROP COLUMNS ({', '.join(gone)})")
        logger.info("dropped columns %s from %s", gone, target)


def write_table(spark: SparkSession, df: DataFrame, table: str, delete_missing: bool = True,
                delete_scope: str | None = None) -> None:
    """delete_scope: a predicate on the target row (alias t) limiting which rows the run owns and
    may delete, for tables two jobs write (generated_leg) or snapshots per as_of."""
    target = config.table(table)
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {target.split('.')[0]}")
    view = f"_src_{table}"
    conform(df, table).createOrReplaceTempView(view)
    keys = schema.MERGE_KEYS[table]
    if spark.catalog.tableExists(target):
        sync_columns(spark, target, table)
        every = [c for c, _ in schema.TABLES[table]]
        cols = [c for c in every if c not in keys and c not in RUN_COLUMNS]
        on = " AND ".join(f"t.{c} <=> s.{c}" for c in keys)   # trial_balance_daily keys can be NULL
        changed = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in cols)
        spark.sql(f"""
            MERGE INTO {target} t
            USING {view} s
            ON {on}
            WHEN MATCHED AND ({changed}) THEN UPDATE SET {", ".join(f"t.{c} = s.{c}" for c in every)}
            WHEN NOT MATCHED THEN INSERT ({", ".join(every)}) VALUES ({", ".join(f"s.{c}" for c in every)})
            {f"WHEN NOT MATCHED BY SOURCE {f'AND ({delete_scope}) ' if delete_scope else ''}THEN DELETE"
             if delete_missing else ""}
        """)
        logger.info("merged into %s", target)
    else:
        spark.sql(f"""
            CREATE TABLE {target}
            USING iceberg
            {_partition_sql(table)}
            {_tblproperties(table)}
            AS SELECT * FROM {view}
        """)
        logger.info("created %s", target)


def write_snapshot(spark: SparkSession, df: DataFrame, table: str, as_of: date) -> None:
    """A snapshot table (R17): replace the as_of partition, then drop the partitions retention_predicate
    names (on the cluster, Iceberg expire_snapshots then frees the files)."""
    write_table(spark, df, table, delete_scope=f"t.as_of = DATE'{as_of}'")
    spark.sql(f"DELETE FROM {config.table(table)} WHERE {retention_predicate(as_of)}")


def partition_sizes(spark: SparkSession, table: str) -> list[dict]:
    """Rows and bytes of each partition (as_of, or the table's identity partition column)."""
    col = schema.PARTITION[table][1]
    rows = spark.sql(f"SELECT partition.{col} AS p, SUM(record_count) AS n, SUM(file_size_in_bytes) AS bytes "
                     f"FROM {config.table(table)}.files GROUP BY partition.{col} ORDER BY p").collect()
    return [{col: str(r["p"]), "rows": int(r["n"]), "bytes": int(r["bytes"])} for r in rows]


class Scratch:
    """stage(df, name) for jobs whose intermediates must survive a lost executor (R45): each is
    written to a gold table tmp_<job>_<name>_<run> and read back; drop() removes them at the end.
    A name is staged once per run: every caller in one run passes the same inputs under a name."""

    def __init__(self, spark: SparkSession, job: str, run_id: str):
        self.spark, self.made = spark, {}
        self.prefix = f"{config.table('match_candidate').split('.')[0]}.tmp_{job}_"
        self.suffix = "_" + "".join(ch for ch in run_id if ch.isalnum())[-12:].lower()

    def __call__(self, df: DataFrame, name: str) -> DataFrame:
        if name not in self.made:
            t = f"{self.prefix}{name}{self.suffix}"
            df.createOrReplaceTempView(f"_scratch_{name}")
            self.spark.sql(f"DROP TABLE IF EXISTS {t}")
            self.spark.sql(f"CREATE TABLE {t} USING iceberg AS SELECT * FROM _scratch_{name}")
            self.made[name] = t
            logger.info("staged %s", t)
        return self.spark.table(self.made[name])

    def drop(self) -> None:
        for t in self.made.values():
            self.spark.sql(f"DROP TABLE IF EXISTS {t} PURGE")
        self.made = {}


_SHIPPED: set[str] = set()


def ship_package(spark: SparkSession) -> None:
    """Executors import subledger inside pandas UDFs and applyInPandas: send them the package, once
    per session (Spark refuses a second subledger.zip whose bytes differ)."""
    import shutil
    import tempfile
    from pathlib import Path

    sc = spark.sparkContext
    if sc.applicationId in _SHIPPED:
        return
    _SHIPPED.add(sc.applicationId)
    tmp = Path(tempfile.mkdtemp())
    shutil.copytree(config.ROOT / "subledger", tmp / "subledger", ignore=shutil.ignore_patterns("__pycache__"))
    spark.sparkContext.addPyFile(shutil.make_archive(str(tmp / "subledger"), "zip", tmp, "subledger"))


def current_snapshot(spark: SparkSession, name: str) -> tuple[int, datetime]:
    row = spark.sql(f"SELECT snapshot_id, made_current_at FROM {name}.history WHERE is_current_ancestor "
                    f"ORDER BY made_current_at DESC LIMIT 1").first()
    return int(row[0]), row[1]


def pin_sources(spark: SparkSession, run_id: str, as_of: date) -> dict[str, int]:
    """Record the current snapshot of every Spend source (subl_ref.source_snapshot) for this run,
    with the generator version that built it."""
    pinned_at = datetime.now(timezone.utc).replace(tzinfo=None)
    version = str(config.settings()["generator"]["version"])
    rows = []
    for key in SOURCES:
        name = config.table(key)
        sid, ts = current_snapshot(spark, name)
        n = spark.sql(f"SELECT COUNT(*) FROM {name} VERSION AS OF {sid}").first()[0]
        rows.append((run_id, as_of, key, sid, ts, n, pinned_at, version))
        logger.info("pinned %s at snapshot %d (%d rows)", name, sid, n)
    df = spark.createDataFrame(rows, schema.spark_ddl("source_snapshot"))
    write_table(spark, df, "source_snapshot", delete_missing=False)
    return {r[2]: r[3] for r in rows}


def read_pins(spark: SparkSession, run_id: str) -> dict[str, int]:
    rows = spark.table(config.table("source_snapshot")).where(F.col("run_id") == run_id).collect()
    pins = {r["source_table"]: int(r["snapshot_id"]) for r in rows}
    missing = set(SOURCES) - set(pins)
    if missing:
        raise SystemExit(f"run {run_id}: no source snapshot for {sorted(missing)}; run generate_legs first")
    return pins


def latest_run_id(spark: SparkSession, as_of: date) -> str:
    row = (spark.table(config.table("source_snapshot")).where(F.col("as_of") == F.lit(as_of))
           .orderBy(F.col("pinned_at").desc()).select("run_id").first())
    if row is None:
        raise SystemExit(f"no pinned sources for as_of {as_of}; run generate_legs first")
    return row[0]


def resolve_run(spark: SparkSession, as_of: date | None, run_id: str | None) -> tuple[date, str]:
    """(as_of, run_id) of a downstream stage: the given run's as_of, or the latest run for as_of
    (default: the last txn_date in spend_event)."""
    if run_id is None:
        if as_of is None:
            as_of = spark.table(config.table("src_spend_event")).agg(F.max("txn_date")).first()[0]
        return as_of, latest_run_id(spark, as_of)
    if as_of is None:
        row = spark.table(config.table("source_snapshot")).where(F.col("run_id") == run_id).select("as_of").first()
        if row is None:
            raise SystemExit(f"unknown run {run_id}; run generate_legs first")
        as_of = row[0]
    return as_of, run_id


def expired_pins(pins: dict[str, int], existing: dict[str, set[int]]) -> list[str]:
    """The pinned sources whose snapshot is no longer in the table's metadata, as "key@snapshot_id"."""
    return sorted(f"{key}@{sid}" for key, sid in pins.items() if sid not in existing.get(key, set()))


def check_pins(spark: SparkSession, pins: dict[str, int]) -> None:
    """R36 pre-flight: fail fast, before any read, if Spend expired a snapshot this run pinned."""
    existing = {key: {int(r[0]) for r in spark.sql(f"SELECT snapshot_id FROM {config.table(key)}.snapshots")
                      .collect()} for key in pins}
    gone = expired_pins(pins, existing)
    if gone:
        raise SystemExit(f"pinned Spend snapshots no longer exist: {', '.join(gone)}. Spend expired them; its "
                         f"retention must keep at least {PIN_RETENTION_DAYS} days (R36). Rerun generate_legs "
                         "for this as_of to pin the current snapshots.")


def read_sources(spark: SparkSession, pins: dict[str, int]) -> dict[str, DataFrame]:
    """The Spend sources at their pinned snapshots, keyed without the src_ prefix (a smoke run's
    keyed sample of customers, R35)."""
    check_pins(spark, pins)
    src = {key.removeprefix("src_"): spark.sql(f"SELECT * FROM {config.table(key)} VERSION AS OF {sid}")
           for key, sid in pins.items()}
    return sample(src, config.sample_fraction())


def sample(src: dict[str, DataFrame], fraction: float) -> dict[str, DataFrame]:
    """The customers with u(seed, 'sample', cif) < fraction and what belongs to them: their accounts and
    events, the cards of those accounts and the ATM transactions of those events (R35). Reference
    tables stay whole. The same fraction always keeps the same customers."""
    if fraction >= 1:
        return src
    from subledger import keyed
    seed = int(config.settings()["generator"]["seed"])
    out = dict(src)
    out["customer"] = src["customer"].where(keyed.u_col(seed, F.lit("sample"), "cif") < F.lit(fraction))
    cifs = out["customer"].select("cif")
    out["account"] = src["account"].join(cifs, "cif", "left_semi")
    out["spend_event"] = src["spend_event"].join(cifs, "cif", "left_semi")
    if "card_master" in src:
        out["card_master"] = src["card_master"].join(out["account"].select("account_id"), "account_id", "left_semi")
    if "atm_txn" in src:
        out["atm_txn"] = src["atm_txn"].join(out["spend_event"].select(F.col("event_id").alias("txn_id")), "txn_id",
                                             "left_semi")
    return out
