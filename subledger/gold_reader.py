"""How the pandas-only CAI jobs reach the sub-ledger tables (R44, Decision 64).

One SQL dialect, run by Impala on CAI (ImpalaGold) and by Spark SQL locally and in the tests
(SparkGold), so the tests run the queries the cluster runs. Each table a job reads is pinned to its
current Iceberg snapshot on first use (Impala: REFRESH, then DESCRIBE HISTORY) and every later
read of it goes through the pin: one run reads one version of each table, and the pins are the
snapshot ids the run reports. No pyspark import here: the CAI jobs run without the Spark add-on.
"""

from __future__ import annotations

import logging
import math
import time
from datetime import date, timedelta
from decimal import Decimal

import pandas as pd

from subledger import config, schema

logger = logging.getLogger(__name__)

INSERT_CHUNK = 1000
FETCH_ROWS = 50_000


def lit(value, typ: str) -> str:
    """A SQL literal of value for a column of schema type typ."""
    if value is None or value is pd.NA or value is pd.NaT or (isinstance(value, float) and math.isnan(value)):
        return "NULL"
    if typ == "DOUBLE":
        return f"CAST({float(value)!r} AS DOUBLE)"
    if typ in ("INT", "BIGINT"):
        return str(int(value))
    if typ.startswith("DECIMAL"):
        return f"CAST({Decimal(str(value))} AS {typ})"
    if typ == "BOOLEAN":
        return "true" if bool(value) else "false"
    if typ == "DATE":
        return f"DATE'{pd.Timestamp(value).date().isoformat()}'"
    if typ == "TIMESTAMP":
        return f"CAST('{pd.Timestamp(value).strftime('%Y-%m-%d %H:%M:%S')}' AS TIMESTAMP)"
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def d(value: date) -> str:
    return f"DATE'{value}'"


def retention_predicate(as_of: date) -> str:
    """The as_of partitions a run at as_of drops (R22; R44 for match_training_labelled and
    match_scoring_set): older than the last recon.retain_daily_as_of daily dates, except month-ends
    when recon.retain_month_ends. Later partitions are never dropped. Spark SQL and Impala both
    run it."""
    r = config.settings()["recon"]
    cut = as_of - timedelta(days=int(r["retain_daily_as_of"]))
    keep_month_end = " AND as_of != last_day(as_of)" if r["retain_month_ends"] else ""
    return f"as_of <= DATE'{cut}'{keep_month_end}"


def _typed(df: pd.DataFrame, table: str) -> pd.DataFrame:
    """Dates as datetime.date, numbers as float or int (NaN for NULL), booleans as pandas' nullable
    boolean: the same frame from either engine."""
    types = dict(schema.TABLES.get(table, []))
    for c in df.columns:
        t = types.get(c)
        if t == "DATE" or (t is None and c in ("as_of", "score_date", "ops_date", "action_date")):
            df[c] = pd.to_datetime(df[c]).dt.date
        elif t in ("INT", "BIGINT", "DOUBLE") or (t or "").startswith("DECIMAL"):
            df[c] = pd.to_numeric(df[c].map(lambda v: float(v) if isinstance(v, Decimal) else v), errors="coerce")
        elif t == "BOOLEAN":
            df[c] = df[c].astype("boolean")
        elif df[c].dtype == object and df[c].map(lambda v: isinstance(v, Decimal)).any():
            df[c] = df[c].map(lambda v: float(v) if isinstance(v, Decimal) else v).astype(float)
    return df


class Gold:
    """src(name): the table expression of a pinned read; query(sql): a pandas frame."""

    def __init__(self):
        self.pins: dict[str, int | None] = {}

    # -- engine specifics
    def _pin(self, name: str) -> int | None:
        raise NotImplementedError

    def _table_expr(self, name: str, snapshot: int | None) -> str:
        raise NotImplementedError

    def query(self, sql: str) -> pd.DataFrame:
        raise NotImplementedError

    def execute(self, sql: str) -> None:
        raise NotImplementedError

    def ensure(self, table: str) -> None:
        raise NotImplementedError

    # -- shared
    def src(self, name: str) -> str:
        if name not in self.pins:
            self.pins[name] = self._pin(name)
            logger.info("pinned %s at snapshot %s", name, self.pins[name])
        return self._table_expr(name, self.pins[name])

    def read(self, table: str, where: str | None = None, columns: list[str] | None = None,
             order: str | None = None) -> pd.DataFrame:
        cols = ", ".join(f"`{c}`" for c in columns) if columns else "*"
        sql = (f"SELECT {cols} FROM {self.src(table)} t" + (f" WHERE {where}" if where else "")
               + (f" ORDER BY {order}" if order else ""))
        return _typed(self.query(sql), table)

    def latest_as_of(self, table: str, run_id: str | None = None) -> date | None:
        where = f" WHERE run_id = {lit(run_id, 'STRING')}" if run_id else ""
        v = self.query(f"SELECT MAX(as_of) AS a FROM {self.src(table)} t{where}")["a"].iloc[0]
        return None if v is None or pd.isna(v) else pd.Timestamp(v).date()

    def resolve(self, table: str, as_of: date | None, run_id: str | None) -> date:
        """The as_of given, else the one the run wrote, else the table's latest."""
        found = as_of or self.latest_as_of(table, run_id) or (self.latest_as_of(table) if not run_id else None)
        if found is None:
            raise SystemExit(f"{config.table(table)} has no rows{f' of run {run_id}' if run_id else ''}: "
                             f"run the CDE stage build-training-set first")
        return found

    def _insert(self, table: str, df: pd.DataFrame) -> None:
        cols = schema.TABLES[table]
        names = ", ".join(f"`{c}`" for c, _ in cols)
        recs = df.reindex(columns=[c for c, _ in cols]).to_dict("records")
        for i in range(0, len(recs), INSERT_CHUNK):
            values = ",\n".join("(" + ", ".join(lit(r[c], t) for c, t in cols) + ")" for r in recs[i:i + INSERT_CHUNK])
            self.execute(f"INSERT INTO {config.table(table)} ({names}) VALUES {values}")

    def replace(self, table: str, df: pd.DataFrame, where: str) -> None:
        """Delete the rows where names, insert df: an as_of partition, a run's row."""
        self.ensure(table)
        self.execute(f"DELETE FROM {config.table(table)} WHERE {where}")
        if len(df):
            self._insert(table, df)
        logger.info("wrote %d rows to %s (%s)", len(df), config.table(table), where)

    def write_snapshot(self, table: str, df: pd.DataFrame, as_of: date) -> None:
        """Replace the as_of partition, then drop the partitions retention_predicate names."""
        self.replace(table, df, f"as_of = {d(as_of)}")
        self.execute(f"DELETE FROM {config.table(table)} WHERE {retention_predicate(as_of)}")

    def write_run(self, table: str, df: pd.DataFrame) -> None:
        """A row per (run_date, run_id): subl_model_run."""
        for r in df[["run_date", "run_id"]].drop_duplicates().itertuples():
            self.replace(table, df[(df["run_date"] == r.run_date) & (df["run_id"] == r.run_id)],
                         f"run_date = {d(r.run_date)} AND run_id = {lit(r.run_id, 'STRING')}")


class ImpalaGold(Gold):
    """CDW Impala through the sub-ledger's impala settings (SUBL_IMPALA_*)."""

    def __init__(self, cfg: dict | None = None):
        super().__init__()
        from spend.storage import ImpalaStorage
        self.st = ImpalaStorage(cfg or config.settings()["impala"])

    def _pin(self, name: str) -> int | None:
        t = config.table(name)
        self.st.execute(f"REFRESH {t}")
        hist = self.st.query(f"DESCRIBE HISTORY {t}")
        if hist.empty:
            return None
        cur = hist[hist["is_current_ancestor"].astype(str).str.upper() == "TRUE"] if "is_current_ancestor" in hist \
            else hist
        return int((cur if len(cur) else hist).iloc[-1]["snapshot_id"])

    def _table_expr(self, name: str, snapshot: int | None) -> str:
        t = config.table(name)
        return f"{t} FOR SYSTEM_VERSION AS OF {snapshot}" if snapshot is not None else t

    def query(self, sql: str) -> pd.DataFrame:
        started = time.time()
        logger.info("impala: %s", " ".join(sql.split())[:300])
        cur = self.st._connect().cursor()
        try:
            if hasattr(cur, "set_arraysize"):
                cur.set_arraysize(FETCH_ROWS)
            cur.execute(sql)
            if cur.description is None:
                return pd.DataFrame()
            cols = [c[0].split(".")[-1] for c in cur.description]
            df = pd.DataFrame(cur.fetchall(), columns=cols)
            logger.info("impala: %d rows x %d columns in %.1f s", len(df), len(cols), time.time() - started)
            return df
        finally:
            cur.close()

    def execute(self, sql: str) -> None:
        self.st.execute(sql)

    def ensure(self, table: str) -> None:
        t = config.table(table)
        cols = ", ".join(f"`{c}` {typ}" for c, typ in schema.TABLES[table])
        part = schema.PARTITION.get(table)
        spec = ""
        if part:
            transform, col = part
            spec = f" PARTITIONED BY SPEC ({col if transform == 'identity' else f'{transform.upper()}({col})'})"
        self.st.execute(f"CREATE TABLE IF NOT EXISTS {t} ({cols}){spec} STORED AS ICEBERG "
                        f"TBLPROPERTIES ('format-version'='2')")
        have = {str(c).lower() for c in self.st.query(f"DESCRIBE {t}")["name"]}
        added = [(c, typ) for c, typ in schema.TABLES[table] if c.lower() not in have]
        if added:
            self.st.execute(f"ALTER TABLE {t} ADD COLUMNS ({', '.join(f'`{c}` {typ}' for c, typ in added)})")
            logger.info("added columns %s to %s", [c for c, _ in added], t)


class SparkGold(Gold):
    """Spark SQL over the catalog, or over frames by table name (the tests' temp views)."""

    def __init__(self, spark, frames: dict | None = None):
        super().__init__()
        self.spark, self.frames = spark, frames
        self._views: dict[str, str] = {}

    def _pin(self, name: str) -> int | None:
        if self.frames is not None:
            return None
        from subledger import spark_io
        try:
            return int(spark_io.current_snapshot(self.spark, config.table(name))[0])
        except Exception:               # a plain (non-Iceberg) local table has no snapshots
            return None

    def _table_expr(self, name: str, snapshot: int | None) -> str:
        if self.frames is not None:
            if name not in self._views:
                v = f"_gold_{name}"
                self.frames[name].createOrReplaceTempView(v)
                self._views[name] = v
            return self._views[name]
        t = config.table(name)
        return f"{t} VERSION AS OF {snapshot}" if snapshot is not None else t

    def query(self, sql: str) -> pd.DataFrame:
        return self.spark.sql(sql).toPandas()

    def execute(self, sql: str) -> None:
        self.spark.sql(sql)

    def ensure(self, table: str) -> None:
        pass

    def _frame(self, table: str, df: pd.DataFrame):
        """df as a Spark frame of the table's schema: decimals arrive as floats, cast after."""
        from subledger import spark_io
        cols = schema.TABLES[table]
        ddl = ", ".join(f"{c} {'double' if t.startswith('DECIMAL') else schema.SPARK_TYPE[t]}" for c, t in cols)
        return spark_io.conform(self.spark.createDataFrame(df.reindex(columns=[c for c, _ in cols]), ddl), table)

    def write_snapshot(self, table: str, df: pd.DataFrame, as_of: date) -> None:
        from subledger import spark_io
        if self.frames is not None:
            self.frames[table] = self._frame(table, df)
        else:
            spark_io.write_snapshot(self.spark, self._frame(table, df), table, as_of)

    def write_run(self, table: str, df: pd.DataFrame) -> None:
        from subledger import spark_io
        if self.frames is not None:
            self.frames[table] = self._frame(table, df)
        else:
            spark_io.write_table(self.spark, self._frame(table, df), table, delete_missing=False)


def connect(spark=None) -> Gold:
    """SparkGold when a session is given (local runs, tests), else ImpalaGold (CAI)."""
    return SparkGold(spark) if spark is not None else ImpalaGold()
