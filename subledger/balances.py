"""Daily balances and the trial balance from journal_line (Spark; build_balances and gl_rollup).

All three tables are dense (Decision 28): one row per account (card account, GL combination) per
day from its first day to as_of, so a balance on any day is a lookup and a day without movement
still has its row. closing = running sum of the day's movements; opening = the previous closing.
Account balances are in the customer's sign (deposit CR - DR, card DR - CR); the trial balance is
DR positive (Decision 8). Every value depends only on lines dated on or before the row's day, so
a later as_of leaves earlier rows unchanged.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from subledger import config

DEC = "decimal(18,2)"


def _zero() -> F.Column:
    return F.lit(0).cast(DEC)


def _dense(keys: DataFrame, start: F.Column, as_of: date) -> DataFrame:
    """keys with one row per day from start to as_of (none when start > as_of)."""
    return (keys.withColumn("_start", start).where(F.col("_start") <= F.lit(as_of))
            .withColumn("balance_date", F.explode(F.sequence("_start", F.lit(as_of))))
            .drop("_start"))


def _moves(jl: DataFrame, keys: list[str], as_of: date) -> DataFrame:
    return (jl.where(F.col("posting_date") <= F.lit(as_of))
            .groupBy(*keys, F.col("posting_date").alias("balance_date"))
            .agg(F.sum("dr_amount").cast(DEC).alias("dr_total"), F.sum("cr_amount").cast(DEC).alias("cr_total"),
                 F.count("*").alias("n_lines")))


def _running(df: DataFrame, keys: list[str], move: F.Column) -> DataFrame:
    w = Window.partitionBy(*keys).orderBy("balance_date").rowsBetween(Window.unboundedPreceding, 0)
    return (df.fillna(0, ["n_lines"])
            .withColumn("dr_total", F.coalesce("dr_total", _zero()))
            .withColumn("cr_total", F.coalesce("cr_total", _zero()))
            .withColumn("_move", move)
            .withColumn("closing_balance", F.sum("_move").over(w).cast(DEC))
            .withColumn("opening_balance", (F.col("closing_balance") - F.col("_move")).cast(DEC)))


def account_daily(jl: DataFrame, accounts: DataFrame, as_of: date, run_id: str) -> DataFrame:
    """account_balance_daily: deposit accounts from max(opened_on, opening_date) (R9)."""
    g = config.settings()["generator"]
    opening = date.fromisoformat(g["opening_date"])
    od_products = [p.strip() for p in str(g["od_facility_products"]).split(",") if p.strip()]
    control = F.coalesce(*[F.when(F.col("product") == p, F.lit(config.control_gl(p)))
                           for p in config.deposit_products()])
    keys = accounts.select("account_id", "cif", "product", "branch_code", "opened_on")
    days = _dense(keys, F.greatest("opened_on", F.lit(opening)), as_of)
    moves = _moves(jl.where(F.col("account_id").isNotNull()), ["account_id"], as_of)
    rows = _running(days.join(moves, ["account_id", "balance_date"], "left"), ["account_id"],
                    F.col("cr_total") - F.col("dr_total"))
    negative = F.col("closing_balance") < 0
    in_od = F.col("product").isin(od_products)
    return rows.select("account_id", "balance_date", "cif", "product", "branch_code", control.alias("gl_code"),
                       "opening_balance", "dr_total", "cr_total", "closing_balance",
                       F.col("n_lines").cast("int").alias("n_lines"),
                       (negative & ~in_od).alias("insufficient_funds_flag"), (negative & in_od).alias("overdrawn_flag"),
                       F.lit(run_id).alias("run_id"))


def card_daily(jl: DataFrame, card_account: DataFrame, as_of: date, run_id: str) -> DataFrame:
    """card_account_balance_daily, with the latest statement on or before each day: the statement
    date is the card's statement_day after issue (simulate.card_statement_dates), statement_balance
    its closing balance, min_due the generator's rule and due_date + card_due_days."""
    g = config.settings()["generator"]
    opening, start = date.fromisoformat(g["opening_date"]), date.fromisoformat(g["history_start"])
    keys = card_account.select("card_account_id", "cif", "network", "credit_limit", "issued_on", "statement_day")
    days = _dense(keys, F.greatest("issued_on", F.lit(opening)), as_of)
    moves = _moves(jl.where(F.col("card_account_id").isNotNull()), ["card_account_id"], as_of)
    rows = _running(days.join(moves, ["card_account_id", "balance_date"], "left"), ["card_account_id"],
                    F.col("dr_total") - F.col("cr_total"))
    is_stmt = ((F.dayofmonth("balance_date") == F.col("statement_day")) & (F.col("balance_date") > F.col("issued_on"))
               & (F.col("balance_date") >= F.greatest("issued_on", F.lit(start))))
    w = Window.partitionBy("card_account_id").orderBy("balance_date").rowsBetween(Window.unboundedPreceding, 0)
    rows = (rows.withColumn("_stmt_date", F.last(F.when(is_stmt, F.col("balance_date")), ignorenulls=True).over(w))
            .withColumn("statement_balance",
                        F.last(F.when(is_stmt, F.col("closing_balance")), ignorenulls=True).over(w)))
    stmt = F.col("statement_balance")
    pct_due = (F.ceil(stmt * F.lit(100) * F.lit(float(g["card_min_due_pct"]))) / F.lit(100)).cast(DEC)
    min_due = F.when(stmt > 0, F.least(stmt, F.greatest(pct_due, F.lit(float(g["card_min_due_floor"])).cast(DEC))))
    min_due = F.when(stmt.isNotNull(), F.coalesce(min_due, _zero()))
    return rows.select("card_account_id", "balance_date", "cif", "network", "opening_balance", "dr_total", "cr_total",
                       "closing_balance", "credit_limit", "statement_balance", min_due.cast(DEC).alias("min_due"),
                       F.date_add("_stmt_date", int(g["card_due_days"])).alias("due_date"),
                       F.col("n_lines").cast("int").alias("n_lines"), F.lit(run_id).alias("run_id"))


TB_KEYS = ["gl_code", "gl_sub_key", "branch_code", "product"]


def trial_balance(jl: DataFrame, as_of: date, run_id: str) -> DataFrame:
    """trial_balance_daily: per (GL, sub key, branch, product) from the day the combination first
    moves, DR positive."""
    moves = _moves(jl, TB_KEYS, as_of)
    combos = moves.groupBy(*TB_KEYS).agg(F.min("balance_date").alias("_first"))
    days = _dense(combos, F.col("_first"), as_of).drop("_first")
    keys = [*TB_KEYS, "balance_date"]
    m = moves.select(*[F.col(k).alias(f"_m_{k}") for k in keys], "dr_total", "cr_total", "n_lines")
    on = [F.col(k).eqNullSafe(F.col(f"_m_{k}")) for k in keys]
    joined = days.join(m, on, "left").select(*keys, "dr_total", "cr_total", "n_lines")
    rows = _running(joined, TB_KEYS, F.col("dr_total") - F.col("cr_total"))
    return rows.select("balance_date", *TB_KEYS, "opening_balance", "dr_total", "cr_total", "closing_balance",
                       F.col("n_lines").cast("bigint").alias("n_lines"), F.lit(run_id).alias("run_id"))
