"""Hard DQ checks of the journal that need nothing but journal_line and the events (Spark).

Phase 1 runs checks 1, 3 and 4 from run_subl_local.py; Phase 2's dq_check_subl wraps the same
functions in Great Expectations and writes subl_ref.dq_results. Each returns
{"check", "passed", "detail", **numbers}. Amounts are DECIMAL, so equality is exact.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from subledger import config


def journals_balance(jl: DataFrame) -> dict:
    """Check 1: every journal_id balances and the trial balance nets to zero each day."""
    bad = jl.groupBy("journal_id").agg((F.sum("dr_amount") - F.sum("cr_amount")).alias("d")).where("d != 0").count()
    days = jl.groupBy("posting_date").agg((F.sum("dr_amount") - F.sum("cr_amount")).alias("d"))
    bad_days = days.where("d != 0").count()
    n_days = days.count()
    return {"check": "1 journals balance, trial balance nets to zero daily", "passed": bad == 0 and bad_days == 0,
            "detail": f"{bad} unbalanced journals; {bad_days} of {n_days} days with a non-zero trial balance",
            "unbalanced_journals": bad, "nonzero_days": bad_days}


def events_posted_once(jl: DataFrame, spend_event: DataFrame, as_of: date) -> dict:
    """Check 3: every spend_event up to as_of is posted exactly once (count and amount by txn_date).
    The posted amount is line 1 of the posting journal (DR, basis amount, for every spend rule)."""
    ev = (spend_event.where(F.col("txn_date") <= F.lit(as_of))
          .groupBy(F.col("txn_date").alias("d"))
          .agg(F.count("*").alias("ev_n"), F.sum(F.col("amount").cast("decimal(18,2)")).alias("ev_amt")))
    first = jl.where((F.col("source_kind") == "spend_event") & (F.col("leg") == "posting") & (F.col("line_no") == 1))
    per_event = first.groupBy("source_id").agg(F.count("*").alias("k"), F.first("posting_date").alias("d"),
                                               F.sum("dr_amount").alias("amt"))
    dupes = per_event.where("k > 1").count()
    posted = per_event.groupBy("d").agg(F.count("*").alias("jl_n"), F.sum("amt").alias("jl_amt"))
    diff = (ev.join(posted, "d", "full")
            .where(~F.col("ev_n").eqNullSafe(F.col("jl_n")) | ~F.col("ev_amt").eqNullSafe(F.col("jl_amt"))))
    n_bad = diff.count()
    totals = ev.agg(F.sum("ev_n"), F.sum("ev_amt")).first()
    return {"check": "3 every spend_event posted exactly once", "passed": dupes == 0 and n_bad == 0,
            "detail": f"{totals[0]} events (amount {totals[1]}); {dupes} posted more than once; "
                      f"{n_bad} days whose count or amount differ",
            "events": totals[0], "duplicates": dupes, "days_differing": n_bad}


def net_zero_daily(jl: DataFrame) -> dict:
    """Check 4: each net_zero_daily GL (2390) has a zero balance at the end of every day."""
    gls = [c for c, a in config.gl_chart().items() if a.get("net_zero_daily")]
    w = Window.partitionBy("gl_code").orderBy("posting_date").rowsBetween(Window.unboundedPreceding, 0)
    eod = (jl.where(F.col("gl_code").isin(gls)).groupBy("gl_code", "posting_date")
           .agg((F.sum("dr_amount") - F.sum("cr_amount")).alias("move"))
           .withColumn("eod", F.sum("move").over(w)))
    bad = eod.where("eod != 0").count()
    n = eod.count()
    return {"check": f"4 GL {', '.join(gls)} zero at every end of day", "passed": bad == 0,
            "detail": f"{bad} of {n} GL-days with a non-zero end-of-day balance", "nonzero_gl_days": bad,
            "gl_days": n}


def suspense_lines(jl: DataFrame) -> dict:
    """Reported, not a check (Decision 12): lines posted to suspense because a party did not resolve."""
    gl = str(config.posting_rules()["unresolved_gl"])
    n = jl.where(F.col("gl_code") == gl).count()
    return {"check": f"report: lines in suspense {gl}", "passed": True, "detail": f"{n} lines", "suspense_lines": n}


def run_all(jl: DataFrame, spend_event: DataFrame, as_of: date) -> list[dict]:
    jl = jl.where(F.col("posting_date") <= F.lit(as_of))
    return [journals_balance(jl), events_posted_once(jl, spend_event, as_of), net_zero_daily(jl), suspense_lines(jl)]
