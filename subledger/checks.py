"""Hard DQ checks of the sub-ledger (Spark): docs/SUBLEDGER_PLAN.md "Hard DQ checks" plus R7, R10.

Each check is a small derived frame (one row per day, account, GL-day, or a single row) and a Spec
saying which column must lie within which bounds. cde/jobs/subledger/dq_check_subl.py validates
the specs with Great Expectations (Spend's dq_check.run_checks) and writes subl_ref.dq_results;
evaluate() does the same in plain Spark for tests. Amounts are DECIMAL, so differences are exact;
the bounds use dq.amount_tolerance only because the frames hand GX doubles. Reports (HO lines,
inter-branch 2390 positions, overdraft by product) are recorded, never failed.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import date

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from subledger import config, keyed, recon, sources

CRITICAL, PROVISIONAL, WARNING, INFO = "critical", "critical-provisional", "warning", "info"
BLOCKING = (CRITICAL, PROVISIONAL)

# Check 5 in its settlement form (R13, R21, Decisions 32, 41; R8's pre-settlement form is superseded)
CHECK5_FORM = ("settlement: TB at as_of = sign x (open ledger - open settlement + matched differences), "
               "suspense items aside, recon snapshot")
# reversal / chargeback leg -> the rule of the original it undoes (R15)
REVERSED_RULE = {"UPI_REVERSAL": "UPI_OUTWARD", "CHARGEBACK_DEBIT_CARD": "CARD_DEBIT",
                 "CHARGEBACK_CREDIT_CARD": "CARD_CREDIT"}


@dataclass
class Spec:
    table: str        # the table the check is about
    frame: str        # key of the derived frame
    name: str
    column: str
    lo: float | None
    hi: float | None
    severity: str = CRITICAL


def _tol() -> float:
    return float(config.settings()["dq"]["amount_tolerance"])


def _d(c) -> F.Column:
    return (F.col(c) if isinstance(c, str) else c).cast("double")


def _upto(df: DataFrame, col: str, as_of: date) -> DataFrame:
    return df.where(F.col(col) <= F.lit(as_of))


# ------------------------------------------------------------------ the checks

def journal_checks(jl: DataFrame, spend_event: DataFrame) -> tuple[dict, list[Spec]]:
    """Check 1 (journals), check 3 (every event posted once) and the suspense count."""
    tol = _tol()
    per_journal = jl.groupBy("journal_id", "posting_date").agg((F.sum("dr_amount") - F.sum("cr_amount")).alias("d"))
    journal_day = per_journal.groupBy("posting_date").agg(
        F.sum((F.col("d") != 0).cast("int")).alias("unbalanced_journals"), F.count("*").alias("journals"))

    ev = (spend_event.groupBy(F.col("txn_date").alias("d"))
          .agg(F.count("*").alias("ev_n"), F.sum(F.col("amount").cast("decimal(18,2)")).alias("ev_amt")))
    first = jl.where((F.col("source_kind") == "spend_event") & (F.col("leg") == "posting") & (F.col("line_no") == 1))
    per_event = first.groupBy("source_id").agg(F.count("*").alias("k"), F.first("posting_date").alias("d"),
                                               F.sum("dr_amount").alias("amt"))
    posted = per_event.groupBy("d").agg(F.count("*").alias("jl_n"), F.sum("amt").alias("jl_amt"),
                                        F.sum((F.col("k") > 1).cast("int")).alias("duplicates"))
    events_day = ev.join(posted, "d", "full").select(
        F.col("d").alias("txn_date"),
        (F.coalesce("ev_n", F.lit(0)) - F.coalesce("jl_n", F.lit(0))).alias("count_diff"),
        _d(F.coalesce("ev_amt", F.lit(0)) - F.coalesce("jl_amt", F.lit(0))).alias("amount_diff"),
        F.coalesce("duplicates", F.lit(0)).alias("duplicates"))

    suspense_gl = str(config.posting_rules()["unresolved_gl"])
    # the reconciliation team's transfers to 2900 are checked by suspense_check, not counted here
    unresolved = (F.col("gl_code") == suspense_gl) & ~F.coalesce(F.col("event_type").startswith(recon.OPS_PREFIX),
                                                                 F.lit(False))
    suspense = jl.agg(F.sum(unresolved.cast("int")).alias("suspense_lines")).na.fill(0)
    frames = {"journal_day": journal_day, "events_day": events_day, "suspense": suspense}
    specs = [
        Spec("journal_line", "journal_day", "1 every journal balances", "unbalanced_journals", 0, 0),
        Spec("journal_line", "events_day", "3 events posted = spend_event (count by txn_date)", "count_diff", 0, 0),
        Spec("journal_line", "events_day", "3 events posted = spend_event (amount by txn_date)", "amount_diff",
             -tol, tol),
        Spec("journal_line", "events_day", "3 no event posted twice", "duplicates", 0, 0),
        Spec("journal_line", "suspense", f"suspense {suspense_gl} lines (party not resolved)", "suspense_lines", 0, 0,
             WARNING),
    ]
    return frames, specs


def tb_checks(tb: DataFrame) -> tuple[dict, list[Spec]]:
    """Check 1 (trial balance per day), the branch trial balance (R10) and check 4 (2390)."""
    tol = _tol()
    chart = config.gl_chart()
    zero_gls = [c for c, a in chart.items() if a.get("net_zero_daily")]
    tb_day = tb.groupBy("balance_date").agg(_d(F.sum("closing_balance")).alias("closing_sum"))
    branch_day = tb.groupBy("balance_date", "branch_code").agg(_d(F.sum("closing_balance")).alias("closing_sum"))
    zero_day = (tb.where(F.col("gl_code").isin(zero_gls)).groupBy("gl_code", "balance_date")
                .agg(_d(F.sum("closing_balance")).alias("closing")))
    frames = {"tb_day": tb_day, "tb_branch_day": branch_day, "net_zero_day": zero_day}
    specs = [
        Spec("trial_balance_daily", "tb_day", "1 trial balance nets to zero each day", "closing_sum", -tol, tol),
        Spec("trial_balance_daily", "tb_branch_day", "branch trial balance nets to zero each day", "closing_sum",
             -tol, tol),
        Spec("trial_balance_daily", "net_zero_day", f"4 GL {', '.join(zero_gls)} zero at every end of day (bank-wide)",
             "closing", -tol, tol),
    ]
    return frames, specs


def control_check(tb: DataFrame, abd: DataFrame, cbd: DataFrame) -> tuple[dict, list[Spec]]:
    """Check 2: per product and day, the customer balances add up to the product's control GL
    (deposits CR positive against a DR-positive liability GL, cards DR positive)."""
    tol = _tol()
    products = [*config.deposit_products(), "CARD"]
    gl_to_product = {config.control_gl(p): p for p in products}
    product = F.coalesce(*[F.when(F.col("gl_code") == gl, F.lit(p)) for gl, p in gl_to_product.items()])
    gl = (tb.where(F.col("gl_code").isin(list(gl_to_product))).withColumn("product", product)
          .groupBy("balance_date", "product").agg(F.sum("closing_balance").alias("gl")))
    gl = gl.withColumn("gl", F.when(F.col("product") == "CARD", F.col("gl")).otherwise(-F.col("gl")))
    cust = (abd.groupBy("balance_date", "product").agg(F.sum("closing_balance").alias("cust"))
            .unionByName(cbd.groupBy("balance_date").agg(F.sum("closing_balance").alias("cust"))
                         .withColumn("product", F.lit("CARD"))))
    tie = gl.join(cust, ["balance_date", "product"], "full").select(
        "balance_date", "product", _d(F.coalesce("cust", F.lit(0)) - F.coalesce("gl", F.lit(0))).alias("diff"))
    return {"control_tie": tie}, [Spec("account_balance_daily", "control_tie",
                                       "2 customer balances = control GL, per product per day", "diff", -tol, tol)]


def clearing_check(tb: DataFrame, recon_match: DataFrame, break_queue: DataFrame,
                   as_of: date) -> tuple[dict, list[Spec]]:
    """Check 5, settlement form (R13, R21): each clearing GL's trial balance at as_of = sign x (open
    ledger items - open settlement items + matched differences), all from the recon snapshot. Items
    moved to suspense are not open: each nets to zero with its transfer line."""
    tol = _tol()
    gls = list(recon.CLEARING)
    actual = (tb.where((F.col("balance_date") == F.lit(as_of)) & F.col("gl_code").isin(gls))
              .groupBy("gl_code").agg(F.sum("closing_balance").alias("actual")))
    side = F.when(F.col("item_side") == "LEDGER", F.col("amount")).otherwise(-F.col("amount"))
    open_ = (break_queue.where((F.col("as_of") == F.lit(as_of)) & (F.col("status") != "SUSPENSE"))
             .groupBy("gl_code").agg(F.sum(side).alias("open")))
    diffs = (recon_match.where(F.col("as_of") == F.lit(as_of)).groupBy("gl_code")
             .agg(F.sum("amount_diff").alias("matched_diff")))
    zero = F.lit(0).cast("decimal(18,2)")
    expected = recon.sign_of() * (F.coalesce("open", zero) + F.coalesce("matched_diff", zero))
    gl = (actual.join(open_, "gl_code", "full").join(diffs, "gl_code", "full")
          .select("gl_code", _d(F.coalesce("actual", zero) - expected).alias("diff")))
    return {"clearing_gl": gl}, [Spec("trial_balance_daily", "clearing_gl",
                                      f"5 clearing GL = open items + matched differences ({CHECK5_FORM})", "diff",
                                      -tol, tol)]


def suspense_check(jl: DataFrame, tb: DataFrame, break_queue: DataFrame, as_of: date) -> tuple[dict, list[Spec]]:
    """R21, R28: the 2900 lines of the reconciliation team's journals = the SUSPENSE items of
    break_queue, per suspense age bucket (days since the transfer; a resolved item's lines net to
    zero), and the 2900 trial balance at as_of = their
    total. The two sides come from generated_leg via journal_line and from ops_resolution via the
    recon."""
    tol = _tol()
    gl = recon.SUSPENSE_GL
    zero = F.lit(0).cast("decimal(18,2)")
    names = [b[0] for b in recon.buckets("suspense_buckets")]
    # a resolution (R28) clears its item's transfer: the lines of one item (ext_ref) age from its first
    ops = jl.where((F.col("gl_code") == gl) & F.col("event_type").startswith(recon.OPS_PREFIX)
                   & (F.col("posting_date") <= F.lit(as_of)))
    per_item = ops.groupBy("ext_ref").agg(F.min("posting_date").alias("_first"),
                                          F.sum(F.col("dr_amount") - F.col("cr_amount")).alias("_bal"))
    lines = (per_item.groupBy(recon.bucket_of(F.datediff(F.lit(as_of), "_first"), "suspense_buckets").alias("bucket"))
             .agg(F.sum("_bal").alias("gl")))
    items = (break_queue.where((F.col("as_of") == F.lit(as_of)) & (F.col("status") == "SUSPENSE"))
             .groupBy(F.col("ageing_bucket").alias("bucket")).agg(F.sum("suspense_amount").alias("items")))
    spark = jl.sparkSession
    all_buckets = spark.createDataFrame([(n,) for n in names], "bucket string")
    by_bucket = (all_buckets.join(lines, "bucket", "left").join(items, "bucket", "left")
                 .select("bucket", _d(F.coalesce("gl", zero) - F.coalesce("items", zero)).alias("diff")))
    total = (tb.where((F.col("balance_date") == F.lit(as_of)) & (F.col("gl_code") == gl))
             .agg(F.sum("closing_balance").alias("tb")))
    held = items.agg(F.sum("items").alias("items"))
    tie = total.crossJoin(held).select(F.lit("TB").alias("bucket"),
                                       _d(F.coalesce("tb", zero) - F.coalesce("items", zero)).alias("diff"))
    return {"suspense_ageing": by_bucket.unionByName(tie)}, [
        Spec("break_queue", "suspense_ageing", f"suspense {gl} = open transferred items, per age bucket and in total",
             "diff", -tol, tol)]


def reversal_check(jl: DataFrame, legs: DataFrame) -> tuple[dict, list[Spec]]:
    """R15: every reversal / chargeback leg points to exactly one posted original of the right rule,
    dated no later, and no original is undone twice."""
    rule = F.coalesce(*[F.when(F.col("leg_type") == k, F.lit(v)) for k, v in REVERSED_RULE.items()])
    rl = legs.where(F.col("leg_type").isin(list(REVERSED_RULE))).select(
        "leg_id", "orig_event_id", "value_date", rule.alias("orig_rule"))
    orig = jl.where((F.col("source_kind") == "spend_event") & (F.col("leg") == "posting") & (F.col("line_no") == 1)
                    ).select(F.col("source_id").alias("orig_event_id"), F.col("event_type").alias("_rule"),
                             F.col("posting_date").alias("_d"))
    per_leg = (rl.join(orig, (rl.orig_event_id == orig.orig_event_id) & (F.col("_rule") == F.col("orig_rule"))
                       & (F.col("_d") <= F.col("value_date")), "left")
               .groupBy("leg_id").agg(F.count("_rule").alias("n_originals")))
    per_orig = rl.groupBy("orig_event_id").agg(F.count("*").alias("n_reversals"))
    frames = {"reversal_leg": per_leg, "reversed_original": per_orig}
    return frames, [
        Spec("generated_leg", "reversal_leg", "reversal / chargeback leg undoes exactly one posted original",
             "n_originals", 1, 1),
        Spec("generated_leg", "reversed_original", "no original reversed or charged back twice", "n_reversals", 1, 1)]


def _row_errors(df: DataFrame, key: str, move: F.Column, start: F.Column, as_of: date) -> DataFrame:
    """Per id: the largest arithmetic or continuity error of its rows and its missing rows."""
    w = Window.partitionBy(key).orderBy("balance_date")
    err = (F.abs(F.col("opening_balance") + move - F.col("closing_balance"))
           + F.abs(F.col("opening_balance") - F.coalesce(F.lag("closing_balance").over(w), F.lit(0))))
    return (df.withColumn("_err", err)
            .groupBy(key).agg(_d(F.max("_err")).alias("max_row_error"), F.count("*").alias("_n"),
                              F.min("balance_date").alias("_first"), F.first(start).alias("_start"))
            .select(key, "max_row_error",
                    (F.datediff(F.lit(as_of), F.col("_start")) + 1 - F.col("_n")).alias("missing_rows"),
                    F.datediff("_first", "_start").alias("late_start_days")))


def balance_checks(jl: DataFrame, abd: DataFrame, cbd: DataFrame, accounts: DataFrame, card_account: DataFrame,
                   as_of: date) -> tuple[dict, list[Spec]]:
    """Check 6: account_balance_daily (and the card table) = opening + cumulative journal: every
    row's arithmetic and continuity, a dense row per day, a sample of accounts recomputed straight
    from journal_line, and the aggregate per day."""
    tol = _tol()
    g = config.settings()["generator"]
    opening = date.fromisoformat(g["opening_date"])
    n_sample = int(config.settings()["dq"]["balance_sample_accounts"])

    acc_start = abd.join(accounts.select("account_id", "opened_on"), "account_id", "left")
    acc_rows = _row_errors(acc_start, "account_id", F.col("cr_total") - F.col("dr_total"),
                           F.greatest("opened_on", F.lit(opening)), as_of)
    card_start = cbd.join(card_account.select("card_account_id", "issued_on"), "card_account_id", "left")
    card_rows = _row_errors(card_start, "card_account_id", F.col("dr_total") - F.col("cr_total"),
                            F.greatest("issued_on", F.lit(opening)), as_of)

    sample = (abd.select("account_id").distinct()
              .withColumn("_u", keyed.u_col(int(g["seed"]), F.lit("dq_sample"), "account_id"))
              .orderBy("_u", "account_id").limit(n_sample).select("account_id"))
    days = (abd.join(sample, "account_id")
            .where((F.col("balance_date") == F.last_day("balance_date")) | (F.col("balance_date") == F.lit(as_of)))
            .select("account_id", "balance_date", "closing_balance"))
    lines = (jl.join(sample, "account_id").groupBy("account_id", "posting_date")
             .agg((F.sum("cr_amount") - F.sum("dr_amount")).alias("move")))
    recomputed = (days.join(lines, (days.account_id == lines.account_id) & (lines.posting_date <= days.balance_date),
                            "left")
                  .groupBy(days.account_id, days.balance_date, days.closing_balance)
                  .agg(F.coalesce(F.sum("move"), F.lit(0)).alias("from_journal"))
                  .select("account_id", "balance_date",
                          _d(F.col("closing_balance") - F.col("from_journal")).alias("diff")))

    def aggregate(table: DataFrame, id_col: str, move: F.Column) -> DataFrame:
        w = Window.orderBy("balance_date").rowsBetween(Window.unboundedPreceding, 0)
        journal = (jl.where(F.col(id_col).isNotNull()).groupBy(F.col("posting_date").alias("balance_date"))
                   .agg(F.sum(move).alias("m")))
        held = table.groupBy("balance_date").agg(F.sum("closing_balance").alias("held"))
        return (held.join(journal, "balance_date", "full")
                .withColumn("cum", F.sum(F.coalesce("m", F.lit(0))).over(w))
                .select("balance_date", _d(F.coalesce("held", F.lit(0)) - F.col("cum")).alias("diff")))

    frames = {"account_rows": acc_rows, "card_rows": card_rows, "account_sample": recomputed,
              "account_aggregate": aggregate(abd, "account_id", F.col("cr_amount") - F.col("dr_amount")),
              "card_aggregate": aggregate(cbd, "card_account_id", F.col("dr_amount") - F.col("cr_amount"))}
    specs = []
    for table, rows, agg in (("account_balance_daily", "account_rows", "account_aggregate"),
                             ("card_account_balance_daily", "card_rows", "card_aggregate")):
        specs += [Spec(table, rows, "6 every row: opening + movement = closing = next opening", "max_row_error",
                       0, tol),
                  Spec(table, rows, "6 one row per day from the account's first day", "missing_rows", 0, 0),
                  Spec(table, rows, "6 rows start on the account's first day", "late_start_days", 0, 0),
                  Spec(table, agg, "6 aggregate balance = cumulative journal, per day", "diff", -tol, tol)]
    specs.append(Spec("account_balance_daily", "account_sample",
                      f"6 sample of {n_sample} accounts recomputed from journal_line (month ends, as_of)", "diff",
                      -tol, tol))
    return frames, specs


def _account_months(abd: DataFrame) -> DataFrame:
    return abd.groupBy("account_id", "product", F.trunc("balance_date", "month").alias("month")).agg(
        F.max((F.col("closing_balance") < 0).cast("int")).alias("negative"),
        F.max(F.col("insufficient_funds_flag").cast("int")).alias("insufficient"),
        F.max(F.col("overdrawn_flag").cast("int")).alias("overdrawn"))


def overdraft_check(abd: DataFrame) -> tuple[dict, list[Spec]]:
    """Check 7 (R11): account-months with at least one negative closing balance / account-months."""
    dq = config.settings()["dq"]
    rate = _account_months(abd).agg((F.sum("negative") / F.count("*")).alias("overdraft_rate"))
    return {"overdraft": rate}, [Spec("account_balance_daily", "overdraft", "7 overdraft incidence (account-months)",
                                      "overdraft_rate", float(dq["overdraft_min"]), float(dq["overdraft_max"]))]


def atm_check(spend_event: DataFrame, atm_txn: DataFrame) -> tuple[dict, list[Spec]]:
    """R7: every ATM event resolves to exactly one atm_id in bronze.atm_txn."""
    ids = atm_txn.groupBy(F.col("txn_id").alias("event_id")).agg(F.countDistinct("atm_id").alias("n_atm_id"))
    atm = (spend_event.where(F.col("source") == "ATM").select("event_id").join(ids, "event_id", "left")
           .select("event_id", F.coalesce("n_atm_id", F.lit(0)).alias("n_atm_id")))
    return {"atm_resolve": atm}, [Spec("journal_line", "atm_resolve", "ATM event resolves to exactly one atm_id",
                                       "n_atm_id", 1, 1)]


def hard_checks(t: dict[str, DataFrame], as_of: date) -> tuple[dict, list[Spec]]:
    """t: journal_line, trial_balance_daily, account_balance_daily, card_account_balance_daily,
    generated_leg, account, card_account, recon_match, break_queue and the pinned spend_event and
    atm_txn."""
    jl = _upto(t["journal_line"], "posting_date", as_of)
    tb = _upto(t["trial_balance_daily"], "balance_date", as_of)
    abd = _upto(t["account_balance_daily"], "balance_date", as_of)
    cbd = _upto(t["card_account_balance_daily"], "balance_date", as_of)
    ev = _upto(t["spend_event"], "txn_date", as_of)
    legs = _upto(t["generated_leg"], "value_date", as_of)
    accounts = sources.deposit_accounts(t["account"], as_of)
    frames, specs = {}, []
    for f, s in (journal_checks(jl, ev), reversal_check(jl, legs), tb_checks(tb), control_check(tb, abd, cbd),
                 clearing_check(tb, t["recon_match"], t["break_queue"], as_of),
                 suspense_check(jl, tb, t["break_queue"], as_of),
                 balance_checks(jl, abd, cbd, accounts, t["card_account"], as_of), overdraft_check(abd),
                 atm_check(ev, t["atm_txn"])):
        frames.update(f)
        specs += s
    return frames, specs


# ------------------------------------------------------------------ reports (never fail)

def reports(t: dict[str, DataFrame], as_of: date) -> list[dict]:
    """HO lines by event_type, the per-branch 2390 position (R10) and overdraft by product (R11)."""
    head_office = str(config.settings()["generator"]["head_office_branch"])
    jl = _upto(t["journal_line"], "posting_date", as_of)
    tb = t["trial_balance_daily"].where(F.col("balance_date") == F.lit(as_of))
    abd = _upto(t["account_balance_daily"], "balance_date", as_of)
    out = []
    ho = {r[0]: r[1] for r in jl.where(F.col("branch_code") == head_office).groupBy("event_type").count().collect()}
    out.append({"table_name": "journal_line", "check_name": f"report: lines in {head_office} by event_type",
                "observed_value": json.dumps(dict(sorted(ho.items()))), "element_count": sum(ho.values())})
    zero_gls = [c for c, a in config.gl_chart().items() if a.get("net_zero_daily")]
    pos = (tb.where(F.col("gl_code").isin(zero_gls)).groupBy("branch_code")
           .agg(F.sum("closing_balance").alias("p")).where(F.col("p") != 0))
    agg = pos.agg(F.count("*").alias("n"), F.max(F.abs("p")).alias("max_abs"),
                  F.sum(F.when(F.col("p") > 0, F.col("p"))).alias("dr_total")).first()
    out.append({"table_name": "trial_balance_daily",
                "check_name": f"report: inter-branch position on {', '.join(zero_gls)} as of {as_of}",
                "observed_value": json.dumps({"branches_non_zero": agg["n"], "max_abs": str(agg["max_abs"]),
                                              "sum_dr_positions": str(agg["dr_total"])}),
                "element_count": tb.where(F.col("gl_code").isin(zero_gls)).select("branch_code").distinct().count()})
    months = _account_months(abd).groupBy("product").agg(
        F.count("*").alias("account_months"), F.sum("negative").alias("negative_months"),
        F.sum("insufficient").alias("insufficient_funds_months"), F.sum("overdrawn").alias("overdrawn_months"))
    by_product = {r["product"]: {**r.asDict(), "rate": round(r["negative_months"] / r["account_months"], 5)}
                  for r in months.collect()}
    out.append({"table_name": "account_balance_daily", "check_name": "report: overdraft by product (account-months)",
                "observed_value": json.dumps(dict(sorted(by_product.items()))),
                "element_count": sum(v["account_months"] for v in by_product.values())})
    out.append(_overdraft_before_reversals(jl, abd, by_product))
    bq = t["break_queue"].where((F.col("as_of") == F.lit(as_of)) & (F.col("status") == "PENDING"))
    pending = {r["f"]: {"items": r["n"], "amount": str(r["a"])} for r in bq.groupBy(recon.file_of().alias("f")).agg(
        F.count("*").alias("n"), F.sum("amount").alias("a")).collect()}
    out.append({"table_name": "break_queue", "check_name": f"report: pending items by file as of {as_of}",
                "observed_value": json.dumps(dict(sorted(pending.items()))),
                "element_count": sum(v["items"] for v in pending.values())})
    out.append({"table_name": "trial_balance_daily", "check_name": "report: check 5 form",
                "observed_value": CHECK5_FORM, "element_count": None})
    return out


def _overdraft_before_reversals(jl: DataFrame, abd: DataFrame, after: dict) -> dict:
    """R15: negative account-months by product with the reversal and chargeback credits taken out
    (before) next to the booked balances (after). Insufficient funds = negative on a product without
    an overdraft facility."""
    od = {p.strip() for p in str(config.settings()["generator"]["od_facility_products"]).split(",")}
    undo = (jl.where(F.col("event_type").isin(list(REVERSED_RULE)) & F.col("account_id").isNotNull())
            .groupBy("account_id", F.col("posting_date").alias("balance_date"))
            .agg(F.sum(F.col("cr_amount") - F.col("dr_amount")).alias("_u")))
    hit = abd.join(undo.select("account_id").distinct(), "account_id")
    w = Window.partitionBy("account_id").orderBy("balance_date").rowsBetween(Window.unboundedPreceding, 0)
    hit = (hit.join(undo, ["account_id", "balance_date"], "left")
           .withColumn("_before", F.col("closing_balance") - F.sum(F.coalesce("_u", F.lit(0))).over(w)))
    months = (hit.groupBy("account_id", "product", F.trunc("balance_date", "month").alias("m"))
              .agg(F.max((F.col("closing_balance") < 0).cast("int")).alias("a"),
                   F.max((F.col("_before") < 0).cast("int")).alias("b"))
              .groupBy("product").agg(F.sum("a").alias("a"), F.sum("b").alias("b")))
    shift = {r["product"]: (r["b"] or 0) - (r["a"] or 0) for r in months.collect()}
    rows = {}
    for p, v in after.items():
        n, neg = v["account_months"], v["negative_months"]
        before = neg + shift.get(p, 0)
        rows[p] = {"account_months": n, "negative_after": neg, "negative_before": before,
                   "rate_after": round(neg / n, 5), "rate_before": round(before / n, 5),
                   "kind": "overdrawn (facility)" if p in od else "insufficient funds"}
    return {"table_name": "account_balance_daily",
            "check_name": "report: negative account-months by product before / after reversals and chargebacks",
            "observed_value": json.dumps(dict(sorted(rows.items()))),
            "element_count": sum(v["account_months"] for v in rows.values())}


# ------------------------------------------------------------------ plain-Spark evaluation (tests)

def evaluate(frames: dict[str, DataFrame], specs: list[Spec]) -> list[dict]:
    """Each spec's pass / fail without Great Expectations: the rows outside [lo, hi]."""
    out = []
    for s in specs:
        df = frames[s.frame]
        c = F.col(s.column)
        bad = F.lit(False)
        if s.lo is not None:
            bad = bad | (c < s.lo)
        if s.hi is not None:
            bad = bad | (c > s.hi)
        row = df.agg(F.count("*").alias("n"), F.sum((bad | c.isNull()).cast("int")).alias("bad"),
                     F.min(c).alias("lo"), F.max(c).alias("hi")).first()
        out.append({"check": s.name, "table": s.table, "severity": s.severity, "passed": (row["bad"] or 0) == 0,
                    "element_count": row["n"], "unexpected_count": row["bad"] or 0,
                    "observed": f"min {row['lo']}, max {row['hi']}"})
    return out
