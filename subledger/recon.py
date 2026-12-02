"""Settlement reconciliation in Spark (docs/SUBLEDGER_PLAN.md Decisions 31-33, 37): the clearing
GLs and their files, each item's expected settlement, reference normalisation, the open items of
both sides, the rule tiers R1-R4 and the break queue.

generate_settlement uses expected_settlement() too, so a file settles where the recon expects it.
Signed amounts are in the settlement direction (Decision 32): + is what the file should carry,
an outward debit or an inward credit; reversals and chargebacks are negative. With sign = -1 for
the outward GLs and +1 for the inward ones, a ledger line's signed amount is sign * (dr - cr) and
the GL's trial balance is sign * (open ledger - open settlement + matched differences).
"""

from __future__ import annotations

from datetime import date
from functools import reduce

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from subledger import config

DEC = "decimal(18,2)"
# clearing GL -> (settlement file, sign, the rule whose settlement lines book a batch)
CLEARING = {
    "2300": ("npci_upi", -1, "UPI_OUTWARD"),
    "2310": ("npci_upi", +1, "UPI_INWARD"),
    "2320": ("card_network", -1, "CARD_DEBIT"),
    "2330": ("atm_switch", -1, "ATM_OFFUS"),
    "2340": ("bbps", -1, "NB_BILLPAY"),
    "2350": ("neft_inward", +1, "NEFT_INWARD"),
}
TIERS = ("R1", "R2", "R3", "R4")
# generated_leg types generate_settlement writes (Decision 34); generate_legs leaves them alone
SETTLEMENT_LEG_TYPES = ("UPI_REVERSAL", "CHARGEBACK_DEBIT_CARD", "CHARGEBACK_CREDIT_CARD")


def owned_legs(mine: bool) -> str:
    """write_table delete_scope of a job writing generated_leg."""
    return f"t.leg_type {'' if mine else 'NOT '}IN ({', '.join(repr(t) for t in SETTLEMENT_LEG_TYPES)})"


def _map(values: dict, col: str) -> F.Column:
    return F.coalesce(*[F.when(F.col(col) == k, F.lit(v)) for k, v in values.items()])


def sign_of(gl_col: str = "gl_code") -> F.Column:
    return _map({gl: s for gl, (_, s, _) in CLEARING.items()}, gl_col)


def file_of(gl_col: str = "gl_code") -> F.Column:
    return _map({gl: f for gl, (f, _, _) in CLEARING.items()}, gl_col)


def ref_norm(col) -> F.Column:
    """Upper case, alphanumerics only, leading zeros stripped, the last ref_norm_length characters."""
    n = int(config.settings()["recon"]["ref_norm_length"])
    c = F.regexp_replace(F.upper(F.col(col) if isinstance(col, str) else col), "[^A-Z0-9]", "")
    c = F.regexp_replace(c, "^0+", "")
    return F.when(F.length(c) > n, F.substring(c, -n, n)).otherwise(c)


def expected_settlement(gl_col: str, ts_col: str, network_col: str) -> tuple[F.Column, F.Column, F.Column]:
    """(settle date, cycle, batch_id) a clearing item is expected in (R14): UPI the next of
    upi_cycles_per_day cycles (the last one rolls to the next day's first), card / ATM / BBPS
    T + their lag, NEFT the next half-hourly batch. Card batches are per network."""
    s = config.settings()["settlement"]
    gl, ts = F.col(gl_col), F.col(ts_col)
    day = F.to_date(ts)
    minute = F.hour(ts) * 60 + F.minute(ts)

    def next_slot(n: int) -> tuple[F.Column, F.Column]:
        slot = F.floor(minute * n / 1440).cast("int") + 2          # the next 1-based slot
        roll = slot > n
        return F.when(roll, F.date_add(day, 1)).otherwise(day), F.when(roll, F.lit(1)).otherwise(slot)

    upi_d, upi_c = next_slot(int(s["upi_cycles_per_day"]))
    neft_d, neft_c = next_slot(int(s["neft_batches_per_day"]))
    upi = gl.isin("2300", "2310")
    d = (F.when(upi, upi_d)
         .when(gl == "2320", F.date_add(day, int(s["card_lag_days"])))
         .when(gl == "2330", F.date_add(day, int(s["atm_lag_days"])))
         .when(gl == "2340", F.date_add(day, int(s["bbps_lag_days"])))
         .when(gl == "2350", neft_d))
    cycle = F.when(upi, upi_c).when(gl == "2350", neft_c).when(gl == "2330", F.lit(1))
    return d, cycle, batch_id(gl_col, d, cycle, network_col)


def batch_id(gl_col: str, d: F.Column, cycle: F.Column, network_col: str) -> F.Column:
    gl = F.col(gl_col)
    ds = F.date_format(d, "yyyyMMdd")
    cyc = F.lpad(cycle.cast("string"), 2, "0")
    return (F.when(gl.isin("2300", "2310"), F.concat_ws("|", F.lit("UPI"), ds, cyc))
            .when(gl == "2320", F.concat_ws("|", F.lit("CARD"), F.coalesce(F.col(network_col), F.lit("NA")), ds))
            .when(gl == "2330", F.concat_ws("|", F.lit("ATM"), ds))
            .when(gl == "2340", F.concat_ws("|", F.lit("BBPS"), ds))
            .when(gl == "2350", F.concat_ws("|", F.lit("NEFT"), ds, cyc)))


def recon_counterparty(gl_col: str, cp_col: str) -> F.Column:
    """The counterparty both sides carry: payee VPA, ATM, biller or remitter; none for cards."""
    return F.when(F.col(gl_col) == "2320", F.lit(None).cast("string")).otherwise(F.col(cp_col))


# ------------------------------------------------------------------ the two sides

def ledger_items(jl: DataFrame, as_of: date) -> DataFrame:
    """The clearing line of every posting journal up to as_of, signed in the settlement direction."""
    x = jl.where((F.col("leg") == "posting") & F.col("gl_code").isin(list(CLEARING))
                 & (F.col("posting_date") <= F.lit(as_of)))
    exp_d, exp_c, exp_b = expected_settlement("gl_code", "txn_ts", "gl_sub_key")
    return x.select(
        F.concat_ws("#", "journal_id", F.col("line_no").cast("string")).alias("item_id"),
        "journal_id", "line_no", "gl_code", "ext_ref", ref_norm("ext_ref").alias("ref_norm"),
        (sign_of() * (F.col("dr_amount") - F.col("cr_amount"))).cast(DEC).alias("amount"),
        F.col("posting_date").alias("txn_date"), "txn_ts", F.col("gl_sub_key").alias("network"),
        recon_counterparty("gl_code", "counterparty").alias("counterparty"), "channel",
        exp_d.alias("expected_date"), exp_c.alias("expected_cycle"), exp_b.alias("expected_batch"))


def settlement_items(sl: DataFrame, as_of: date) -> DataFrame:
    return sl.where(F.col("settle_date") <= F.lit(as_of)).select(
        "stl_line_id", "gl_code", "ext_ref", "ext_ref_norm", "amount", "txn_date", "settle_date", "network",
        "counterparty", "batch_id", "cycle", "stl_file", "channel", "record_type")


# ------------------------------------------------------------------ rule tiers

def _pairs(led: DataFrame, stl: DataFrame, keys: list[str], tier: str) -> DataFrame:
    """Exact key match, paired one to one in order (duplicates on either side pair off)."""
    wl = Window.partitionBy(*keys).orderBy("txn_ts", "item_id")
    ws = Window.partitionBy(*[f"_s_{k}" for k in keys]).orderBy("settle_date", "stl_line_id")
    left = led.select(*keys, "item_id", "txn_ts").withColumn("_rn", F.row_number().over(wl))
    right = stl.select(*[F.col(k).alias(f"_s_{k}") for k in keys], "stl_line_id", "settle_date").withColumn(
        "_rn_s", F.row_number().over(ws))
    on = reduce(lambda a, b: a & b, [F.col(k) == F.col(f"_s_{k}") for k in keys]) & (F.col("_rn") == F.col("_rn_s"))
    return left.join(right, on).select("item_id", "stl_line_id", F.lit(tier).alias("rule_tier"))


def _mutual_best(cand: DataFrame, tier: str) -> DataFrame:
    """Of the candidate pairs (item_id, stl_line_id, _cost), those best for both sides."""
    wl = Window.partitionBy("item_id").orderBy("_cost", "stl_line_id")
    ws = Window.partitionBy("stl_line_id").orderBy("_cost", "item_id")
    return (cand.withColumn("_a", F.row_number().over(wl)).withColumn("_b", F.row_number().over(ws))
            .where((F.col("_a") == 1) & (F.col("_b") == 1))
            .select("item_id", "stl_line_id", F.lit(tier).alias("rule_tier")))


def _open(led: DataFrame, stl: DataFrame, pairs: DataFrame) -> tuple[DataFrame, DataFrame]:
    return (led.join(pairs.select("item_id").distinct(), "item_id", "left_anti"),
            stl.join(pairs.select("stl_line_id").distinct(), "stl_line_id", "left_anti"))


def _step(led: DataFrame, stl: DataFrame, pairs: DataFrame) -> tuple[DataFrame, DataFrame, DataFrame]:
    """Materialise a tier's pairs and what it left open, so the next tier's plan starts fresh."""
    pairs = pairs.localCheckpoint()
    led, stl = _open(led, stl, pairs)
    return pairs, led.localCheckpoint(), stl.localCheckpoint()


def match(led: DataFrame, stl: DataFrame) -> DataFrame:
    """recon pairs (item_id, stl_line_id, rule_tier) of the tiers, each on what the earlier left open:
    R1 exact reference, amount and txn_date; R2 normalised reference and amount within
    +-date_window_days; R3 amount, txn_date, network and counterparty unique on both sides; R4
    sums: a batch's open items of one counterparty against one line, or several lines of one
    normalised reference against one item."""
    r = config.settings()["recon"]
    tol, window = float(r["amount_tolerance"]), int(r["date_window_days"])
    close = lambda a, b: F.abs(F.col(a) - F.col(b)) <= F.lit(tol)  # noqa: E731

    p1, led1, stl1 = _step(led, stl, _pairs(led, stl, ["gl_code", "ext_ref", "amount", "txn_date"], "R1"))

    s2 = stl1.select(F.col("gl_code").alias("_g"), F.col("ext_ref_norm").alias("_r"), F.col("amount").alias("_sa"),
                     F.col("txn_date").alias("_sd"), "stl_line_id")
    c2 = (led1.join(s2, (F.col("gl_code") == F.col("_g")) & (F.col("ref_norm") == F.col("_r"))
                    & (F.col("ref_norm") != ""))
          .where(close("amount", "_sa") & (F.abs(F.datediff("_sd", "txn_date")) <= window))
          .withColumn("_cost", F.abs(F.datediff("_sd", "txn_date")) * 1000 + F.abs(F.col("amount") - F.col("_sa"))))
    p2, led2, stl2 = _step(led1, stl1, _mutual_best(c2, "R2"))

    k3 = ["gl_code", "network", "amount", "txn_date", "counterparty"]
    lk = led2.withColumn("_n", F.count("*").over(Window.partitionBy(*k3))).where("_n = 1")
    sk = stl2.withColumn("_n", F.count("*").over(Window.partitionBy(*k3))).where("_n = 1")
    p3 = (lk.select(*k3, "item_id")
          .join(sk.select(*k3, "stl_line_id"), [F.coalesce(lk[k].cast("string"), F.lit("~"))
                                                == F.coalesce(sk[k].cast("string"), F.lit("~")) for k in k3])
          .select("item_id", "stl_line_id", F.lit("R3").alias("rule_tier")))
    p3, led3, stl3 = _step(led2, stl2, p3)

    # R4a many-to-one: all open items of an expected batch and counterparty sum to one line
    grp = (led3.where(F.col("counterparty").isNotNull())
           .groupBy("gl_code", "expected_batch", "counterparty")
           .agg(F.sum("amount").alias("_sum"), F.count("*").alias("_n"), F.collect_list("item_id").alias("_items"))
           .where("_n >= 2"))
    one = (stl3.where(F.col("counterparty").isNotNull())
           .withColumn("_n1", F.count("*").over(Window.partitionBy("gl_code", "batch_id", "counterparty")))
           .where("_n1 = 1").select(F.col("gl_code").alias("_g"), F.col("batch_id").alias("_b"),
                                    F.col("counterparty").alias("_c"), F.col("amount").alias("_sa"), "stl_line_id"))
    p4a = (grp.join(one, (F.col("gl_code") == F.col("_g")) & (F.col("expected_batch") == F.col("_b"))
                    & (F.col("counterparty") == F.col("_c")))
           .where(close("_sum", "_sa"))
           .select(F.explode("_items").alias("item_id"), "stl_line_id", F.lit("R4").alias("rule_tier")))
    p4a, led4, stl4 = _step(led3, stl3, p4a)
    # R4b one-to-many: several open lines of one normalised reference sum to one item
    sgrp = (stl4.where(F.col("ext_ref_norm") != "").groupBy("gl_code", "ext_ref_norm")
            .agg(F.sum("amount").alias("_sum"), F.count("*").alias("_n"), F.collect_list("stl_line_id").alias("_lines"),
                 F.min("txn_date").alias("_d0"), F.max("txn_date").alias("_d1"))
            .where("_n >= 2"))
    single = (led4.withColumn("_n1", F.count("*").over(Window.partitionBy("gl_code", "ref_norm"))).where("_n1 = 1")
              .select(F.col("gl_code").alias("_g"), F.col("ref_norm").alias("_r"), "amount", "txn_date", "item_id"))
    p4b = (sgrp.join(single, (F.col("gl_code") == F.col("_g")) & (F.col("ext_ref_norm") == F.col("_r")))
           .where(close("_sum", "amount") & (F.datediff("_d1", "txn_date") <= window)
                  & (F.datediff("txn_date", "_d0") <= window))
           .select("item_id", F.explode("_lines").alias("stl_line_id"), F.lit("R4").alias("rule_tier")))
    return reduce(DataFrame.unionByName, [p1, p2, p3, p4a, p4b]).localCheckpoint()


def match_rows(pairs: DataFrame, led: DataFrame, stl: DataFrame, as_of: date, run_id: str) -> DataFrame:
    """recon_match: a row per (item, line) pair. A group is the item and lines matched together (or
    the items of one line); its amount_diff (ledger - settlement) sits on its first row."""
    x = (pairs.join(led.select("item_id", "journal_id", "line_no", "gl_code", F.col("amount").alias("_la"),
                               F.col("txn_date").alias("_ld"), "expected_date"), "item_id")
         .join(stl.select("stl_line_id", F.col("amount").alias("_sa"), "settle_date"), "stl_line_id"))
    n_items = F.size(F.collect_set("item_id").over(Window.partitionBy("rule_tier", "stl_line_id")))
    x = x.withColumn("_line_items", n_items)
    # the group: one line and its items (many-to-one), else one item and its lines
    group = F.when(F.col("_line_items") > 1, F.concat(F.lit("L:"), "stl_line_id")).otherwise(
        F.concat(F.lit("I:"), "item_id"))
    x = x.withColumn("match_group_id", F.concat_ws("|", "rule_tier", group))
    wg = Window.partitionBy("match_group_id")
    lead = F.row_number().over(wg.orderBy("item_id", "stl_line_id")) == 1
    led_sum = F.sum(F.when(F.row_number().over(Window.partitionBy("match_group_id", "item_id")
                                               .orderBy("stl_line_id")) == 1, F.col("_la"))).over(wg)
    stl_sum = F.sum(F.when(F.row_number().over(Window.partitionBy("match_group_id", "stl_line_id")
                                               .orderBy("item_id")) == 1, F.col("_sa"))).over(wg)
    x = x.withColumn("_diff", (led_sum - stl_sum).cast(DEC)).withColumn("_lead", lead)
    return x.select(
        F.lit(as_of).alias("as_of"),
        F.sha2(F.concat_ws("|", "item_id", "stl_line_id"), 256).substr(1, 24).alias("match_id"),
        "match_group_id", "journal_id", "line_no", "gl_code", "stl_line_id", "rule_tier",
        F.lit(1.0).alias("score"),
        F.when(F.col("_lead"), F.col("_diff")).otherwise(F.lit(0).cast(DEC)).alias("amount_diff"),
        F.datediff("settle_date", "_ld").alias("day_diff"),
        F.greatest("_ld", "settle_date").alias("matched_on"),
        F.datediff("settle_date", "expected_date").alias("late_days"),
        F.lit(run_id).alias("run_id"))


def buckets() -> list[tuple[str, int, int | None]]:
    out = []
    for b in str(config.settings()["recon"]["ageing_buckets"]).split(","):
        lo, _, hi = b.strip().partition("-")
        out.append((b.strip(), int(lo.rstrip("+")), int(hi) if hi else None))
    return out


def bucket_of(age: F.Column) -> F.Column:
    expr = None
    for name, lo, hi in buckets():
        cond = (age >= lo) if hi is None else age.between(lo, hi)
        expr = F.when(cond, F.lit(name)) if expr is None else expr.when(cond, F.lit(name))
    return expr


def break_queue(led: DataFrame, stl: DataFrame, pairs: DataFrame, as_of: date, run_id: str) -> DataFrame:
    """The open items at as_of (R14). A ledger item is PENDING until its expected settlement date
    has passed, then a BREAK aged from that date; an unmatched settlement line is a BREAK aged from
    its settle_date."""
    led_open, stl_open = _open(led, stl, pairs)
    pending = F.col("opened_on") > F.lit(as_of)
    age = F.datediff(F.lit(as_of), "opened_on")
    lq = led_open.select(
        F.col("item_id"), F.lit("LEDGER").alias("item_side"), "journal_id", "line_no",
        F.lit(None).cast("string").alias("stl_line_id"), "gl_code", "ext_ref", "amount", "txn_date",
        F.col("expected_date").alias("opened_on"))
    sq = stl_open.select(
        F.col("stl_line_id").alias("item_id"), F.lit("SETTLEMENT").alias("item_side"),
        F.lit(None).cast("string").alias("journal_id"), F.lit(None).cast("int").alias("line_no"), "stl_line_id",
        "gl_code", "ext_ref", "amount", "txn_date", F.col("settle_date").alias("opened_on"))
    return lq.unionByName(sq).select(
        "item_id", "item_side", "journal_id", "line_no", "stl_line_id", "gl_code", "ext_ref", "amount", "txn_date",
        "opened_on", F.lit(as_of).alias("as_of"),
        F.when(pending, F.lit(None).cast("int")).otherwise(age).alias("age_days"),
        F.when(pending, F.lit(None).cast("string")).otherwise(bucket_of(age)).alias("ageing_bucket"),
        F.lit(None).cast("string").alias("predicted_type"),
        F.when(pending, F.lit("PENDING")).otherwise(F.lit("BREAK")).alias("status"),
        F.lit(run_id).alias("run_id"))


# ------------------------------------------------------------------ settlement journals (R12)

def settlement_events(sl: DataFrame, as_of: date) -> DataFrame:
    """One posting_events-shaped row per (batch_id, clearing GL): the signed totals the rule's
    settlement lines book (amount = gross, interchange = the card fee)."""
    rule = _map({gl: r for gl, (_, _, r) in CLEARING.items()}, "gl_code")
    null_s, null_b = F.lit(None).cast("string"), F.lit(None).cast("boolean")
    zero = F.lit(0).cast(DEC)
    agg = (sl.where(F.col("settle_date") <= F.lit(as_of))
           .groupBy("batch_id", "gl_code")
           .agg(F.first("settle_date").alias("settle_date"), F.first("network").alias("network"),
                F.first("stl_file").alias("stl_file"), F.min("cycle").alias("cycle"),
                F.sum("amount").cast(DEC).alias("amount"), F.sum("fee_amount").cast(DEC).alias("interchange")))
    ts = F.col("settle_date").cast("timestamp") + F.expr("INTERVAL 23 HOURS 50 MINUTES")
    return agg.select(
        F.lit("settlement_batch").alias("source_kind"), F.concat_ws("|", "batch_id", "gl_code").alias("source_id"),
        null_s.alias("source"), null_s.alias("channel"), null_s.alias("card_type"), null_b.alias("onus"),
        null_b.alias("atm_offus"), null_s.alias("leg_type"), null_s.alias("cif"), ts.alias("txn_ts"),
        F.col("settle_date").alias("posting_date"), F.col("settle_date").alias("value_date"), "amount",
        F.coalesce("interchange", zero).alias("interchange"), zero.alias("gst"),
        null_s.alias("customer_account_id"), null_s.alias("payee_account_id"), null_s.alias("card_account_id"),
        "network", null_s.alias("atm_id"), F.col("batch_id").alias("ext_ref"), F.col("stl_file").alias("narration"),
        null_s.alias("branch_code"), null_s.alias("counterparty"), rule.alias("event_type"))


# ------------------------------------------------------------------ string similarity (candidates)

def jaro_winkler(a: str | None, b: str | None, p: float = 0.1) -> float:
    if not a or not b:
        return 0.0
    if a == b:
        return 1.0
    la, lb = len(a), len(b)
    window = max(max(la, lb) // 2 - 1, 0)
    ma, mb = [False] * la, [False] * lb
    m = 0
    for i, ch in enumerate(a):
        for j in range(max(0, i - window), min(lb, i + window + 1)):
            if not mb[j] and b[j] == ch:
                ma[i] = mb[j] = True
                m += 1
                break
    if m == 0:
        return 0.0
    t, k = 0, 0
    for i in range(la):
        if ma[i]:
            while not mb[k]:
                k += 1
            t += a[i] != b[k]
            k += 1
    jaro = (m / la + m / lb + (m - t / 2) / m) / 3
    prefix = 0
    for x, y in zip(a[:4], b[:4]):
        if x != y:
            break
        prefix += 1
    return jaro + prefix * p * (1 - jaro)
