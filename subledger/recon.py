"""Settlement reconciliation in Spark (docs/SUBLEDGER_PLAN.md Decisions 31-33, 37-39, 41): the
clearing GLs and their files, each item's expected settlement, reference normalisation, the open
items of both sides, the rule tiers R1-R4, the reconciliation team's actions (tier OPS) and the
break queue.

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
# generated_leg types generate_settlement writes (Decision 34) and the reconciliation team's (Decision 39)
SETTLEMENT_LEG_TYPES = ("UPI_REVERSAL", "CHARGEBACK_DEBIT_CARD", "CHARGEBACK_CREDIT_CARD")
OPS_PREFIX = "OPS_"
# ops actions the recon applies: matched as an OPS group, or moved to suspense
OPS_MATCH_ACTIONS = ("CONFIRM_MATCH", "ADJUSTMENT", "WRITE_OFF")
OPS_TRANSFER = "AGED_TRANSFER"
OPS_TRANSFER_BACK = "TRANSFER_BACK"     # R43: voids the item's transfer from its date
# aged suspense (R28, R33): a resolution clears the item from 2900; an escalation keeps it there
OPS_RESOLVE = ("CLAIM_RECOVERED", "CLAIM_WRITE_OFF", "RECOVERY", "CUSTOMER_CREDIT", "SUSPENSE_WRITE_OFF",
               "CUSTOMER_POSTING", "OPERATIONAL_LOSS", "FEE_ADJUSTMENT")
# their legs: each posts CR 2900 on line 1
OPS_RESOLVE_LEGS = ("OPS_CLAIM_RECOVERED", "OPS_CLAIM_WRITE_OFF", "OPS_RECOVERY", "OPS_CUSTOMER_CREDIT",
                    "OPS_SUSPENSE_WRITE_OFF", "OPS_CUSTOMER_POSTING", "OPS_CARD_POSTING", "OPS_OPERATIONAL_LOSS",
                    "OPS_SUSPENSE_CHARGES", "OPS_SUSPENSE_INCOME")
OPS_ESCALATE = "ESCALATE"
SUSPENSE_GL = "2900"


def owned_legs(owner: str) -> str:
    """write_table delete_scope of a job writing generated_leg: generate_legs ('legs'),
    generate_settlement ('settlement') or generate_ops_actions ('ops') each own their leg types."""
    stl = f"t.leg_type IN ({', '.join(repr(t) for t in SETTLEMENT_LEG_TYPES)})"
    ops = f"t.leg_type LIKE '{OPS_PREFIX}%'"
    return {"settlement": stl, "ops": ops, "legs": f"NOT ({stl}) AND NOT ({ops})"}[owner]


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
        F.coalesce(F.col("event_type").startswith(OPS_PREFIX), F.lit(False)).alias("is_ops"),
        "journal_id", "line_no", "gl_code", "ext_ref", ref_norm("ext_ref").alias("ref_norm"),
        (sign_of() * (F.col("dr_amount") - F.col("cr_amount"))).cast(DEC).alias("amount"),
        F.col("posting_date").alias("txn_date"), "txn_ts", F.col("gl_sub_key").alias("network"),
        recon_counterparty("gl_code", "counterparty").alias("counterparty"), "channel",
        exp_d.alias("expected_date"), exp_c.alias("expected_cycle"), exp_b.alias("expected_batch"))


def settlement_items(sl: DataFrame, as_of: date) -> DataFrame:
    """Open-able settlement lines up to as_of. The card file has no counterparty (Decision 38)."""
    return sl.where(F.col("settle_date") <= F.lit(as_of)).select(
        "stl_line_id", "gl_code", "ext_ref", "ext_ref_norm", "amount", "txn_date", "settle_date", "network",
        recon_counterparty("gl_code", "counterparty").alias("counterparty"), "batch_id", "cycle", "stl_file",
        "channel", "record_type")


def suspense_amount(item_like: F.Column, amount_col: str) -> F.Column:
    """The DR-positive balance a move to 2900 takes off the clearing GL: sign x the signed amount
    for a ledger item, - sign x it for a settlement line or the team's own journal line (an
    unexplained difference, whose clearing line carries the difference with the opposite sign)."""
    return F.when(item_like, sign_of() * F.col(amount_col)).otherwise(-sign_of() * F.col(amount_col)).cast(DEC)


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


def clean_ref(col) -> F.Column:
    """Upper case alphanumerics: the reference the truncated-prefix rule compares."""
    return F.regexp_replace(F.upper(F.col(col) if isinstance(col, str) else col), "[^A-Z0-9]", "")


def _unique_both(cand: DataFrame, tier: str) -> DataFrame:
    """Candidate pairs where the item has exactly one candidate and the line exactly one."""
    return (cand.withColumn("_ni", F.count("*").over(Window.partitionBy("item_id")))
            .withColumn("_ns", F.count("*").over(Window.partitionBy("stl_line_id")))
            .where("_ni = 1 AND _ns = 1").select("item_id", "stl_line_id", F.lit(tier).alias("rule_tier")))


R3_KEY = ("gl_code", "network", "amount", "txn_date", "counterparty", "batch")


def r3_pairs(led: DataFrame, stl: DataFrame) -> DataFrame:
    """R3 (R18, Decision 38): same GL, file and cycle / batch (the item's expected batch is the
    line's batch), same day, network, amount and counterparty, and unique in both directions: the
    item has exactly one open candidate and the line exactly one."""
    def key(df, batch_col):
        return [F.coalesce(F.col(c if c != "batch" else batch_col).cast("string"), F.lit("~")).alias(f"_k{i}")
                for i, c in enumerate(R3_KEY)]
    lk = led.select("item_id", *key(led, "expected_batch"))
    sk = stl.select("stl_line_id", *key(stl, "batch_id"))
    return _unique_both(lk.join(sk, [f"_k{i}" for i in range(len(R3_KEY))]).select("item_id", "stl_line_id"), "R3")


def _truncated_ref(led: DataFrame, stl: DataFrame, tol: float) -> DataFrame:
    """R2, truncated reference (R41): the line's cleaned reference (>= prefix_min_length characters)
    is a strict prefix of the item's, amounts within tolerance, the same txn_date and (cards) the
    same network, and unique both ways among the prefix and amount candidates whose txn dates are
    within prefix_unique_days. A card line carries 10 characters (7 fixed), so a longer prefix
    would drop every card match; on the 2026-12-03 cluster book all 876,480 true truncated pairs
    had the same txn_date, and the 37 false ones another date or network. The batch is not
    required: a TIMING line settles in a later batch than the item expects."""
    r = config.settings()["recon"]
    n, near = int(r["prefix_min_length"]), int(r["prefix_unique_days"])
    li = (led.withColumn("_c", clean_ref("ext_ref")).where(F.length("_c") > n)
          .withColumn("_len", F.explode(F.sequence(F.lit(n), F.length("_c") - 1)))
          .select("item_id", "gl_code", "amount", "txn_date", "network",
                  F.col("_c").substr(F.lit(1), F.col("_len")).alias("_p")))
    si = stl.select("stl_line_id", F.col("gl_code").alias("_g"), F.col("amount").alias("_sa"),
                    F.col("txn_date").alias("_sd"), F.col("network").alias("_n"), clean_ref("ext_ref").alias("_p"))
    same = (F.col("_sd") == F.col("txn_date")) & ((F.col("gl_code") != "2320") | (F.col("network") == F.col("_n")))
    near_cand = (li.join(si, (F.col("gl_code") == F.col("_g")) & (li["_p"] == si["_p"]))
                 .where((F.abs(F.col("amount") - F.col("_sa")) <= F.lit(tol))
                        & (F.abs(F.datediff("_sd", "txn_date")) <= near))
                 .select("item_id", "stl_line_id", F.coalesce(same, F.lit(False)).alias("_same"))
                 .distinct())
    unique = (near_cand.withColumn("_ni", F.count("*").over(Window.partitionBy("item_id")))
              .withColumn("_ns", F.count("*").over(Window.partitionBy("stl_line_id"))))
    return unique.where("_ni = 1 AND _ns = 1 AND _same").select("item_id", "stl_line_id", F.lit("R2").alias("rule_tier"))


def match_rules(led: DataFrame, stl: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(pairs (item_id, stl_line_id, rule_tier) of the auto tiers, the R3 suggestions), each tier on
    what the earlier left open: R1 exact reference, amount and txn_date; R2 normalised reference and
    amount within +-date_window_days, then a truncated reference; R3 unique attributes (auto only when
    recon.r3_mode = auto); R4 sums: a batch's open items of one counterparty against one line, or
    several lines of one normalised reference against one item. The team's journal lines are not
    rule items."""
    r = config.settings()["recon"]
    tol, window = float(r["amount_tolerance"]), int(r["date_window_days"])
    close = lambda a, b: F.abs(F.col(a) - F.col(b)) <= F.lit(tol)  # noqa: E731
    led = led.where(~F.col("is_ops"))

    p1, led1, stl1 = _step(led, stl, _pairs(led, stl, ["gl_code", "ext_ref", "amount", "txn_date"], "R1"))

    s2 = stl1.select(F.col("gl_code").alias("_g"), F.col("ext_ref_norm").alias("_r"), F.col("amount").alias("_sa"),
                     F.col("txn_date").alias("_sd"), "stl_line_id")
    c2 = (led1.join(s2, (F.col("gl_code") == F.col("_g")) & (F.col("ref_norm") == F.col("_r"))
                    & (F.col("ref_norm") != ""))
          .where(close("amount", "_sa") & (F.abs(F.datediff("_sd", "txn_date")) <= window))
          .withColumn("_cost", F.abs(F.datediff("_sd", "txn_date")) * 1000 + F.abs(F.col("amount") - F.col("_sa"))))
    p2, led2, stl2 = _step(led1, stl1, _mutual_best(c2, "R2"))
    p2b, led2, stl2 = _step(led2, stl2, _truncated_ref(led2, stl2, tol))

    r3 = r3_pairs(led2, stl2).localCheckpoint()
    if str(r["r3_mode"]) == "auto":
        p3, led3, stl3 = _step(led2, stl2, r3)
    else:
        p3, led3, stl3 = r3.limit(0), led2, stl2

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
    pairs = reduce(DataFrame.unionByName, [p1, p2, p2b, p3, p4a, p4b]).localCheckpoint()
    return pairs, r3


def ops_members(ops: DataFrame, as_of: date) -> DataFrame:
    """The items of each applicable team action dated <= as_of: (action_group_id, action_date,
    kind MATCH | TRANSFER, member_id, side LEDGER | SETTLEMENT, is_line = the team's own journal line,
    to_suspense). A transfer is its own group per item; one transferred back by as_of is void (R43)."""
    x = ops.where((F.col("action_date") <= F.lit(as_of))
                  & F.col("action_type").isin(*OPS_MATCH_ACTIONS, OPS_TRANSFER))
    x = x.join(transfers_back(ops, as_of).select("action_id"), "action_id", "left_anti")
    kind = F.when(F.col("action_type") == OPS_TRANSFER, F.lit("TRANSFER")).otherwise(F.lit("MATCH"))
    group = F.when(F.col("action_type") == OPS_TRANSFER, F.concat_ws("|", F.lit("T"), "action_id")).otherwise(
        F.col("action_group_id"))
    base = x.select(group.alias("action_group_id"), "action_date", kind.alias("kind"), "journal_id", "line_no",
                    "stl_line_id", "leg_id", "contra_gl", "action_type")
    item = base.where(F.col("journal_id").isNotNull()).select(
        "action_group_id", "action_date", "kind", F.concat_ws("#", "journal_id", F.col("line_no").cast("string"))
        .alias("member_id"), F.lit("LEDGER").alias("side"), F.lit(False).alias("is_line"), F.lit(False)
        .alias("to_suspense"))
    line = base.where(F.col("stl_line_id").isNotNull()).select(
        "action_group_id", "action_date", "kind", F.col("stl_line_id").alias("member_id"),
        F.lit("SETTLEMENT").alias("side"), F.lit(False).alias("is_line"), F.lit(False).alias("to_suspense"))
    journal = base.where(F.col("leg_id").isNotNull()).select(
        "action_group_id", "action_date", "kind", F.concat(F.lit("P|"), "leg_id", F.lit("#1")).alias("member_id"),
        F.lit("LEDGER").alias("side"), F.lit(True).alias("is_line"),
        ((F.col("action_type") == "ADJUSTMENT") & (F.col("contra_gl") == SUSPENSE_GL)).alias("to_suspense"))
    return item.unionByName(line).unionByName(journal).distinct()


def apply_ops(led_open: DataFrame, stl_open: DataFrame, members: DataFrame) -> dict[str, DataFrame]:
    """Tier OPS: a team action applies when every one of its items is still open after the rules
    (an earlier action wins an item); one that carries a journal applies to what is left of it.
    Returns the OPS pairs (item_id, stl_line_id, rule_tier,
    group_key), the SUSPENSE items (item_id, item_side, transferred_on) and the consumed transfer
    lines, plus the skipped actions."""
    open_ids = (led_open.select(F.col("item_id").alias("member_id"), F.lit("LEDGER").alias("side"))
                .unionByName(stl_open.select(F.col("stl_line_id").alias("member_id"),
                                             F.lit("SETTLEMENT").alias("side"))).withColumn("_open", F.lit(1)))
    all_m = members.join(open_ids, ["member_id", "side"], "left").localCheckpoint()
    ok = all_m.groupBy("action_group_id").agg(F.min(F.coalesce("_open", F.lit(0))).alias("_all")).where("_all = 1")
    m = all_m.join(ok.select("action_group_id"), "action_group_id")
    first = Window.partitionBy("member_id", "side").orderBy("action_date", "action_group_id")
    m = m.withColumn("_rn", F.row_number().over(first))
    won = m.groupBy("action_group_id").agg(F.max("_rn").alias("_r")).where("_r = 1").select("action_group_id")
    m = m.join(won, "action_group_id").drop("_rn").localCheckpoint()
    skipped = members.select("action_group_id").distinct().join(won, "action_group_id", "left_anti")
    # the team's journal is booked whatever the rules did: a skipped action with a journal line keeps
    # its members still open and not taken, so its line leaves the queue with them
    with_line = all_m.where("is_line").select("action_group_id").distinct().join(skipped, "action_group_id")
    taken = m.select("member_id", "side")
    rest = (all_m.join(with_line, "action_group_id").where(F.col("_open") == 1)
            .join(taken, ["member_id", "side"], "left_anti"))
    keep = Window.partitionBy("member_id", "side").orderBy("action_date", "action_group_id")
    rest = rest.withColumn("_rn", F.row_number().over(keep)).where("_rn = 1").drop("_rn")
    m = m.unionByName(rest).localCheckpoint()
    skipped = skipped.join(with_line, "action_group_id", "left_anti")

    match = m.where(F.col("kind") == "MATCH")
    led_m = match.where(F.col("side") == "LEDGER").select("action_group_id", F.col("member_id").alias("item_id"))
    stl_m = match.where(F.col("side") == "SETTLEMENT").select("action_group_id",
                                                             F.col("member_id").alias("stl_line_id"))
    pairs = (led_m.join(stl_m, "action_group_id", "left")
             .select("item_id", "stl_line_id", F.lit("OPS").alias("rule_tier"),
                     F.concat_ws("|", F.lit("OPS"), "action_group_id").alias("group_key")))
    tr = m.where(F.col("kind") == "TRANSFER")
    # a transfer whose item the rules took: its line is what sits in suspense
    has_item = tr.where(~F.col("is_line")).select("action_group_id").distinct().withColumn("_item", F.lit(True))
    tr = tr.join(has_item, "action_group_id", "left")
    keep = [F.col("member_id").alias("item_id"), F.col("side").alias("item_side"),
            F.col("action_date").alias("transferred_on"), "is_line", "action_group_id"]
    held = ~F.col("is_line") | F.col("_item").isNull()
    suspense = tr.where(held).select(*keep).unionByName(match.where("to_suspense").select(*keep))
    consumed = tr.where(~held).select(F.col("member_id").alias("item_id"))
    return {"pairs": pairs, "suspense": suspense, "consumed": consumed, "skipped": skipped}


def _ref(ops: DataFrame) -> F.Column:
    """The item a team action names: the ledger item (journal#line) or the settlement line."""
    return F.coalesce(F.when(F.col("journal_id").isNotNull(),
                             F.concat_ws("#", "journal_id", F.col("line_no").cast("string"))), F.col("stl_line_id"))


def transfers_back(ops: DataFrame, as_of: date) -> DataFrame:
    """R43: the transfers voided by a TRANSFER_BACK of the same item and team unit dated <= as_of:
    (action_id of the transfer, item_id = its journal line, back_item_id = the back's journal line).
    The two lines net to zero on the clearing GL and in 2900."""
    x = ops.where(F.col("action_date") <= F.lit(as_of))
    line = lambda c: F.concat(F.lit("P|"), F.col(c), F.lit("#1"))  # noqa: E731
    back = x.where(F.col("action_type") == OPS_TRANSFER_BACK).select(
        _ref(x).alias("_ref"), F.col("action_group_id").alias("_g"), line("leg_id").alias("back_item_id"))
    tr = x.where(F.col("action_type") == OPS_TRANSFER).select(
        _ref(x).alias("_ref"), F.col("action_group_id").alias("_g"), "action_id", line("leg_id").alias("item_id"))
    return tr.join(back, ["_ref", "_g"]).select("action_id", "item_id", "back_item_id")


def suspense_outcome(suspense: DataFrame, ops: DataFrame, as_of: date) -> DataFrame:
    """R28: the SUSPENSE items still in 2900 at as_of, with escalated_on. A resolution names the
    transferred item (or the team's adjustment line); a transfer whose item the rules took holds its
    own line, found through the transfer's group."""
    x = ops.where(F.col("action_date") <= F.lit(as_of))
    transfers = x.where(F.col("action_type") == OPS_TRANSFER).select(
        _ref(x).alias("_ref"), F.concat_ws("|", F.lit("T"), "action_id").alias("_group"))

    def named(types) -> DataFrame:
        acts = x.where(F.col("action_type").isin(*types)).select(_ref(x).alias("_ref"), "action_date")
        by_item = acts.select(F.col("_ref").alias("item_id"), "action_date")
        by_group = acts.join(transfers, "_ref").select(F.col("_group").alias("action_group_id"), "action_date")
        return by_item, by_group

    out = suspense.drop("escalated_on") if "escalated_on" in suspense.columns else suspense
    r_item, r_group = named(OPS_RESOLVE)
    out = (out.join(r_item.select("item_id").distinct(), "item_id", "left_anti")
           .join(r_group.select("action_group_id").distinct(), "action_group_id", "left_anti"))
    e_item, e_group = named([OPS_ESCALATE])
    e_item = e_item.groupBy("item_id").agg(F.min("action_date").alias("_e1"))
    e_group = e_group.groupBy("action_group_id").agg(F.min("action_date").alias("_e2"))
    return (out.join(e_item, "item_id", "left").join(e_group, "action_group_id", "left")
            .withColumn("escalated_on", F.coalesce("_e1", "_e2")).drop("_e1", "_e2"))


def match(led: DataFrame, stl: DataFrame, ops: DataFrame | None = None, as_of: date | None = None) -> dict:
    """The rules, then the team's actions on what they left open. pairs: (item_id, stl_line_id,
    rule_tier, group_key); transferred: the items moved to 2900; suspense: those still there (R28,
    with escalated_on); consumed: their transfer lines;
    r3: R3's suggestions; skipped: team actions whose items were no longer all open."""
    pairs, r3 = match_rules(led, stl)
    pairs = pairs.withColumn("group_key", F.lit(None).cast("string"))
    empty = led.sparkSession.createDataFrame([], "item_id string, item_side string, transferred_on date, "
                                                 "is_line boolean, action_group_id string, escalated_on date")
    out = {"pairs": pairs, "r3": r3, "suspense": empty,
           "consumed": empty.select("item_id"), "skipped": empty.select(F.col("item_id").alias("action_group_id"))}
    if ops is None:
        return out
    led_open, stl_open = _open(led, stl, pairs)
    res = apply_ops(led_open, stl_open, ops_members(ops, as_of))
    transferred = res["suspense"].localCheckpoint()
    back = transfers_back(ops, as_of)
    consumed = (res["consumed"].unionByName(back.select("item_id"))
                .unionByName(back.select(F.col("back_item_id").alias("item_id"))))
    out.update(pairs=pairs.unionByName(res["pairs"]).localCheckpoint(), transferred=transferred,
               suspense=suspense_outcome(transferred, ops, as_of).localCheckpoint(),
               consumed=consumed.localCheckpoint(), skipped=res["skipped"])
    return out


def match_rows(pairs: DataFrame, led: DataFrame, stl: DataFrame, as_of: date | None, run_id: str) -> DataFrame:
    """A row per (item, line) pair (line NULL in a ledger-only group). A rule group is the item and
    lines matched together (or the items of one line); a team group is its action. Its amount_diff
    (ledger - settlement) sits on its first row."""
    x = (pairs.join(led.select("item_id", "journal_id", "line_no", "gl_code", F.col("amount").alias("_la"),
                               F.col("txn_date").alias("_ld"), "expected_date"), "item_id")
         .join(stl.select("stl_line_id", F.col("amount").alias("_sa"), "settle_date"), "stl_line_id", "left"))
    n_items = F.size(F.collect_set("item_id").over(Window.partitionBy("rule_tier", "stl_line_id")))
    x = x.withColumn("_line_items", n_items)
    # the group: one line and its items (many-to-one), else one item and its lines
    group = F.when(F.col("_line_items") > 1, F.concat(F.lit("L:"), "stl_line_id")).otherwise(
        F.concat(F.lit("I:"), "item_id"))
    x = x.withColumn("match_group_id", F.coalesce("group_key", F.concat_ws("|", "rule_tier", group)))
    wg = Window.partitionBy("match_group_id")
    lead = F.row_number().over(wg.orderBy("item_id", "stl_line_id")) == 1
    led_sum = F.sum(F.when(F.row_number().over(Window.partitionBy("match_group_id", "item_id")
                                               .orderBy("stl_line_id")) == 1, F.col("_la"))).over(wg)
    stl_sum = F.sum(F.when(F.row_number().over(Window.partitionBy("match_group_id", "stl_line_id")
                                               .orderBy("item_id")) == 1, F.col("_sa"))).over(wg)
    x = x.withColumn("_diff", (led_sum - F.coalesce(stl_sum, F.lit(0))).cast(DEC)).withColumn("_lead", lead)
    cols = [F.sha2(F.concat_ws("|", "item_id", "stl_line_id"), 256).substr(1, 24).alias("match_id"),
            "match_group_id", "journal_id", "line_no", "gl_code", "stl_line_id", "rule_tier",
            F.lit(1.0).alias("score"),
            F.when(F.col("_lead"), F.col("_diff")).otherwise(F.lit(0).cast(DEC)).alias("amount_diff"),
            F.datediff("settle_date", "_ld").alias("day_diff"),
            F.greatest("_ld", "settle_date").alias("matched_on"),
            F.datediff("settle_date", "expected_date").alias("late_days"),
            F.lit(run_id).alias("run_id")]
    return x.select(*([F.lit(as_of).alias("as_of")] if as_of is not None else []), *cols)


def split_matches(rows: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(recon_match_exact rows: R1 without as_of, recon_match rows: the rest), R22."""
    return rows.where(F.col("rule_tier") == "R1").drop("as_of"), rows.where(F.col("rule_tier") != "R1")


def buckets(key: str = "ageing_buckets") -> list[tuple[str, int, int | None]]:
    out = []
    for b in str(config.settings()["recon"][key]).split(","):
        lo, _, hi = b.strip().partition("-")
        out.append((b.strip(), int(lo.rstrip("+")), int(hi) if hi else None))
    return out


def bucket_of(age: F.Column, key: str = "ageing_buckets") -> F.Column:
    expr = None
    for name, lo, hi in buckets(key):
        cond = (age >= lo) if hi is None else age.between(lo, hi)
        expr = F.when(cond, F.lit(name)) if expr is None else expr.when(cond, F.lit(name))
    return expr


def break_queue(led: DataFrame, stl: DataFrame, result: dict, as_of: date, run_id: str) -> DataFrame:
    """The open items at as_of (R14, R21). A ledger item is PENDING until its expected settlement
    date has passed, then a BREAK aged from that date; an unmatched settlement line is a BREAK aged
    from its settle_date. An item the team moved to 2900 is SUSPENSE, its bucket by days since the
    transfer; its transfer line is gone with it."""
    pairs, suspense = result["pairs"], result["suspense"]
    gone = result["consumed"].unionByName(result.get("transferred", suspense).select("item_id"))
    led_open, stl_open = _open(led, stl, pairs)
    led_open = led_open.join(gone, "item_id", "left_anti")
    stl_open = stl_open.join(gone.withColumnRenamed("item_id", "stl_line_id"), "stl_line_id", "left_anti")
    lq = led.select(
        F.col("item_id"), F.lit("LEDGER").alias("item_side"), "journal_id", "line_no",
        F.lit(None).cast("string").alias("stl_line_id"), "gl_code", "ext_ref", "amount", "txn_date",
        F.col("expected_date").alias("opened_on"))
    sq = stl.select(
        F.col("stl_line_id").alias("item_id"), F.lit("SETTLEMENT").alias("item_side"),
        F.lit(None).cast("string").alias("journal_id"), F.lit(None).cast("int").alias("line_no"), "stl_line_id",
        "gl_code", "ext_ref", "amount", "txn_date", F.col("settle_date").alias("opened_on"))
    open_ = (lq.join(led_open.select("item_id"), "item_id").unionByName(
        sq.join(stl_open.select(F.col("stl_line_id").alias("item_id")), "item_id"))
             .withColumn("transferred_on", F.lit(None).cast("date")).withColumn("is_line", F.lit(None)
                                                                                 .cast("boolean"))
             .withColumn("escalated_on", F.lit(None).cast("date")))
    parked = lq.unionByName(sq).join(suspense.select("item_id", "item_side", "transferred_on", "is_line",
                                                     "escalated_on"), ["item_id", "item_side"])
    pending = (F.col("opened_on") > F.lit(as_of)) & F.col("transferred_on").isNull()
    age = F.datediff(F.lit(as_of), "opened_on")
    in_suspense = F.col("transferred_on").isNotNull()
    status = F.when(in_suspense, F.lit("SUSPENSE")).when(pending, F.lit("PENDING")).otherwise(F.lit("BREAK"))
    bucket = F.when(in_suspense, bucket_of(F.datediff(F.lit(as_of), "transferred_on"), "suspense_buckets")).when(
        pending, F.lit(None).cast("string")).otherwise(bucket_of(age))
    return open_.unionByName(parked).select(
        "item_id", "item_side", "journal_id", "line_no", "stl_line_id", "gl_code", "ext_ref", "amount", "txn_date",
        "opened_on", F.lit(as_of).alias("as_of"),
        F.when(pending, F.lit(None).cast("int")).otherwise(age).alias("age_days"),
        bucket.alias("ageing_bucket"), F.lit(None).cast("string").alias("predicted_type"), status.alias("status"),
        "transferred_on",
        F.when(in_suspense, suspense_amount((F.col("item_side") == "LEDGER") & ~F.col("is_line"), "amount"))
        .alias("suspense_amount"), "escalated_on", F.lit(run_id).alias("run_id"))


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
        null_s.alias("branch_code"), null_s.alias("counterparty"), null_s.alias("clearing_gl"),
        rule.alias("event_type"))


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
