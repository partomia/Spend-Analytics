"""
Sub-ledger stage 3 - the simulated reconciliation team (docs/SUBLEDGER_PLAN.md R19, Decision 39)

Every break the rules cannot close by construction is worked by a simulated team, deterministic per
break (keyed draws) and dated from the day it opens (the line's settle_date, or a ledger-only item's
expected settlement) after a lag of config ops.lag_days for its type:
  - amount mismatch beyond recon.amount_tolerance: confirm the pair and adjust the difference
    (rounding and netted fees to 4400 income / 5200 charges by sign, a partial settlement to 2900
    suspense); ops.unresolved_share are never resolved;
  - reference noise whose normalised reference differs, and every one-to-many unit: confirm the
    true pairs (ops.reject_share also reject a neighbouring candidate);
  - single-sided (missing in settlement or ledger, the duplicate copy the rules leave open, deemed
    and timeout reversals): written off up to ops.writeoff_threshold (5300), else a chargeback
    request (card) or retrieval request;
  - unresolved after ops.aged_transfer_days: an aged-item transfer per item, clearing GL to 2900;
  - in 2900 (R28, Decision 43), from ops.suspense_review_days after the transfer: missing in
    settlement → CLAIM_RAISED, then CLAIM_RECOVERED (1100) or CLAIM_WRITE_OFF (5300); a timed-out
    reversal → RECOVERY (1100); a deemed reversal → CUSTOMER_CREDIT (the original event's deposit
    account); and (R33, Decision 53) a duplicate copy → CLAIM_RAISED, then CLAIM_RECOVERED after
    ops.duplicate_recovery_days or CLAIM_WRITE_OFF for ops.duplicate_rejected_share; missing in
    ledger → CUSTOMER_POSTING on the customer's account (a credit card's card account) with the
    event's original value date, or OPERATIONAL_LOSS (5400) for ops.mil_unrecoverable_share of the
    outward debits; the team's partial-settlement line → FEE_ADJUSTMENT of the network fee
    (settlement.mismatch_fee_pct, 5200 / 4400) and a claim of the rest, both on the claim's outcome
    day; any other item up to ops.writeoff_threshold → SUSPENSE_WRITE_OFF (5300); the rest ESCALATE
    at ops.escalate_days, staying in 2900.
R43: an item in 2900 that a team action closes later returns with a TRANSFER_BACK on that date
(DR clearing, CR 2900), and its suspense actions from then on are void (suspense_lifecycle).
ops.error_rate of the amount-mismatch and reference-noise confirmations pair the wrong line (the
line of another break of the same GL and opened date). Timing breaks, chargebacks and
two-sided reversals close by the later file and are not worked.

The decisions go to subl_gold.ops_resolution (the team's view: action, reason, pair ids, journal;
never a break_id) and the journals to generated_leg (OPS_* legs, posted by build_journal through the
normal posting rules). It reads the answer key, so it is generator output like the settlement files
(Decision 20); training reads ops_resolution, never the truth (R20). A row depends only on its break
and the keyed draws, and is dated on or after the break opened, so adding days changes no earlier
row (prefix-stable on action_date).

Reads:   <prefix>_subl_ref.break_truth, <prefix>_subl_silver.settlement_line, the pinned spend_event and
         account, generate_legs' legs in <prefix>_subl_bronze.generated_leg
Writes:  <prefix>_subl_gold.ops_resolution, <prefix>_subl_bronze.generated_leg (OPS_*)

Usage:
  spark-submit generate_ops_actions.py [--as-of YYYY-MM-DD] [--run-id ID]
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import date
from functools import reduce
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pyspark.sql import DataFrame, SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from subledger import config, keyed, recon, sources, spark_io  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

DEC = "decimal(18,2)"
SINGLE_SIDED = ("MISSING_IN_SETTLEMENT", "MISSING_IN_LEDGER", "DUPLICATE", "REVERSAL")
CONFIRMED = ("AMOUNT_MISMATCH", "REFERENCE_NOISE", "ONE_TO_MANY")
LEG = {"ADJUST_INCOME": ("OPS_ADJUST_INCOME", "4400"), "ADJUST_CHARGES": ("OPS_ADJUST_CHARGES", "5200"),
       "ADJUST_SUSPENSE": ("OPS_ADJUST_SUSPENSE", recon.SUSPENSE_GL),
       "WRITE_OFF": ("OPS_WRITE_OFF", "5300"), "AGED_TRANSFER": ("OPS_AGED_TRANSFER", recon.SUSPENSE_GL),
       "TRANSFER_BACK": ("OPS_TRANSFER_BACK", recon.SUSPENSE_GL)}
ROW = ["action_type", "reason", "item_id", "stl_line_id", "gl_code", "amount", "contra_gl", "leg_type"]


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=None, help="default: the as_of of --run-id, else the last txn_date")
    p.add_argument("--run-id", default=None)
    p.add_argument("--db-prefix", default=None, help="Spend's database prefix (default: config/subledger.yaml)")
    args, _ = p.parse_known_args(argv)
    return args


def lag_ranges() -> dict[str, tuple[int, int]]:
    out = {}
    for part in str(config.settings()["ops"]["lag_days"]).split(","):
        name, _, rng = part.strip().partition(":")
        lo, _, hi = rng.partition("-")
        out[name] = (int(lo), int(hi))
    return out


def _u(stream: str, col: str = "unit") -> F.Column:
    return keyed.u_col(int(config.settings()["generator"]["seed"]), F.lit(f"ops_{stream}"), col)


def units(truth: DataFrame, sl: DataFrame) -> DataFrame:
    """The worked truth rows with their unit, opened date, action date and draws."""
    r, ops = config.settings()["recon"], config.settings()["ops"]
    tol = float(r["amount_tolerance"])
    lines = sl.select("stl_line_id", F.col("ext_ref").alias("s_ref"))
    t = (truth.join(lines, "stl_line_id", "left")
         .withColumn("unit", F.coalesce("group_id", "break_id"))
         .withColumn("opened_on", F.coalesce("settle_date", "known_on")))
    covered = t.where(F.col("break_type").isin("AMOUNT_MISMATCH", "DUPLICATE", "ONE_TO_MANY")).select(
        F.col("item_id").alias("_covered")).distinct()
    same_norm = recon.ref_norm("s_ref") == recon.ref_norm("ext_ref")
    worked = (
        (F.col("break_type") == "ONE_TO_MANY")
        | ((F.col("break_type") == "AMOUNT_MISMATCH")
           & ~((F.abs(F.col("ledger_amount") - F.col("settled_amount")) <= F.lit(tol)) & same_norm))
        | ((F.col("break_type") == "REFERENCE_NOISE") & ~same_norm & F.col("_covered").isNull())
        | (F.col("break_type").isin("MISSING_IN_SETTLEMENT", "MISSING_IN_LEDGER", "DUPLICATE"))
        | ((F.col("break_type") == "REVERSAL") & ~F.col("detail").startswith("two_sided")))
    t = t.join(covered, F.col("item_id") == F.col("_covered"), "left").where(worked).drop("_covered")
    t = t.withColumn("opened_on", F.max("opened_on").over(Window.partitionBy("unit")))
    lags = lag_ranges()
    lo = F.coalesce(*[F.when(F.col("break_type") == k, F.lit(a)) for k, (a, _) in lags.items()])
    span = F.coalesce(*[F.when(F.col("break_type") == k, F.lit(b - a + 1)) for k, (a, b) in lags.items()])
    lag = (lo + F.floor(F.pow(_u("lag"), 2) * span)).cast("int")
    return (t.withColumn("action_date", F.date_add("opened_on", lag))
            .withColumn("transfer_date", F.date_add("opened_on", int(ops["aged_transfer_days"])))
            .withColumn("unresolved", _u("unresolved") < float(ops["unresolved_share"]))
            .withColumn("u_err", _u("error")).withColumn("u_rej", _u("reject")).withColumn("u_ord", _u("order"))
            .withColumn("sign", recon.sign_of()))


def _rows(df: DataFrame, date_col: str, **cols) -> DataFrame:
    base = {"amount": F.lit(None).cast(DEC), "contra_gl": F.lit(None).cast("string"),
            "leg_type": F.lit(None).cast("string"), "item_id": F.col("item_id"), "stl_line_id": F.col("stl_line_id"),
            "gl_code": F.col("gl_code")}
    base.update({k: (v if isinstance(v, F.Column) else F.lit(v)) for k, v in cols.items()})
    return df.select("unit", "opened_on", F.col(date_col).alias("action_date"), *[base[c].alias(c) for c in ROW])


def decisions(u: DataFrame) -> DataFrame:
    """One row per action and item (or pair)."""
    ops = config.settings()["ops"]
    threshold, err_rate, rej = float(ops["writeoff_threshold"]), float(ops["error_rate"]), float(ops["reject_share"])
    bt = F.col("break_type")
    reason = (F.when(bt == "AMOUNT_MISMATCH", F.concat_ws("/", bt, "detail"))
              .when(bt == "REVERSAL", F.concat_ws("/", bt, F.split("detail", " ")[0])).otherwise(bt))
    u = u.withColumn("reason", reason)
    out = []

    # confirmations: amount mismatch (resolved), reference noise, one-to-many
    conf = u.where(bt.isin(*CONFIRMED) & ~((bt == "AMOUNT_MISMATCH") & F.col("unresolved")))
    pair = conf.where(bt.isin("AMOUNT_MISMATCH", "REFERENCE_NOISE"))
    part = Window.partitionBy("gl_code", "opened_on")
    # the single-pair breaks of one GL and opened date in a ring: a day is complete once it has passed
    ring = (pair.withColumn("_rn", F.row_number().over(part.orderBy("u_ord", "unit")))
            .withColumn("_n", F.count("*").over(part)))
    nb = ring.select("gl_code", "opened_on", "_rn", F.col("stl_line_id").alias("_nb_line"))
    # wrong confirmations: the previous break's line in the ring
    wrong = (ring.where((F.col("u_err") < err_rate) & (F.col("_n") >= 2))
             .withColumn("_rn", F.when(F.col("_rn") == 1, F.col("_n")).otherwise(F.col("_rn") - 1))
             .join(nb, ["gl_code", "opened_on", "_rn"]).select("unit", F.col("_nb_line").alias("wrong_line")))
    conf = conf.join(wrong, "unit", "left").withColumn("stl_line_id", F.coalesce("wrong_line", "stl_line_id"))
    out.append(_rows(conf, "action_date", action_type="CONFIRM_MATCH", reason=F.col("reason")))

    # rejected candidates: the next break's line in the ring
    rej_rows = (ring.where((F.col("u_rej") < rej) & (F.col("_n") >= 2))
                .withColumn("_rn", F.when(F.col("_rn") == F.col("_n"), F.lit(1)).otherwise(F.col("_rn") + 1))
                .join(nb, ["gl_code", "opened_on", "_rn"]).withColumn("stl_line_id", F.col("_nb_line")))
    out.append(_rows(rej_rows, "action_date", action_type="REJECT_CANDIDATE", reason=F.col("reason")))

    # adjustments of the resolved amount mismatches: the difference's balance on the clearing GL, in
    # the confirmation's group (the item and the journal; the line is the confirmation's)
    am = conf.where(bt == "AMOUNT_MISMATCH").withColumn("stl_line_id", F.lit(None).cast("string"))
    c = (F.col("sign") * (F.col("ledger_amount") - F.col("settled_amount"))).cast(DEC)
    kind = (F.when(F.col("detail") == "partial", F.lit("ADJUST_SUSPENSE"))
            .when(c > 0, F.lit("ADJUST_CHARGES")).otherwise(F.lit("ADJUST_INCOME")))
    leg_type = F.coalesce(*[F.when(kind == k, F.lit(v[0])) for k, v in LEG.items()])
    contra = F.coalesce(*[F.when(kind == k, F.lit(v[1])) for k, v in LEG.items()])
    out.append(_rows(am, "action_date", action_type="ADJUSTMENT", reason=F.col("reason"), amount=c,
                     contra_gl=contra, leg_type=leg_type))

    # single-sided: the item or line, its balance on the clearing GL
    single = u.where(bt.isin(*SINGLE_SIDED))
    ledger_side = F.col("stl_line_id").isNull()
    single = single.withColumn(
        "item_id", F.when(ledger_side, F.col("item_id"))).withColumn(
        "_c", F.when(ledger_side, F.col("sign") * F.col("ledger_amount"))
        .otherwise(-F.col("sign") * F.col("settled_amount")).cast(DEC)).withColumn(
        "_amt", F.abs(F.coalesce("ledger_amount", "settled_amount")))
    small = F.col("_amt") <= F.lit(threshold)
    out.append(_rows(single.where(small), "action_date", action_type="WRITE_OFF", reason=F.col("reason"),
                     amount=F.col("_c"), contra_gl=LEG["WRITE_OFF"][1], leg_type=LEG["WRITE_OFF"][0]))
    big = single.where(~small)
    request = F.when(F.col("stl_file") == "card_network", F.lit("CHARGEBACK_REQUEST")).otherwise(
        F.lit("RETRIEVAL_REQUEST"))
    out.append(_rows(big, "action_date", action_type=request, reason=F.col("reason")))
    transfer = dict(action_type="AGED_TRANSFER", reason=F.col("reason"), contra_gl=LEG["AGED_TRANSFER"][1],
                    leg_type=LEG["AGED_TRANSFER"][0])
    out.append(_rows(big, "transfer_date", amount=F.col("_c"), **transfer))

    # unresolved amount mismatches: the item and its line move to suspense separately
    un = u.where((bt == "AMOUNT_MISMATCH") & F.col("unresolved"))
    out.append(_rows(un, "transfer_date", amount=(F.col("sign") * F.col("ledger_amount")).cast(DEC),
                     stl_line_id=F.lit(None).cast("string"), **transfer))
    out.append(_rows(un, "transfer_date", amount=(-F.col("sign") * F.col("settled_amount")).cast(DEC),
                     item_id=F.lit(None).cast("string"), **transfer))
    return reduce(DataFrame.unionByName, out)


def open_copy(truth: DataFrame, sl: DataFrame) -> DataFrame:
    """A duplicate's truth row names the copy the rules leave open: of identical lines (GL, reference,
    amount, txn_date), R1 / R2 pair the item with the lowest (settle_date, stl_line_id). R42: a line
    a truth row of another item names (that break's own line, which the team confirms) is never the
    open copy, and the duplicates of one group of identical lines take distinct copies, highest
    first; a duplicate left without a free copy keeps its own line."""
    key = ["gl_code", "ext_ref", "amount", "txn_date"]
    lines = sl.select("stl_line_id", *key)
    is_dup = F.col("break_type") == "DUPLICATE"
    named = (truth.where(~is_dup & F.col("stl_line_id").isNotNull())
             .select(F.col("stl_line_id").alias("_nsib"), F.col("item_id").alias("_ni")))
    dup = (truth.where(is_dup)
           .join(lines.select(F.col("stl_line_id").alias("_dup"), *[F.col(k).alias(f"_d{k}") for k in key]),
                 F.col("stl_line_id") == F.col("_dup"), "left")
           .withColumn("_dr", F.row_number().over(Window.partitionBy(*[f"_d{k}" for k in key])
                                                  .orderBy(F.desc("stl_line_id"), "break_id"))))
    sib = lines.select(F.col("stl_line_id").alias("_sib"), *[F.col(k).alias(f"_s{k}") for k in key])
    on = reduce(lambda a, b: a & b, [F.col(f"_d{k}") == F.col(f"_s{k}") for k in key])
    # each duplicate's free copies: its identical lines no other item's truth row names
    free = (dup.select("break_id", "item_id", "_dr", *[f"_d{k}" for k in key]).join(sib, on)
            .join(named, (F.col("_sib") == F.col("_nsib")) & ~F.col("_ni").eqNullSafe(F.col("item_id")), "left_anti")
            .withColumn("_fr", F.row_number().over(Window.partitionBy("break_id").orderBy(F.desc("_sib"))))
            .where(F.col("_fr") == F.col("_dr")).select("break_id", F.col("_sib").alias("_open")))
    dup = (dup.join(free, "break_id", "left")
           .withColumn("stl_line_id", F.coalesce("_open", "stl_line_id"))
           .select(*truth.columns))
    return truth.where(~is_dup).unionByName(dup)


def _ids(d: DataFrame) -> DataFrame:
    group = F.sha2(F.concat_ws("|", F.lit("ops"), "unit"), 256).substr(1, 20)
    action_id = F.sha2(F.concat_ws("|", "unit", "action_type", F.coalesce("item_id", F.lit("-")),
                                   F.coalesce("stl_line_id", F.lit("-"))), 256).substr(1, 24)
    return (d.withColumn("action_id", action_id).withColumn("action_group_id", group)
            .withColumn("leg_id", F.when(F.col("leg_type").isNotNull(), F.concat(F.lit("OPS|"), "action_id"))))


def cloned_legs(truth: DataFrame, legs: DataFrame) -> DataFrame:
    """The non-OPS legs a missing-in-ledger line clones (an inflow's own account), the only legs
    parties() needs."""
    cloned = truth.where(F.col("break_type") == "MISSING_IN_LEDGER").select(
        F.regexp_extract("break_id", r"^MISSING_IN_LEDGER\|(.*)$", 1).alias("leg_id"))
    return legs.where(~F.col("leg_type").startswith(recon.OPS_PREFIX)).join(cloned, "leg_id", "left_semi")


def parties(events: DataFrame, accounts: DataFrame | None, legs: DataFrame | None) -> DataFrame:
    """_sid (a spend event or generated leg) -> the customer it posts to and its value date: the
    event's account (net banking: the primary deposit account on the txn_date, Decision 4; a credit
    card: the card account, Decision 6), or a leg's own account (an inflow)."""
    cols = events.columns
    ev = events.select("event_id", "account_id", "cif", "txn_date",
                       *[c for c in ("source", "card_type", "card_hash") if c in cols])
    acct = F.col("account_id")
    if accounts is not None and "source" in cols:
        ev = ev.join(sources.nb_accounts(ev, accounts), "event_id", "left")
        acct = F.when(F.col("source") == "NB", F.col("nb_account_id")).otherwise(acct)
    credit = (F.col("card_type") == "CREDIT") if "card_type" in cols else F.lit(False)
    card = F.concat(F.lit("CC"), F.substring("card_hash", 1, 16)) if "card_hash" in cols else F.lit(None)
    out = ev.select(F.col("event_id").alias("_sid"), F.when(credit, F.lit(None)).otherwise(acct).cast("string")
                    .alias("account_id"), F.when(credit, card).cast("string").alias("card_account_id"), "cif",
                    "txn_date")
    if legs is not None:
        out = out.unionByName(legs.where(~F.col("leg_type").startswith(recon.OPS_PREFIX)).select(
            F.col("leg_id").alias("_sid"), "account_id", "card_account_id", "cif", F.col("value_date").alias("txn_date")))
    return out


def resolutions(d: DataFrame, party: DataFrame, truth: DataFrame) -> DataFrame:
    """R28, R33: the items in 2900 (aged transfers, and the team's partial-settlement adjustment
    lines) resolved by break type from suspense_review_days after the transfer, the rest escalated
    at escalate_days. amount = the item's balance in 2900 (the transfer's)."""
    ops = config.settings()["ops"]
    threshold = float(ops["writeoff_threshold"])
    fee_pct = float(config.settings()["settlement"]["mismatch_fee_pct"])
    review, lag, esc = int(ops["suspense_review_days"]), int(ops["suspense_review_lag_days"]), int(ops["escalate_days"])

    def days(key):
        lo, _, hi = str(ops[key]).partition("-")
        return int(lo), int(hi)
    lo, hi = days("claim_outcome_days")
    dlo, dhi = days("duplicate_recovery_days")
    keep = ["unit", "opened_on", "gl_code", "amount", "reason", "ext", F.col("action_date").alias("transfer_date")]
    sus = (d.where(F.col("action_type") == "AGED_TRANSFER").select(*keep, "item_id", "stl_line_id",
                                                                    F.lit(False).alias("adjusted"))
           .unionByName(d.where((F.col("action_type") == "ADJUSTMENT") & (F.col("contra_gl") == recon.SUSPENSE_GL))
                        .select(*keep, F.concat(F.lit("P|"), "leg_id", F.lit("#1")).alias("item_id"),
                                F.lit(None).cast("string").alias("stl_line_id"), F.lit(True).alias("adjusted")))
           .withColumn("ref", F.coalesce("item_id", "stl_line_id")))
    sid = F.regexp_extract("unit", r"^(?:REVERSAL|MISSING_IN_LEDGER)\|(.*)$", 1)
    led_amt = truth.select(F.col("break_id").alias("unit"), F.abs("ledger_amount").alias("_led")).dropDuplicates(["unit"])
    sus = (sus.withColumn("_sid", sid).join(party, "_sid", "left").drop("_sid")
           .join(led_amt, "unit", "left"))
    reviewed = F.date_add("transfer_date", (F.lit(review) + F.floor(F.pow(_u("review", "ref"), 2) * (lag + 1)))
                          .cast("int"))
    sus = (sus.withColumn("review_date", reviewed)
           .withColumn("outcome_date", F.date_add("review_date", (F.lit(lo) + F.floor(_u("outcome", "ref")
                                                                                     * (hi - lo + 1))).cast("int")))
           .withColumn("dup_date", F.date_add("review_date", (F.lit(dlo) + F.floor(_u("dup_outcome", "ref")
                                                                                  * (dhi - dlo + 1))).cast("int")))
           .withColumn("recovered", _u("claim", "ref") < float(ops["claim_recovered_share"]))
           .withColumn("dup_rejected", _u("dup_reject", "ref") < float(ops["duplicate_rejected_share"]))
           .withColumn("unrecoverable", _u("mil_loss", "ref") < float(ops["mil_unrecoverable_share"])))
    # the partial settlement's explained part: the network fee on the ledger amount, capped at the difference
    fee = F.least(F.abs("amount"), F.greatest(F.round(F.col("_led") * fee_pct, 2), F.lit(0.01)))
    # checkpointed: each of the ~16 branches below would otherwise carry the whole decisions plan
    sus = sus.withColumn("fee", (F.signum("amount") * fee).cast(DEC)).withColumn(
        "claimed", (F.col("amount") - F.col("fee")).cast(DEC)).localCheckpoint()
    r, amt = F.col("reason"), F.abs("amount")
    mis, timeout, dup = r == "MISSING_IN_SETTLEMENT", r == "REVERSAL/timeout", r == "DUPLICATE"
    deemed = (r == "REVERSAL/deemed") & F.col("account_id").isNotNull()
    mil = (r == "MISSING_IN_LEDGER") & (F.col("account_id").isNotNull() | F.col("card_account_id").isNotNull())
    loss = mil & (F.col("amount") > 0) & F.col("unrecoverable")          # an outward debit, not recoverable
    post = mil & ~loss
    partial = (r == "AMOUNT_MISMATCH/partial") & F.col("adjusted") & (amt > F.lit(threshold)) & F.col("_led").isNotNull()
    claim = mis | partial
    small = ~mis & ~timeout & ~deemed & ~dup & ~mil & ~partial & (amt <= F.lit(threshold))
    rest = ~mis & ~timeout & ~deemed & ~dup & ~mil & ~partial & ~small
    null_s = F.lit(None).cast("string")
    card = F.col("card_account_id").isNotNull()

    def rows(df, date_col, action_type, leg=None, contra=None, party_cols=False, amount="amount", backdated=False):
        leg_col = leg if isinstance(leg, F.Column) else F.lit(leg)
        contra_col = contra if isinstance(contra, F.Column) else F.lit(contra)
        return df.select("unit", "opened_on", F.col(date_col).alias("action_date"), F.lit(action_type)
                         .alias("action_type"), "reason", "item_id", "stl_line_id", "gl_code",
                         (F.col(amount) if leg is not None else F.lit(None)).cast(DEC).alias("amount"),
                         contra_col.cast("string").alias("contra_gl"), leg_col.cast("string").alias("leg_type"),
                         (F.col("account_id") if party_cols else null_s).alias("account_id"),
                         (F.col("card_account_id") if party_cols else null_s).alias("card_account_id"),
                         (F.col("cif") if party_cols else null_s).alias("cif"),
                         (F.col("txn_date") if backdated else F.lit(None)).cast("date").alias("effective_date"), "ext")

    fee_leg = F.when(F.col("fee") > 0, F.lit("OPS_SUSPENSE_CHARGES")).otherwise(F.lit("OPS_SUSPENSE_INCOME"))
    fee_gl = F.when(F.col("fee") > 0, F.lit("5200")).otherwise(F.lit("4400"))
    claimed = "claimed"
    return reduce(DataFrame.unionByName, [
        rows(sus.where(claim | dup), "review_date", "CLAIM_RAISED"),
        rows(sus.where(mis & F.col("recovered")), "outcome_date", "CLAIM_RECOVERED", "OPS_CLAIM_RECOVERED", "1100"),
        rows(sus.where(mis & ~F.col("recovered")), "outcome_date", "CLAIM_WRITE_OFF", "OPS_CLAIM_WRITE_OFF", "5300"),
        # a partial settlement: the fee and the claim's outcome on one day, so the item leaves 2900 whole
        rows(sus.where(partial), "outcome_date", "FEE_ADJUSTMENT", fee_leg, fee_gl, amount="fee"),
        rows(sus.where(partial & F.col("recovered") & (F.col("claimed") != 0)), "outcome_date", "CLAIM_RECOVERED",
             "OPS_CLAIM_RECOVERED", "1100", amount=claimed),
        rows(sus.where(partial & ~F.col("recovered") & (F.col("claimed") != 0)), "outcome_date", "CLAIM_WRITE_OFF",
             "OPS_CLAIM_WRITE_OFF", "5300", amount=claimed),
        rows(sus.where(dup & ~F.col("dup_rejected")), "dup_date", "CLAIM_RECOVERED", "OPS_CLAIM_RECOVERED", "1100"),
        rows(sus.where(dup & F.col("dup_rejected")), "dup_date", "CLAIM_WRITE_OFF", "OPS_CLAIM_WRITE_OFF", "5300"),
        rows(sus.where(timeout), "review_date", "RECOVERY", "OPS_RECOVERY", "1100"),
        rows(sus.where(deemed), "review_date", "CUSTOMER_CREDIT", "OPS_CUSTOMER_CREDIT", "DEPOSIT", party_cols=True),
        rows(sus.where(post), "review_date", "CUSTOMER_POSTING",
             F.when(card, F.lit("OPS_CARD_POSTING")).otherwise(F.lit("OPS_CUSTOMER_POSTING")),
             F.when(card, F.lit("1200")).otherwise(F.lit("DEPOSIT")), party_cols=True, backdated=True),
        rows(sus.where(loss), "review_date", "OPERATIONAL_LOSS", "OPS_OPERATIONAL_LOSS", "5400"),
        rows(sus.where(small), "review_date", "SUSPENSE_WRITE_OFF", "OPS_SUSPENSE_WRITE_OFF", "5300"),
        rows(sus.where(rest).withColumn("esc_date", F.date_add("transfer_date", esc)), "esc_date", "ESCALATE"),
    ])


def suspense_lifecycle(d: DataFrame) -> DataFrame:
    """R43: an item (or line) in 2900 that a team action also closes (a confirmation, an adjustment
    or a write-off naming it) keeps the earliest closing event. Closed on or before the transfer:
    no transfer and no suspense rows. Closed after it, before any resolution: a TRANSFER_BACK from
    2900 on the closing date, and the suspense rows from that date on are void. Resolved first:
    the later closing actions naming it are void. The rules' closures after a transfer can only be
    false matches (R41), so they are not part of the lifecycle."""
    d = d.localCheckpoint()
    at = F.col("action_type")
    ref = F.coalesce("item_id", "stl_line_id")
    life = (*recon.OPS_RESOLVE, recon.OPS_ESCALATE, "CLAIM_RAISED")
    closing = d.where(at.isin(*recon.OPS_MATCH_ACTIONS))
    named = (closing.select(F.col("item_id").alias("_m"), "action_date", "action_id")
             .unionByName(closing.select(F.col("stl_line_id").alias("_m"), "action_date", "action_id"))
             .where(F.col("_m").isNotNull()))
    first_close = named.groupBy("_m").agg(F.min("action_date").alias("_c"))
    first_res = (d.where(at.isin(*recon.OPS_RESOLVE)).groupBy("unit", ref.alias("_m"))
                 .agg(F.min("action_date").alias("_r")))
    tr = (d.where(at == recon.OPS_TRANSFER).withColumn("_m", ref)
          .join(first_close, "_m").join(first_res, ["unit", "_m"], "left"))
    before = tr.where(F.col("_c") <= F.col("action_date"))
    back = tr.where((F.col("_c") > F.col("action_date")) & (F.col("_r").isNull() | (F.col("_c") <= F.col("_r"))))
    resolved = tr.where(F.col("_r") < F.col("_c")).select("_m", "_r")
    void_close = named.join(resolved, "_m").where(F.col("action_date") > F.col("_r")).select("action_id")
    void_life = (before.select("unit", "_m", F.lit(None).cast("date").alias("_from"))
                 .unionByName(back.select("unit", "_m", F.col("_c").alias("_from"))).withColumn("_v", F.lit(True)))
    void = F.col("_v") & (((at == recon.OPS_TRANSFER) & F.col("_from").isNull())
                          | (at.isin(*life) & (F.col("_from").isNull() | (F.col("action_date") >= F.col("_from")))))
    keep = (d.withColumn("_m", ref).join(void_life, ["unit", "_m"], "left")
            .where(~F.coalesce(void, F.lit(False)))
            .drop("_m", "_from", "_v").join(void_close, "action_id", "left_anti"))
    leg, contra = LEG["TRANSFER_BACK"]
    back_rows = _ids(back.withColumn("action_date", F.col("_c")).withColumn("action_type", F.lit(recon.OPS_TRANSFER_BACK))
                     .withColumn("leg_type", F.lit(leg)).withColumn("contra_gl", F.lit(contra))
                     .select(*d.columns))
    return keep.unionByName(back_rows)


def build(truth: DataFrame, sl: DataFrame, as_of: date, run_id: str, events: DataFrame | None = None,
          accounts: DataFrame | None = None, legs: DataFrame | None = None) -> dict[str, DataFrame]:
    """events: the pinned spend_event, accounts: the deposit accounts, legs: generate_legs' legs;
    the customer of a deemed reversal or a missing-in-ledger line (parties())."""
    truth = truth.where(F.col("known_on") <= F.lit(as_of))
    sl = sl.where(F.col("settle_date") <= F.lit(as_of))
    null_s = F.lit(None).cast("string")
    d = _ids(decisions(units(open_copy(truth, sl), sl)).withColumn("account_id", null_s).withColumn("cif", null_s)
             .withColumn("card_account_id", null_s).withColumn("effective_date", F.lit(None).cast("date"))
             .withColumn("ext", F.coalesce("item_id", "stl_line_id")))
    if events is None:
        events = truth.sparkSession.createDataFrame([], "event_id string, account_id string, cif string, txn_date date")
    d = suspense_lifecycle(d.unionByName(_ids(resolutions(d, parties(events, accounts, legs), truth))))
    d = d.where(F.col("action_date") <= F.lit(as_of)).cache()
    res = d.select(
        "action_id", "action_group_id", "action_date", "action_type", "reason",
        F.regexp_extract("item_id", r"^(.*)#\d+$", 1).alias("journal_id"),
        F.regexp_extract("item_id", r"#(\d+)$", 1).cast("int").alias("line_no"),
        "stl_line_id", "gl_code", "amount", "leg_id", "contra_gl", "opened_on", F.lit(run_id).alias("run_id"))
    res = res.withColumn("journal_id", F.when(F.col("journal_id") != "", F.col("journal_id")))
    legs = d.where(F.col("leg_id").isNotNull()).select(
        "leg_id", "leg_type", "account_id", "card_account_id", "cif",
        F.col("action_date").alias("value_date"),
        (F.col("action_date").cast("timestamp") + F.expr("INTERVAL 18 HOURS")).alias("txn_ts"),
        F.col("amount").cast(DEC).alias("amount"), F.lit(None).cast(DEC).alias("gst"),
        F.col("ext").alias("ext_ref"), null_s.alias("counterparty"), null_s.alias("atm_id"),
        null_s.alias("network"), null_s.alias("source_event_id"), null_s.alias("branch_code"),
        null_s.alias("orig_event_id"), F.col("gl_code").alias("clearing_gl"), "effective_date",
        F.lit(run_id).alias("run_id"))
    return {"ops_resolution": res, "generated_leg": legs}


def run(spark: SparkSession, as_of: date | None, run_id: str | None) -> dict:
    as_of, run_id = spark_io.resolve_run(spark, as_of, run_id)
    t = config.table
    src = spark_io.read_sources(spark, spark_io.read_pins(spark, run_id))
    events = src["spend_event"].select("event_id", "source", "account_id", "cif", "txn_date", "card_type", "card_hash")
    # the inflow legs a missing-in-ledger line clones, read before this job rewrites its own legs
    legs = cloned_legs(spark.table(t("break_truth")), spark.table(t("generated_leg"))).localCheckpoint()
    frames = build(spark.table(t("break_truth")), spark.table(t("settlement_line")), as_of, run_id, events,
                   sources.deposit_accounts(src["account"], as_of), legs)
    spark_io.write_table(spark, frames["generated_leg"], "generated_leg", delete_scope=recon.owned_legs("ops"))
    spark_io.write_table(spark, frames["ops_resolution"], "ops_resolution")
    res = spark.table(t("ops_resolution")).where(F.col("action_date") <= F.lit(as_of))
    by_type = {r[0]: r[1] for r in res.groupBy("action_type").count().collect()}
    lag = {r[0]: r[1] for r in res.where(F.col("action_type").isin("CONFIRM_MATCH", "WRITE_OFF"))
           .groupBy(F.datediff("action_date", "opened_on").alias("d")).count().collect()}
    logger.info("run %s as of %s: actions %s, resolution lag days %s", run_id, as_of, dict(sorted(by_type.items())),
                dict(sorted(lag.items())))
    return {"run_id": run_id, "as_of": as_of, "actions": by_type, "lag_days": lag}


def main(argv=None, spark: SparkSession | None = None) -> dict:
    args = parse_args(argv)
    config.use_db_prefix(args.db_prefix)
    own = spark is None
    spark = spark or SparkSession.builder.appName("subl-generate-ops-actions").getOrCreate()
    try:
        return run(spark, date.fromisoformat(args.as_of) if args.as_of else None, args.run_id)
    finally:
        if own:
            spark.stop()


if __name__ == "__main__":
    main()
