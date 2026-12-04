"""
Sub-ledger stage 1 - generated legs (docs/SUBLEDGER_PLAN.md, Phase 1)

Pins the Spend sources to their current Iceberg snapshots (subl_ref.source_snapshot), then
generates everything a bank books that Spend's events do not carry, up to --as-of:

  card_account        one per CREDIT card in card_master (Decision 6)
  onus_vpa_account    the payee account of each on-us UPI P2P payee VPA (Decision 3)
  atm_custodian       the branch holding each own-bank ATM's cash (Decision 29)
  generated_leg       opening balances (deposit, card, ATM cash), salary, NEFT and UPI inward
                      credits, daily interest accrual (per product and branch) and the quarterly credit (per
                      account), ATM fees beyond the free limit, debit and credit card annual fees,
                      card statement interest and card payments, ATM cash replenishment

Fees and card flows are posted with the same rules build_journal uses (subledger/posting.py),
then the credit-card cycle and the deposit credits and interest are simulated per account
(subledger/simulate.py, applyInPandas). Every value is a keyed hash of (seed, key, date) and
depends only on earlier days, so a run for D+1 leaves every row of days <= D unchanged; writes
are MERGEs on the natural keys (subledger/spark_io.py).

Reads (pinned):  <prefix>_silver.{spend_event, account, customer}, <prefix>_bronze.{card_master,
                 atm_txn}, <prefix>_ref.{atm_location, pincode_geo, calendar_weekly}
Writes:          <prefix>_subl_ref.{source_snapshot, card_account, onus_vpa_account, atm_custodian},
                 <prefix>_subl_bronze.generated_leg

Usage:
  spark-submit generate_legs.py [--as-of YYYY-MM-DD] [--run-id ID]
"""

from __future__ import annotations

import argparse
import logging
import sys
import uuid
from datetime import date, datetime, time
from decimal import ROUND_HALF_UP, Decimal
from functools import partial
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pyspark.sql import DataFrame, SparkSession, Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

from subledger import config, onus, posting, recon, schema, simulate, sources, spark_io  # noqa: E402
from subledger.sources import from_paise, to_paise  # noqa: E402

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

LEG_SHAPE = ["leg_id", "leg_type", "account_id", "card_account_id", "value_date", "txn_ts", "amount", "gst",
             "ext_ref", "counterparty", "atm_id", "network", "source_event_id", "branch_code", "orig_event_id",
             "clearing_gl", "effective_date"]


def parse_args(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--as-of", default=None, help="default: the last txn_date in silver.spend_event")
    p.add_argument("--run-id", default=None)
    p.add_argument("--db-prefix", default=None, help="Spend's database prefix (default: config/subledger.yaml)")
    args, _ = p.parse_known_args(argv)
    return args


def _rupees(v: float) -> Decimal:
    return Decimal(str(v)).quantize(Decimal("0.01"), ROUND_HALF_UP)


def _leg_frame(df: DataFrame, **cols) -> DataFrame:
    """Select LEG_SHAPE from df, with constants or Columns for the missing ones."""
    null = {"amount": "decimal(18,2)", "gst": "decimal(18,2)", "value_date": "date", "txn_ts": "timestamp",
            "effective_date": "date"}
    out = []
    for c in LEG_SHAPE:
        v = cols.get(c, F.col(c) if c in df.columns else F.lit(None))
        v = v if isinstance(v, F.Column) else F.lit(v)
        out.append(v.cast(null.get(c, "string")).alias(c))
    return df.select(*out)


def _anniversaries(df: DataFrame, issued: str, start: date, as_of: date) -> DataFrame:
    """One row per anniversary of `issued` in [start, as_of] (29 Feb falls on 28 Feb)."""
    first = F.make_date(F.col("_y"), F.month(issued), F.lit(1))
    ann = F.least(F.date_add(first, F.dayofmonth(issued) - 1), F.last_day(first))
    return (df.withColumn("_y", F.explode(F.sequence(F.lit(start.year), F.lit(as_of.year))))
            .withColumn("anniversary", ann)
            .where((F.col("anniversary") > F.col(issued)) & F.col("anniversary").between(F.lit(start), F.lit(as_of))))


def fee_legs(events: DataFrame, card_master: DataFrame, card_account: DataFrame, accounts: DataFrame,
             as_of: date) -> DataFrame:
    g = config.settings()["generator"]
    start = date.fromisoformat(g["history_start"])
    gst = float(g["gst_rate"])

    atm_fee, debit_fee, credit_fee = (_rupees(g[k]) for k in ("atm_fee", "debit_card_annual_fee",
                                                              "credit_card_annual_fee"))
    w = Window.partitionBy("customer_account_id", F.trunc("posting_date", "month"), "atm_offus").orderBy(
        "txn_ts", "source_id")
    free = F.when(F.col("atm_offus"), F.lit(int(g["atm_free_offus"]))).otherwise(F.lit(int(g["atm_free_own"])))
    atm = (events.where((F.col("event_type").isin("ATM_OWN", "ATM_OFFUS")) & F.col("customer_account_id").isNotNull())
           .withColumn("_n", F.row_number().over(w)).where(F.col("_n") > free))
    atm = _leg_frame(atm, leg_id=F.concat(F.lit("AFE|"), "source_id"), leg_type="ATM_FEE",
                     account_id=F.col("customer_account_id"), value_date=F.col("posting_date"),
                     txn_ts=F.col("txn_ts") + F.expr("INTERVAL 1 SECOND"), amount=atm_fee,
                     gst=_rupees(float(atm_fee) * gst), source_event_id=F.col("source_id"))

    debit = (sources.dedupe(card_master, "card_hash").where((F.col("card_type") == "DEBIT")
                                                            & (F.col("issued_on") <= F.lit(as_of)))
             .join(accounts.select("account_id"), "account_id"))
    debit = _leg_frame(_anniversaries(debit, "issued_on", start, as_of),
                       leg_id=F.concat_ws("|", F.lit("DCF"), "card_hash", F.col("anniversary").cast("string")),
                       leg_type="DEBIT_CARD_ANNUAL_FEE", value_date=F.col("anniversary"),
                       txn_ts=F.col("anniversary").cast("timestamp") + F.expr("INTERVAL 2 HOURS"),
                       amount=debit_fee, gst=_rupees(float(debit_fee) * gst))
    credit = _leg_frame(_anniversaries(card_account, "issued_on", start, as_of),
                        leg_id=F.concat_ws("|", F.lit("CCF"), "card_account_id", F.col("anniversary").cast("string")),
                        leg_type="CREDIT_CARD_ANNUAL_FEE", value_date=F.col("anniversary"),
                        txn_ts=F.col("anniversary").cast("timestamp") + F.expr("INTERVAL 2 HOURS"),
                        amount=credit_fee, gst=_rupees(float(credit_fee) * gst))
    return atm.unionByName(debit).unionByName(credit)


def atm_legs(events: DataFrame, custodian: DataFrame, as_of: date) -> DataFrame:
    """Own-bank ATMs: opening cash, then every atm_replenish_days a top-up of what was withdrawn; both
    book in the ATM's custodian branch (Decision 29)."""
    g = config.settings()["generator"]
    start, opening = date.fromisoformat(g["history_start"]), date.fromisoformat(g["opening_date"])
    n = int(g["atm_replenish_days"])
    own = custodian.where(~F.col("is_offus")).select("atm_id", F.col("custodian_branch").alias("branch_code"))
    open_legs = _leg_frame(own, leg_id=F.concat(F.lit("OA|"), "atm_id"), leg_type="OPENING_ATM_CASH",
                           value_date=F.lit(opening), txn_ts=F.lit(datetime.combine(opening, time(23, 59, 59))),
                           amount=_rupees(g["atm_cash_opening"]))
    bucket = F.floor(F.datediff("posting_date", F.lit(start)) / n)
    top = (events.where(F.col("event_type") == "ATM_OWN")
           .groupBy("atm_id", bucket.alias("_b")).agg(F.sum("amount").alias("amount"))
           .withColumn("value_date", F.date_add(F.lit(start), ((F.col("_b") + 1) * n).cast("int")))
           .where(F.col("value_date") <= F.lit(as_of))
           .join(own, "atm_id", "left"))
    top = _leg_frame(top, leg_id=F.concat_ws("|", F.lit("ARP"), "atm_id", F.col("value_date").cast("string")),
                     leg_type="ATM_REPLENISH", txn_ts=F.col("value_date").cast("timestamp") + F.expr("INTERVAL 5 HOURS"))
    return open_legs.unionByName(top)


def _sim_legs(out: DataFrame) -> DataFrame:
    legs = out.where(F.col("kind") == "leg")
    return _leg_frame(legs, amount=from_paise("amount"))


def accrual_legs(months: DataFrame, accounts: DataFrame) -> DataFrame:
    daily = (months.select("account_id", "month_first_day", F.posexplode("accruals").alias("_i", "_p"))
             .where(F.col("_p") > 0)
             .withColumn("value_date", F.date_add("month_first_day", F.col("_i").cast("int")))
             .join(accounts.select("account_id", "product", "branch_code"), "account_id")
             .groupBy("product", "branch_code", "value_date").agg(F.sum("_p").alias("_p")))
    return _leg_frame(daily, leg_id=F.concat_ws("|", F.lit("ACR"), "product", "branch_code",
                                                F.col("value_date").cast("string")),
                      leg_type="INTEREST_ACCRUAL", amount=from_paise("_p"), counterparty=F.col("product"),
                      txn_ts=F.col("value_date").cast("timestamp") + F.expr("INTERVAL 23 HOURS 45 MINUTES"))


def _party_flows(spark, events: DataFrame, parties: DataFrame, party_col: str) -> DataFrame:
    """Daily DR and CR (paise) per party account of the posted events."""
    lines = posting.journal_lines(spark, posting.classify(events), parties)
    return (lines.where(F.col(party_col).isNotNull())
            .groupBy(party_col, F.col("posting_date").alias("flow_date"))
            .agg(F.sum(to_paise("dr_amount")).alias("debit"), F.sum(to_paise("cr_amount")).alias("credit")))


def assign_onus(spark: SparkSession, events: DataFrame, accounts: DataFrame, seed: int, run_id: str,
                existing: DataFrame | None) -> DataFrame:
    cands = [(r[0], r[1], r[2]) for r in sources.onus_candidates(events).collect()]
    eligible = [(r[0], r[1], r[2]) for r in accounts.where(F.col("status") == "ACTIVE")
                .select("account_id", "cif", "opened_on").collect()]
    known = {r["payee_vpa"]: r.asDict() for r in existing.collect()} if existing is not None else {}
    rows = onus.assign(cands, eligible, seed, known)
    for r in rows:
        r.setdefault("assigned_run_id", run_id)
    logger.info("on-us payee VPAs: %d (%d already assigned), %d without an eligible account",
                len(rows), sum(r["payee_vpa"] in known for r in rows), sum(r["account_id"] is None for r in rows))
    cols = [c for c, _ in schema.TABLES["onus_vpa_account"]]
    return spark.createDataFrame([tuple(r.get(c) for c in cols) for r in rows], schema.spark_ddl("onus_vpa_account"))


def build(spark: SparkSession, src: dict[str, DataFrame], as_of: date, run_id: str,
          existing_onus: DataFrame | None = None) -> tuple[dict[str, DataFrame], dict]:
    s = config.settings()
    g = s["generator"]
    seed = int(g["seed"])
    salary_weeks = [r[0] for r in src["calendar_weekly"].where(F.col("salary_week") == 1).select("week_end").collect()]
    rates = {p: config.interest_rate(p) for p in config.deposit_products()}
    p = simulate.Params.from_settings(g, as_of, salary_weeks, config.generator_map("fallback_monthly_level"), rates)
    if as_of < p.first_as_of:
        raise SystemExit(f"as_of {as_of} is before {p.first_as_of}: spend levels need calibration_days of history")

    accounts = sources.deposit_accounts(src["account"], as_of).cache()
    card_account = sources.card_accounts(src["card_master"], src["account"], src["customer"], as_of, run_id).cache()
    ev_raw = src["spend_event"].where(F.col("txn_date") <= F.lit(as_of))
    onus_map = assign_onus(spark, ev_raw, accounts, seed, run_id, existing_onus).cache()
    raw = sources.posting_events(src, as_of, card_account, onus_map).cache()
    events = posting.classify(raw)
    parties = sources.party_dim(accounts, card_account).cache()

    fees = fee_legs(events, src["card_master"], card_account, accounts, as_of).cache()
    posted = raw.unionByName(sources.leg_events(fees.withColumn("cif", F.lit(None).cast("string"))))

    card_flows = _party_flows(spark, posted, parties, "card_account_id")
    card_in = (card_account.select("card_account_id", "primary_account_id", "issued_on", "statement_day",
                                   to_paise("credit_limit").alias("credit_limit"))
               .join(card_flows.select("card_account_id", "flow_date", (F.col("debit") - F.col("credit")).alias("debit")),
                     "card_account_id", "left"))
    card_out = (card_in.groupBy("card_account_id")
                .applyInPandas(partial(simulate.card_group, p=p), simulate.OUTPUT_SCHEMA).cache())
    card_legs = _sim_legs(card_out).cache()

    posted = posted.unionByName(sources.leg_events(card_legs.where(F.col("leg_type") == "CARD_PAYMENT")
                                                   .withColumn("cif", F.lit(None).cast("string"))))
    dep_flows = _party_flows(spark, posted, parties, "account_id")
    dep_in = accounts.select("account_id", "product", "opened_on").join(dep_flows, "account_id", "left")
    dep_out = (dep_in.groupBy("account_id")
               .applyInPandas(partial(simulate.deposit_group, p=p), simulate.OUTPUT_SCHEMA).cache())
    months = dep_out.where(F.col("kind") == "month")

    custodian = sources.atm_custodians(src["atm_location"], src["pincode_geo"], src["account"], src["customer"],
                                       run_id).cache()
    legs = (fees.unionByName(card_legs).unionByName(_sim_legs(dep_out))
            .unionByName(atm_legs(events, custodian, as_of))
            .unionByName(accrual_legs(months, accounts)))
    cif = parties.select(F.col("party_id").alias("_pid"), F.col("cif").alias("cif"))
    legs = (legs.join(cif, F.coalesce("card_account_id", "account_id") == F.col("_pid"), "left")
            .drop("_pid").withColumn("run_id", F.lit(run_id)))

    od = months.agg(F.count("*").alias("n"), F.sum((F.col("min_balance") < 0).cast("int")).alias("od")).first()
    stats = {"account_months": od["n"], "overdrawn_months": od["od"],
             "overdraft_rate": (od["od"] / od["n"]) if od["n"] else None}
    return {"card_account": card_account, "onus_vpa_account": onus_map, "atm_custodian": custodian,
            "generated_leg": legs}, stats


def run(spark: SparkSession, as_of: date | None, run_id: str | None) -> dict:
    spark_io.ship_package(spark)
    if as_of is None:
        as_of = spark.table(config.table("src_spend_event")).agg(F.max("txn_date")).first()[0]
    run_id = run_id or f"subl-{as_of:%Y%m%d}-{uuid.uuid4().hex[:8]}"
    pins = spark_io.pin_sources(spark, run_id, as_of)
    src = spark_io.read_sources(spark, pins)
    onus_table = config.table("onus_vpa_account")
    existing = (spark.table(onus_table).where(F.col("first_txn_date") <= F.lit(as_of))
                if spark.catalog.tableExists(onus_table) else None)
    frames, stats = build(spark, src, as_of, run_id, existing)
    for name in ("card_account", "onus_vpa_account", "atm_custodian"):
        spark_io.write_table(spark, frames[name], name)
    # the reversal and chargeback legs are generate_settlement's (Decision 34)
    spark_io.write_table(spark, frames["generated_leg"], "generated_leg", delete_scope=recon.owned_legs("legs"))
    legs = spark.table(config.table("generated_leg"))
    legs.groupBy("leg_type").agg(F.count("*").alias("legs"), F.sum("amount").alias("amount")).orderBy(
        "leg_type").show(40, truncate=False)
    logger.info("run %s as of %s: overdraft %s of %s account-months (%.4f)", run_id, as_of,
                stats["overdrawn_months"], stats["account_months"], stats["overdraft_rate"] or 0)
    return {"run_id": run_id, "as_of": as_of, **stats}


def main(argv=None, spark: SparkSession | None = None) -> dict:
    args = parse_args(argv)
    config.use_db_prefix(args.db_prefix)
    own = spark is None
    spark = spark or SparkSession.builder.appName("subl-generate-legs").getOrCreate()
    try:
        return run(spark, date.fromisoformat(args.as_of) if args.as_of else None, args.run_id)
    finally:
        if own:
            spark.stop()


if __name__ == "__main__":
    main()
