"""The Spend sources turned into what the posting rules match on (Spark).

generate_legs and build_journal both call posting_events(), so the two jobs resolve every event
to the same rule and party accounts:

- customer account: spend_event.account_id; net banking: the customer's primary deposit account
  on the txn_date, the earliest opened_on, ties by account_id (Decision 4).
- payee account: on-us UPI P2P, from subl_ref.onus_vpa_account (Decision 3).
- card account: a CREDIT card in card_master, 'CC' + card_hash[:16] (Decision 6).
- network from card_master (Decision 5); atm_id from bronze.atm_txn (Decision 21), both deduped
  with build_silver.dedupe().
- derived match keys: onus (payee_vpa ends in onus_handle), atm_offus (hash(seed, atm_id) <
  atm_offus_share, Decision 10).
"""

from __future__ import annotations

import sys
from datetime import date

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from subledger import config, keyed

ROOT = config.ROOT


def dedupe(df: DataFrame, *keys: str) -> DataFrame:
    """build_silver.dedupe(), imported (latest ingested record wins)."""
    jobs = str(ROOT / "cde" / "jobs")
    if jobs not in sys.path:
        sys.path.append(jobs)
    from build_silver import dedupe as _dedupe

    return _dedupe(df, *keys)


def money(col) -> F.Column:
    return (F.col(col) if isinstance(col, str) else col).cast("decimal(18,2)")


def from_paise(col) -> F.Column:
    c = F.col(col) if isinstance(col, str) else col
    return (c.cast("decimal(20,0)") / F.lit(100)).cast("decimal(18,2)")


def to_paise(col) -> F.Column:
    c = F.col(col) if isinstance(col, str) else col
    return (c * F.lit(100)).cast("long")


def deposit_accounts(account: DataFrame, as_of: date) -> DataFrame:
    return account.where(F.col("product").isin(config.deposit_products())
                         & (F.col("opened_on") <= F.lit(as_of)))


def card_accounts(card_master: DataFrame, account: DataFrame, customer: DataFrame, as_of: date,
                  run_id: str) -> DataFrame:
    """subl_ref.card_account: one per CREDIT card issued by as_of (Decision 6)."""
    g = config.settings()["generator"]
    seed = int(g["seed"])
    limits = config.generator_map("card_limit_base")
    base = F.coalesce(*[F.when(F.col("segment") == k, F.lit(v)) for k, v in limits.items()],
                      F.lit(min(limits.values())))
    cards = (dedupe(card_master, "card_hash").where((F.col("card_type") == "CREDIT")
                                                    & (F.col("issued_on") <= F.lit(as_of)))
             .withColumn("card_account_id", F.concat(F.lit("CC"), F.substring("card_hash", 1, 16))))
    limit = F.round(base * (F.lit(0.5) + keyed.u_col(seed, F.lit("card_limit"), "card_account_id")) / 5000) * 5000
    return (cards.join(account.select("account_id", "cif"), "account_id", "left")
            .join(customer.select("cif", "segment"), "cif", "left")
            .select("card_account_id", "card_hash", "cif", F.col("account_id").alias("primary_account_id"),
                    "network", "issued_on", "status", money(limit).alias("credit_limit"),
                    (F.lit(1) + F.floor(keyed.u_col(seed, F.lit("statement_day"), "card_account_id")
                                        * int(g["card_statement_day_max"]))).cast("int").alias("statement_day"),
                    F.lit(run_id).alias("created_run_id")))


def nb_accounts(events: DataFrame, accounts: DataFrame) -> DataFrame:
    """event_id -> the customer's primary deposit account on the txn_date (Decision 4)."""
    nb = events.where(F.col("source") == "NB").select("event_id", "cif", "txn_date")
    cand = nb.join(accounts.select("cif", "account_id", "opened_on"), "cif").where(
        F.col("opened_on") <= F.col("txn_date"))
    w = F.row_number().over(Window.partitionBy("event_id").orderBy("opened_on", "account_id"))
    return cand.withColumn("_rn", w).where("_rn = 1").select("event_id", F.col("account_id").alias("nb_account_id"))


def onus_flag() -> F.Column:
    handle = str(config.settings()["generator"]["onus_handle"]).lower()
    return F.coalesce(F.lower(F.col("payee_vpa")).endswith(handle), F.lit(False))


def atm_offus_flag(atm_col: str = "atm_id") -> F.Column:
    g = config.settings()["generator"]
    return keyed.u_col(int(g["seed"]), F.lit("atm_offus"), atm_col) < F.lit(float(g["atm_offus_share"]))


def onus_candidates(events: DataFrame) -> DataFrame:
    """Per on-us payee VPA: its first transaction date and that transaction's payer cif."""
    p2p = events.where((F.col("source") == "UPI") & (F.col("channel") == "UPI_P2P") & onus_flag())
    w = Window.partitionBy("payee_vpa").orderBy("txn_ts", "event_id")
    return (p2p.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
            .select("payee_vpa", F.col("txn_date").alias("first_txn_date"), F.col("cif").alias("payer_cif")))


def posting_events(src: dict[str, DataFrame], as_of: date, card_account: DataFrame,
                   onus_vpa_account: DataFrame) -> DataFrame:
    """Spend events up to as_of with every column the posting rules and party resolution need."""
    g = config.settings()["generator"]
    seed = int(g["seed"])
    ev = src["spend_event"].where(F.col("txn_date") <= F.lit(as_of))
    accounts = deposit_accounts(src["account"], as_of)
    cm = dedupe(src["card_master"], "card_hash").select("card_hash", "network")
    atm = dedupe(src["atm_txn"], "txn_id").select(F.col("txn_id").alias("event_id"), "atm_id")
    cards = card_account.select("card_hash", "card_account_id")
    payee = onus_vpa_account.select("payee_vpa", F.col("account_id").alias("payee_account_id"))
    amount = money("amount")
    rate = F.when(F.col("card_type") == "CREDIT", F.lit(g["interchange_rate_credit"])).otherwise(
        F.lit(g["interchange_rate_debit"])).cast("decimal(10,6)")
    onus = onus_flag()
    out = (ev.join(nb_accounts(ev, accounts), "event_id", "left")
           .join(F.broadcast(cm), "card_hash", "left")
           .join(atm, "event_id", "left")
           .join(F.broadcast(cards), "card_hash", "left")
           .join(payee, "payee_vpa", "left")
           .withColumn("onus", onus)
           .withColumn("atm_offus", F.when(F.col("source") == "ATM", atm_offus_flag())))
    ext_ref = (F.when(F.col("source").isin("UPI", "ATM"), keyed.rrn_col(seed, "event_id", "txn_ts"))
               .when(F.col("source") == "CARD", keyed.arn_col(seed, "event_id", "txn_date"))
               .when(F.col("source") == "NB", keyed.utr_col(seed, "event_id", "txn_date")))
    return out.select(
        F.lit("spend_event").alias("source_kind"), F.col("event_id").alias("source_id"),
        "source", "channel", "card_type", "onus", "atm_offus", F.lit(None).cast("string").alias("leg_type"),
        "cif", "txn_ts", F.col("txn_date").alias("posting_date"), F.col("txn_date").alias("value_date"),
        amount.alias("amount"),
        F.when(F.col("source") == "CARD", (amount * rate).cast("decimal(18,2)"))
        .otherwise(F.lit(0).cast("decimal(18,2)")).alias("interchange"),
        F.lit(0).cast("decimal(18,2)").alias("gst"),
        F.coalesce("account_id", "nb_account_id").alias("customer_account_id"),
        F.when(F.col("onus") & (F.col("channel") == "UPI_P2P"), F.col("payee_account_id")).alias("payee_account_id"),
        F.when(F.col("card_type") == "CREDIT", F.col("card_account_id")).alias("card_account_id"),
        "network", "atm_id", ext_ref.alias("ext_ref"),
        F.coalesce("merchant_key", "payee_vpa", "atm_id").alias("narration"),
        F.lit(None).cast("string").alias("branch_code"),
        F.when(F.col("source") == "UPI", F.col("payee_vpa")).when(F.col("source") == "ATM", F.col("atm_id"))
        .otherwise(F.col("merchant_key")).alias("counterparty"), F.lit(None).cast("string").alias("clearing_gl"))


def leg_events(legs: DataFrame) -> DataFrame:
    """generated_leg rows in the same shape as posting_events()."""
    null_s, null_b = F.lit(None).cast("string"), F.lit(None).cast("boolean")
    value_date = F.coalesce("effective_date", "value_date") if "effective_date" in legs.columns else F.col("value_date")
    return legs.select(
        F.lit("generated_leg").alias("source_kind"), F.col("leg_id").alias("source_id"),
        null_s.alias("source"), null_s.alias("channel"), null_s.alias("card_type"), null_b.alias("onus"),
        null_b.alias("atm_offus"), "leg_type", "cif", "txn_ts", F.col("value_date").alias("posting_date"),
        value_date.alias("value_date"), money("amount").alias("amount"), F.lit(0).cast("decimal(18,2)").alias("interchange"),
        F.coalesce(money("gst"), F.lit(0).cast("decimal(18,2)")).alias("gst"),
        F.col("account_id").alias("customer_account_id"), null_s.alias("payee_account_id"), "card_account_id",
        "network", "atm_id", "ext_ref", F.col("counterparty").alias("narration"), "branch_code", "counterparty",
        "clearing_gl")


def atm_custodians(atm_location: DataFrame, pincode_geo: DataFrame, account: DataFrame, customer: DataFrame,
                   run_id: str) -> DataFrame:
    """subl_ref.atm_custodian (Decision 29): the lowest branch_code among the branches of the ATM's
    city. The ATM's city code comes from its pincode, as build_silver maps ATMs; a branch's city is
    its account holders' most common home_city_code. Only branches with an account opened by
    opening_date count, so the custodian does not depend on as_of."""
    g = config.settings()["generator"]
    opening = date.fromisoformat(g["opening_date"])
    holders = (account.where(F.col("opened_on") <= F.lit(opening)).select("branch_code", "cif")
               .join(customer.select("cif", "home_city_code"), "cif")
               .groupBy("branch_code", "home_city_code").agg(F.count("*").alias("n")))
    w = Window.partitionBy("branch_code").orderBy(F.col("n").desc(), "home_city_code")
    branch_city = holders.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").select(
        "branch_code", F.col("home_city_code").alias("city_code"))
    custodian = branch_city.groupBy("city_code").agg(F.min("branch_code").alias("custodian_branch"))
    geo = pincode_geo.groupBy("pincode").agg(F.min("city_code").alias("city_code"))
    return (atm_location.select("atm_id", "pincode", "city").join(geo, "pincode", "left")
            .join(custodian, "city_code", "left")
            .select("atm_id", "city", "city_code", atm_offus_flag().alias("is_offus"),
                    F.coalesce("custodian_branch", F.lit(g["head_office_branch"])).alias("custodian_branch"),
                    F.lit(run_id).alias("created_run_id")))


def party_dim(accounts: DataFrame, card_account: DataFrame) -> DataFrame:
    """party_id -> product, branch_code, cif: deposit accounts and card accounts (product CARD)."""
    cards = (card_account.join(accounts.select(F.col("account_id").alias("primary_account_id"), "branch_code"),
                               "primary_account_id", "left")
             .select(F.col("card_account_id").alias("party_id"), F.lit("CARD").alias("product"), "branch_code", "cif"))
    return accounts.select(F.col("account_id").alias("party_id"), "product", "branch_code", "cif").unionByName(cards)
