#!/usr/bin/env python3
"""
RFD PoC: generate the 2B-row card/UPI transaction fact and its dimensions (RFD_2B_SESSION steps 1-2).

CDE Spark 3.5 + Iceberg. Writes, in database rsingh_spend_anl_fed:
  customer_dim  2,000,000 customers (PII: full_name, email, credit_card, mobile; synthetic)
  merchant_dim  50,000 merchants
  category_dim  16 categories;  geo_dim  42 cities (state, city, tier, zone, lat, lon)
  txn_fact      ~2,000,000,000 rows x fraction, 2024-01..2026-12, partitioned by month(txn_date)
  txn_fact_manifest  rows generated per month and run (what validation compares against)

Deterministic: every value is a pure function of (seed, row id) via xxhash64, so a rerun of a month
writes the same rows, and the customer/merchant attributes the fact uses are the same functions the
dims are written from (no join is needed to stay consistent). Parameters come from gen_params.json
(derived from Spend by federation/rfd/derive_gen_params.py); the planted stories are in STORIES and
documented in federation/rfd/DATA_STORIES.md.

  generate_txn_fact.py --fraction 0.01 [--months-from 2024-01 --months-to 2026-12] [--dims-only|--skip-dims]

Each month is written with overwritePartitions (idempotent; a failed month is rerun alone). Never
collects rows to the driver.
"""
from __future__ import annotations

import argparse
import json
import math
import os
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

DB = "rsingh_spend_anl_fed"
SEED = 20261213
TOTAL_ROWS = 2_000_000_000
N_CUSTOMERS = 2_000_000
N_MERCHANTS = 50_000
MONTHS = [(y, m) for y in (2024, 2025, 2026) for m in range(1, 13)]
B = 1000                                         # buckets for weighted lookups (0.1% resolution)
TWO53 = 9007199254740992

SEGMENTS = ["MASS", "AFFLUENT", "NRI", "SALARIED", "SME", "SENIOR"]
CHANNELS = ["UPI_P2M", "UPI_P2P", "CARD_POS", "CARD_ECOM", "ATM", "NETBANKING"]
NO_MERCHANT = {"CASH_WITHDRAWAL", "P2P_TRANSFER"}

# Business rules added on top of the Spend-derived mix (documented in DATA_STORIES.md).
YEARLY_GROWTH = 1.12                             # all volume
UPI_YOY = 1.18                                   # UPI channels and P2P, on top of YEARLY_GROWTH
ATM_DECLINE = 0.55                               # CASH_WITHDRAWAL share falls to 45% of Jan-2024 by Dec-2026
FESTIVE_VOLUME = {10: 1.15, 11: 1.12}            # Oct-Nov volume
FESTIVE_CATEGORY = {"ELECTRONICS": 1.6, "APPAREL": 1.5}
FAIL_BASE = {"UPI_P2M": 0.020, "UPI_P2P": 0.025, "CARD_POS": 0.012, "CARD_ECOM": 0.028, "ATM": 0.015,
             "NETBANKING": 0.018}
REVERSAL_RATE = 0.004
INTL_RATE = 0.015                                # AFFLUENT and NRI
STORIES = {
    "upi_outage": {"state": "Maharashtra", "month": (2025, 8), "fail_rate": 0.09},
    "south_travel": {"zone": "South", "months": [10, 11], "category": "TRAVEL", "factor": 2.5},
    "atm_decline": {"factor_last_month": 1 - ATM_DECLINE},
}
FAIL_REASONS = {
    "UPI": ["BANK_SERVER_DOWN", "INSUFFICIENT_FUNDS", "TIMEOUT", "INVALID_UPI_PIN", "LIMIT_EXCEEDED"],
    "CARD": ["INSUFFICIENT_FUNDS", "INCORRECT_PIN", "DECLINED_BY_ISSUER", "NETWORK_ERROR", "CARD_EXPIRED"],
    "ATM": ["CASH_NOT_DISPENSED", "INSUFFICIENT_FUNDS", "INCORRECT_PIN", "ATM_OFFLINE"],
    "NETBANKING": ["SESSION_TIMEOUT", "INSUFFICIENT_FUNDS", "OTP_FAILED", "BENEFICIARY_INVALID"],
}
FIRST = ["Aarav", "Vivaan", "Aditya", "Vihaan", "Arjun", "Sai", "Reyansh", "Ishaan", "Kabir", "Rohan", "Ananya",
         "Diya", "Aadhya", "Saanvi", "Isha", "Meera", "Kavya", "Priya", "Neha", "Lakshmi", "Rahul", "Karthik",
         "Suresh", "Ramesh", "Farhan", "Imran", "Gurpreet", "Harpreet", "Joseph", "Maria"]
LAST = ["Sharma", "Verma", "Iyer", "Nair", "Reddy", "Rao", "Patel", "Shah", "Mehta", "Singh", "Kaur", "Gupta",
        "Agarwal", "Banerjee", "Chatterjee", "Das", "Bose", "Menon", "Pillai", "Khan", "Fernandes", "Joshi",
        "Kulkarni", "Deshmukh", "Naidu", "Gowda", "Mishra", "Pandey", "Yadav", "Sinha"]
NRI_COUNTRIES = [("US", 0.30), ("GB", 0.20), ("AE", 0.25), ("SG", 0.15), ("CA", 0.10)]
INTL_COUNTRIES = [("AE", 0.25), ("US", 0.20), ("GB", 0.15), ("SG", 0.15), ("TH", 0.10), ("FR", 0.08), ("CA", 0.07)]
TEST_BINS = ["411111", "401288", "555555", "510510", "422222"]   # public test BINs (Visa/Mastercard test ranges)
ACQUIRERS = ["HDFC_ACQ", "ICICI_ACQ", "AXIS_ACQ", "SBI_ACQ", "YES_ACQ", "PAYTM_PG", "RAZORPAY_PG"]
ONLINE_P = {"FOOD_DELIVERY": 0.95, "TELECOM": 0.8, "UTILITIES": 0.8, "EDUCATION": 0.4, "ELECTRONICS": 0.45,
            "APPAREL": 0.4, "ENTERTAINMENT": 0.5, "TRAVEL": 0.6, "EMI_LOAN": 0.9}


# ---------------------------------------------------------------- deterministic helpers

def u(key, salt: int):
    """Uniform [0, 1) from (seed, key, salt)."""
    return F.pmod(F.xxhash64(F.lit(SEED), key, F.lit(salt)), F.lit(TWO53)).cast("double") / float(TWO53)


def pick(uc, items: list[tuple[str, float]]):
    """Weighted categorical pick as a CASE over cumulative weights (small lists only)."""
    tot = sum(w for _, w in items)
    expr, acc = None, 0.0
    for i, (v, w) in enumerate(items):
        acc += w / tot
        cond = uc < F.lit(acc) if i < len(items) - 1 else F.lit(True)
        expr = F.when(cond, F.lit(v)) if expr is None else expr.when(cond, F.lit(v))
    return expr


def arr(values):
    return F.array(*[F.lit(v) for v in values])


def bucket_array(weights: list[float]) -> list[int]:
    """B-length array mapping a bucket (0..B-1) to an index, proportional to weights."""
    tot = sum(weights)
    out, acc = [], 0.0
    cum = []
    for w in weights:
        acc += w / tot
        cum.append(acc)
    j = 0
    for b in range(B):
        x = (b + 0.5) / B
        while j < len(cum) - 1 and x > cum[j]:
            j += 1
        out.append(j)
    return out


# ---------------------------------------------------------------- the model

class Model:
    def __init__(self, params: dict):
        self.p = params
        self.cities = params["cities"]
        self.categories = sorted(params["amount_lognormal"])
        self.cat_idx = {c: i for i, c in enumerate(self.categories)}
        # Merchant blocks: merchant categories share the 50k ids by overall transaction share.
        mix_all: dict[str, float] = {}
        for t in params["category_mix"].values():
            for s in t.values():
                for c, w in s.items():
                    mix_all[c] = mix_all.get(c, 0) + w
        merch = [c for c in self.categories if c not in NO_MERCHANT]
        tot = sum(mix_all[c] for c in merch)
        sizes = {c: max(200, int(N_MERCHANTS * mix_all[c] / tot)) for c in merch}
        sizes[max(sizes, key=sizes.get)] += N_MERCHANTS - sum(sizes.values())
        self.m_start, acc = {}, 0
        for c in merch:
            self.m_start[c] = acc
            acc += sizes[c]
        self.m_size = sizes

    # ---- customer attributes: pure functions of customer_id (used by customer_dim AND txn_fact)
    def customer_cols(self, cid) -> dict:
        p = self.p
        seg = pick(u(cid, 101), [(s, p["segment_mix"][s]) for s in SEGMENTS])
        city_i = F.element_at(arr(bucket_array([c["weight"] for c in self.cities])),
                              (F.floor(u(cid, 102) * B) + 1).cast("int")) + 1
        col = lambda k: F.element_at(arr([c[k] for c in self.cities]), city_i)  # noqa: E731
        age = F.lit(None).cast("string")
        inc = F.lit(None).cast("string")
        for s in SEGMENTS:
            age = F.when(seg == s, pick(u(cid, 103), list(p["age_band_by_segment"][s].items()))).otherwise(age)
            inc = F.when(seg == s, pick(u(cid, 104), list(p["income_band_by_segment"][s].items()))).otherwise(inc)
        return {"segment": seg, "city_i": city_i, "home_state": col("state"), "home_city": col("city"),
                "city_tier": col("tier").cast("int"), "zone": col("zone"), "age_band": age, "income_band": inc}

    def customer_dim(self, spark: SparkSession) -> DataFrame:
        df = spark.range(1, N_CUSTOMERS + 1).withColumnRenamed("id", "customer_id")
        cid = F.col("customer_id")
        for k, v in self.customer_cols(cid).items():
            df = df.withColumn(k, v)
        first = F.element_at(arr(FIRST), (F.floor(u(cid, 105) * len(FIRST)) + 1).cast("int"))
        last = F.element_at(arr(LAST), (F.floor(u(cid, 106) * len(LAST)) + 1).cast("int"))
        bin6 = F.element_at(arr(TEST_BINS), (F.floor(u(cid, 108) * len(TEST_BINS)) + 1).cast("int"))
        body = F.concat(bin6, F.lpad((F.pmod(F.xxhash64(F.lit(SEED), cid, F.lit(109)), F.lit(10**9))).cast("string"),
                                     9, "0"))                                  # 15 digits
        df = df.withColumn("cc_body", body)
        # Luhn check digit over the 15-digit body: from the right, double positions 1, 3, 5, ...
        d = "cast(substr(cc_body, 16 - i, 1) as int)"
        luhn = F.expr(f"aggregate(sequence(1, 15), 0, (acc, i) -> acc + case when i % 2 = 1 then "
                      f"(case when {d} * 2 > 9 then {d} * 2 - 9 else {d} * 2 end) else {d} end)")
        check = F.pmod(F.lit(10) - F.pmod(luhn, F.lit(10)), F.lit(10)).cast("string")
        nri = F.col("segment") == "NRI"
        df = (df
              .withColumn("full_name", F.concat_ws(" ", first, last))
              .withColumn("email", F.lower(F.concat(first, F.lit("."), last, F.lit("."), cid.cast("string"),
                                                    F.lit("@example.com"))))
              .withColumn("mobile", F.concat(F.lit("+91-9"), F.lpad(F.pmod(F.xxhash64(F.lit(SEED), cid, F.lit(110)),
                                                                        F.lit(10**9)).cast("string"), 9, "0")))
              .withColumn("credit_card", F.concat(F.col("cc_body"), check))
              .withColumn("kyc_level", pick(u(cid, 111), [("FULL_KYC", .85), ("MIN_KYC", .12), ("VIDEO_KYC", .03)]))
              .withColumn("onboard_date", F.date_add(F.lit(date(2010, 1, 1)), F.floor(u(cid, 112) * 6000).cast("int")))
              .withColumn("country_of_residence", F.when(nri, pick(u(cid, 113), NRI_COUNTRIES)).otherwise("IN"))
              .withColumn("support_tier", F.when(F.col("segment").isin("AFFLUENT", "NRI"), "PRIORITY")
                          .when(F.col("segment") == "SME", "BUSINESS")
                          .when(u(cid, 114) < 0.05, "PRIORITY").otherwise("STANDARD"))
              .drop("city_i", "cc_body"))
        return df.select("customer_id", "full_name", "segment", "home_state", "home_city", "city_tier", "zone",
                         "age_band", "income_band", "kyc_level", "onboard_date", "country_of_residence", "email",
                         "mobile", "credit_card", "support_tier")

    def merchant_mcc(self, mid, cat):
        """The merchant's MCC: a pure function of (merchant_id, category), shared by merchant_dim and txn_fact."""
        mcc = F.lit(None).cast("int")
        for c in self.m_start:
            codes = self.p["mcc_ref"].get(c, [5999])
            mcc = F.when(cat == c, F.element_at(arr(codes), (F.floor(u(mid, 201) * len(codes)) + 1).cast("int"))) \
                .otherwise(mcc)
        return mcc

    def merchant_dim(self, spark: SparkSession) -> DataFrame:
        df = spark.range(1, N_MERCHANTS + 1).withColumnRenamed("id", "merchant_id")
        mid = F.col("merchant_id")
        cat = None
        for c, start in self.m_start.items():
            cond = mid <= start + self.m_size[c]
            cat = F.when(cond, F.lit(c)) if cat is None else cat.when(cond, F.lit(c))
        df = df.withColumn("category", cat)
        mcc = self.merchant_mcc(mid, F.col("category"))
        online = F.lit(False)
        for c in self.m_start:
            online = F.when(F.col("category") == c, u(mid, 202) < ONLINE_P.get(c, 0.2)).otherwise(online)
        city_i = F.element_at(arr(bucket_array([c["weight"] for c in self.cities])),
                              (F.floor(u(mid, 203) * B) + 1).cast("int")) + 1
        return (df.withColumn("mcc", mcc).withColumn("is_online", online)
                .withColumn("city", F.element_at(arr([c["city"] for c in self.cities]), city_i))
                .withColumn("state", F.element_at(arr([c["state"] for c in self.cities]), city_i))
                .withColumn("name", F.concat(F.initcap(F.regexp_replace("category", "_", " ")), F.lit(" "),
                                             F.element_at(arr(LAST), (F.floor(u(mid, 204) * len(LAST)) + 1).cast("int")),
                                             F.lit(" #"), mid.cast("string")))
                .withColumn("acquirer", F.element_at(arr(ACQUIRERS), (F.floor(u(mid, 205) * len(ACQUIRERS)) + 1)
                                                     .cast("int")))
                .select("merchant_id", "name", "category", "mcc", "city", "state", "is_online", "acquirer"))

    def geo_dim(self, spark: SparkSession) -> DataFrame:
        rows = [(c["state"], c["city"], int(c["tier"]), c["zone"], float(c["lat"]), float(c["lon"]), c["source"])
                for c in self.cities]
        return spark.createDataFrame(rows, "state string, city string, city_tier int, zone string, lat double, "
                                           "lon double, source string")

    def category_dim(self, spark: SparkSession) -> DataFrame:
        groups = {"GROCERY": "ESSENTIALS", "UTILITIES": "ESSENTIALS", "TELECOM": "ESSENTIALS", "HEALTH": "ESSENTIALS",
                  "FUEL": "ESSENTIALS", "EDUCATION": "ESSENTIALS", "EMI_LOAN": "OBLIGATIONS",
                  "CASH_WITHDRAWAL": "CASH", "P2P_TRANSFER": "TRANSFERS", "OTHER": "OTHER"}
        rows = [(c, groups.get(c, "DISCRETIONARY"), c not in NO_MERCHANT,
                 round(math.exp(self.p["amount_lognormal"][c]["mu"]), 2)) for c in self.categories]
        return spark.createDataFrame(rows, "category string, category_group string, has_merchant boolean, "
                                           "typical_amount_inr double")

    # ---- month plan
    def month_weights(self) -> list[float]:
        w = []
        for t, (y, m) in enumerate(MONTHS):
            days = (date(y + (m == 12), m % 12 + 1, 1) - date(y, m, 1)).days
            w.append(YEARLY_GROWTH ** (t / 12) * self.p["month_factor"][str(m)] * FESTIVE_VOLUME.get(m, 1.0)
                     * days / 30.4)
        return w

    def month_rows(self, fraction: float) -> list[tuple[int, int]]:
        """(first row id, rows) per month; ids are fixed by the full plan scaled by fraction."""
        w = self.month_weights()
        tot = sum(w)
        out, start = [], 0
        for x in w:
            n = int(round(TOTAL_ROWS * fraction * x / tot))
            out.append((start, n))
            start += n
        return out

    def category_lookup(self, spark: SparkSession, t: int, y: int, m: int) -> DataFrame:
        """(city_tier, segment, is_south, bucket) -> category for month index t."""
        rows = []
        for tier, segs in self.p["category_mix"].items():
            for seg in SEGMENTS:
                base = segs.get(seg) or segs.get("MASS")
                for south in (False, True):
                    wts = []
                    for c in self.categories:
                        w = base.get(c, 0.0)
                        if c == "CASH_WITHDRAWAL":
                            w *= 1 - ATM_DECLINE * t / (len(MONTHS) - 1)
                        if c == "P2P_TRANSFER":
                            w *= UPI_YOY ** (t / 12)
                        if m in FESTIVE_VOLUME:
                            w *= FESTIVE_CATEGORY.get(c, 1.0)
                        st = STORIES["south_travel"]
                        if south and m in st["months"] and c == st["category"]:
                            w *= st["factor"]
                        wts.append(w)
                    for b, i in enumerate(bucket_array(wts)):
                        rows.append((int(tier), seg, south, b, self.categories[i]))
        return spark.createDataFrame(rows, "l_tier int, l_seg string, l_south boolean, l_b int, category string")

    def channel_lookup(self, spark: SparkSession, t: int) -> DataFrame:
        rows = []
        for c, mix in self.p["channel_by_category"].items():
            chans = [ch for ch in CHANNELS if ch in mix]
            wts = [mix[ch] * (UPI_YOY ** (t / 12) if ch.startswith("UPI") else 1.0) for ch in chans]
            for b, i in enumerate(bucket_array(wts)):
                rows.append((c, b, chans[i]))
        return spark.createDataFrame(rows, "c_cat string, c_b int, channel string")

    def day_array(self, y: int, m: int) -> list[int]:
        days = (date(y + (m == 12), m % 12 + 1, 1) - date(y, m, 1)).days
        wts = []
        for d in range(1, days + 1):
            dow = date(y, m, d).isoweekday() % 7 + 1           # 1 = Sunday (Impala dayofweek), as in Spend
            wts.append(self.p["dow_profile"][str(dow)] * math.sqrt(self.p["day_of_month_amount_factor"][str(d)]))
        return [i + 1 for i in bucket_array(wts)]

    def hour_array(self) -> list[int]:
        hp = self.p["hour_profile"]
        wts = [hp.get(str(h), 0.0) + (0.004 if h < 5 else 0.0) for h in range(24)]  # Spend has no 00-04 hours
        return bucket_array(wts)

    # ---- the fact for one month
    def month_df(self, spark: SparkSession, t: int, y: int, m: int, start: int, n: int) -> DataFrame:
        p = self.p
        parts = max(8, n // 1_000_000)                       # ~1M rows per task, so executors scale up
        df = spark.range(start, start + n, 1, parts).withColumnRenamed("id", "txn_id")
        tid = F.col("txn_id")
        cid = (F.pmod(F.floor(F.lit(N_CUSTOMERS) * F.pow(u(tid, 1), F.lit(1.25))).cast("long") * F.lit(1000003),
                      F.lit(N_CUSTOMERS)) + 1)
        df = df.withColumn("customer_id", cid)
        cc = self.customer_cols(F.col("customer_id"))
        df = (df.withColumn("segment", cc["segment"]).withColumn("h_city_i", cc["city_i"])
              .withColumn("h_tier", cc["city_tier"]).withColumn("h_zone", cc["zone"]))
        # category, then channel, by broadcast lookups (small per-month tables)
        cat_lk = F.broadcast(self.category_lookup(spark, t, y, m))
        df = df.withColumn("b_cat", F.floor(u(tid, 2) * B).cast("int")).join(
            cat_lk, (F.col("h_tier") == F.col("l_tier")) & (F.col("segment") == F.col("l_seg"))
            & ((F.col("h_zone") == "South") == F.col("l_south")) & (F.col("b_cat") == F.col("l_b")))
        ch_lk = F.broadcast(self.channel_lookup(spark, t))
        df = df.withColumn("b_ch", F.floor(u(tid, 3) * B).cast("int")).join(
            ch_lk, (F.col("category") == F.col("c_cat")) & (F.col("b_ch") == F.col("c_b")))

        # international (AFFLUENT/NRI, merchant categories, cards only)
        intl = (F.col("segment").isin("AFFLUENT", "NRI") & ~F.col("category").isin(*NO_MERCHANT)
                & (u(tid, 11) < INTL_RATE))
        df = (df.withColumn("is_international", intl)
              .withColumn("channel", F.when(intl, F.when(u(tid, 21) < 0.5, "CARD_POS").otherwise("CARD_ECOM"))
                          .otherwise(F.col("channel")))
              .withColumn("txn_country", F.when(intl, pick(u(tid, 12), INTL_COUNTRIES)).otherwise("IN")))

        # date and time
        day = F.element_at(arr(self.day_array(y, m)), (F.floor(u(tid, 6) * B) + 1).cast("int"))
        hour = F.element_at(arr(self.hour_array()), (F.floor(u(tid, 7) * B) + 1).cast("int"))
        df = (df.withColumn("txn_date", F.make_date(F.lit(y), F.lit(m), day))
              .withColumn("hour_of_day", hour.cast("int"))
              .withColumn("txn_ts", F.make_timestamp(F.lit(y), F.lit(m), day, hour,
                                                     F.floor(u(tid, 8) * 60).cast("int"),
                                                     F.floor(u(tid, 9) * 60).cast("int")))
              .withColumn("is_weekend", F.dayofweek("txn_date").isin(1, 7)))

        # location: home city, or (POS/ATM/UPI_P2M, 15%) another city by weight
        away = F.col("channel").isin("CARD_POS", "ATM", "UPI_P2M") & (u(tid, 14) < 0.15)
        any_city = F.element_at(arr(bucket_array([c["weight"] for c in self.cities])),
                                (F.floor(u(tid, 15) * B) + 1).cast("int")) + 1
        ci = F.when(away, any_city).otherwise(F.col("h_city_i"))
        df = df.withColumn("ci", ci)
        for k, name in (("state", "state"), ("city", "city"), ("tier", "city_tier"), ("zone", "zone")):
            df = df.withColumn(name, F.element_at(arr([c[k] for c in self.cities]), F.col("ci")))
        df = df.withColumn("city_tier", F.col("city_tier").cast("int"))

        # amount (log-normal per category x segment factor x day-of-month), fee, cashback
        mu = F.element_at(F.create_map(*[x for c in self.categories for x in (F.lit(c), F.lit(p["amount_lognormal"][c]["mu"]))]),
                          F.col("category"))
        sg = F.element_at(F.create_map(*[x for c in self.categories for x in (F.lit(c), F.lit(p["amount_lognormal"][c]["sigma"]))]),
                          F.col("category"))
        segf = F.element_at(F.create_map(*[x for s in SEGMENTS for x in (F.lit(s), F.lit(p["segment_amount_factor"].get(s, 1.0)))]),
                            F.col("segment"))
        domf = F.element_at(arr([math.sqrt(p["day_of_month_amount_factor"][str(d)]) for d in range(1, 32)]), day)
        z = F.sqrt(-2 * F.log(F.greatest(u(tid, 4), F.lit(1e-12)))) * F.cos(2 * math.pi * u(tid, 5))
        raw = F.exp(mu + sg * z) * segf * domf * F.when(F.col("is_international"), 2.0).otherwise(1.0)
        amt = F.when(F.col("channel") == "ATM", F.greatest(F.lit(100.0), F.round(raw / 100) * 100)) \
            .otherwise(F.greatest(F.lit(1.0), F.least(F.lit(5_000_000.0), F.round(raw, 2))))
        credit = (F.col("channel").isin("CARD_POS", "CARD_ECOM")
                  & (u(tid, 20) < F.element_at(F.create_map(*[x for s in SEGMENTS for x in (
                      F.lit(s), F.lit(max(p["credit_share_by_segment"].get(s, 0.0), 0.05)))]), F.col("segment"))))
        product = (F.when(F.col("channel").startswith("UPI"), "UPI").when(F.col("channel") == "NETBANKING", "NETBANKING")
                   .when(credit, "CREDIT_CARD").otherwise("DEBIT_CARD"))
        df = (df.withColumn("amount_inr", amt.cast("decimal(14,2)"))
              .withColumn("product", product)
              .withColumn("fee_inr", F.when(F.col("is_international"),
                                            F.col("amount_inr") * F.when(F.col("product") == "CREDIT_CARD", 0.035).otherwise(0.02))
                          .when((F.col("channel") == "ATM") & (u(tid, 17) < 0.2), F.lit(21.0))
                          .otherwise(F.lit(0.0)).cast("decimal(10,2)"))
              .withColumn("cashback_inr", F.when(F.col("product") == "CREDIT_CARD",
                                                 F.least(F.lit(500.0), F.col("amount_inr") * 0.01))
                          .when((F.col("product") == "UPI") & (u(tid, 18) < 0.03),
                                F.least(F.lit(100.0), F.col("amount_inr") * 0.05))
                          .otherwise(F.lit(0.0)).cast("decimal(10,2)")))

        # status: base failure by channel x hour; planted UPI outage
        st = STORIES["upi_outage"]
        base = F.element_at(F.create_map(*[x for ch, r in FAIL_BASE.items() for x in (F.lit(ch), F.lit(r))]),
                            F.col("channel"))
        hourf = F.when(F.col("hour_of_day") < 6, 1.4).when(F.col("hour_of_day").between(19, 22), 1.2).otherwise(1.0)
        outage = ((F.lit((y, m) == st["month"])) & (F.col("state") == st["state"])
                  & F.col("channel").startswith("UPI"))
        fail_p = F.when(outage, F.lit(st["fail_rate"])).otherwise(base * hourf)
        uf = u(tid, 10)
        status = F.when(uf < fail_p, "FAILED").when(uf < fail_p + REVERSAL_RATE, "REVERSED").otherwise("SUCCESS")
        fam = (F.when(F.col("channel").startswith("UPI"), "UPI").when(F.col("channel").startswith("CARD"), "CARD")
               .otherwise(F.col("channel")))
        reason = F.lit(None).cast("string")
        for k, lst in FAIL_REASONS.items():
            reason = F.when(fam == k, F.element_at(arr(lst), (F.floor(u(tid, 16) * len(lst)) + 1).cast("int"))) \
                .otherwise(reason)
        reason = F.when(outage & (u(tid, 22) < 0.8), "BANK_SERVER_DOWN").otherwise(reason)
        df = (df.withColumn("status", status)
              .withColumn("failure_reason", F.when(F.col("status") == "FAILED", reason)))

        # merchant (skewed within the category's id block), account, device, risk
        mstart = F.element_at(F.create_map(*[x for c, s in self.m_start.items() for x in (F.lit(c), F.lit(s))]),
                              F.col("category"))
        msize = F.element_at(F.create_map(*[x for c, s in self.m_size.items() for x in (F.lit(c), F.lit(s))]),
                             F.col("category"))
        df = (df.withColumn("merchant_id", F.when(mstart.isNotNull(),
                                                  mstart + F.floor(msize * F.pow(u(tid, 13), F.lit(1.6))) + 1).cast("long"))
              .withColumn("mcc", F.when(F.col("merchant_id").isNotNull(),
                                        self.merchant_mcc(F.col("merchant_id"), F.col("category"))).cast("int"))
              .withColumn("account_id", (F.col("customer_id") * 10 + F.when(F.col("product") == "CREDIT_CARD", 9)
                                         .when(u(tid, 23) < 0.8, 1).otherwise(2)).cast("long"))
              .withColumn("device_type", F.when(F.col("channel") == "CARD_POS", "POS_TERMINAL")
                          .when(F.col("channel") == "ATM", "ATM_TERMINAL")
                          .otherwise(pick(u(tid, 19), [("ANDROID", .62), ("IOS", .18), ("WEB", .20)])))
              .withColumn("risk_score", F.round(F.least(F.lit(1.0), F.pow(u(tid, 24), F.lit(3.0))
                                                        + F.when(F.col("is_international"), 0.25).otherwise(0.0)
                                                        + F.when(F.col("channel") == "CARD_ECOM", 0.1).otherwise(0.0)
                                                        + F.when(F.col("hour_of_day") < 6, 0.1).otherwise(0.0)
                                                        + F.when(F.col("status") == "FAILED", 0.15).otherwise(0.0)), 4)))
        return df

    def fact_columns(self) -> list[str]:
        return ["txn_id", "txn_ts", "txn_date", "customer_id", "account_id", "channel", "product", "merchant_id",
                "mcc", "category", "amount_inr", "fee_inr", "cashback_inr", "status", "failure_reason",
                "is_international", "txn_country", "state", "city", "city_tier", "zone", "device_type",
                "hour_of_day", "is_weekend", "risk_score"]


# ---------------------------------------------------------------- writing

FACT_DDL = f"""
CREATE TABLE IF NOT EXISTS {DB}.txn_fact (
  txn_id BIGINT, txn_ts TIMESTAMP, txn_date DATE, customer_id BIGINT, account_id BIGINT,
  channel STRING, product STRING, merchant_id BIGINT, mcc INT, category STRING,
  amount_inr DECIMAL(14,2), fee_inr DECIMAL(10,2), cashback_inr DECIMAL(10,2),
  status STRING, failure_reason STRING, is_international BOOLEAN, txn_country STRING,
  state STRING, city STRING, city_tier INT, zone STRING, device_type STRING,
  hour_of_day INT, is_weekend BOOLEAN, risk_score DOUBLE)
USING iceberg
PARTITIONED BY (months(txn_date))
TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet', 'commit.retry.num-retries'='20',
               'write.parquet.compression-codec'='zstd', 'write.target-file-size-bytes'='536870912',
               'write.distribution-mode'='none',
               'comment'='RFD PoC 2B-row transaction fact; generated by cde/jobs/fed/generate_txn_fact.py')
"""
MANIFEST_DDL = f"""
CREATE TABLE IF NOT EXISTS {DB}.txn_fact_manifest (
  txn_month STRING, first_txn_id BIGINT, rows_generated BIGINT, fraction DOUBLE, files INT,
  seconds DOUBLE, run_ts TIMESTAMP) USING iceberg TBLPROPERTIES ('format-version'='2')
"""


def write_dim(spark: SparkSession, df: DataFrame, name: str) -> None:
    t = time.time()
    (df.writeTo(f"{DB}.{name}").using("iceberg")
     .tableProperty("format-version", "2").tableProperty("write.parquet.compression-codec", "zstd")
     .createOrReplace())
    n = spark.table(f"{DB}.{name}").count()
    print(f"[dim] {name}: {n:,} rows in {time.time() - t:.1f}s", flush=True)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--fraction", type=float, default=0.01)
    ap.add_argument("--months-from", default="2024-01")
    ap.add_argument("--months-to", default="2026-12")
    ap.add_argument("--params", default="gen_params.json")
    ap.add_argument("--bytes-per-row", type=float, default=30.0,
                    help="compressed bytes per row, sets files per month (target ~384 MB)")
    ap.add_argument("--parallel-months", type=int, default=3,
                    help="months generated and written concurrently (separate partitions, separate commits)")
    ap.add_argument("--dims-only", action="store_true")
    ap.add_argument("--skip-dims", action="store_true")
    a = ap.parse_args()

    spark = (SparkSession.builder.appName("rsingh-spend-anl-fed-generate")
             .config("spark.sql.sources.partitionOverwriteMode", "dynamic").getOrCreate())
    pp = a.params if os.path.exists(a.params) else os.path.join("/app/mount", a.params)
    model = Model(json.load(open(pp)))
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DB}")

    if not a.skip_dims:
        write_dim(spark, model.geo_dim(spark), "geo_dim")
        write_dim(spark, model.category_dim(spark), "category_dim")
        write_dim(spark, model.merchant_dim(spark), "merchant_dim")
        write_dim(spark, model.customer_dim(spark), "customer_dim")
    if a.dims_only:
        return 0

    spark.sql(FACT_DDL)
    spark.sql(MANIFEST_DDL)
    for t in ("txn_fact", "txn_fact_manifest"):         # concurrent month commits retry instead of failing
        spark.sql(f"ALTER TABLE {DB}.{t} SET TBLPROPERTIES ('commit.retry.num-retries'='20')")
    plan = model.month_rows(a.fraction)
    lo, hi = a.months_from, a.months_to
    t_all = time.time()

    def one(t: int) -> int:
        (y, m), (start, n) = MONTHS[t], plan[t]
        ym = f"{y}-{m:02d}"
        t0 = time.time()
        files = max(1, round(n * a.bytes_per_row / (384 * 1024 ** 2)))
        df = model.month_df(spark, t, y, m, start, n).select(*model.fact_columns())
        (df.repartitionByRange(files, "state", "category").sortWithinPartitions("state", "category")
         .writeTo(f"{DB}.txn_fact").overwritePartitions())
        secs = time.time() - t0
        spark.createDataFrame([(ym, start, n, a.fraction, files, round(secs, 1))],
                              "txn_month string, first_txn_id long, rows_generated long, fraction double, "
                              "files int, seconds double") \
            .withColumn("run_ts", F.current_timestamp()).writeTo(f"{DB}.txn_fact_manifest").append()
        print(f"[fact] {ym}: {n:,} rows, {files} file(s), {secs:.1f}s", flush=True)
        return n

    todo = [t for t, (y, m) in enumerate(MONTHS) if lo <= f"{y}-{m:02d}" <= hi]
    with ThreadPoolExecutor(max_workers=a.parallel_months) as pool:
        total = sum(pool.map(one, todo))
    print(f"[fact] total {total:,} rows in {time.time() - t_all:.1f}s (fraction {a.fraction})", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
