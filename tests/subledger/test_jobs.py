"""The sub-ledger jobs end to end on a small synthetic world (plain Spark, no Iceberg): legs,
settlement, the reconciliation team's actions, journal, balances, trial balance, rules recon and
candidates. Every hard check passes
(overdraft incidence aside: five accounts are no sample), every rule shape and break type is
exercised (the break rates are raised for this module), branches follow Decision 29, tampering is
caught, the evaluation report has its four sections, a later as_of leaves the earlier rows
unchanged and the same as_of gives the same recon snapshot."""

import random
from datetime import date, datetime, timedelta

import pytest
from pyspark.sql import functions as F

from subledger import balances, checks, config, evaluation, keyed, recon, sources
from tests.conftest import ROOT, _load

START = date(2025, 4, 1)
AS_OF = date(2025, 8, 20)
EARLIER = date(2025, 6, 29)
JOBS = ROOT / "cde" / "jobs" / "subledger"
# a few hundred clearing items: rates high enough that every break type occurs
BREAK_RATES = {"reversal_rate": 0.12, "chargeback_rate": 0.06, "timing_rate": 0.08,
               "missing_in_settlement_rate": 0.04, "duplicate_rate": 0.04, "amount_mismatch_rate": 0.05,
               "one_to_many_rate": 0.1, "reference_noise_rate": 0.2, "missing_in_ledger_rate": 0.04}


@pytest.fixture(scope="module", autouse=True)
def raised_break_rates():
    b = config.settings()["breaks"]
    saved = dict(b)
    b.update(BREAK_RATES)
    yield
    b.clear()
    b.update(saved)


@pytest.fixture(scope="module")
def jobs():
    pytest.importorskip("pyspark")
    return tuple(_load(JOBS / f) for f in ("generate_legs.py", "generate_settlement.py", "generate_ops_actions.py",
                                            "build_journal.py", "build_balances.py", "reconcile_rules.py",
                                            "match_candidates.py"))


def _world(spark):
    rng = random.Random(42)
    ing = datetime(2025, 9, 1)
    accounts = [("SA00000001", "CIF001", "SA", "B001", date(2018, 1, 1), "ACTIVE"),
                ("SL00000002", "CIF002", "SALARY", "B002", date(2020, 6, 1), "ACTIVE"),
                ("NR00000003", "CIF003", "NRE", "B001", date(2016, 3, 9), "ACTIVE"),
                ("CA00000004", "CIF004", "CA", "B003", date(2025, 5, 12), "ACTIVE"),
                ("SA00000005", "CIF002", "SA", "B002", date(2025, 6, 2), "ACTIVE")]
    customers = [(f"CIF00{i}", seg, "C01", date(2015, 1, 1))
                 for i, seg in ((1, "MASS"), (2, "AFFLUENT"), (3, "NRI"), (4, "SME_OWNER"))]
    cards = [("d" * 32, "SA00000001", "DEBIT", "VISA", date(2019, 7, 15), "ACTIVE", ing),
             ("e" * 32, "SL00000002", "DEBIT", "RUPAY", date(2021, 5, 2), "ACTIVE", ing),
             ("c" * 32, "NR00000003", "CREDIT", "MASTERCARD", date(2017, 4, 20), "ACTIVE", ing),
             ("f" * 32, "CA00000004", "DEBIT", "VISA", date(2025, 5, 12), "ACTIVE", ing)]
    card_of = {"SA00000001": "d" * 32, "SL00000002": "e" * 32, "CA00000004": "f" * 32}
    atms = [(f"ATM{i:03d}", "560001", "Bengaluru", "KA", 1) for i in range(12)]
    events, atm_txn = [], []
    d, n = START, 0
    while d <= AS_OF:
        for acc, cif, _, _, opened, _ in accounts[:4]:
            if d < opened:
                continue
            for _ in range(rng.randrange(3)):
                n += 1
                ts = datetime.combine(d, datetime.min.time()) + timedelta(minutes=rng.randrange(1440))
                kind = rng.choice(["CARD", "CARD", "UPI_P2M", "UPI_P2P", "ATM", "NB"])
                amt = round(rng.uniform(50, 6000), 2)
                row = dict(event_id=f"E{n:08d}", cif=cif, account_id=acc, txn_ts=ts, txn_date=d, amount=amt,
                           merchant_key=None, mcc=None, payee_vpa=None, card_hash=None, card_type=None)
                if kind == "CARD":
                    credit = acc == "NR00000003" and rng.random() < 0.6
                    row.update(source="CARD", channel="CARD_POS", merchant_key="shop", mcc=5411,
                               card_hash="c" * 32 if credit else card_of.get(acc, "d" * 32),
                               card_type="CREDIT" if credit else "DEBIT")
                elif kind.startswith("UPI"):
                    p2p = kind == "UPI_P2P"
                    vpa = (f"friend{rng.randrange(6)}@{'dbnk' if rng.random() < 0.5 else 'okaxis'}" if p2p
                           else "store@ybl")
                    row.update(source="UPI", channel=kind, payee_vpa=vpa, merchant_key=None if p2p else "store")
                elif kind == "ATM":
                    row.update(source="ATM", channel="ATM_CASH", amount=float(rng.choice([500, 1000, 2000])))
                    atm_txn.append((row["event_id"], card_of.get(acc), f"ATM{rng.randrange(12):03d}", ts,
                                    row["amount"], AS_OF, ing))
                else:
                    row.update(source="NB", channel="NETBANKING", account_id=None, merchant_key="electricity")
                events.append(row)
        d += timedelta(days=1)
    cols = ["event_id", "source", "cif", "account_id", "txn_ts", "txn_date", "amount", "channel", "merchant_key",
            "mcc", "payee_vpa", "card_hash", "card_type"]
    fridays = [date(2025, 4, 4) + timedelta(weeks=i) for i in range(30)]
    return {
        "spend_event": spark.createDataFrame([tuple(e[c] for c in cols) for e in events],
                                             "event_id string, source string, cif string, account_id string, "
                                             "txn_ts timestamp, txn_date date, amount double, channel string, "
                                             "merchant_key string, mcc int, payee_vpa string, card_hash string, "
                                             "card_type string"),
        "account": spark.createDataFrame(accounts, "account_id string, cif string, product string, "
                                         "branch_code string, opened_on date, status string"),
        "customer": spark.createDataFrame(customers, "cif string, segment string, home_city_code string, "
                                          "onboarded_on date"),
        "card_master": spark.createDataFrame(cards, "card_hash string, account_id string, card_type string, "
                                             "network string, issued_on date, status string, ingested_at timestamp"),
        "atm_txn": spark.createDataFrame(atm_txn, "txn_id string, card_hash string, atm_id string, txn_ts timestamp, "
                                         "amount double, batch_as_of date, ingested_at timestamp"),
        "atm_location": spark.createDataFrame(atms, "atm_id string, pincode string, city string, state string, "
                                              "city_tier int"),
        "pincode_geo": spark.createDataFrame([("560001", "Bengaluru", "C01")],
                                             "pincode string, city string, city_code string"),
        "calendar_weekly": spark.createDataFrame([(f, f - timedelta(days=6), int(f.day <= 14)) for f in fridays],
                                                 "week_end date, week_start date, salary_week int"),
    }


@pytest.fixture(scope="module")
def world(spark):
    return _world(spark)


def _recon(jobs, lines, frames, as_of, run_id):
    rec, cand = jobs[5:]
    out = {k: v.localCheckpoint() for k, v in rec.build(lines, frames["settlement_line"], as_of, run_id,
                                                        frames["ops_resolution"]).items()}
    out.update({k: v.localCheckpoint() for k, v in cand.build(lines, frames["settlement_line"], out["break_queue"],
                                                               as_of, run_id).items()})
    return out


def _run(spark, jobs, world, as_of):
    gen, stl, ops, journal, bal, _, _ = jobs
    run_id = f"t-{as_of}"
    frames, stats = gen.build(spark, world, as_of, run_id)
    # the jobs hand over through tables; checkpoints stand in for them and keep the plans small
    frames = {k: v.localCheckpoint() for k, v in frames.items()}
    settled = {k: v.localCheckpoint() for k, v in stl.build(spark, world, as_of, run_id, frames["card_account"],
                                                             frames["onus_vpa_account"],
                                                             frames["generated_leg"]).items()}
    frames["generated_leg"] = frames["generated_leg"].unionByName(settled.pop("generated_leg")).localCheckpoint()
    frames.update(settled)
    worked = {k: v.localCheckpoint() for k, v in ops.build(frames["break_truth"], frames["settlement_line"], as_of,
                                                            run_id).items()}
    frames["generated_leg"] = frames["generated_leg"].unionByName(worked.pop("generated_leg")).localCheckpoint()
    frames.update(worked)
    lines = journal.build(spark, world, as_of, run_id, frames["card_account"], frames["onus_vpa_account"],
                          frames["generated_leg"], frames["settlement_line"]).localCheckpoint()
    frames.update({k: v.localCheckpoint() for k, v in bal.build(lines, world["account"], frames["card_account"],
                                                                 as_of, run_id).items()})
    frames["trial_balance_daily"] = balances.trial_balance(lines, as_of, run_id).localCheckpoint()
    frames.update(_recon(jobs, lines, frames, as_of, run_id))
    return frames, lines, stats


def _inputs(world, frames, lines):
    return {"journal_line": lines, "spend_event": world["spend_event"], "atm_txn": world["atm_txn"],
            "account": world["account"], **frames}


@pytest.fixture(scope="module")
def run_full(spark, jobs, world):
    return _run(spark, jobs, world, AS_OF)


def _results(t):
    frames, specs = checks.hard_checks(t, AS_OF)
    return {(r["table"], r["check"]): r for r in checks.evaluate(frames, specs)}


def test_hard_checks_pass(run_full, world):
    frames, lines, _ = run_full
    results = _results(_inputs(world, frames, lines))
    failed = {k: r for k, r in results.items() if not r["passed"] and not k[1].startswith("7 ")}
    assert not failed, failed
    five = [r for k, r in results.items() if k[1].startswith("5 ")]
    assert len(five) == 1 and five[0]["severity"] == checks.CRITICAL and five[0]["element_count"] == len(recon.CLEARING)
    assert len(results) >= 22
    assert all(r["element_count"] > 0 for r in results.values())


@pytest.mark.parametrize("tamper", ["balance", "lost_open_item", "settlement_journal", "double_reversal",
                                    "lost_suspense_item"])
def test_checks_catch_tampering(spark, run_full, world, tamper):
    frames, lines, _ = run_full
    t = dict(_inputs(world, frames, lines))
    if tamper == "balance":       # one account-day closes 1 rupee off
        abd = frames["account_balance_daily"]
        key = abd.select("account_id", "balance_date").orderBy("account_id", "balance_date").first()
        hit = (F.col("account_id") == key[0]) & (F.col("balance_date") == key[1])
        t["account_balance_daily"] = abd.withColumn(
            "closing_balance", F.when(hit, F.col("closing_balance") + 1).otherwise(F.col("closing_balance")))
        expect = [("account_balance_daily", "6 every row: opening + movement = closing = next opening"),
                  ("account_balance_daily", "2 customer balances = control GL, per product per day")]
    elif tamper == "lost_open_item":     # an open break dropped from the queue
        bq = frames["break_queue"]
        gone = bq.where("status = 'BREAK'").orderBy("item_id").limit(1)
        t["break_queue"] = bq.join(gone.select("item_id"), "item_id", "left_anti")
        expect = [("trial_balance_daily", f"5 clearing GL = open items + matched differences ({checks.CHECK5_FORM})")]
    elif tamper == "settlement_journal":  # a settlement batch never booked
        sj = lines.where("leg = 'settlement'").select("journal_id").orderBy("journal_id").first()[0]
        jl = lines.where(F.col("journal_id") != sj)
        t["journal_line"] = jl
        t["trial_balance_daily"] = balances.trial_balance(jl, AS_OF, "t")
        expect = [("trial_balance_daily", f"5 clearing GL = open items + matched differences ({checks.CHECK5_FORM})")]
    elif tamper == "lost_suspense_item":  # an item moved to 2900 dropped from the register
        bq = frames["break_queue"]
        gone = bq.where("status = 'SUSPENSE'").orderBy("item_id").limit(1)
        t["break_queue"] = bq.join(gone.select("item_id"), "item_id", "left_anti")
        expect = [("break_queue", f"suspense {recon.SUSPENSE_GL} = open transferred items, per age bucket and in total")]
    else:                                 # the same original reversed twice
        legs = frames["generated_leg"]
        t["generated_leg"] = legs.unionByName(legs.where("leg_type = 'UPI_REVERSAL'").limit(1)
                                              .withColumn("leg_id", F.lit("RVL|again")))
        expect = [("generated_leg", "no original reversed or charged back twice")]
    results = _results(t)
    assert all(not results[k]["passed"] for k in expect)
    assert sum(not r["passed"] and not k[1].startswith("7 ") for k, r in results.items()) >= len(expect)


def test_balance_tables(run_full, world):
    frames, lines, _ = run_full
    abd, cbd = frames["account_balance_daily"], frames["card_account_balance_daily"]
    # dense from max(opened_on, opening_date): the CA account opened 2025-05-12 starts that day
    first = {r[0]: r[1] for r in abd.groupBy("account_id").agg(F.min("balance_date")).collect()}
    assert first["CA00000004"] == date(2025, 5, 12) and first["SA00000001"] == date(2025, 3, 31)
    assert abd.where("account_id = 'SA00000001'").count() == (AS_OF - date(2025, 3, 31)).days + 1
    # flags by product (R11): overdrawn only for CA, insufficient funds only for the others
    assert abd.where("overdrawn_flag AND product != 'CA'").count() == 0
    assert abd.where("insufficient_funds_flag AND product = 'CA'").count() == 0
    assert abd.where("(closing_balance < 0) != (overdrawn_flag OR insufficient_funds_flag)").count() == 0
    # the card's statement rows: statement_balance is the close on the statement day
    due_days = int(config.settings()["generator"]["card_due_days"])
    stmt = cbd.where(f"balance_date = date_add(due_date, -{due_days})").select(
        "closing_balance", "statement_balance", "min_due").collect()
    assert stmt and all(r[0] == r[1] for r in stmt)
    assert all(r[2] == 0 or r[2] <= r[1] for r in stmt)


def test_branches(run_full, world):
    frames, lines, _ = run_full
    assert lines.where("branch_code IS NULL").count() == 0
    # on-us P2P: the 2390 credit books in the payer's branch, the 2390 debit in the payee's
    onus = lines.where("event_type = 'UPI_ONUS'")
    pairs = (onus.where("line_no = 1").select("journal_id", F.col("branch_code").alias("payer"))
             .join(onus.where("line_no = 2").select("journal_id", F.col("branch_code").alias("l2")), "journal_id")
             .join(onus.where("line_no = 3").select("journal_id", F.col("branch_code").alias("l3")), "journal_id")
             .join(onus.where("line_no = 4").select("journal_id", F.col("branch_code").alias("payee")), "journal_id"))
    assert pairs.count() and pairs.where("payer != l2 OR payee != l3").count() == 0
    # a GL-only line of a one-party journal books in that party's branch
    fee = lines.where("event_type = 'ATM_FEE'").groupBy("journal_id").agg(F.countDistinct("branch_code").alias("n"))
    assert fee.where("n != 1").count() == 0
    # accrual in the account's branch; ATM cash in the custodian: the lowest branch of the city that
    # had an account by opening_date (B003 opened later)
    cust = {r[0]: r[1] for r in frames["atm_custodian"].select("atm_id", "custodian_branch").collect()}
    assert set(cust.values()) == {"B001"}
    acr = {r[0] for r in lines.where("event_type = 'INTEREST_ACCRUAL'").select("branch_code").distinct().collect()}
    assert acr and acr <= {"B001", "B002"}
    atm = {r[0] for r in lines.where("event_type IN ('OPENING_ATM_CASH', 'ATM_REPLENISH')")
           .select("branch_code").distinct().collect()}
    assert atm == {"B001"}
    # head office books the settlement journals and the reconciliation team's only (Decision 31, R19)
    head_office = config.settings()["generator"]["head_office_branch"]
    ho = lines.where(F.col("branch_code") == head_office)
    assert ho.count() and ho.where("leg != 'settlement' AND NOT event_type LIKE 'OPS_%'").count() == 0
    assert lines.where("leg = 'settlement'").where(F.col("branch_code") != head_office).count() == 0


def test_every_party_and_rule_shape(run_full, world):
    frames, lines, stats = run_full
    types = {r[0] for r in lines.select("event_type").distinct().collect()}
    assert {"CARD_CREDIT", "CARD_DEBIT", "UPI_ONUS", "UPI_OUTWARD", "NB_BILLPAY", "OPENING_DEPOSIT", "OPENING_CARD",
            "OPENING_ATM_CASH", "SALARY", "NEFT_INWARD", "UPI_INWARD", "INTEREST_ACCRUAL", "INTEREST_CREDIT",
            "CARD_PAYMENT", "ATM_REPLENISH"} <= types
    assert types & {"ATM_OWN", "ATM_OFFUS"}
    # credit-card spend goes to the card account, never the deposit account (Decision 6)
    cc = lines.where("event_type = 'CARD_CREDIT' AND line_no = 1").select("gl_code", "account_id",
                                                                          "card_account_id").distinct().collect()
    assert {(r[0], r[1], r[2]) for r in cc} == {("1200", None, "CC" + "c" * 16)}
    # net banking posts to the primary deposit account (Decision 4): CIF002's SALARY, opened first
    nb = {r[0] for r in lines.where("event_type = 'NB_BILLPAY' AND line_no = 1 AND cif = 'CIF002'")
          .select("account_id").distinct().collect()}
    assert nb == {"SL00000002"}
    # the on-us payee credit lands on a deposit account, not the first payer's (Decision 3)
    onus = frames["onus_vpa_account"]
    assert onus.count() and onus.where("account_id IS NULL").count() == 0
    first = sources.onus_candidates(world["spend_event"].where(f"txn_date <= DATE'{AS_OF}'")).join(onus, "payee_vpa")
    assert first.count() == onus.count() and first.where("cif = payer_cif").count() == 0
    assert stats["account_months"] > 0


def test_rules_version_and_ext_refs(run_full):
    _, lines, _ = run_full
    assert {r[0] for r in lines.select("rules_version").distinct().collect()} == {config.rules_version()}
    row = lines.where("event_type = 'CARD_DEBIT'").select("source_id", "posting_date", "ext_ref").first()
    assert row["ext_ref"] == keyed.arn(config.settings()["generator"]["seed"], row["source_id"], row["posting_date"])


def test_an_earlier_as_of_gives_the_same_earlier_rows(spark, jobs, world, run_full):
    frames, lines, _ = run_full
    early_frames, early_lines, _ = _run(spark, jobs, world, EARLIER)
    drop = ["run_id", "created_run_id", "assigned_run_id"]

    def rows(df, col, upto=None):
        df = df.drop(*[c for c in drop if c in df.columns])
        return sorted(map(tuple, (df.where(f"{col} <= DATE'{upto}'") if upto else df).collect()), key=str)

    assert rows(early_frames["generated_leg"], "value_date") == rows(frames["generated_leg"], "value_date", EARLIER)
    assert rows(early_lines, "posting_date") == rows(lines, "posting_date", EARLIER)
    assert rows(early_frames["onus_vpa_account"], "first_txn_date") == rows(
        frames["onus_vpa_account"], "first_txn_date", EARLIER)
    for t in ("account_balance_daily", "card_account_balance_daily", "trial_balance_daily"):
        assert rows(early_frames[t], "balance_date") == rows(frames[t], "balance_date", EARLIER), t
    assert rows(early_frames["atm_custodian"], "atm_id") == rows(frames["atm_custodian"], "atm_id")
    # the settlement side (R17): files, lines and the answer key
    for t, col in jobs[1].VERIFY_TABLES.items():
        assert early_frames[t].count() and rows(early_frames[t], col) == rows(frames[t], col, EARLIER), t
    # the reconciliation team (R19) and the exact matches (R22)
    for t, col in (("ops_resolution", "action_date"), ("recon_match_exact", "matched_on")):
        assert early_frames[t].count() and rows(early_frames[t], col) == rows(frames[t], col, EARLIER), t


def test_settlement_files_and_breaks(run_full):
    frames, lines, _ = run_full
    truth, sl = frames["break_truth"], frames["settlement_line"]
    types = {r[0] for r in truth.select("break_type").distinct().collect()}
    assert types == {"TIMING", "MISSING_IN_SETTLEMENT", "DUPLICATE", "AMOUNT_MISMATCH", "ONE_TO_MANY",
                     "REFERENCE_NOISE", "MISSING_IN_LEDGER", "REVERSAL", "CHARGEBACK"}
    kinds = {r[0].split(" ")[0] for r in truth.where("break_type = 'REVERSAL'").select("detail").collect()}
    assert kinds == {"two_sided", "deemed", "timeout"}
    assert sum(frames[t].count() for t in ("stl_npci_upi", "stl_card_network", "stl_atm_switch", "stl_bbps",
                                           "stl_neft_inward")) == sl.count()
    assert {r[0] for r in sl.select("stl_file").distinct().collect()} == {"npci_upi", "card_network", "atm_switch",
                                                                          "bbps", "neft_inward"}
    # each settlement journal books its batch's signed total on the clearing GL (R12)
    total = sl.groupBy(F.concat_ws("|", F.lit("S"), "batch_id", "gl_code").alias("journal_id"), "gl_code").agg(
        F.sum("amount").alias("total"))
    booked = lines.where("leg = 'settlement'").join(total, ["journal_id", "gl_code"]).select(
        "journal_id", (F.col("dr_amount") - F.col("cr_amount") + recon.sign_of() * F.col("total")).alias("off"))
    assert booked.count() == total.count() and booked.where("off != 0").count() == 0
    # reversal and chargeback legs undo a posted original of the right kind (R15)
    legs = frames["generated_leg"].where(F.col("leg_type").isin(*recon.SETTLEMENT_LEG_TYPES))
    orig = lines.where("leg = 'posting' AND line_no = 1").select(F.col("source_id").alias("orig_event_id"),
                                                                 "event_type")
    pairs = {(r[0], r[1]) for r in legs.join(orig, "orig_event_id").select("leg_type", "event_type")
             .distinct().collect()}
    assert legs.count() and pairs <= {("UPI_REVERSAL", "UPI_OUTWARD"), ("CHARGEBACK_DEBIT_CARD", "CARD_DEBIT"),
                                      ("CHARGEBACK_CREDIT_CARD", "CARD_CREDIT")}


def test_rules_recon_and_queue(run_full):
    frames, lines, _ = run_full
    rm = frames["recon_match"].drop("as_of").unionByName(frames["recon_match_exact"])
    bq_all = frames["break_queue"]
    bq = bq_all.where("status != 'SUSPENSE'")
    tiers = {r[0] for r in rm.select("rule_tier").distinct().collect()}
    assert tiers >= {"R1", "R2", "OPS"}
    assert {r[0] for r in frames["recon_match_exact"].select("rule_tier").distinct().collect()} == {"R1"}
    assert "R1" not in {r[0] for r in frames["recon_match"].select("rule_tier").distinct().collect()}
    # R3 suggests only (R18): it never matches, it ranks the candidate first
    if config.settings()["recon"]["r3_mode"] == "suggest":
        assert "R3" not in tiers
    # a line or an item is in at most one group, and a matched one is not in the queue
    assert rm.groupBy("stl_line_id").agg(F.countDistinct("match_group_id").alias("n")).where("n > 1").count() == 0
    item = F.concat_ws("#", "journal_id", F.col("line_no").cast("string"))
    assert rm.groupBy(item).agg(F.countDistinct("match_group_id").alias("n")).where("n > 1").count() == 0
    assert bq.join(rm.select(item.alias("item_id")), "item_id").count() == 0
    assert bq.join(rm.select(F.col("stl_line_id").alias("item_id")), "item_id").count() == 0
    # pending = before the expected settlement (R14); breaks carry an ageing bucket
    assert bq.where("(status = 'PENDING') != (opened_on > as_of)").count() == 0
    assert bq.where("status = 'PENDING' AND item_side = 'SETTLEMENT'").count() == 0
    names = {b[0] for b in recon.buckets()}
    assert {r[0] for r in bq.where("status = 'BREAK'").select("ageing_bucket").distinct().collect()} <= names
    # timing breaks are closed by the later file
    assert rm.where("late_days > 0").count() > 0
    # candidates: at most top_k per open break, each with its features
    k = int(config.settings()["recon"]["top_k"])
    mc, mf = frames["match_candidate"], frames["match_features"]
    assert mc.count() and mc.groupBy("item_side", "item_id").count().where(f"count > {k}").count() == 0
    assert mf.join(mc, "candidate_id", "left_anti").count() == 0 and mf.count() == mc.count()
    jw = mf.agg(F.min("ref_jaro_winkler"), F.max("ref_jaro_winkler")).first()
    assert 0.0 <= jw[0] <= jw[1] <= 1.0
    assert {r[0] for r in mf.select("r3_suggested").distinct().collect()} <= {0, 1}
    assert mc.join(bq_all.where("status = 'SUSPENSE'").select("item_id"), "item_id").count() == 0


def test_reconciliation_team(run_full):
    frames, lines, _ = run_full
    ops, legs = frames["ops_resolution"], frames["generated_leg"]
    types = {r[0] for r in ops.select("action_type").distinct().collect()}
    assert {"CONFIRM_MATCH", "ADJUSTMENT", "AGED_TRANSFER"} <= types
    assert ops.where(F.col("action_date") > F.lit(AS_OF)).count() == 0
    assert ops.groupBy("action_id").count().where("count > 1").count() == 0
    # every journal action is a leg, booked through the posting rules on its clearing GL
    journals = ops.where("leg_id IS NOT NULL").select(F.concat(F.lit("P|"), "leg_id").alias("journal_id"))
    booked = lines.where("event_type LIKE 'OPS_%'").select("journal_id").distinct()
    assert journals.count() and journals.exceptAll(booked).count() == 0
    assert legs.where("leg_type LIKE 'OPS_%' AND clearing_gl IS NULL").count() == 0
    ops_lines = lines.where("event_type LIKE 'OPS_%' AND line_no = 1")
    assert ops_lines.where(~F.col("gl_code").isin(*recon.CLEARING)).count() == 0
    # an aged item moves to 2900 with its item-level reference; break_queue holds it as SUSPENSE
    aged = ops.where("action_type = 'AGED_TRANSFER'")
    assert aged.where("datediff(action_date, opened_on) < 30").count() == 0
    bq = frames["break_queue"].where("status = 'SUSPENSE'")
    assert bq.count() and bq.where("transferred_on IS NULL OR suspense_amount IS NULL").count() == 0


def test_evaluation_report(run_full):
    frames, lines, _ = run_full
    f = {"truth": frames["break_truth"], "journal_line": lines, "settlement_line": frames["settlement_line"],
         "recon_match": frames["recon_match"], "recon_match_exact": frames["recon_match_exact"],
         "break_queue": frames["break_queue"],
         "match_candidate": frames["match_candidate"]}
    rep = evaluation.evaluate(f, AS_OF)
    assert {"1_close_rate", "2_precision", "3_recall", "4_candidate_coverage", "close_rate_guard"} <= set(rep)
    one = rep["1_close_rate"]
    assert one["overall"]["breaks"] > 0 and 0 <= one["overall"]["close_rate_count"] <= 1
    assert {"TIMING", "MISSING_IN_SETTLEMENT"} <= set(one["by_break_type"])
    assert one["by_break_type"]["MISSING_IN_SETTLEMENT"]["closed"] == 0       # nothing to match it to
    assert set(rep["2_precision"]["by_tier"]) >= {"R1", "R2", "OPS"}
    assert one["with_ops"]["overall"]["close_rate_count"] >= one["overall"]["close_rate_count"]
    assert all(0 <= v["precision"] <= 1 for v in rep["2_precision"]["by_tier"].values())
    assert rep["4_candidate_coverage"]["k"] == int(config.settings()["recon"]["top_k"])


def test_same_as_of_gives_the_same_recon_snapshot(jobs, run_full):
    frames, lines, _ = run_full
    again = _recon(jobs, lines, frames, AS_OF, "t-again")
    for t in ("recon_match_exact", "recon_match", "break_queue", "match_candidate", "match_features"):
        a, b = frames[t].drop("run_id"), again[t].drop("run_id")
        assert a.count() and a.exceptAll(b).count() == 0 and b.exceptAll(a).count() == 0, t


def test_as_of_before_the_calibration_window_is_refused(spark, jobs, world):
    with pytest.raises(SystemExit, match="calibration_days"):
        jobs[0].build(spark, world, START + timedelta(days=10), "t")
