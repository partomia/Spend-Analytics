"""The sub-ledger jobs end to end on a small synthetic world (plain Spark, no Iceberg): legs,
settlement, the reconciliation team's actions, journal, balances, trial balance, rules recon and
candidates. Every hard check passes
(overdraft incidence aside: five accounts are no sample), every rule shape and break type is
exercised (the break rates are raised for this module), branches follow Decision 29, tampering is
caught, the evaluation report has its four sections, a later as_of leaves the earlier rows
unchanged and the same as_of gives the same recon snapshot. Phase 5: the match model's features are
point in time, and the model, gate, scoring and the three scorer actions run on the world."""

import random
from datetime import date, datetime, timedelta

import pytest
from pyspark.sql import functions as F

from subledger import (balances, checks, config, evaluation, features, gate, keyed, labels, match_model, recon,
                       scoring, sources, tracking, triage)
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
    worked = {k: v.localCheckpoint() for k, v in ops.build(
        frames["break_truth"], frames["settlement_line"], as_of, run_id, world["spend_event"],
        sources.deposit_accounts(world["account"], as_of),
        ops.cloned_legs(frames["break_truth"], frames["generated_leg"]).localCheckpoint()).items()}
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


@pytest.mark.parametrize("days_back", [1, 25])
def test_incremental_settlement_gives_the_full_builds_new_rows(spark, jobs, world, run_full, days_back):
    """Phase 4c: from the lookback window only, the rows dated after since are the full build's
    (25 days back puts chargebacks and their recovery lines across the window's start)."""
    stl = jobs[1]
    frames, _, _ = run_full
    since = AS_OF - timedelta(days=days_back)
    inc = stl.build(spark, world, AS_OF, f"t-{AS_OF}", frames["card_account"], frames["onus_vpa_account"],
                    frames["generated_leg"], since=since)
    full = {**frames, "generated_leg": frames["generated_leg"].where(
        F.col("leg_type").isin(*recon.SETTLEMENT_LEG_TYPES))}

    def rows(df, col):
        cols = sorted(c for c in df.columns if c != "run_id")
        return sorted(map(tuple, df.where(F.col(col) > F.lit(since)).select(*cols).collect()), key=str)

    assert set(inc) == set(stl.WINDOW)
    for t, col in stl.WINDOW.items():
        assert inc[t].where(F.col(col) <= F.lit(since)).count() == 0, t
        assert rows(inc[t], col) == rows(full[t], col), t
    assert rows(inc["settlement_line"], "settle_date"), "no new lines: the test proves nothing"
    if days_back == 25:
        assert inc["generated_leg"].where(F.col("leg_type").startswith("CHARGEBACK")).count()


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
    resolve = recon.OPS_RESOLVE_LEGS
    ops_lines = lines.where("event_type LIKE 'OPS_%' AND line_no = 1")
    assert ops_lines.where(~F.col("event_type").isin(*resolve) & ~F.col("gl_code").isin(*recon.CLEARING)).count() == 0
    # an R28 resolution clears 2900 on its first line
    assert ops_lines.where(F.col("event_type").isin(*resolve) & (F.col("gl_code") != "2900")).count() == 0
    # an aged item moves to 2900 with its item-level reference; break_queue holds it as SUSPENSE
    aged = ops.where("action_type = 'AGED_TRANSFER'")
    assert aged.where("datediff(action_date, opened_on) < 30").count() == 0
    bq = frames["break_queue"].where("status = 'SUSPENSE'")
    assert bq.count() and bq.where("transferred_on IS NULL OR suspense_amount IS NULL").count() == 0
    # R28: aged suspense is resolved through the posting rules (CR 2900), or escalated with a date
    res = ops.where(F.col("action_type").isin(*recon.OPS_RESOLVE))
    assert res.count() and res.where("leg_id IS NULL").count() == 0
    res_lines = lines.where(F.col("event_type").isin(*recon.OPS_RESOLVE_LEGS))
    assert res_lines.where("gl_code = '2900'").count() == res.count()
    assert ops.where("action_type = 'ESCALATE' AND leg_id IS NOT NULL").count() == 0
    # R33: a missing-in-ledger posting reaches the customer with the event's original value date
    post = legs.where(F.col("leg_type").isin("OPS_CUSTOMER_POSTING", "OPS_CARD_POSTING"))
    assert post.where("effective_date IS NULL OR effective_date > value_date").count() == 0
    assert post.where("account_id IS NULL AND card_account_id IS NULL").count() == 0
    booked_post = lines.where(F.col("event_type").isin("OPS_CUSTOMER_POSTING", "OPS_CARD_POSTING")
                              & (F.col("line_no") == 2))
    assert booked_post.count() and booked_post.where("value_date > posting_date").count() == 0
    # every item in 2900 has at most one resolution day (the suspense DQ check groups by ext_ref)
    day = res.join(legs.select("leg_id", "ext_ref"), "leg_id").groupBy("ext_ref").agg(
        F.countDistinct("action_date").alias("n"))
    assert day.where("n > 1").count() == 0
    assert bq.where("escalated_on IS NOT NULL AND escalated_on > as_of").count() == 0
    assert two_roles(ops) == []


SINGLE_ROLE = ("WRITE_OFF", "CHARGEBACK_REQUEST", "RETRIEVAL_REQUEST", recon.OPS_TRANSFER, recon.OPS_TRANSFER_BACK,
               "CLAIM_RAISED", recon.OPS_ESCALATE, *recon.OPS_RESOLVE)


def two_roles(ops) -> list[str]:
    """R42: the items and lines that a single-sided action (a write-off, a request, a move to or out
    of 2900, its resolution) names and another team unit also acts on. A rejected candidate is no
    role; two confirmations of one line are the team's deliberate errors (ops.error_rate)."""
    x = ops.where("action_type <> 'REJECT_CANDIDATE'")
    item = F.concat_ws("#", "journal_id", F.col("line_no").cast("string"))
    m = (x.where("journal_id IS NOT NULL").select(item.alias("m"), "action_group_id", "action_type")
         .unionByName(x.where("stl_line_id IS NOT NULL").select(F.col("stl_line_id").alias("m"), "action_group_id",
                                                                "action_type")))
    per = m.groupBy("m").agg(F.countDistinct("action_group_id").alias("units"),
                             F.max(F.col("action_type").isin(*SINGLE_ROLE).cast("int")).alias("single"))
    return sorted(r["m"] for r in per.where("units > 1 AND single = 1").collect())


def test_evaluation_report(run_full):
    frames, lines, _ = run_full
    f = {"truth": frames["break_truth"], "journal_line": lines, "settlement_line": frames["settlement_line"],
         "recon_match": frames["recon_match"], "recon_match_exact": frames["recon_match_exact"],
         "break_queue": frames["break_queue"],
         "match_candidate": frames["match_candidate"], "ops_resolution": frames["ops_resolution"]}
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


# Phase 5: the match model (R23-R29)

def _model_inputs(frames, lines):
    return lines, frames["settlement_line"], frames["recon_match_exact"].unionByName(
        frames["recon_match"].drop("as_of")), frames["ops_resolution"]


def _cols(df):
    return df.select("pair_id", "break_side", "item_id", "l_id", "stl_line_id", "score_date", *features.FEATURES)


def test_point_in_time(run_full):
    """R23: a break scored on day D gets the same candidates and features whether the data dated
    after D is there, altered, or gone: no feature reads settlement, ledger or team rows (or rule
    matches) dated after the scoring date."""
    frames, lines, _ = run_full
    jl, sl, rm, ops = _model_inputs(frames, lines)
    full = _cols(features.build(jl, sl, rm, ops, AS_OF)[0]).cache()
    days = (full.where((F.col("score_date") > F.lit(START + timedelta(days=45))) & (F.col("score_date") < F.lit(EARLIER)))
            .groupBy("score_date").count().orderBy(F.col("count").desc(), "score_date").limit(2).collect())
    assert days, "no breaks to score"
    for d in [r[0] for r in days]:
        after = lambda col: F.col(col) > F.lit(d)  # noqa: E731
        # altered: every row dated after D changes its amount, reference, dates and ids
        sl_x = sl.withColumn("amount", F.when(after("settle_date"), F.col("amount") * 3 + 7).otherwise(F.col("amount")))
        sl_x = sl_x.withColumn("ext_ref", F.when(after("settle_date"), F.reverse("ext_ref")).otherwise(F.col("ext_ref")))
        sl_x = sl_x.withColumn("txn_date", F.when(after("settle_date"), F.date_sub("txn_date", 2)).otherwise(F.col("txn_date")))
        jl_x = jl.withColumn("ext_ref", F.when(after("posting_date"), F.lit("X")).otherwise(F.col("ext_ref")))
        ops_x = (ops.withColumn("journal_id", F.when(after("action_date"), F.concat(F.lit("X"), "journal_id"))
                                .otherwise(F.col("journal_id")))
                 .withColumn("stl_line_id", F.when(after("action_date"), F.lit(None)).otherwise(F.col("stl_line_id"))))
        rm_x = rm.withColumn("stl_line_id", F.when(after("matched_on"), F.lit(None)).otherwise(F.col("stl_line_id")))
        altered = _cols(features.build(jl_x, sl_x, rm_x, ops_x, AS_OF)[0])
        # gone: the data as it stood on D
        gone = _cols(features.build(jl.where(~after("posting_date")), sl.where(~after("settle_date")),
                                    rm.where(~after("matched_on")), ops.where(~after("action_date")), d)[0])
        base = full.where(F.col("score_date") == F.lit(d))
        n = base.count()
        assert n > 0
        for name, other in (("altered", altered), ("gone", gone)):
            o = other.where(F.col("score_date") == F.lit(d))
            assert base.exceptAll(o).count() == 0 and o.exceptAll(base).count() == 0, (d, name)
        # the alteration is real: later breaks do see it
        later = full.where(F.col("score_date") > F.lit(d) + timedelta(days=3))
        assert later.exceptAll(altered.where(F.col("score_date") > F.lit(d) + timedelta(days=3))).count() > 0


def _old_pool(x, as_of):
    """features.pool before 2026-12-07: one row per item and open day."""
    h = int(config.settings()["model"]["pool_horizon_days"])
    end = F.least(F.coalesce(F.date_sub("closed_on", 1), F.lit(features.FAR)), F.coalesce("taken_on", F.lit(features.FAR)),
                  F.date_add("txn_date", h), F.lit(as_of))
    return x.withColumn("_end", end).where(F.col("_end") >= F.col("avail")).withColumn(
        "score_date", F.explode(F.sequence("avail", "_end"))).drop("_end")


def _old_blocked(brk, pl):
    """features._blocked before 2026-12-07: joins on the pool row's day."""
    window = int(config.settings()["recon"]["candidate_window_days"])
    b = brk.select("score_date", *[F.col(c).alias(f"b_{c}") for c in features.COLS])
    o = pl.select(F.col("score_date").alias("_d"), *[F.col(c).alias(f"o_{c}") for c in features.COLS])
    day = (F.col("score_date") == F.col("_d")) & (F.col("b_gl_code") == F.col("o_gl_code"))
    by_amount = (b.withColumn("_jb", F.explode(F.sequence(F.col("b_bkt") - 1, F.col("b_bkt") + 1)))
                 .join(o, day & (F.col("b_sign") == F.col("o_sign")) & (F.col("_jb") == F.col("o_bkt")))
                 .where(F.abs(F.datediff("o_txn_date", "b_txn_date")) <= window).drop("_jb"))
    by_ref = b.join(o, day & (F.col("b_ref_norm") == F.col("o_ref_norm")) & (F.col("b_ref_norm") != ""))
    by_batch = b.join(o, day & (F.col("b_sign") == F.col("o_sign")) & (F.col("b_batch") == F.col("o_batch"))
                      & (F.col("b_counterparty") == F.col("o_counterparty")))
    cols = by_ref.columns
    return (by_amount.select(*cols).unionByName(by_ref.select(*cols)).unionByName(by_batch.select(*cols))
            .dropDuplicates(["b_id", "o_id", "score_date"]).drop("_d"))


def test_candidates_equal_the_day_by_day_pool(run_full, monkeypatch):
    """The pool as open spans (the break's day tested in the join) gives exactly the candidates and
    features of the pool exploded to one row per item and open day (OOM / disk on the cluster book)."""
    frames, lines, _ = run_full
    jl, sl, rm, ops = _model_inputs(frames, lines)
    new = _cols(features.build(jl, sl, rm, ops, AS_OF)[0]).cache()
    with monkeypatch.context() as m:
        m.setattr(features, "pool", _old_pool)
        m.setattr(features, "_blocked", _old_blocked)
        old = _cols(features.build(jl, sl, rm, ops, AS_OF)[0]).cache()
    n = old.count()
    assert n > 100 and new.count() == n
    assert old.exceptAll(new).count() == 0 and new.exceptAll(old).count() == 0


@pytest.fixture(scope="module")
def model_run(run_full):
    frames, lines, _ = run_full
    jl, sl, rm, ops = _model_inputs(frames, lines)
    cands, brk = features.build(jl, sl, rm, ops, AS_OF)
    pdf = labels.attach(cands, ops).toPandas()
    return pdf, brk.toPandas()


def test_labels_come_from_the_team_only(model_run, run_full):
    pdf, _ = model_run
    frames, _, _ = run_full
    assert set(pdf["label"].dropna().unique()) <= {0, 1} and (pdf["label"] == 1).sum() > 0
    conf = frames["ops_resolution"].where("action_type = 'CONFIRM_MATCH' AND journal_id IS NOT NULL").select(
        F.concat_ws("#", "journal_id", F.col("line_no").cast("string")).alias("l_id"), "stl_line_id").toPandas()
    pos = set(zip(pdf.loc[pdf["label"] == 1, "l_id"], pdf.loc[pdf["label"] == 1, "stl_line_id"]))
    assert pos <= set(zip(conf["l_id"], conf["stl_line_id"]))
    # a candidate of an item the team matched elsewhere is a negative
    conf_l = set(conf["l_id"])
    other = pdf[pdf["l_id"].isin(conf_l) & ~pd_pairs(pdf).isin(set(zip(conf["l_id"], conf["stl_line_id"])))]
    assert (other["label"] == 0).all()


def pd_pairs(df):
    import pandas as pd
    return pd.Series(list(zip(df["l_id"], df["stl_line_id"])), index=df.index)


def test_model_gate_and_scorer(spark, world, run_full, model_run, tmp_path):
    """The model trains on the team's labels, the gate scores it against the truth in spend.gate's
    form, score_breaks' logic and the three scorer actions answer on the world (R24-R26, R29)."""
    import pickle

    import numpy as np
    pdf, brk = model_run
    frames, lines, _ = run_full
    pdf["score_date"] = pdf["score_date"].astype("datetime64[ns]").dt.date
    brk["score_date"] = brk["score_date"].astype("datetime64[ns]").dt.date
    clf = match_model.train(pdf)
    pdf["score"] = match_model.score(clf, pdf)
    lab = pdf[pdf["label"].notna()]
    thr = min(match_model.threshold(lab["score"].to_numpy(), lab["label"].to_numpy(), 0.995), 0.5)
    dec = match_model.decide_bands(pdf, pdf["score"].to_numpy(), thr, thr / 10)
    assert len(dec) and dec["l_id"].is_unique and dec["stl_line_id"].is_unique
    assert set(dec["band"]) <= {"AUTO_MATCH", "SUGGEST"}
    tb = brk[brk["open_at_triage"].astype("boolean").fillna(False).astype(bool)].copy()
    tb["triage_action"] = triage.classify_frame(tb, pdf.groupby(["break_side", "item_id"])["score"].max()).to_numpy()
    assert set(tb["triage_action"]) <= set(triage.ACTIONS)

    f = {"truth": frames["break_truth"], "journal_line": lines, "settlement_line": frames["settlement_line"],
         "recon_match": frames["recon_match"], "recon_match_exact": frames["recon_match_exact"],
         "break_queue": frames["break_queue"], "match_candidate": frames["match_candidate"],
         "ops_resolution": frames["ops_resolution"]}
    import unittest.mock as mock
    with mock.patch.object(evaluation, "frames", lambda spark_, as_of: f):
        k = evaluation.model_kpis(spark, AS_OF, (START, AS_OF), dec, pdf, brk, tb)
    assert k["model_matches"] == (dec["band"] == "AUTO_MATCH").sum() and 0 <= k["model_precision"] <= 1
    assert k["bands"]["SUGGEST"]["matches"] == (dec["band"] == "SUGGEST").sum()
    assert k["model_precision_wilson_lb"] <= k["model_precision"]
    assert k["manual_confirmations"] > 0 and k["triage_macro_f1"] is not None
    assert set(k["recall_by_break_type"]) and 0 <= k["candidate_coverage"] <= 1
    k.update(test_positives=int((pdf["label"] == 1).sum()), feature_hash=features.feature_hash(),
             auto_threshold=thr, suggest_threshold=thr / 10, min_auto_matches_for_lb=765)
    passed, lines_ = gate.evaluate(k, config.settings()["gate"], features.feature_hash())
    assert all(x.startswith(("PASS ", "FAIL ", "INFO ")) for x in lines_) and isinstance(passed, bool)

    # the scorer on the world (a bundle stands in for the registry)
    bundle = tmp_path / "model.pkl"
    with open(bundle, "wb") as fh:
        pickle.dump({"model": clf, "auto_threshold": thr, "suggest_threshold": thr / 10,
                     "feature_hash": features.feature_hash()}, fh)
    jl, sl, rm, ops = _model_inputs(frames, lines)
    tables = {**frames, "journal_line": lines, "rule_matches": rm, "spend_event": world["spend_event"]}
    ctx = scoring.load_context(spark, AS_OF, bundle)
    ctx.frames = tables
    clean = {f_: 0 for f_ in features.FEATURES} | {"same_ref_norm": 1, "ref_jaro_winkler": 1.0, "r3_suggested": 1,
                                                   "candidate_rank": 1, "n_candidates": 1}
    r = scoring.score({"action": "match", "pair": clean}, ctx)
    assert {"score", "threshold", "decision"} <= set(r) and r["decision"] in ("MATCH", "NO_MATCH")
    r = scoring.score({"action": "match", "pair": {**clean, "amount_diff": 12.5}}, ctx)
    if r["decision"] == "MATCH_WITH_EXCEPTION":
        assert r["proposed_gl"] == "5200" and r["proposed_amount"] == 12.5
    item = frames["break_queue"].where("status = 'BREAK'").orderBy(F.col("age_days").desc(), "item_id").first()
    r = scoring.score({"action": "match", "item_id": item["item_id"], "item_side": item["item_side"], "k": 3}, ctx)
    assert "error" not in r and len(r["candidates"]) <= 3
    assert all(c["decision"] in ("MATCH", "NO_MATCH", "MATCH_WITH_EXCEPTION", "REVIEW_RANKED")
               for c in r["candidates"])
    # R34: a review-ranked candidate carries no one-click adjustment
    assert all("proposed_gl" not in c for c in r["candidates"] if c["decision"] == "REVIEW_RANKED")
    r = scoring.score({"action": "classify_break", "item_id": item["item_id"], "item_side": item["item_side"]}, ctx)
    assert r["triage_action"] in triage.ACTIONS and r["suggested_action"]
    acct = lines.where("account_id IS NOT NULL AND event_type LIKE 'OPS_%'").orderBy("posting_date", "account_id").first() \
        or lines.where("account_id IS NOT NULL").orderBy("posting_date", "account_id").first()
    r = scoring.score({"action": "explain_balance", "account_id": acct["account_id"],
                       "date": str(acct["posting_date"])}, ctx)
    assert r["ties"] and len(r["journal_lines"]) + len(r["ops_adjustments"]) > 0
    assert np.isclose(r["opening_balance"] + r["movement_cr_minus_dr"], r["closing_balance"], atol=0.01)
    assert "error" in scoring.score({"action": "nope"}, ctx)


def _close(a, b, path="") -> list[str]:
    """Where two KPI trees differ (floats to 1e-9, lists of records in any order)."""
    import math
    if isinstance(a, dict) and isinstance(b, dict):
        out = [f"{path}: keys {sorted(map(str, set(a) ^ set(b)))}"] if set(a) != set(b) else []
        return out + [x for k in set(a) & set(b) for x in _close(a[k], b[k], f"{path}.{k}")]
    if isinstance(a, list) and isinstance(b, list):
        if len(a) != len(b):
            return [f"{path}: {len(a)} != {len(b)} items"]
        key = lambda x: str(sorted(x.items())) if isinstance(x, dict) else str(x)  # noqa: E731
        return [x for i, (u, v) in enumerate(zip(sorted(a, key=key), sorted(b, key=key)))
                for x in _close(u, v, f"{path}[{i}]")]
    if isinstance(a, (int, float)) and isinstance(b, (int, float)) and not isinstance(a, bool):
        return [] if math.isclose(float(a), float(b), rel_tol=1e-9, abs_tol=1e-12) else [f"{path}: {a} != {b}"]
    return [] if a == b else [f"{path}: {a!r} != {b!r}"]


SERVED_ONLY = {"runtime", "amount_diff", "amount_diff_pct", "amount_mismatch", "model_version"}


def _served(a, ref):
    """a without the fields only the served scorer gives (the runtime block, the amount fields in every band,
    a pair answer's model version) where ref lacks them, so it compares with the Spark scorer's answer."""
    if isinstance(a, dict) and isinstance(ref, dict):
        return {k: _served(v, ref.get(k)) for k, v in a.items() if k in ref or k not in SERVED_ONLY}
    if isinstance(a, list) and isinstance(ref, list) and len(a) == len(ref):
        key = lambda x: str(x.get("pair_id") or x.get("l_id") or "") + str(x.get("stl_line_id") or "")  # noqa: E731
        return [_served(u, v) for u, v in zip(sorted(a, key=key), sorted(ref, key=key))] \
            if all(isinstance(x, dict) for x in a + ref) else a
    return a


def _same(a, ref) -> list[str]:
    return _close(_served(a, ref), ref)


@pytest.fixture(scope="module")
def train_set(spark, run_full):
    """build_training_set's two tables on the world, read back as the CAI jobs read them."""
    from subledger import gold_reader, training_set
    frames, lines, _ = run_full
    jl, sl, rm, ops = _model_inputs(frames, lines)
    rows, s = training_set.training(jl, sl, rm, ops, AS_OF)
    sc = training_set.scoring(jl, sl, rm, ops, frames["break_queue"], AS_OF)
    tables = {"match_training_labelled": training_set.conformed(spark, rows, "match_training_labelled", AS_OF,
                                                                "t-set").cache(),
              "match_scoring_set": training_set.conformed(spark, sc, "match_scoring_set", AS_OF, "t-set").cache(),
              "break_truth": frames["break_truth"], "journal_line": lines,
              "settlement_line": frames["settlement_line"], "recon_match": frames["recon_match"],
              "recon_match_exact": frames["recon_match_exact"], "ops_resolution": frames["ops_resolution"]}
    g = gold_reader.SparkGold(spark, tables)
    where = f"t.as_of = DATE'{AS_OF}'"
    return {"split": s, "g": g, "pairs": g.read("match_training_labelled", f"{where} AND row_kind = 'PAIR'"),
            "breaks": g.read("match_training_labelled", f"{where} AND row_kind = 'BREAK'"),
            "scoring": g.read("match_scoring_set", where)}


def _old_pairs(model_run):
    pdf, brk = model_run
    pdf, brk = pdf.copy(), brk.copy()
    pdf["score_date"] = pdf["score_date"].astype("datetime64[ns]").dt.date
    brk["score_date"] = brk["score_date"].astype("datetime64[ns]").dt.date
    return pdf.drop(columns=[c for c in ("score",) if c in pdf]), brk


def test_training_set_equals_the_old_path(train_set, model_run, run_full):
    """R44: build_training_set's rows are feature_engineering's pairs (features.build + labels.attach):
    the labelled pairs of the train window, every pair of validate and test, the same features,
    labels and split; its BREAK rows are the test window's breaks; both sides' raw references."""
    import numpy as np
    old, brk = _old_pairs(model_run)
    s = train_set["split"]
    assert s == match_model.split(old)
    w = np.where(old["score_date"] <= s["train_end"], "train",
                 np.where(old["score_date"] <= s["val_end"], "validate", "test"))
    old = old.assign(split_window=w)
    old = old[(old["split_window"] != "train") | old["label"].notna()]
    new = train_set["pairs"]
    assert new["pair_id"].is_unique and set(new["pair_id"]) == set(old["pair_id"])
    assert (new["split_window"] == "train").sum() == old["label"].notna()[old["split_window"] == "train"].sum() > 0
    m = old.merge(new, on="pair_id", suffixes=("_old", ""))
    assert len(m) == len(old)
    for c in [*features.FEATURES, "label", "l_amount", "s_amount"]:
        a, b = m[f"{c}_old"].astype(float).to_numpy(), m[c].astype(float).to_numpy()
        assert np.allclose(a, b, equal_nan=True), c
    for c in ("break_side", "item_id", "l_id", "stl_line_id", "gl_code", "score_date", "split_window"):
        assert (m[f"{c}_old"].astype(str) == m[c].astype(str)).all(), c
    assert (pd_dates(m["ops_date_old"]).astype(str) == pd_dates(m["ops_date"]).astype(str)).all()
    frames, lines, _ = run_full
    refs = lines.select(F.concat_ws("#", "journal_id", F.col("line_no").cast("string")).alias("l_id"),
                        "ext_ref").toPandas().set_index("l_id")["ext_ref"]
    assert (m["l_ext_ref"] == m["l_id"].map(refs)).all() and m["s_ext_ref"].notna().all()
    tb = brk[brk["score_date"] > s["val_end"]]
    nb = train_set["breaks"]
    assert set(zip(nb["break_side"], nb["item_id"])) == set(zip(tb["break_side"], tb["item_id"])) and len(nb) == len(tb)
    mb = tb.merge(nb, on=["break_side", "item_id"], suffixes=("_old", ""))
    for c in ("amount", "record_type", "has_twin", "open_at_triage", "gl_code"):
        a, b = mb[f"{c}_old"].astype(object), mb[c].astype(object)
        assert all((x == y) or (pd_isna(x) and pd_isna(y)) for x, y in zip(a, b)), c


def _row_hashes(spark, rows):
    """One sha per match_training_set row over every column but as_of and run_id."""
    from subledger import schema, training_set
    cols = [c for c, _ in schema.TABLES["match_training_set"] if c not in ("as_of", "run_id")]
    conf = training_set.conformed(spark, rows, "match_training_set", AS_OF, "t")
    return conf.select("row_id", F.sha2(F.concat_ws("|", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>"))
                                                          for c in cols]), 256).alias("h"))


def test_chunked_backfill_plus_nights_equals_the_one_shot(spark, run_full):
    """R45: match_training_set built month by month on an earlier book, then night by night (each
    night on the book as it stood that night), has the one-shot build's rows, hash for hash."""
    from subledger import training_set
    frames, lines, _ = run_full
    jl, sl, rm, ops = _model_inputs(frames, lines)
    first = training_set.lookback_start(AS_OF)
    one = _row_hashes(spark, training_set.pit(jl, sl, rm, ops, AS_OF, first, AS_OF)).cache()

    def upto(d):
        return (jl.where(F.col("posting_date") <= F.lit(d)), sl.where(F.col("settle_date") <= F.lit(d)),
                rm.where(F.col("matched_on") <= F.lit(d)), ops.where(F.col("action_date") <= F.lit(d)))

    base = AS_OF - timedelta(days=3)
    months = training_set.months(training_set.lookback_start(base), base)
    assert len(months) >= 5 and months[-1] == base.strftime("%Y-%m")
    parts = [training_set.pit(*upto(base), base, *training_set.month_span(m, base)) for m in months]
    nights = [base + timedelta(days=i) for i in (1, 2, 3)]
    parts += [training_set.pit(*upto(d), d, d, d) for d in nights]
    chunked = parts[0]
    for p in parts[1:]:
        chunked = chunked.unionByName(p)
    assert chunked.where(F.col("break_month") != F.date_format("score_date", "yyyy-MM")).count() == 0
    two = _row_hashes(spark, chunked).cache()
    n = one.count()
    assert n > 100 and two.count() == n and two.select("row_id").distinct().count() == n
    assert one.exceptAll(two).count() == 0 and two.exceptAll(one).count() == 0


def test_lookback_bounds_the_training_history(spark, run_full, monkeypatch):
    """R45: training.lookback_months keeps the breaks scored from the first day of the month that
    many months before as_of's month; the split is taken on those alone."""
    from subledger import training_set
    assert training_set.lookback_start(date(2026, 12, 5)) == date(2026, 6, 1)
    assert training_set.months(date(2026, 6, 1), date(2026, 12, 5))[::6] == ["2026-06", "2026-12"]
    assert training_set.month_span("2026-12", date(2026, 12, 5)) == (date(2026, 12, 1), date(2026, 12, 5))
    assert training_set.month_span("2026-02", date(2026, 12, 5)) == (date(2026, 2, 1), date(2026, 2, 28))
    frames, lines, _ = run_full
    jl, sl, rm, ops = _model_inputs(frames, lines)
    monkeypatch.setitem(config.settings()["training"], "lookback_months", 2)
    rows, s = training_set.training(jl, sl, rm, ops, AS_OF)
    first = date(2025, 6, 1)
    got = rows.groupBy("row_kind").agg(F.min("score_date").alias("d"), F.count("*").alias("n")).collect()
    assert {r["row_kind"] for r in got} == {"PAIR", "BREAK"} and all(r["d"] >= first for r in got)
    assert s["train_end"] >= first
    full = features.build(jl, sl, rm, ops, AS_OF)[0].where(F.col("score_date") >= F.lit(first))
    kept = rows.where("row_kind = 'PAIR' AND split_window != 'train'").select("pair_id")
    assert kept.exceptAll(full.select("pair_id")).count() == 0 and kept.count() > 0


def pd_dates(s):
    import pandas as pd
    return pd.to_datetime(s).dt.date.astype(object).where(s.notna(), None)


def pd_isna(x):
    import pandas as pd
    return x is None or x is pd.NA or (isinstance(x, float) and x != x) or pd.isna(x)


def test_pandas_gate_equals_the_spark_gate(spark, train_set, run_full):
    """R44: evaluation_pd (truth through the SQL Impala runs, KPIs in pandas) gives evaluation's
    labels, operating point and test-window KPIs on the same pairs and decisions."""
    import unittest.mock as mock

    from subledger import evaluation_pd
    from tests.conftest import _load as load
    ev = load(ROOT / "cai" / "subledger" / "jobs" / "evaluate_models.py")
    frames, lines, _ = run_full
    g, pairs, s = train_set["g"], train_set["pairs"], train_set["split"]
    clf = match_model.train(pairs[pairs["split_window"] == "train"])
    pairs = pairs.assign(score=match_model.score(clf, pairs))
    val = pairs[pairs["split_window"] == "validate"].reset_index(drop=True)
    test = pairs[pairs["split_window"] == "test"].reset_index(drop=True)
    breaks = train_set["breaks"]
    tri = ev.triaged(breaks, test)
    window = (s["val_end"] + timedelta(days=1), AS_OF)
    f = {"truth": frames["break_truth"].where(F.col("known_on") <= F.lit(AS_OF)), "journal_line": lines,
         "settlement_line": frames["settlement_line"], "recon_match": frames["recon_match"],
         "recon_match_exact": frames["recon_match_exact"].where(F.col("matched_on") <= F.lit(AS_OF)),
         "break_queue": frames["break_queue"], "match_candidate": frames["match_candidate"],
         "ops_resolution": frames["ops_resolution"]}
    labels_ = evaluation.TruthLabels(spark, AS_OF, f)
    tl = evaluation_pd.Truth(evaluation_pd.truth(g, AS_OF))
    assert (labels_.label_pandas(val) == tl.label(val)).all() and tl.label(val).any()
    op_spark = evaluation.operating_point(val, labels_.label_pandas(val))
    op_pd = evaluation_pd.operating_point(val, tl.label(val))
    assert not _close(op_pd, op_spark)
    lab = val[val["label"].notna()]
    thr = min(match_model.threshold(lab["score"].to_numpy(), lab["label"].to_numpy(), 0.995), 0.5)
    sc = test["score"].to_numpy()
    dec = pd_concat([match_model.decide_bands(test, sc, thr, thr / 10),
                     match_model.decide(test, sc, thr / 2).assign(band="PHASE5")])
    assert set(dec["band"]) >= {"AUTO_MATCH", "PHASE5"}
    with mock.patch.object(evaluation, "frames", lambda spark_, as_of: f):
        k_spark = evaluation.model_kpis(spark, AS_OF, window, dec, test, breaks, tri, labels_)
    k_pd = evaluation_pd.model_kpis(AS_OF, window, dec, test, breaks, tri, tl,
                                    evaluation_pd.rules_counts(g, AS_OF, *window),
                                    evaluation_pd.confirmations(g, AS_OF, *window))
    assert k_pd["model_matches"] > 0 and k_pd["rules_matches"] > 0 and k_pd["manual_confirmations"] > 0
    assert k_pd["triage_macro_f1"] is not None
    assert not _close(k_pd, k_spark)


def pd_concat(parts):
    import pandas as pd
    return pd.concat(parts, ignore_index=True)


def test_score_is_deterministic(spark, world, run_full, model_run, train_set, tmp_path):
    """R32: score_breaks' output for an as_of depends only on that as_of's inputs: score, rescore,
    compare row for row; it never writes reconcile_rules' tables. R44: the scoring set's pairs are
    scoring.candidates_for's on the as_of queue, with the same features."""
    import pickle

    import numpy as np
    old, _ = _old_pairs(model_run)
    frames, lines, _ = run_full
    clf = match_model.train(old)
    bundle = tmp_path / "model.pkl"
    with open(bundle, "wb") as fh:
        pickle.dump({"model": clf, "auto_threshold": 0.9, "suggest_threshold": 0.3,
                     "feature_hash": features.feature_hash()}, fh)
    rows = train_set["scoring"]
    job = _load(ROOT / "cai" / "subledger" / "jobs" / "score_breaks.py")
    champ = job.load_champion(bundle)
    first, c1 = job.build(rows, champ, AS_OF, "t-score-1")
    again, c2 = job.build(rows.sample(frac=1, random_state=3), champ, AS_OF, "t-score-2")
    assert set(first) == {"model_match", "break_triage"} and c1 == c2
    for t in first:
        key = [c for c in first[t].columns if c != "run_id"]
        a = first[t][key].sort_values(key[:3]).reset_index(drop=True)
        b = again[t][key].sort_values(key[:3]).reset_index(drop=True)
        assert len(a) and a.equals(b), t
    mm = first["model_match"]
    assert mm["match_id"].is_unique
    assert set(mm["status"]) <= {"MATCHED", "APPROVAL", "REVIEW_RANKED"}
    # R34: SUGGEST is not released: review only, no proposed adjustment
    assert not len(mm[(mm["band"] == "SUGGEST") & (mm["status"] != "REVIEW_RANKED")])
    assert mm.loc[mm["status"].isin(["MATCHED", "REVIEW_RANKED"]), "proposed_gl"].isna().all()
    tri = first["break_triage"]
    after = int(config.settings()["triage"]["after_days"])
    bq = frames["break_queue"].where("status = 'BREAK'")
    assert (tri["age_days"] >= after).all() and len(tri) == bq.where(F.col("age_days") >= after).count()

    # the scoring set's candidates are the old scorer's, feature for feature
    _, _, rm, _ = _model_inputs(frames, lines)
    ctx = scoring.load_context(spark, AS_OF, bundle)
    ctx.frames = {**frames, "journal_line": lines, "rule_matches": rm, "spend_event": world["spend_event"]}
    ref = scoring.candidates_for(ctx, bq.select("item_id", "item_side").toPandas())
    new = rows[rows["row_kind"] == "PAIR"]
    assert set(ref["pair_id"]) == set(new["pair_id"]) and len(ref) == len(new) > 0
    m = ref.merge(new, on="pair_id", suffixes=("_old", ""))
    for c in features.FEATURES:
        assert np.allclose(m[f"{c}_old"].astype(float), m[c].astype(float), equal_nan=True), c

    # the job writes both partitions back through the reader
    from subledger import gold_reader
    g = gold_reader.SparkGold(train_set["g"].spark, dict(train_set["g"].frames))
    out = job.run(g, AS_OF, "t-score-3", bundle)
    assert out["scored"] and g.frames["model_match"].count() == len(mm)
    assert g.frames["break_triage"].count() == len(tri)


def test_gold_scorer_answers_as_the_spark_scorer(spark, world, run_full, model_run, train_set, tmp_path,
                                                 monkeypatch):
    """Phase 5b: subledger-scorer's pandas scorer on gold (subledger/scorer.py, what CAI serves) gives
    the Spark scorer's answers for the as_of's breaks, triage and balances; a champion that is not the
    registered version's run, or was trained on other features, does not load."""
    import pickle

    from subledger import gold_reader, scorer
    old, _ = _old_pairs(model_run)
    frames, lines, _ = run_full
    clf = match_model.train(old)
    champ = {"version": 3, "run_id": "r-local", "threshold": 0.9, "suggest_threshold": 0.3,
             "feature_hash": features.feature_hash()}
    bundle = tmp_path / "model.pkl"
    with open(bundle, "wb") as fh:
        pickle.dump({"model": clf, "auto_threshold": 0.9, "suggest_threshold": 0.3,
                     "feature_hash": features.feature_hash()}, fh)
    _, _, rm, _ = _model_inputs(frames, lines)
    ref = scoring.load_context(spark, AS_OF, bundle)
    ref.frames = {**frames, "journal_line": lines, "rule_matches": rm, "spend_event": world["spend_event"]}
    ref.version = champ["version"]
    pin = spark.createDataFrame(
        [("t-run", AS_OF, "src_spend_event", 1, datetime(2025, 9, 1), 0, datetime(2025, 9, 1), "2")],
        "run_id string, as_of date, source_table string, snapshot_id bigint, snapshot_ts timestamp, "
        "row_count bigint, pinned_at timestamp, generator_version string")
    g = gold_reader.SparkGold(spark, {
        "match_scoring_set": train_set["g"].frames["match_scoring_set"], "break_queue": frames["break_queue"],
        "account_balance_daily": frames["account_balance_daily"], "journal_line": lines,
        "generated_leg": frames["generated_leg"], "source_snapshot": pin, "src_spend_event": world["spend_event"]})
    monkeypatch.delenv("SUBL_SCORER_LOCAL_RUN_ID", raising=False)
    ctx = scorer.load(g, champion=(clf, champ))
    assert ctx.as_of == AS_OF and ctx.version == 3 and ctx.local_run_id == "r-local"

    clean = {f_: 0 for f_ in features.FEATURES} | {"same_ref_norm": 1, "ref_jaro_winkler": 1.0, "r3_suggested": 1}
    for pair in (clean, {**clean, "amount_diff": 12.5}):
        assert _same(scorer.score({"action": "match", "pair": pair}, ctx),
                     scoring.score({"action": "match", "pair": pair}, ref)) == []
    after = int(config.settings()["triage"]["after_days"])
    brk = frames["break_queue"].where("status = 'BREAK'").orderBy("item_id").collect()
    aged = [r for r in brk if r["age_days"] >= after]
    young = [r for r in brk if r["age_days"] < after]
    assert len(aged) >= 3 and young
    tol = float(config.settings()["recon"]["amount_tolerance"])
    for r in brk[:15] + aged[:10]:
        req = {"action": "match", "item_id": r["item_id"], "item_side": r["item_side"], "k": 3}
        got = scorer.score(req, ctx)
        assert _same(got, scoring.score(req, ref)) == [], r["item_id"]
        for c in got["candidates"]:      # every band, NO_MATCH included
            assert c["amount_mismatch"] is (abs(c["amount_diff"]) > tol) and c["amount_diff_pct"] is not None
        top = got["candidates"][0] if got["candidates"] else {}
        assert (got["amount_diff"], got["amount_mismatch"]) == (top.get("amount_diff"), top.get("amount_mismatch"))
    for r in aged[:10]:
        req = {"action": "classify_break", "item_id": r["item_id"], "item_side": r["item_side"]}
        assert _same(scorer.score(req, ctx), scoring.score(req, ref)) == [], r["item_id"]
    r = scorer.score({"action": "classify_break", "item_id": young[0]["item_id"], "item_side": "LEDGER"}, ctx)
    assert f"at least {after} days old" in r["error"]
    accts = [lines.where("account_id IS NOT NULL AND event_type LIKE 'OPS_%'").orderBy("posting_date", "account_id")
             .first(), lines.where("account_id IS NOT NULL AND source_kind = 'spend_event'")
             .orderBy(F.col("posting_date").desc(), "account_id").first()]
    for a in [a for a in accts if a]:
        req = {"action": "explain_balance", "account_id": a["account_id"], "date": str(a["posting_date"])}
        got = scorer.score(req, ctx)
        assert got["ties"] and _same(got, scoring.score(req, ref)) == [], req
    assert any(x["source"] for x in got["journal_lines"])
    bad = scorer.score({"action": "nope"}, ctx)
    assert "error" in bad and bad["runtime"]["model_version"] == 3

    monkeypatch.setenv("SUBL_SCORER_LOCAL_RUN_ID", "r-registered")
    with pytest.raises(RuntimeError, match="not the registered version's run r-registered"):
        scorer.load(g, champion=(clf, champ))
    monkeypatch.delenv("SUBL_SCORER_LOCAL_RUN_ID")
    with pytest.raises(RuntimeError, match="feature_hash"):
        scorer.load(g, champion=(clf, {**champ, "feature_hash": "other"}))


def test_pandas_jobs_train_and_gate_on_the_training_set(train_set, tmp_path, monkeypatch):
    """R44: train_models and evaluate_models run on the training set alone (no Spark session in the
    jobs: the reader runs the SQL), write the bundle, the gate and a subl_model_run row."""
    import json

    from tests.conftest import _load as load
    monkeypatch.setattr(match_model, "model_dir", lambda as_of: tmp_path / str(as_of))
    monkeypatch.setitem(config.settings()["tracking"], "enabled", False)
    from subledger import gold_reader
    g = gold_reader.SparkGold(train_set["g"].spark, dict(train_set["g"].frames))
    tr = load(ROOT / "cai" / "subledger" / "jobs" / "train_models.py").run(g, None, "t-set")
    s = train_set["split"]
    assert tr["ok"] and tr["train_end"] == str(s["train_end"]) and tr["val_end"] == str(s["val_end"])
    assert set(tr["source_snapshots"]) == {"match_training_labelled"}
    out = load(ROOT / "cai" / "subledger" / "jobs" / "evaluate_models.py").run(g, AS_OF, None)
    assert out["ok"] and isinstance(out["gate_passed"], bool) and out["kpis"]["model_matches"] >= 0
    assert {"match_training_labelled", "break_truth", "journal_line", "settlement_line", "recon_match",
            "recon_match_exact", "ops_resolution"} <= set(out["source_snapshots"])
    run = g.frames["subl_model_run"].toPandas()
    assert len(run) == 1 and run["run_id"].iloc[0] == "t-set" and run["triggered_by"].iloc[0] == "local"
    assert json.loads(run["kpis_json"].iloc[0])["test_window"][1] == str(AS_OF)
    assert run[[f"train_{n.replace('-', '_')}" for n in tracking.LIBRARIES]].isna().all(axis=None)  # no tracking
    assert (tmp_path / str(AS_OF) / "gate.json").exists() and (tmp_path / str(AS_OF) / "triage.parquet").exists()


def test_sample_keeps_whole_customers(world):
    """R35: a keyed sample of customers keeps each kept customer's accounts, events, cards and ATM
    transactions whole, drops the rest, is the same every time, and 1.0 is the full book."""
    from subledger import keyed, spark_io
    assert spark_io.sample(world, 1.0) is world
    seed = int(config.settings()["generator"]["seed"])
    u = {r["cif"]: keyed.u(seed, "sample", r["cif"]) for r in world["customer"].collect()}
    frac = sorted(u.values())[1] + 1e-9                     # keeps exactly two of the four customers
    s = spark_io.sample(world, frac)
    kept = {r["cif"] for r in s["customer"].collect()}
    assert kept == {c for c, v in u.items() if v < frac} and len(kept) == 2
    assert {r["cif"] for r in s["account"].collect()} <= kept
    assert {r["cif"] for r in s["spend_event"].collect()} <= kept
    assert s["spend_event"].count() == world["spend_event"].where(F.col("cif").isin(*kept)).count()
    accts = {r["account_id"] for r in s["account"].collect()}
    assert {r["account_id"] for r in s["card_master"].collect()} <= accts
    atm_events = {r["event_id"] for r in s["spend_event"].where("source = 'ATM'").collect()}
    assert atm_events and {r["txn_id"] for r in s["atm_txn"].collect()} == atm_events
    assert s["atm_location"] is world["atm_location"]
    again = spark_io.sample(world, frac)
    assert again["spend_event"].exceptAll(s["spend_event"]).count() == 0


@pytest.mark.parametrize("job", ["train_models", "evaluate_models", "score_breaks"])
def test_cai_jobs_take_the_pinned_run_from_the_environment(job, monkeypatch):
    """A CAI job run takes no arguments: SUBL_AS_OF / SUBL_RUN_ID pin the run the chain reads."""
    mod = _load(ROOT / "cai" / "subledger" / "jobs" / f"{job}.py")
    monkeypatch.delenv("SUBL_AS_OF", raising=False)
    monkeypatch.delenv("SUBL_RUN_ID", raising=False)
    assert (mod.parse_args([]).as_of, mod.parse_args([]).run_id) == (None, None)
    monkeypatch.setenv("SUBL_AS_OF", "2026-12-04")
    monkeypatch.setenv("SUBL_RUN_ID", "subl-x")
    assert (mod.parse_args([]).as_of, mod.parse_args([]).run_id) == ("2026-12-04", "subl-x")
    assert mod.parse_args(["--as-of", "2026-12-01"]).as_of == "2026-12-01"
