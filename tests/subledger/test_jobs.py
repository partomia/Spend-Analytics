"""generate_legs and build_journal end to end on a small synthetic world (plain Spark, no Iceberg):
every hard check of Phase 1 passes, every rule shape is exercised, and a later as_of leaves the
earlier rows unchanged."""

import random
from datetime import date, datetime, timedelta

import pytest

from subledger import checks, config, keyed, sources
from tests.conftest import ROOT, _load

START = date(2025, 4, 1)
AS_OF = date(2025, 8, 20)
EARLIER = date(2025, 6, 29)


@pytest.fixture(scope="module")
def jobs():
    pytest.importorskip("pyspark")
    return (_load(ROOT / "cde" / "jobs" / "subledger" / "generate_legs.py"),
            _load(ROOT / "cde" / "jobs" / "subledger" / "build_journal.py"))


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
        "calendar_weekly": spark.createDataFrame([(f, f - timedelta(days=6), int(f.day <= 14)) for f in fridays],
                                                 "week_end date, week_start date, salary_week int"),
    }


@pytest.fixture(scope="module")
def world(spark):
    return _world(spark)


def _run(spark, jobs, world, as_of):
    gen, journal = jobs
    frames, stats = gen.build(spark, world, as_of, f"t-{as_of}")
    # the jobs hand over through tables; checkpoints stand in for them and keep the plans small
    frames = {k: v.localCheckpoint() for k, v in frames.items()}
    lines = journal.build(spark, world, as_of, f"t-{as_of}", frames["card_account"], frames["onus_vpa_account"],
                          frames["generated_leg"]).localCheckpoint()
    return frames, lines, stats


@pytest.fixture(scope="module")
def run_full(spark, jobs, world):
    return _run(spark, jobs, world, AS_OF)


def test_hard_checks_pass(run_full, world):
    _, lines, _ = run_full
    results = checks.run_all(lines, world["spend_event"], AS_OF)
    assert all(r["passed"] for r in results), [r for r in results if not r["passed"]]
    assert results[3]["suspense_lines"] == 0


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


def test_as_of_before_the_calibration_window_is_refused(spark, jobs, world):
    with pytest.raises(SystemExit, match="calibration_days"):
        jobs[0].build(spark, world, START + timedelta(days=10), "t")
