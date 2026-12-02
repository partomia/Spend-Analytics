"""subledger/simulate.py: the card cycle and the deposit credits and interest, on hand-made flows.
The central property is prefix stability: a run for a later as_of reproduces every leg of an
earlier one."""

import random
from dataclasses import replace
from datetime import date, timedelta

import pandas as pd
import pytest

from subledger import config, simulate

AS_OF = date(2026, 9, 25)


@pytest.fixture(scope="module")
def p():
    g = config.settings()["generator"]
    fridays = [date(2025, 4, 4) + timedelta(weeks=i) for i in range(80)]
    salary = [f for f in fridays if f.day <= 14]
    rates = {pr: config.interest_rate(pr) for pr in config.deposit_products()}
    return simulate.Params.from_settings(g, AS_OF, salary, config.generator_map("fallback_monthly_level"), rates)


def _flows(seed, start, end, per_day=0.6, mean=1500_00):
    rng = random.Random(seed)
    d, dates, amts = start, [], []
    while d <= end:
        if rng.random() < per_day:
            dates.append(d)
            amts.append(int(rng.expovariate(1 / mean)))
        d += timedelta(days=1)
    return dates, amts


def _legs(rows):
    return {r["leg_id"]: r for r in rows if r["kind"] == "leg"}


def test_first_as_of_is_after_the_calibration_window(p):
    assert p.first_as_of == p.history_start + timedelta(days=p.calibration_days - 1)


def test_deposit_preexisting_account(p):
    dates, debits = _flows(1, p.history_start, AS_OF)
    acct = {"account_id": "SA0001", "product": "SA", "opened_on": date(2019, 5, 1)}
    rows = simulate.simulate_deposit(acct, dates, debits, [0] * len(dates), p)
    legs = _legs(rows)
    level = sum(a for d, a in zip(dates, debits) if d < p.history_start + timedelta(days=p.calibration_days))
    opening = legs["OD|SA0001"]
    assert opening["value_date"] == p.opening_date
    assert 0.75 * p.opening_months * level - 1 <= opening["amount"] <= 1.25 * p.opening_months * level + 1
    types = {r["leg_type"] for r in legs.values()}
    assert {"NEFT_INWARD", "UPI_INWARD", "INTEREST_CREDIT"} <= types and "SALARY" not in types
    credits = [r for r in legs.values() if r["leg_type"] == "INTEREST_CREDIT"]
    assert [r["value_date"] for r in credits] == [date(2025, 6, 30), date(2025, 9, 30), date(2025, 12, 31),
                                                  date(2026, 3, 31), date(2026, 6, 30)]
    months = [r for r in rows if r["kind"] == "month"]
    assert len(months) == 18 and sum(len(m["accruals"]) for m in months) == (AS_OF - p.history_start).days + 1
    # quarterly credit = the quarter's daily accruals
    q2 = [a for m in months if m["month_first_day"] < date(2025, 7, 1) for a in m["accruals"]]
    assert credits[0]["amount"] == sum(q2)
    assert all(r["value_date"] <= AS_OF for r in legs.values())


def test_salary_account_gets_one_salary_a_month(p):
    dates, debits = _flows(2, p.history_start, AS_OF)
    acct = {"account_id": "SL0001", "product": "SALARY", "opened_on": date(2015, 1, 1)}
    legs = _legs(simulate.simulate_deposit(acct, dates, debits, [0] * len(dates), p))
    sal = sorted(r["value_date"] for r in legs.values() if r["leg_type"] == "SALARY")
    assert len(sal) == 18 and len({(d.year, d.month) for d in sal}) == 18
    assert all(d.day <= 14 for d in sal)
    assert not [r for r in legs.values() if r["leg_type"] in ("NEFT_INWARD", "UPI_INWARD")]


def test_late_account_is_funded_on_its_opening_day(p):
    opened = date(2026, 2, 10)
    dates, debits = _flows(3, opened, AS_OF)
    acct = {"account_id": "CA0009", "product": "CA", "opened_on": opened}
    rows = simulate.simulate_deposit(acct, dates, debits, [0] * len(dates), p)
    legs = _legs(rows)
    assert "OD|CA0009" not in legs
    fund = legs["NFT0|CA0009"]
    assert fund["value_date"] == opened and fund["amount"] >= p.min_opening
    assert min(r["value_date"] for r in legs.values()) == opened
    assert not [r for r in legs.values() if r["leg_type"] == "INTEREST_CREDIT"], "CA pays no interest"
    assert [r for r in rows if r["kind"] == "month"][0]["month_first_day"] == opened


@pytest.mark.parametrize("earlier", [date(2025, 4, 30), date(2025, 6, 29), date(2025, 12, 31), date(2026, 6, 30)])
def test_deposit_is_prefix_stable(p, earlier):
    dates, debits = _flows(4, p.history_start, AS_OF)
    credits = [a // 7 if i % 9 == 0 else 0 for i, a in enumerate(debits)]
    for acct in ({"account_id": "SA0002", "product": "SA", "opened_on": date(2010, 1, 1)},
                 {"account_id": "NR0002", "product": "NRE", "opened_on": date(2025, 8, 17)}):
        full = _legs(simulate.simulate_deposit(acct, dates, debits, credits, p))
        cut = [(d, a, c) for d, a, c in zip(dates, debits, credits) if d <= earlier]
        part = _legs(simulate.simulate_deposit(acct, [x[0] for x in cut], [x[1] for x in cut], [x[2] for x in cut],
                                               replace(p, as_of=earlier)))
        assert part == {k: v for k, v in full.items() if v["value_date"] <= earlier}


def test_card_cycle(p):
    card = {"card_account_id": "CC0123456789abcdef", "primary_account_id": "SA0001", "issued_on": date(2020, 3, 3),
            "statement_day": 12, "credit_limit": 200_000_00}
    dates, debits = _flows(5, p.history_start, AS_OF, per_day=0.3, mean=2500_00)
    rows = simulate.simulate_card(card, dates, debits, p)
    legs = _legs(rows)
    assert "OC|CC0123456789abcdef" in legs
    pays = sorted((r for r in legs.values() if r["leg_type"] == "CARD_PAYMENT"), key=lambda r: r["value_date"])
    assert all(r["account_id"] == "SA0001" for r in pays)
    for r in pays:
        stmt = date.fromisoformat(r["leg_id"].split("|")[2])
        assert stmt.day == 12 and stmt < r["value_date"] <= stmt + timedelta(days=p.card_due_days)
    interest = [r for r in legs.values() if r["leg_type"] == "CARD_INTEREST"]
    assert interest, "some statements are paid at the minimum due, so some carry interest"
    # balance never runs away: payments cover most of the spend
    assert sum(r["amount"] for r in pays) > 0.8 * sum(debits)


def test_card_is_prefix_stable(p):
    card = {"card_account_id": "CCfeedfacefeedface", "primary_account_id": "NR0001", "issued_on": date(2025, 7, 20),
            "statement_day": 28, "credit_limit": 75_000_00}
    dates, debits = _flows(6, date(2025, 7, 20), AS_OF, per_day=0.4, mean=900_00)
    full = _legs(simulate.simulate_card(card, dates, debits, p))
    assert "OC|CCfeedfacefeedface" not in full and min(r["value_date"] for r in full.values()) > date(2025, 7, 20)
    for earlier in (date(2025, 10, 28), date(2026, 3, 15)):
        cut = [(d, a) for d, a in zip(dates, debits) if d <= earlier]
        part = _legs(simulate.simulate_card(card, [x[0] for x in cut], [x[1] for x in cut], replace(p, as_of=earlier)))
        assert part == {k: v for k, v in full.items() if v["value_date"] <= earlier}


def test_group_wrappers_return_the_output_schema(p):
    pdf = pd.DataFrame({"account_id": ["SA0003"] * 3, "product": ["SA"] * 3, "opened_on": [date(2012, 1, 1)] * 3,
                        "flow_date": [date(2025, 4, 2), date(2025, 5, 9), None], "debit": [5000_00, 7000_00, None],
                        "credit": [0, 0, None]})
    out = simulate.deposit_group(pdf, p)
    assert list(out.columns) == simulate.LEG_COLUMNS
    assert set(out["kind"]) == {"leg", "month"}
    empty = simulate.deposit_group(pdf.iloc[[2]], p)
    assert (empty["leg_type"] == "OPENING_DEPOSIT").sum() == 1, "an account without flows still opens"


def test_group_output_converts_to_the_arrow_schema(spark, p):
    """All-None columns (a card has no month rows) must not reach Arrow as float NaN."""
    card = pd.DataFrame({"card_account_id": ["CC1"], "primary_account_id": ["SA1"], "issued_on": [date(2026, 9, 1)],
                         "statement_day": [5], "credit_limit": [50_000_00], "flow_date": [None], "debit": [None]})
    df = spark.createDataFrame(card, "card_account_id string, primary_account_id string, issued_on date, "
                               "statement_day int, credit_limit long, flow_date date, debit long")
    out = df.groupBy("card_account_id").applyInPandas(lambda g: simulate.card_group(g, p), simulate.OUTPUT_SCHEMA)
    assert out.count() == 0
    acct = spark.createDataFrame([("SA9", "SA", date(2012, 1, 1), None, None, None)],
                                 "account_id string, product string, opened_on date, flow_date date, debit long, "
                                 "credit long")
    rows = acct.groupBy("account_id").applyInPandas(lambda g: simulate.deposit_group(g, p),
                                                    simulate.OUTPUT_SCHEMA).collect()
    assert {r["kind"] for r in rows} == {"leg", "month"}
