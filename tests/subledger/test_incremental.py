"""Incremental writes (Phase 4c): which mode a run takes, and the settlement lookback window."""

import copy
from datetime import date

import pytest

from subledger import config, incremental

FRI, SUN = date(2026, 12, 4), date(2026, 12, 6)
MARKS = {"settlement_line": date(2026, 12, 3), "break_truth": date(2026, 12, 2)}


def settings(enabled=True, weekday="Sunday", version="2"):
    s = copy.deepcopy(config.settings())
    s["incremental"] = {"enabled": enabled, "full_rebuild_weekday": weekday}
    s["generator"]["version"] = version
    return s


def test_auto_is_incremental_from_the_earliest_high_water_mark():
    assert incremental.choose("auto", FRI, MARKS, "2", settings()) == (
        "incremental", date(2026, 12, 2), "rows dated after 2026-12-02")


@pytest.mark.parametrize("case, args, reason", [
    ("switched off", ("auto", FRI, MARKS, "2", settings(enabled=False)), "incremental.enabled is off"),
    ("weekly", ("auto", SUN, MARKS, "2", settings()), "weekly full rebuild (as_of is a Sunday)"),
    ("new generator version", ("auto", FRI, MARKS, "1", settings()), "generator.version 2 differs"),
    ("first run", ("auto", FRI, {**MARKS, "break_truth": None}, None, settings()), "no rows yet in break_truth"),
    ("an earlier as_of", ("auto", date(2026, 12, 1), MARKS, "2", settings()), "already hold rows after"),
])
def test_auto_falls_back_to_a_full_rebuild(case, args, reason):
    mode, since, why = incremental.choose(*args)
    assert (mode, since) == ("full", None) and reason in why, case


def test_full_is_always_full_and_incremental_refuses_what_auto_would_rebuild():
    assert incremental.choose("full", FRI, MARKS, "2", settings())[0] == "full"
    assert incremental.choose("incremental", SUN, MARKS, "2", settings())[0] == "incremental"  # not weekly
    assert incremental.choose("incremental", FRI, MARKS, "2", settings(enabled=False))[0] == "incremental"
    with pytest.raises(SystemExit, match="generator.version"):
        incremental.choose("incremental", FRI, MARKS, "1", settings())
    with pytest.raises(SystemExit, match="no rows yet"):
        incremental.choose("incremental", FRI, {"settlement_line": None}, "2", settings())
    with pytest.raises(ValueError):
        incremental.choose("delta", FRI, MARKS, "2", settings())


def test_a_rerun_of_the_same_as_of_rewrites_nothing():
    marks = {k: FRI for k in MARKS}
    assert incremental.choose("auto", FRI, marks, "2", settings())[:2] == ("incremental", FRI)


def test_the_settlement_window_covers_a_chargebacks_recovery_line():
    s = config.settings()["settlement"]
    days = incremental.settlement_window_days()
    assert days > int(s["chargeback_days_max"]) + int(s["chargeback_recovery_days_max"])
    assert days == 75                                    # 60 + 11 + 3 + 1 with today's config
    assert incremental.window_start(date(2026, 12, 4), days) == date(2026, 9, 21)
