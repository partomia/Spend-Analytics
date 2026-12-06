"""Incremental writes (Phase 4c): which mode a run takes, and the settlement lookback window."""

import copy
from datetime import date

import pytest

from subledger import config, incremental

FRI, SUN = date(2026, 12, 4), date(2026, 12, 6)
TUE, SUN_RUN = date(2026, 12, 8), date(2026, 12, 13)          # DAG run dates (as_of + 2 days)
MARKS = {"settlement_line": date(2026, 12, 3), "break_truth": date(2026, 12, 2)}


def settings(enabled=True, weekday="Sunday", version="2"):
    s = copy.deepcopy(config.settings())
    s["incremental"] = {"enabled": enabled, "full_rebuild_weekday": weekday}
    s["generator"]["version"] = version
    return s


def choose(requested, as_of, marks, prev, s, run_date=TUE):
    return incremental.choose(requested, as_of, marks, prev, s, run_date=run_date)


def test_auto_is_incremental_from_the_earliest_high_water_mark():
    assert choose("auto", FRI, MARKS, "2", settings()) == ("incremental", date(2026, 12, 2), "rows dated after 2026-12-02")


def test_the_weekly_rebuild_follows_the_run_date_not_the_as_of():
    """A Sunday as_of runs on Tuesday: incremental. The Sunday run (Friday's as_of) rebuilds in full."""
    assert choose("auto", SUN, {k: FRI for k in MARKS}, "2", settings(), run_date=TUE)[0] == "incremental"
    mode, since, why = choose("auto", date(2026, 12, 11), MARKS, "2", settings(), run_date=SUN_RUN)
    assert (mode, since) == ("full", None) and why == "weekly full rebuild (run date 2026-12-13 is a Sunday)"


@pytest.mark.parametrize("case, args, reason", [
    ("switched off", ("auto", FRI, MARKS, "2", settings(enabled=False)), "incremental.enabled is off"),
    ("new generator version", ("auto", FRI, MARKS, "1", settings()), "generator.version 2 differs"),
    ("first run", ("auto", FRI, {**MARKS, "break_truth": None}, None, settings()), "no rows yet in break_truth"),
    ("an earlier as_of", ("auto", date(2026, 12, 1), MARKS, "2", settings()), "already hold rows after"),
])
def test_auto_falls_back_to_a_full_rebuild(case, args, reason):
    mode, since, why = choose(*args)
    assert (mode, since) == ("full", None) and reason in why, case


def test_full_is_always_full_and_incremental_refuses_what_auto_would_rebuild():
    assert choose("full", FRI, MARKS, "2", settings())[0] == "full"
    assert choose("incremental", FRI, MARKS, "2", settings(), run_date=SUN_RUN)[0] == "incremental"  # not weekly
    assert choose("incremental", FRI, MARKS, "2", settings(enabled=False))[0] == "incremental"
    with pytest.raises(SystemExit, match="generator.version"):
        choose("incremental", FRI, MARKS, "1", settings())
    with pytest.raises(SystemExit, match="no rows yet"):
        choose("incremental", FRI, {"settlement_line": None}, "2", settings())
    with pytest.raises(ValueError):
        choose("delta", FRI, MARKS, "2", settings())


def test_a_rerun_of_the_same_as_of_rewrites_nothing():
    marks = {k: FRI for k in MARKS}
    assert choose("auto", FRI, marks, "2", settings())[:2] == ("incremental", FRI)


def test_the_settlement_window_covers_a_chargebacks_recovery_line():
    s = config.settings()["settlement"]
    days = incremental.settlement_window_days()
    assert days > int(s["chargeback_days_max"]) + int(s["chargeback_recovery_days_max"])
    assert days == 75                                    # 60 + 11 + 3 + 1 with today's config
    assert incremental.window_start(date(2026, 12, 4), days) == date(2026, 9, 21)
