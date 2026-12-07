"""R22 / R44: the as_of snapshot tables keep the last recon.retain_daily_as_of daily as_of dates plus
every month-end, whichever engine writes them (CDE Spark through spark_io.write_snapshot, the
pandas CAI jobs through gold_reader.Gold.write_snapshot)."""

import re
from datetime import date, timedelta

import pandas as pd

from subledger import config, gold_reader
from tests.conftest import ROOT


def _dropped(pred: str, day: date) -> bool:
    """retention_predicate evaluated in Python for one as_of."""
    cut = date.fromisoformat(re.search(r"as_of <= DATE'([\d-]+)'", pred).group(1))
    month_end = (day + timedelta(days=1)).month != day.month
    return day <= cut and not ("last_day(as_of)" in pred and month_end)


def test_last_seven_as_of_dates_and_month_ends_stay():
    r = config.settings()["recon"]
    assert int(r["retain_daily_as_of"]) == 7 and r["retain_month_ends"] is True
    as_of = date(2026, 12, 5)
    pred = gold_reader.retention_predicate(as_of)
    days = [as_of - timedelta(days=i) for i in range(60)]
    kept = [x for x in days if not _dropped(pred, x)]
    assert kept[:7] == days[:7] and len([x for x in kept if x > as_of - timedelta(days=7)]) == 7
    # Nov 29 .. Dec 5 daily (Nov 30 among them), then the month-ends before
    assert kept[:7] == [as_of - timedelta(days=i) for i in range(7)] and set(kept[7:]) == {date(2026, 10, 31)}


def test_the_training_and_scoring_sets_go_through_the_retained_write():
    job = (ROOT / "cde" / "jobs" / "subledger" / "build_training_set.py").read_text()
    assert 'SNAPSHOTS = ("match_training_labelled", "match_scoring_set")' in job
    assert "spark_io.write_snapshot(spark, training_set.conformed(spark, df, name, as_of, run_id), name, as_of)" in job
    io = (ROOT / "subledger" / "spark_io.py").read_text()
    assert 'spark.sql(f"DELETE FROM {config.table(table)} WHERE {retention_predicate(as_of)}")' in io


def test_the_pandas_writer_applies_it_too():
    class Rec(gold_reader.Gold):
        def __init__(self):
            super().__init__()
            self.sql = []

        def execute(self, sql):
            self.sql.append(sql)

        def ensure(self, table):
            pass

    g = Rec()
    g.write_snapshot("match_scoring_set", pd.DataFrame(), date(2026, 12, 5))
    t = config.table("match_scoring_set")
    assert g.sql == [f"DELETE FROM {t} WHERE as_of = DATE'2026-12-05'",
                     f"DELETE FROM {t} WHERE {gold_reader.retention_predicate(date(2026, 12, 5))}"]
