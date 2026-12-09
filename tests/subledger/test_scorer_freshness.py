"""R48: the scorer follows the latest dq-passed as_of in-process (subledger/scorer.Freshness)."""

from datetime import date, datetime

import pandas as pd
import pytest

from subledger import config, scorer

D6, D7 = date(2026, 12, 6), date(2026, 12, 7)


class FakeGold:
    """latest_passed_as_of's query answers `latest`, the scoring-set count answers rows[as_of]; `fail`
    raises on the next query. Each copy (a refresh) starts with no pins."""

    def __init__(self, latest, rows=None):
        self.latest, self.rows, self.fail, self.pins, self.queries = latest, rows or {}, None, {}, []

    def src(self, name):
        self.pins.setdefault(name, len(self.pins))
        return name

    def query(self, sql):
        self.queries.append(sql)
        if self.fail:
            raise self.fail
        if "MAX(s.as_of)" in sql:
            return pd.DataFrame({"a": [self.latest]})
        day = date.fromisoformat(sql.split("DATE'")[1][:10])
        return pd.DataFrame({"n": [self.rows.get(day, 0)]})


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


def fresh(gold, ttl=600):
    ctx = scorer.Context(gold=gold, model="the champion", threshold=0.9, as_of=D6, version=4)
    clock, logs = Clock(), []
    return scorer.Freshness(ctx, ttl_s=ttl, clock=clock, log=logs.append), clock, logs


def test_switches_to_a_newer_dq_passed_as_of_with_the_model_kept():
    gold = FakeGold(D7, {D7: 117365})
    f, clock, logs = fresh(gold)
    clock.t = 600
    ctx = f.current()
    assert ctx.as_of == D7 and ctx.model == "the champion" and ctx.threshold == 0.9 and ctx.version == 4
    assert ctx.gold is not gold                      # a re-pinned copy; the served one is not mutated
    assert scorer.score({"action": "nope"}, ctx)["runtime"]["as_of"] == "2026-12-07"
    assert logs == ["subledger-scorer: as_of 2026-12-06 -> 2026-12-07"]


def test_same_as_of_keeps_the_context_and_its_pins():
    gold = FakeGold(D6, {D6: 1})
    f, clock, logs = fresh(gold)
    before = f.ctx
    clock.t = 600
    assert f.current() is before and logs == []


def test_a_failed_refresh_keeps_the_as_of_and_logs_it():
    gold = FakeGold(D7, {D7: 1})
    gold.fail = RuntimeError("Impala unreachable")
    f, clock, logs = fresh(gold)
    clock.t = 600
    assert f.current().as_of == D6
    assert logs == ["subledger-scorer: as_of refresh failed, kept 2026-12-06: RuntimeError: Impala unreachable"]
    gold.fail = None                                  # the next check waits a full TTL after the failure
    clock.t = 1199
    assert f.current().as_of == D6
    clock.t = 1200
    assert f.current().as_of == D7


def test_no_scoring_rows_for_the_new_as_of_keeps_the_current_one():
    f, clock, logs = fresh(FakeGold(D7, {}))
    clock.t = 600
    assert f.current().as_of == D6
    assert "has no rows for the dq-passed as_of 2026-12-07" in logs[0]


def test_the_ttl_bounds_the_checks():
    gold = FakeGold(D6)
    f, clock, _ = fresh(gold, ttl=600)
    for t in (0, 10, 599):
        clock.t = t
        f.current()
    assert gold.queries == []                         # nothing read inside the TTL
    clock.t = 600
    f.current()
    clock.t = 900
    f.current()
    assert len(gold.queries) == 1                     # one check per TTL


def test_the_ttl_comes_from_config(monkeypatch):
    assert float(config.settings()["endpoint"]["refresh_ttl_s"]) == 600
    f = scorer.Freshness(scorer.Context(gold=None, model=None, threshold=0.9, as_of=D6))
    assert f.ttl_s == 600


def test_dq_blocking_matches_the_checks():
    pytest.importorskip("pyspark")
    from subledger import checks
    assert scorer.DQ_BLOCKING == checks.BLOCKING


def test_latest_passed_as_of_takes_each_runs_latest_dq_run(spark):
    """Run A (12-05) passed; run B (12-06) failed, then passed on a rerun; run C (12-07) failed a critical check
    (its warning and reports do not count); run D (12-08) has no dq yet: 12-06."""
    from subledger import gold_reader
    snap = pd.DataFrame({"run_id": ["A", "B", "C", "D"], "as_of": [date(2026, 12, 5), D6, D7, date(2026, 12, 8)]})
    t1, t2 = datetime(2026, 12, 9, 1), datetime(2026, 12, 9, 2)
    dq = pd.DataFrame([
        ("A", t1, "critical", True), ("A", t1, "info", True),
        ("B", t1, "critical", False), ("B", t2, "critical", True), ("B", t2, "critical", True),
        ("C", t1, "critical", True), ("C", t1, "critical", False), ("C", t1, "warning", True), ("C", t1, "info", True),
    ], columns=["run_id", "run_ts", "severity", "success"])
    g = gold_reader.SparkGold(spark, {"source_snapshot": spark.createDataFrame(snap),
                                      "dq_results": spark.createDataFrame(dq)})
    assert scorer.latest_passed_as_of(g) == D6
