"""R48: the replica starts without Impala and follows the latest dq-passed as_of in a background thread
(subledger/scorer.serve, scorer.Freshness)."""

import threading
import time
from datetime import date, datetime

import pandas as pd
import pytest

from subledger import config, scorer

D6, D7 = date(2026, 12, 6), date(2026, 12, 7)


class FakeGold:
    """latest_passed_as_of's query answers `latest`, the scoring-set count answers rows[as_of]; `fail` raises
    and `delay` sleeps on every query (an Impala that is down or hangs). Copies share the query log."""

    def __init__(self, latest, rows=None, fail=None, delay=0.0):
        self.latest, self.rows, self.fail, self.delay, self.pins, self.queries = latest, rows or {}, fail, delay, {}, []

    def src(self, name):
        self.pins.setdefault(name, len(self.pins))
        return name

    def query(self, sql):
        self.queries.append(sql)
        if self.delay:
            time.sleep(self.delay)
        if self.fail:
            raise self.fail
        if "MAX(s.as_of)" in sql:
            return pd.DataFrame({"a": [self.latest]})
        day = date.fromisoformat(sql.split("DATE'")[1][:10])
        return pd.DataFrame({"n": [self.rows.get(day, 0)]})


class SlowStorage:
    """An Impala storage whose connect hangs."""

    def __init__(self, cfg):
        self.cfg = cfg

    def _connect(self):
        time.sleep(5)


def champion(as_of="2026-12-06", serving=None):
    return "the champion", {"version": 4, "run_id": "r", "threshold": 0.9, "as_of": as_of, "serving_as_of": serving,
                            "packages": None}


def fresh(gold, logs, **kw):
    ctx = scorer.Context(gold=gold, model="the champion", threshold=0.9, as_of=D6, version=4)
    return scorer.Freshness(ctx, log=logs.append, **kw)


def wait_for(cond, s=3.0):
    end = time.monotonic() + s
    while time.monotonic() < end and not cond():
        time.sleep(0.02)
    return cond()


def test_start_up_with_impala_unreachable_serves_within_5_s(monkeypatch):
    monkeypatch.delenv("SUBL_SCORER_LOCAL_RUN_ID", raising=False)
    gold, logs = FakeGold(D7, fail=ConnectionError("Impala unreachable"), delay=30), []
    t0 = time.monotonic()
    f = scorer.serve(gold, champion=champion(serving="2026-12-07"), log=logs.append, query_timeout_s=0.5)
    answer = scorer.score({"action": "nope"}, f.current())        # an answer that reads no table
    assert time.monotonic() - t0 < 5
    assert f.current().as_of == D7 and f.current().model == "the champion"
    assert answer["runtime"]["as_of"] == "2026-12-07"
    assert wait_for(lambda: any("refresh failed, kept 2026-12-07: TimeoutError" in x for x in logs))
    assert f.current().as_of == D7
    f.stop()


def test_start_up_without_a_recorded_as_of_takes_the_gate_as_of(monkeypatch):
    monkeypatch.delenv("SUBL_SCORER_LOCAL_RUN_ID", raising=False)
    gold = FakeGold(D6)
    f = scorer.serve(gold, champion=champion(), start=False)
    assert f.current().as_of == D6 and gold.queries == []         # no query at start-up
    with pytest.raises(RuntimeError, match="names no as_of"):
        scorer.serve(gold, champion=champion(as_of=None), start=False)


def test_the_background_refresh_switches_the_as_of_later(monkeypatch):
    monkeypatch.delenv("SUBL_SCORER_LOCAL_RUN_ID", raising=False)
    gold, logs = FakeGold(D7, {D7: 117365}, delay=0.2), []
    f = scorer.serve(gold, champion=champion(), log=logs.append)
    assert f.current().as_of == D6                                # serving before the refresh answers
    assert wait_for(lambda: f.current().as_of == D7)
    ctx = f.current()
    assert ctx.model == "the champion" and ctx.threshold == 0.9 and ctx.version == 4
    assert ctx.gold is not gold                                   # a re-pinned copy; the served one is not mutated
    assert scorer.score({"action": "nope"}, ctx)["runtime"]["as_of"] == "2026-12-07"
    assert logs == ["subledger-scorer: as_of 2026-12-06 -> 2026-12-07"]
    f.stop()


def test_a_hung_query_times_out_and_keeps_the_as_of():
    logs = []
    f = fresh(FakeGold(D7, {D7: 1}, delay=3), logs, query_timeout_s=0.2)
    t0 = time.monotonic()
    assert f.refresh() is False
    assert time.monotonic() - t0 < 1
    assert f.current().as_of == D6
    assert logs == ["subledger-scorer: as_of refresh failed, kept 2026-12-06: TimeoutError: the latest dq-passed "
                    "as_of query did not answer within 0.2 s"]


def test_a_hung_connect_times_out_on_a_fresh_connection():
    gold, logs = FakeGold(D7, {D7: 1}), []
    gold.st = SlowStorage({"host": "h"})
    f = fresh(gold, logs, connect_timeout_s=0.2)
    t0 = time.monotonic()
    assert f.refresh() is False and time.monotonic() - t0 < 1
    assert "TimeoutError: the Impala connect did not answer within 0.2 s" in logs[0]
    assert gold.queries == []


def test_a_failed_refresh_keeps_the_as_of_and_logs_it():
    gold, logs = FakeGold(D7, {D7: 1}, fail=RuntimeError("Impala unreachable")), []
    f = fresh(gold, logs)
    assert f.refresh() is False and f.current().as_of == D6
    assert logs == ["subledger-scorer: as_of refresh failed, kept 2026-12-06: RuntimeError: Impala unreachable"]
    gold.fail = None
    assert f.refresh() is True and f.current().as_of == D7


def test_a_failed_refresh_goes_to_stderr_by_default(capsys):
    f = scorer.Freshness(scorer.Context(gold=FakeGold(D7, fail=RuntimeError("down")), model=None, threshold=0.9,
                                        as_of=D6))
    f.refresh()
    out = capsys.readouterr()
    assert "as_of refresh failed, kept 2026-12-06: RuntimeError: down" in out.out
    assert "as_of refresh failed, kept 2026-12-06: RuntimeError: down" in out.err


def test_same_as_of_keeps_the_context():
    logs = []
    f = fresh(FakeGold(D6, {D6: 1}), logs)
    before = f.ctx
    assert f.refresh() is False and f.current() is before and logs == []


def test_no_scoring_rows_for_the_new_as_of_keeps_the_current_one():
    logs = []
    f = fresh(FakeGold(D7, {}), logs)
    assert f.refresh() is False and f.current().as_of == D6
    assert "has no rows for the dq-passed as_of 2026-12-07" in logs[0]


def test_the_loop_refreshes_at_once_then_every_ttl():
    waits, done = [], threading.Event()

    def wait(s):
        waits.append(s)
        if len(waits) == 3:
            done.set()
            return True                                           # stopped
        return False

    gold = FakeGold(D6)
    f = fresh(gold, [], ttl_s=600, wait=wait).start()
    assert done.wait(3)
    assert waits == [600, 600, 600] and len(gold.queries) == 3    # refresh, wait a TTL, refresh, ...


def test_the_ttl_and_timeouts_come_from_config():
    e = config.settings()["endpoint"]
    assert (float(e["refresh_ttl_s"]), float(e["connect_timeout_s"]), float(e["query_timeout_s"])) == (600, 20, 20)
    f = scorer.Freshness(scorer.Context(gold=None, model=None, threshold=0.9, as_of=D6))
    assert (f.ttl_s, f.connect_timeout_s, f.query_timeout_s) == (600, 20, 20)


def test_bounded_returns_raises_or_times_out():
    assert scorer.bounded(lambda: 7, 1, "x") == 7
    with pytest.raises(ValueError):
        scorer.bounded(lambda: int("no"), 1, "x")
    with pytest.raises(TimeoutError, match="slow did not answer within 0.1 s"):
        scorer.bounded(lambda: time.sleep(2), 0.1, "slow")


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
