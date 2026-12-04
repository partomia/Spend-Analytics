"""Phase 4a: the pin pre-flight (R36) and the Iceberg write mode per table (B3)."""

import pytest

from subledger import schema, spark_io


def test_expired_pins_names_each_missing_snapshot():
    pins = {"src_spend_event": 11, "src_account": 22, "src_card_master": 33}
    existing = {"src_spend_event": {10, 11}, "src_account": {21}}
    assert spark_io.expired_pins(pins, existing) == ["src_account@22", "src_card_master@33"]
    assert spark_io.expired_pins(pins, {"src_spend_event": {11}, "src_account": {22}, "src_card_master": {33}}) == []


def test_check_pins_fails_fast_with_the_retention_rule():
    class Rows:
        def __init__(self, ids):
            self.ids = ids

        def collect(self):
            return [(i,) for i in self.ids]

    class FakeSpark:
        def sql(self, q):
            return Rows([5] if "spend_event" in q else [7])

    spark_io.check_pins(FakeSpark(), {"src_spend_event": 5, "src_account": 7})
    with pytest.raises(SystemExit, match=r"src_account@8\. .*at least 7 days \(R36\)"):
        spark_io.check_pins(FakeSpark(), {"src_spend_event": 5, "src_account": 8})


def test_check_pins_job_before_and_after_the_first_pin(monkeypatch):
    """No run for the as_of yet: the sources' current snapshots are enough. A pinned run: check_pins."""
    import importlib.util
    from datetime import date

    from tests.conftest import ROOT
    spec = importlib.util.spec_from_file_location("subl_check_pins", ROOT / "cde/jobs/subledger/check_pins.py")
    job = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(job)

    class Catalog:
        def __init__(self, exists):
            self.exists = exists

        def tableExists(self, name):
            return self.exists

    class FakeSpark:
        def __init__(self, exists):
            self.catalog = Catalog(exists)

    seen = []
    monkeypatch.setattr(spark_io, "current_snapshot", lambda spark, name: seen.append(name) or (1, None))
    out = job.run(FakeSpark(False), date(2026, 12, 2), None)
    assert out["run_id"] is None and len(seen) == len(spark_io.SOURCES)

    checked = {}
    monkeypatch.setattr(spark_io, "read_pins", lambda spark, run_id: {"src_spend_event": 5})
    monkeypatch.setattr(spark_io, "check_pins", lambda spark, pins: checked.update(pins))
    out = job.run(FakeSpark(True), None, "subl-20261202-abc")
    assert out == {"as_of": None, "run_id": "subl-20261202-abc", "checked": 1} and checked == {"src_spend_event": 5}


def test_write_mode_per_table():
    assert schema.MERGE_ON_READ <= set(schema.TABLES)
    assert {"journal_line", "account_balance_daily", "card_account_balance_daily"} <= schema.MERGE_ON_READ
    # gold (what Impala and the app read) and ref stay copy-on-write: no delete files
    assert not {t for t in schema.MERGE_ON_READ if schema.LAYER[t] in ("gold", "ref")}
    props = spark_io._tblproperties("journal_line")
    assert "'format-version'='2'" in props
    assert all(f"'write.{op}.mode'='merge-on-read'" in props for op in ("merge", "update", "delete"))
    assert "'write.merge.mode'='copy-on-write'" in spark_io._tblproperties("break_queue")
