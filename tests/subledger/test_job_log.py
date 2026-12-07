"""The CAI jobs' project log: off CAI it does nothing; on CAI it writes the job's records and a
memory heartbeat to artifacts/subledger/logs."""

import logging
import sys
import time

from subledger import config, job_log


def test_off_cai_does_nothing(monkeypatch, tmp_path):
    monkeypatch.delenv("CDSW_PROJECT_ID", raising=False)
    monkeypatch.setattr(config, "ROOT", tmp_path)
    assert job_log.start("subl-x") is None
    assert not (tmp_path / "artifacts").exists()


def test_on_cai_logs_records_and_memory(monkeypatch, tmp_path):
    monkeypatch.setenv("CDSW_PROJECT_ID", "p")
    monkeypatch.setattr(config, "ROOT", tmp_path)
    monkeypatch.setattr(sys, "excepthook", sys.excepthook)
    root = logging.getLogger()
    before = list(root.handlers)
    try:
        path = job_log.start("subl-x", every_s=3600)
        logging.getLogger("subledger.test").info("reading match_training_set")
        time.sleep(0.2)
        assert path.parent == tmp_path / "artifacts" / "subledger" / "logs"
        text = path.read_text()
        assert "reading match_training_set" in text
        assert "memory rss" in text and "peak" in text
    finally:
        for h in root.handlers[:]:
            if h not in before:
                root.removeHandler(h)
                h.close()


def test_memory_reports_peak():
    assert job_log.memory()["peak"] > 0


class _FakeGold:
    def __init__(self, fail=False):
        self.fail, self.rows, self.ensured = fail, [], []

    def ensure(self, table):
        if self.fail:
            raise RuntimeError("impala down")
        self.ensured.append(table)

    def _insert(self, table, df):
        self.rows.append((table, df))


def test_record_error_writes_one_job_errors_row(monkeypatch):
    from subledger import schema
    monkeypatch.setenv("SUBL_AS_OF", "2026-12-05")
    g = _FakeGold()
    assert job_log.record_error("subl-x", ValueError("boom"), "Traceback ...\nValueError: boom\n", gold=g)
    (table, df), = g.rows
    assert g.ensured == ["job_errors"] and table == "job_errors"
    assert list(df.columns) == [c for c, _ in schema.TABLES["job_errors"]]
    row = df.iloc[0]
    assert (row["app"], row["error_type"], row["message"], row["as_of"]) == ("subl-x", "ValueError", "boom", "2026-12-05")
    assert "ValueError: boom" in row["traceback"]


def test_record_error_never_raises(capsys):
    assert not job_log.record_error("subl-x", ValueError("boom"), "tb", gold=_FakeGold(fail=True))
    assert "could not record the error" in capsys.readouterr().out


def test_run_prints_and_records_the_traceback_then_fails(monkeypatch, tmp_path, capsys):
    import pytest
    monkeypatch.setenv("CDSW_PROJECT_ID", "p")
    monkeypatch.setattr(config, "ROOT", tmp_path)
    monkeypatch.setattr(sys, "excepthook", sys.excepthook)
    monkeypatch.setattr(job_log, "start", lambda app, every_s=60: None)
    seen = []
    monkeypatch.setattr(job_log, "record_error", lambda app, e, tb, gold=None: seen.append((app, type(e), tb)))

    def boom():
        raise KeyError("model_name")

    with pytest.raises(KeyError):
        job_log.run("subl-x", boom)
    out = capsys.readouterr().out
    assert "subl-x: started" in out and "Traceback" in out and "KeyError: 'model_name'" in out
    (app, kind, tb), = seen
    assert (app, kind) == ("subl-x", KeyError) and "boom" in tb

    seen.clear()
    with pytest.raises(SystemExit):
        job_log.run("subl-x", lambda: (_ for _ in ()).throw(SystemExit("pre-flight failed: x")))
    assert seen and seen[0][1] is SystemExit
    seen.clear()
    with pytest.raises(SystemExit):
        job_log.run("subl-x", lambda: (_ for _ in ()).throw(SystemExit(0)))
    assert not seen


def test_run_off_cai_records_nothing_and_returns(monkeypatch):
    monkeypatch.delenv("CDSW_PROJECT_ID", raising=False)
    monkeypatch.setattr(job_log, "record_error", lambda *a, **k: (_ for _ in ()).throw(AssertionError("recorded")))
    assert job_log.run("subl-x", lambda: {"ok": 1}) == {"ok": 1}
