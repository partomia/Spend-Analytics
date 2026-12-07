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
