#!/usr/bin/env python3
"""
Sub-ledger CAI job subl-register-champion (Phase 5b, manual): the gated champion into the Cloudera
AI Registry (subledger/cai_registry.py). The nightly chain registers inside subl-model-evaluation
(--register, SUBL_EVAL_REGISTER=1 in the project environment); this job does the same alone.

Runs under job_log.run: unbuffered output, faulthandler, a pre-flight that fails fast with a clear
message, and any traceback printed and recorded in subl_ref.job_errors. Nothing to register (no
champion) is not an error. Runs only on CAI (cmlapi.default_client and CAI's MLflow).
"""
from __future__ import annotations

import logging
import os
import sys
from pathlib import Path


def _repo_root() -> Path:
    try:
        return Path(__file__).resolve().parents[3]
    except NameError:
        return Path(os.getcwd())


ROOT = _repo_root()
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from subledger import job_log  # noqa: E402

logging.basicConfig(level=logging.INFO)


def main() -> dict:
    # imported here so an import error (mlflow, cmlapi, the package) is traced like any other
    from subledger import cai_registry
    return cai_registry.register_champion()


if __name__ == "__main__":
    job_log.run("subl-register-champion", main)
