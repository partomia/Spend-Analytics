#!/usr/bin/env python3
"""
Cloudera AI Application launcher for the Sub-ledger Reconciliation Cockpit (Phase 6).

Project rsingh-subledger > Applications: Script app/subledger/run.py, Python 3.11 runtime. Reads CDW
Impala only (SUBL_IMPALA_*, SUBL_STORAGE_BACKEND=impala is set here) and calls subledger-scorer through
SUBL_ENDPOINT_URL / _ACCESS_KEY / _API_KEY.

Also works from a Session terminal or a laptop: python app/subledger/run.py
"""

import os
import subprocess
import sys
from pathlib import Path


def _repo_root() -> Path:
    # A CAI Application with a JupyterLab kernel runs this inside IPython,
    # where __file__ is undefined; CAI sets the cwd to the project root.
    try:
        return Path(__file__).resolve().parents[2]
    except NameError:
        cwd = Path.cwd()
        return cwd if (cwd / "app" / "subledger" / "cockpit.py").exists() else Path("/home/cdsw")


ROOT = _repo_root()
PORT = os.environ.get("CDSW_APP_PORT", "8091")
HOST = os.environ.get("SUBL_APP_HOST", "127.0.0.1")
env = {**os.environ, "SUBL_STORAGE_BACKEND": "impala"}

cmd = [sys.executable, "-m", "streamlit", "run", str(ROOT / "app" / "subledger" / "cockpit.py"),
       "--server.port", PORT, "--server.address", HOST, "--server.headless", "true",
       "--server.enableCORS", "false", "--server.enableXsrfProtection", "false",
       "--browser.gatherUsageStats", "false"]
print(f"[app/subledger/run] {' '.join(cmd)}  (cwd={ROOT})", flush=True)
# Run Streamlit as a child and block: exec-ing would replace the Jupyter kernel
# process, which CAI treats as the application dying.
code = subprocess.call(cmd, cwd=ROOT, env=env)
if code:
    raise SystemExit(f"streamlit exited with status {code}")
