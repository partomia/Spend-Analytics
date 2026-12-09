#!/usr/bin/env python3
"""
Cloudera AI Application launcher for the Sub-ledger Reconciliation Cockpit (Phase 6).

Project rsingh-subledger > Applications: Script app/subledger/run.py, Python 3.11 runtime. Reads CDW
Impala only (SUBL_IMPALA_*, SUBL_STORAGE_BACKEND=impala is set here) and calls subledger-scorer through
SUBL_ENDPOINT_URL / _ACCESS_KEY / _API_KEY. With PIP_CONSTRAINT set (the project environment) it first
installs requirements-subledger-app.txt under the runtime constraints, once per change of either file.

Also works from a Session terminal or a laptop: python app/subledger/run.py
"""

import hashlib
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


def install_app_requirements(root: Path, constraints: str, pip=None) -> bool:
    """R46: requirements-subledger-app.txt with --user under the runtime constraints, unless installed already."""
    reqs, cons = root / "requirements-subledger-app.txt", Path(constraints)
    digest = hashlib.sha256(reqs.read_bytes() + cons.read_bytes()).hexdigest()
    marker = root / "artifacts" / ".subl_app_requirements.sha256"
    if marker.exists() and marker.read_text().strip() == digest:
        print(f"{reqs.name} unchanged ({digest[:12]}): nothing to install", flush=True)
        return False
    print(f"installing {reqs.name} under {cons.name} ({digest[:12]})", flush=True)
    (pip or (lambda: subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "--user",
                                            "-r", str(reqs), "-c", str(cons)])))()
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    from ci import runtime_constraints as rc  # noqa: PLC0415 - only the constrained project needs it
    problems = rc.verify(rc.read(cons))
    if problems:
        raise RuntimeError(f"R46: runtime packages changed after the install: {'; '.join(problems)}")
    marker.parent.mkdir(parents=True, exist_ok=True)
    marker.write_text(digest)
    return True


ROOT = _repo_root()
if os.environ.get("PIP_CONSTRAINT"):   # the rsingh-subledger project; a laptop uses its own venv
    install_app_requirements(ROOT, os.environ["PIP_CONSTRAINT"])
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
