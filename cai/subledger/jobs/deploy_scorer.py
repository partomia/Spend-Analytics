#!/usr/bin/env python3
"""
Sub-ledger CAI job subl-deploy-scorer (Phase 5b, the DAG's last CAI step): subledger-scorer serving
the registered subledger-match version, through ci/deploy_subl_scorer.py. A registered version other than
the one serving is built and deployed (the last good build redeployed if it fails); the version already
serving is left alone ("champion unchanged, no deploy"); its replica follows the latest dq-passed as_of
by itself (R48). SUBL_DEPLOY_RESTART=1 restarts it instead; SUBL_DEPLOY_REBUILD=1 builds it again (a
scorer code change). A new deployment still "deploying" with no healthy replica after
SUBL_DEPLOY_STALL_MIN minutes (default 8) is stopped and the last good build redeployed. Calls the CAI
API with the engine's own key.

Runs under job_log.run (any traceback recorded in subl_ref.job_errors). Nothing registered is not
an error; a failed build or restart is, after the fallback ran.
"""
from __future__ import annotations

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


def _on(name: str) -> bool:
    return os.environ.get(name, "").lower() in ("1", "true", "yes")


def main() -> dict:
    """Submits the build (or the restart) when there is one to do, waits until the deployment is deployed or
    failed, and fails the run when it did not come up."""
    from ci import deploy_subl_scorer
    argv = [*(["--refresh"] if _on("SUBL_DEPLOY_RESTART") else []),
            *(["--rebuild"] if _on("SUBL_DEPLOY_REBUILD") else [])]
    rc = deploy_subl_scorer.main(argv)
    if rc == 1:
        raise RuntimeError("subledger-scorer: the build or restart failed (fallback result above)")
    return {"ok": True, "registered": rc == 0}


if __name__ == "__main__":
    job_log.run("subl-deploy-scorer", main)
