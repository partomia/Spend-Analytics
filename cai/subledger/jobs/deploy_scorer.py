#!/usr/bin/env python3
"""
Sub-ledger CAI job subl-deploy-scorer (Phase 5b, the DAG's last CAI step): subledger-scorer serving
the registered subledger-match version, through ci/deploy_subl_scorer.py --refresh. A new version
is built and deployed (the last good build redeployed if it fails); the version already serving is
restarted, so its replica loads the night's as_of. Calls the CAI API with the engine's own key.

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


def main() -> dict:
    """Submits the build (or the restart), waits until the deployment is deployed or failed, and fails the run
    when it did not come up. SUBL_DEPLOY_REBUILD=1: a new build of the version already serving."""
    from ci import deploy_subl_scorer
    rebuild = os.environ.get("SUBL_DEPLOY_REBUILD", "").lower() in ("1", "true", "yes")
    rc = deploy_subl_scorer.main(["--refresh", *(["--rebuild"] if rebuild else [])])
    if rc == 1:
        raise RuntimeError("subledger-scorer: the build or restart failed (fallback result above)")
    return {"ok": True, "registered": rc == 0}


if __name__ == "__main__":
    job_log.run("subl-deploy-scorer", main)
