#!/usr/bin/env python3
"""
CAI Job spend-sync-code: the first job GitHub Actions starts through the CAI API
(ci/trigger_cai_pipeline.py), so every job after it runs exactly the pushed commit.

  1. git fetch + reset --hard to origin/<GIT_BRANCH> (default main) in the project.
     Data, models, artifacts/ and .env are gitignored, so they are untouched; an
     uncommitted edit to a tracked file is discarded (develop in Git, not in the
     CAI project).
  2. pip installs requirements.txt when it differs from the last install (hash kept
     in artifacts/.requirements.sha256). Packages land in the project's
     /home/cdsw/.local, which every job, the model build and the app see, so a
     first run of this job is also the project's one-time setup.
  3. EXPECTED_GIT_SHA (set by the trigger in the run's environment) stops the chain
     if the branch has already moved on; the newer push runs its own chain.

With PIP_CONSTRAINT in the project environment (rsingh-subledger, R46: ci/cai_runtime_constraints.txt) the
install keeps the runtime's packages: user-site copies of them are uninstalled first, SYNC_REQUIREMENTS
(requirements-subledger.txt) is installed with -c the constraints (the hash covers both files), and the job
fails if any runtime package then has another version. Without it (Spend's project) nothing changes.

Jobs > New Job: script cai/jobs/sync_code.py, Python 3.11 runtime, 2 vCPU / 8 GB (pip is
killed at 2 GB while it installs the torch and CUDA wheels).
SPEND_SKIP_GIT=1 skips step 1 (a project not cloned from Git).

Exit codes: 0 project at the expected commit; 1 the branch moved on; a git or pip
error fails the job.
"""

from __future__ import annotations

import hashlib
import os
import subprocess
import sys
from pathlib import Path


def _repo_root() -> Path:
    try:
        return Path(__file__).resolve().parents[2]
    except NameError:
        return Path(os.getcwd())


def git(*args: str) -> str:
    return subprocess.check_output(["git", *args], cwd=_repo_root(), text=True).strip()


def install_requirements(root: Path, pip=None) -> bool:
    """pip install -r requirements.txt unless this exact file was installed last time."""
    reqs = root / "requirements.txt"
    digest = hashlib.sha256(reqs.read_bytes()).hexdigest()
    marker = root / "artifacts" / ".requirements.sha256"
    if marker.exists() and marker.read_text().strip() == digest:
        print(f"requirements.txt unchanged ({digest[:12]}): nothing to install")
        return False
    print(f"installing requirements.txt ({digest[:12]})", flush=True)
    (pip or (lambda: subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "-r", str(reqs)])))()
    marker.parent.mkdir(parents=True, exist_ok=True)
    marker.write_text(digest)
    return True


def install_constrained(root: Path, requirements: str, constraints: str, pip=None, rc=None) -> bool:
    """R46: user-site copies of runtime packages out, requirements under the constraints, then verified."""
    if str(root) not in sys.path:
        sys.path.insert(0, str(root))
    from ci import runtime_constraints as rc_  # noqa: PLC0415 - only the constrained project has it
    rc = rc or rc_
    reqs, cons = root / requirements, Path(constraints)
    removed = rc.clean(rc.read(cons))
    print(f"user-site copies of runtime packages removed: {', '.join(removed) or 'none'}", flush=True)
    digest = hashlib.sha256(reqs.read_bytes() + cons.read_bytes()).hexdigest()
    marker = root / "artifacts" / ".requirements.sha256"
    done = False
    if removed or not marker.exists() or marker.read_text().strip() != digest:
        print(f"installing {requirements} under {cons.name} ({digest[:12]})", flush=True)
        (pip or (lambda: subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "--user",
                                                "-r", str(reqs), "-c", str(cons)])))()
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.write_text(digest)
        done = True
    else:
        print(f"{requirements} and {cons.name} unchanged ({digest[:12]}): nothing to install")
    problems = rc.verify(rc.read(cons))
    if problems:
        raise RuntimeError(f"R46: runtime packages changed after the install: {'; '.join(problems)}")
    print("runtime packages unchanged (R46)")
    return done


def main() -> int:
    root = _repo_root()
    branch = os.environ.get("GIT_BRANCH", "main")
    expected = os.environ.get("EXPECTED_GIT_SHA", "")
    sha = ""
    if os.environ.get("SPEND_SKIP_GIT", "") != "1":
        git("fetch", "origin", branch)
        git("reset", "--hard", f"origin/{branch}")
        sha = git("rev-parse", "HEAD")
        print(f"project now at {sha} (origin/{branch})")
        if expected and not sha.startswith(expected):
            print(f"expected commit {expected} but origin/{branch} is {sha[:12]} (a newer push?): stopping the chain")
            return 1
    if os.environ.get("PIP_CONSTRAINT"):
        install_constrained(root, os.environ.get("SYNC_REQUIREMENTS", "requirements.txt"), os.environ["PIP_CONSTRAINT"])
    else:
        install_requirements(root)
    return 0


if __name__ == "__main__":
    # CAI Jobs run a script inside a Jupyter kernel wrapper: any SystemExit,
    # even sys.exit(0), is reported as a failure. Only exit on real failure.
    _rc = main()
    if _rc:
        sys.exit(_rc)
