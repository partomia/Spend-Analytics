"""Every sub-ledger CDE job imports with only what rsingh-spend-anl-subl-python-env holds
(cde/resources/requirements.txt + subledger_requirements.txt, on the Spark runtime): build-training-set
failed on the cluster with ModuleNotFoundError sklearn (CDE run 1546)."""

import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
JOBS = sorted((ROOT / "cde" / "jobs" / "subledger").glob("*.py"))
NOT_IN_CDE_ENV = ["sklearn", "mlflow", "impala", "cmlapi", "torch", "sentence_transformers", "chronos",
                  "streamlit"]

PROBE = """
import importlib.abc, runpy, sys
BLOCKED = set(sys.argv[2].split(","))
class Block(importlib.abc.MetaPathFinder):
    def find_spec(self, name, path=None, target=None):
        if name.split(".")[0] in BLOCKED:
            raise ModuleNotFoundError(f"No module named {name!r} (not in the CDE python env)")
sys.meta_path.insert(0, Block())
runpy.run_path(sys.argv[1], run_name="cde_import_probe")
"""


@pytest.mark.parametrize("job", JOBS, ids=[j.stem for j in JOBS])
def test_job_imports_in_the_cde_env(job):
    r = subprocess.run([sys.executable, "-c", PROBE, str(job), ",".join(NOT_IN_CDE_ENV)],
                       cwd=ROOT, capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr[-2000:]


# the sub-ledger CAI jobs and subledger-scorer run on the plain CAI runtime: no Spark add-on (R44)
CAI = sorted((ROOT / "cai" / "subledger" / "jobs").glob("*.py")) + [ROOT / "cai" / "subledger" / "model" / "predict.py"]


@pytest.mark.parametrize("script", CAI, ids=[s.stem for s in CAI])
def test_cai_script_imports_without_spark(script):
    r = subprocess.run([sys.executable, "-c", PROBE, str(script), "pyspark"],
                       cwd=ROOT, capture_output=True, text=True, timeout=120)
    assert r.returncode == 0, r.stderr[-2000:]
