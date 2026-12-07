"""cde/scripts/job_spec_diff.py: deploy_subl_jobs.sh recreates a job only when its spec changed."""

import copy
import importlib.util
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
spec = importlib.util.spec_from_file_location("job_spec_diff", ROOT / "cde" / "scripts" / "job_spec_diff.py")
jsd = importlib.util.module_from_spec(spec)
spec.loader.exec_module(jsd)

ARGV = ["--file", "cde/jobs/subledger/generate_settlement.py", "--repo", "rsingh-spend-anl-subl-pipeline",
        "--python-env", "rsingh-spend-anl-subl-python-env", "--driver-cores", "4", "--driver-memory", "16g",
        "--executor-cores", "4", "--executor-memory", "16g", "--min-executors", "1", "--initial-executors", "2",
        "--max-executors", "8", "--conf", "spark.sql.shuffle.partitions=256", "--conf", "spark.sql.adaptive.enabled=true",
        "--conf", "spark.sql.adaptive.coalescePartitions.enabled=true", "--conf", "spark.driver.maxResultSize=4g",
        "--arg=--db-prefix", "--arg=rsingh_spend_anl"]

# `cde job describe --name rsingh-spend-anl-subl-generate-settlement`, 2026-12-07 (fields used)
DESCRIBED = {
    "name": "rsingh-spend-anl-subl-generate-settlement", "type": "spark",
    "spark": {"file": "cde/jobs/subledger/generate_settlement.py", "args": ["--db-prefix", "rsingh_spend_anl"],
              "driverMemory": "16g", "driverCores": 4, "executorMemory": "16g", "executorCores": 4,
              "pythonEnvResourceName": "rsingh-spend-anl-subl-python-env",
              "conf": {"spark.driver.maxResultSize": "4g", "spark.dynamicAllocation.initialExecutors": "2",
                       "spark.dynamicAllocation.maxExecutors": "8", "spark.dynamicAllocation.minExecutors": "1",
                       "spark.pyspark.python": "python3", "spark.sql.adaptive.coalescePartitions.enabled": "true",
                       "spark.sql.adaptive.enabled": "true", "spark.sql.shuffle.partitions": "256"}},
    "mounts": [{"dirPrefix": "/", "resourceName": "rsingh-spend-anl-subl-pipeline"}],
    "schedule": {"enabled": False, "user": "rsingh"},
}


def _diff(job):
    return jsd.diff(jsd.wanted(jsd.parse(ARGV)), jsd.have(job))


def test_deployed_job_is_unchanged():
    assert _diff(DESCRIBED) == []


def test_each_kind_of_change_is_seen():
    cases = {
        "file": lambda j: j["spark"].update(file="cde/jobs/subledger/other.py"),
        "args": lambda j: j["spark"].update(args=["--db-prefix", "x"]),
        "executorMemory": lambda j: j["spark"].update(executorMemory="24g"),
        "conf.spark.dynamicAllocation.maxExecutors": lambda j: j["spark"]["conf"].update(
            {"spark.dynamicAllocation.maxExecutors": "12"}),
        "conf.spark.sql.shuffle.partitions": lambda j: j["spark"]["conf"].pop("spark.sql.shuffle.partitions"),
        "conf.spark.extra": lambda j: j["spark"]["conf"].update({"spark.extra": "1"}),
        "mounts": lambda j: j.update(mounts=[{"dirPrefix": "/", "resourceName": "other-repo"}]),
        "pythonEnvResourceName": lambda j: j["spark"].update(pythonEnvResourceName="other-env"),
    }
    for field, change in cases.items():
        job = copy.deepcopy(DESCRIBED)
        change(job)
        assert _diff(job) == [field], field
