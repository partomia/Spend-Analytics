"""Compare a CDE Spark job's wanted spec with `cde job describe` output (standard library only).

  cde job describe --name X | python3 cde/scripts/job_spec_diff.py --file F --repo R --python-env P \
      --driver-cores 4 ... --conf k=v ... --arg=--db-prefix --arg=rsingh_spend_anl

Prints "unchanged" (exit 0) or "changed: <field> ..." (exit 1). The wanted spec is what
deploy_subl_jobs.sh passes to `cde job create`; CDE stores the executor counts as
spark.dynamicAllocation.* conf and adds spark.pyspark.python itself.
"""

from __future__ import annotations

import argparse
import json
import sys

CDE_ADDED_CONF = {"spark.pyspark.python"}


def wanted(a: argparse.Namespace) -> dict:
    conf = dict(kv.split("=", 1) for kv in a.conf)
    conf.update({"spark.dynamicAllocation.minExecutors": str(a.min_executors),
                 "spark.dynamicAllocation.initialExecutors": str(a.initial_executors),
                 "spark.dynamicAllocation.maxExecutors": str(a.max_executors)})
    return {"type": "spark", "file": a.file, "args": list(a.arg), "driverCores": int(a.driver_cores),
            "driverMemory": a.driver_memory, "executorCores": int(a.executor_cores),
            "executorMemory": a.executor_memory, "pythonEnvResourceName": a.python_env, "conf": conf,
            "mounts": [{"dirPrefix": "/", "resourceName": a.repo}]}


def have(job: dict) -> dict:
    s = job.get("spark") or {}
    conf = {k: str(v) for k, v in (s.get("conf") or {}).items() if k not in CDE_ADDED_CONF}
    mounts = [{"dirPrefix": m.get("dirPrefix", "/"), "resourceName": m.get("resourceName")}
              for m in job.get("mounts") or []]
    return {"type": job.get("type"), "file": s.get("file"), "args": list(s.get("args") or []),
            "driverCores": s.get("driverCores"), "driverMemory": s.get("driverMemory"),
            "executorCores": s.get("executorCores"), "executorMemory": s.get("executorMemory"),
            "pythonEnvResourceName": s.get("pythonEnvResourceName"), "conf": conf, "mounts": mounts}


def diff(want: dict, got: dict) -> list[str]:
    out = [k for k in want if k != "conf" and want[k] != got.get(k)]
    conf_w, conf_g = want["conf"], got.get("conf") or {}
    out += [f"conf.{k}" for k in sorted(set(conf_w) | set(conf_g)) if conf_w.get(k) != conf_g.get(k)]
    return out


def parse(argv=None) -> argparse.Namespace:
    p = argparse.ArgumentParser()
    for f in ("file", "repo", "python-env", "driver-cores", "driver-memory", "executor-cores", "executor-memory",
              "min-executors", "initial-executors", "max-executors"):
        p.add_argument(f"--{f}", required=True)
    p.add_argument("--conf", action="append", default=[])
    p.add_argument("--arg", action="append", default=[])
    return p.parse_args(argv)


def main(argv=None) -> int:
    changed = diff(wanted(parse(argv)), have(json.load(sys.stdin)))
    print(f"changed: {' '.join(changed)}" if changed else "unchanged")
    return 1 if changed else 0


if __name__ == "__main__":
    sys.exit(main())
