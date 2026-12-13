#!/usr/bin/env python3
"""Wait for a CDE run to finish, then save its driver stdout to federation/rfd/logs/cde_run_<id>.log.

  .venv/bin/python federation/rfd/cde_wait.py <run-id>
"""
import json
import subprocess
import sys
import time
from pathlib import Path

rid = sys.argv[1]
logs = Path(__file__).resolve().parent / "logs"
t0 = time.time()
while True:
    r = json.loads(subprocess.run(["cde", "run", "describe", "--id", rid], capture_output=True, text=True).stdout)
    if r["status"] not in ("starting", "running"):
        break
    time.sleep(30)
out = subprocess.run(["cde", "run", "logs", "--id", rid, "--type", "driver/stdout"], capture_output=True, text=True).stdout
(logs / f"cde_run_{rid}.log").write_text(out)
sp = r.get("spark") or {}
print(json.dumps({"id": rid, "status": r["status"], "started": r.get("started"), "ended": r.get("ended"),
                  "waited_s": round(time.time() - t0)}))
print("\n".join(l for l in out.splitlines() if l.startswith("[")))
err_all = subprocess.run(["cde", "run", "logs", "--id", rid, "--type", "driver/stderr"], capture_output=True,
                         text=True).stdout
(logs / f"cde_run_{rid}.stderr.log").write_text(err_all)
print(json.dumps({"executors_registered": err_all.count("Registered executor"),
                  "executors_removed": err_all.count("Removed executor") + err_all.count("Executor lost")}))
if r["status"] != "succeeded":
    err = subprocess.run(["cde", "run", "logs", "--id", rid, "--type", "driver/stderr"], capture_output=True, text=True).stdout
    print("\n".join(err.splitlines()[-40:]))
