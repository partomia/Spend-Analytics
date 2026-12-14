#!/usr/bin/env python3
"""
D7: deploy the REST API (CAI model fed-spend-api in a NEW project rsingh-fed-api; never a Spend or
sub-ledger project). Idempotent: finds by name, creates only what is missing.

  1. project rsingh-fed-api from this repo at branch demo/trino-federation (git_ref)
  2. model fed-spend-api (authentication on)
  3. build: federation/rfd/api/predict.py, function predict, build script federation/rfd/api/cdsw-build.sh
  4. deployment: 1 vCPU / 4 GB x 2 replicas on the Second Resource Group (id 3), environment
     TRINO_HOST / TRINO_PORT / TRINO_USER / TRINO_PASSWORD from .env (sent, never printed)

  set -a; source .env; set +a
  .venv/bin/python federation/rfd/api/deploy_api.py [--status] [--rebuild]
Writes the endpoint URL (not the key) to federation/rfd/logs/d7_endpoint.json.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from ci.cai_jobs import RUNTIME  # noqa: E402
from ci.setup_cai import Workbench, find_project  # noqa: E402

PROJECT, MODEL, BRANCH = "rsingh-fed-api", "fed-spend-api", "demo/trino-federation"
GIT_URL = "https://github.com/partomia/Spend-Analytics"
SIZE = {"cpu": 1, "memory": 4, "replicas": 2, "resource_group_id": 3}   # 3 = Second Resource Group
ENV_KEYS = ("TRINO_HOST", "TRINO_PORT", "TRINO_USER", "TRINO_PASSWORD")


def project(wb) -> dict:
    p = find_project(wb, PROJECT)
    if p:
        return p
    p = wb("POST", "/projects", body={"name": PROJECT, "template": "git", "git_url": GIT_URL, "git_ref": BRANCH,
                                       "visibility": "private", "default_project_engine_type": "ml_runtime",
                                       "description": "RFD PoC D7: the federated D3 query as a REST API (Trino)"})
    print(f"project {PROJECT}: created ({p['id']}), cloning {BRANCH}", end="", flush=True)
    for _ in range(90):
        st = str(wb("GET", f"/projects/{p['id']}").get("creation_status", "")).lower()
        if st in ("success", "succeeded", ""):
            break
        if "fail" in st or "error" in st:
            raise SystemExit(f"\nproject creation {st}")
        print(".", end="", flush=True)
        time.sleep(5)
    print(" done")
    return p


def model(wb, pid: str) -> dict:
    m = next((m for m in wb("GET", f"/projects/{pid}/models", params={"page_size": 100}).get("models", [])
              if m["name"] == MODEL and not m.get("deletion_status")), None)
    if m:
        return m
    m = wb("POST", f"/projects/{pid}/models", body={"project_id": pid, "name": MODEL, "disable_authentication": False,
                                                     "description": "D3 federated query (Iceberg + Oracle) via Trino, bind parameters"})
    print(f"model {MODEL}: created ({m['id']})")
    return wb("GET", f"/projects/{pid}/models/{m['id']}")


def builds(wb, pid, mid):
    return wb("GET", f"/projects/{pid}/models/{mid}/builds", params={"page_size": 10, "sort": "-created_at"}).get("model_builds", [])


def deployments(wb, pid, mid, bid):
    return wb("GET", f"/projects/{pid}/models/{mid}/builds/{bid}/deployments", params={"page_size": 10}).get("model_deployments", [])


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--rebuild", action="store_true")
    ap.add_argument("--replicas", type=int, default=SIZE["replicas"])
    ap.add_argument("--rg", type=int, default=SIZE["resource_group_id"], help="resource group id: 0 = models' default (as spend-scorer), 3 Second, 1 default_settings")
    ap.add_argument("--stop", action="store_true", help="stop every live deployment of the model (one at a time rule)")
    ap.add_argument("--wait", type=int, default=900, help="seconds to wait for 'deployed'")
    a = ap.parse_args()
    SIZE.update(replicas=a.replicas, resource_group_id=a.rg)
    wb = Workbench(os.environ["SPEND_CAI_HOST"], os.environ["SPEND_CAI_API_KEY"])
    if a.status:
        p = find_project(wb, PROJECT)
        if not p:
            print("no project"); return 1
        m = model(wb, p["id"])
        for b in builds(wb, p["id"], m["id"])[:3]:
            print("build", b["id"], b.get("status"), b.get("created_at"))
            for d in deployments(wb, p["id"], m["id"], b["id"]):
                print("  deployment", d["id"], d.get("status"), d.get("cpu"), d.get("memory"), d.get("replicas"),
                      "rg", d.get("resource_group_id"), d.get("created_at"))
        return 0
    p = project(wb)
    pid = p["id"]
    m = model(wb, pid)
    bl = builds(wb, pid, m["id"])
    if a.stop:
        for b0 in bl:
            for d in deployments(wb, pid, m["id"], b0["id"]):
                if d.get("status", "").lower() in ("deployed", "deploying", "pending"):
                    wb("POST", f"/projects/{pid}/models/{m['id']}/builds/{b0['id']}/deployments/{d['id']}:stop")
                    print(f"deployment {d['id']}: stop requested (was {d['status']}, {d.get('replicas')} replicas, rg {d.get('resource_group_id')})")
        return 0
    if not bl or a.rebuild:
        b = wb("POST", f"/projects/{pid}/models/{m['id']}/builds", body={
            "project_id": pid, "model_id": m["id"], "file_path": "federation/rfd/api/predict.py",
            "function_name": "predict", "kernel": "python3", "runtime_identifier": RUNTIME,
            "build_script_path": "federation/rfd/api/cdsw-build.sh", "comment": f"{BRANCH}",
            "resource_group_id": SIZE["resource_group_id"]})
        print(f"build {b['id']}: started")
    else:
        b = bl[0]
    while True:
        st = wb("GET", f"/projects/{pid}/models/{m['id']}/builds/{b['id']}").get("status", "")
        if st.lower() in ("built", "build failed", "failed", "timedout"):
            break
        print(f"build {b['id']}: {st}", flush=True)
        time.sleep(20)
    print(f"build {b['id']}: {st}")
    if st.lower() != "built":
        return 1
    live = [d for d in deployments(wb, pid, m["id"], b["id"]) if d.get("status", "").lower() in ("deployed", "deploying", "pending")]
    if not live:
        env = {k: os.environ[k] for k in ENV_KEYS}
        d = wb("POST", f"/projects/{pid}/models/{m['id']}/builds/{b['id']}/deployments",
               body={"project_id": pid, "model_id": m["id"], "build_id": b["id"], "cpu": SIZE["cpu"],
                     "memory": SIZE["memory"], "replicas": SIZE["replicas"], "environment": env,
                     # 0 = the workspace default for models (every working model here has 0); omit the field
                     **({"resource_group_id": SIZE["resource_group_id"]} if SIZE["resource_group_id"] else {})})
        print(f"deployment {d['id']}: requested {SIZE}")
    t0 = time.time()
    while time.time() - t0 < a.wait:
        ds = deployments(wb, pid, m["id"], b["id"])
        ds = sorted(ds, key=lambda d: d.get("created_at", ""), reverse=True)
        st = ds[0].get("status", "") if ds else "?"
        if st.lower() in ("deployed", "failed", "stopped"):
            break
        print(f"deployment: {st} ({int(time.time() - t0)} s)", flush=True)
        time.sleep(20)
    print(f"deployment: {st} after {int(time.time() - t0)} s")
    host = wb.base.split("://", 1)[1].split("/", 1)[0]
    out = {"url": f"https://modelservice.{host}/model", "project_id": pid, "model_id": m["id"], "build_id": b["id"],
           "deployment_status": st, "replicas": SIZE["replicas"], "resource_group_id": SIZE["resource_group_id"], "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    (ROOT / "federation/rfd/logs/d7_endpoint.json").write_text(json.dumps(out, indent=1))
    return 0 if st.lower() == "deployed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
