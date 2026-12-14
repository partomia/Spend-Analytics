#!/usr/bin/env python3
"""
D7 last attempt (2026-12-15), only in CAI project rsingh-fed-api. Secrets from .env, never printed.

  echo    isolation test: model poc-echo (federation/rfd/api/poc_echo.py, function echo, no imports), same
          runtime as fed-spend-api, 1 vCPU / 2 GB, 1 replica, default resource group; wait <= 10 min;
          call once with the Application key; stop
  delete-echo   delete the poc-echo model
Writes federation/rfd/logs/d7_attempt_<step>_<UTC>.json.
"""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from dotenv import load_dotenv  # noqa: E402

load_dotenv(ROOT / ".env", override=True)
from ci.cai_jobs import RUNTIME  # noqa: E402
from ci.setup_cai import Workbench, find_project  # noqa: E402

PROJECT = "rsingh-fed-api"
LOGS = ROOT / "federation/rfd/logs"
wb = Workbench(os.environ["SPEND_CAI_HOST"], os.environ["SPEND_CAI_API_KEY"])
PID = find_project(wb, PROJECT)["id"]


def log(msg):
    print(time.strftime("%H:%M:%S", time.gmtime()), msg, flush=True)


def model(name):
    return next((m for m in wb("GET", f"/projects/{PID}/models", params={"page_size": 100}).get("models", [])
                 if m["name"] == name and not m.get("deletion_status")), None)


def build(mid, file_path, fn, script=None, wait=900):
    body = {"project_id": PID, "model_id": mid, "file_path": file_path, "function_name": fn, "kernel": "python3",
            "runtime_identifier": RUNTIME, "comment": "d7 last attempt"}
    if script:
        body["build_script_path"] = script
    b = wb("POST", f"/projects/{PID}/models/{mid}/builds", body=body)
    t0 = time.time()
    while time.time() - t0 < wait:
        st = wb("GET", f"/projects/{PID}/models/{mid}/builds/{b['id']}").get("status", "")
        if st.lower() in ("built", "build failed", "failed", "timedout"):
            break
        time.sleep(15)
    log(f"build {b['id']}: {st} after {int(time.time() - t0)} s")
    return b["id"], st


def deploy(mid, bid, cpu, mem, env=None, wait=600):
    d = wb("POST", f"/projects/{PID}/models/{mid}/builds/{bid}/deployments",
           body={"project_id": PID, "model_id": mid, "build_id": bid, "cpu": cpu, "memory": mem, "replicas": 1,
                 **({"environment": env} if env else {})})
    log(f"deployment {d['id']}: requested {cpu} vCPU / {mem} GB x 1, default resource group")
    t0, st, seen = time.time(), "", []
    while time.time() - t0 < wait:
        st = wb("GET", f"/projects/{PID}/models/{mid}/builds/{bid}/deployments/{d['id']}").get("status", "")
        if not seen or seen[-1][1] != st:
            seen.append((int(time.time() - t0), st))
            log(f"deployment: {st} ({int(time.time() - t0)} s)")
        if st.lower() in ("deployed", "failed", "stopped"):
            break
        time.sleep(10)
    return d["id"], st, seen, int(time.time() - t0)


def stop(mid, bid, did):
    wb("POST", f"/projects/{PID}/models/{mid}/builds/{bid}/deployments/{did}:stop")
    log(f"deployment {did}: stop requested")


def call(mid, req, timeout=120):
    m = wb("GET", f"/projects/{PID}/models/{mid}")
    url = f"https://modelservice.{wb.base.split('://', 1)[1].split('/', 1)[0]}/model"
    t = time.time()
    r = requests.post(url, json={"accessKey": m["access_key"], "request": req}, timeout=timeout,
                      headers={"Authorization": f"Bearer {os.environ['FED_API_KEY']}"})
    try:
        body = r.json()
    except ValueError:
        body = {"text": r.text[:300]}
    return r.status_code, round(time.time() - t, 2), body


def echo():
    out = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "step": "echo isolation test", "runtime": RUNTIME}
    m = model("poc-echo") or wb("POST", f"/projects/{PID}/models", body={
        "project_id": PID, "name": "poc-echo", "disable_authentication": False, "description": "D7 isolation test: echo"})
    out["model_id"] = m["id"]
    bid, bst = build(m["id"], "federation/rfd/api/poc_echo.py", "echo")
    out |= {"build_id": bid, "build_status": bst}
    if bst.lower() == "built":
        did, st, seen, secs = deploy(m["id"], bid, 1, 2)
        out |= {"deployment_id": did, "deployment_status": st, "status_changes": seen, "waited_s": secs}
        if st.lower() == "deployed":
            code, s, body = call(m["id"], {"ping": "poc-echo"})
            out["call"] = {"http": code, "client_s": s, "response": body.get("response", body)}
            log(f"call: HTTP {code} in {s} s, response {json.dumps(out['call']['response'])[:120]}")
        stop(m["id"], bid, did)
    p = LOGS / f"d7_attempt_echo_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json"
    p.write_text(json.dumps(out, indent=1, default=str))
    log(f"saved {p.relative_to(ROOT)}")


def upload(local: Path, path: str):
    r = requests.post(f"{wb.base}/projects/{PID}/files", files={path: (Path(path).name, local.read_bytes())},
                      headers={"Authorization": f"Bearer {os.environ['SPEND_CAI_API_KEY']}"}, timeout=120)
    r.raise_for_status()
    log(f"uploaded {path}")


def download(path: str) -> bytes:
    from urllib.parse import quote
    r = requests.get(f"{wb.base}/projects/{PID}/files/{quote(path, safe='')}:download",
                     headers={"Authorization": f"Bearer {os.environ['SPEND_CAI_API_KEY']}"}, timeout=120)
    r.raise_for_status()
    return r.content


def diag():
    """The replica's start and first call, reproduced in a CAI job (same project, same runtime)."""
    upload(ROOT / "federation/rfd/api/d7_diag.py", "federation/rfd/api/d7_diag.py")
    jobs = {j["name"]: j for j in wb("GET", f"/projects/{PID}/jobs", params={"page_size": 100}).get("jobs", [])}
    job = jobs.get("d7-diag") or wb("POST", f"/projects/{PID}/jobs", body={
        "name": "d7-diag", "script": "federation/rfd/api/d7_diag.py", "cpu": 1, "memory": 2,
        "runtime_identifier": RUNTIME, "arguments": "", "kill_on_timeout": True, "timeout": 900})
    env = {k: os.environ[k] for k in ("TRINO_HOST", "TRINO_PORT", "TRINO_USER", "TRINO_PASSWORD")}
    run = wb("POST", f"/projects/{PID}/jobs/{job['id']}/runs", body={"environment": env})
    log(f"job d7-diag run {run['id']}: started")
    t0, st = time.time(), ""
    while time.time() - t0 < 900:
        st = wb("GET", f"/projects/{PID}/jobs/{job['id']}/runs/{run['id']}").get("status", "")
        if st.upper().replace("ENGINE_", "") in ("SUCCEEDED", "FAILED", "TIMEDOUT", "STOPPED"):
            break
        time.sleep(15)
    log(f"job run: {st} after {int(time.time() - t0)} s")
    try:
        res = json.loads(download("federation/rfd/api/d7_diag_out.json"))
    except Exception as e:  # noqa: BLE001
        res = {"download_error": str(e)[:200]}
    out = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "job_run_status": st, "diag": res}
    p = LOGS / f"d7_attempt_diag_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json"
    p.write_text(json.dumps(out, indent=1, default=str))
    for s_ in res.get("steps", []):
        log(f"  {'ok ' if s_['ok'] else 'ERR'} {s_['step']}: {json.dumps(s_.get('result', s_.get('error')), default=str)[:300]}")
    log(f"saved {p.relative_to(ROOT)}")


def fed():
    """fed-spend-api: a fresh build, deployed with the current TRINO_* (the old deployment pointed at the deleted
    warehouse), 1 vCPU / 2 GB x 1 like poc-echo, default resource group; wait <= 15 min. Left running if deployed."""
    m = model("fed-spend-api")
    bid, bst = build(m["id"], "federation/rfd/api/predict.py", "predict", "federation/rfd/api/cdsw-build.sh")
    out = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "step": "fed-spend-api rebuild + deploy",
           "model_id": m["id"], "build_id": bid, "build_status": bst}
    if bst.lower() == "built":
        env = {k: os.environ[k] for k in ("TRINO_HOST", "TRINO_PORT", "TRINO_USER", "TRINO_PASSWORD")}
        did, st, seen, secs = deploy(m["id"], bid, 1, 2, env=env, wait=900)
        out |= {"deployment_id": did, "deployment_status": st, "status_changes": seen, "waited_s": secs}
        if st.lower() != "deployed":
            stop(m["id"], bid, did)
    p = LOGS / f"d7_attempt_fed_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json"
    p.write_text(json.dumps(out, indent=1, default=str))
    log(f"saved {p.relative_to(ROOT)}")


def demo():
    """On a deployed fed-spend-api: the two parameter calls, 20 calls at concurrency 2 and 20 at 4, the identity
    check. Saves evidence/rfd2b/d7_deployed_<UTC>.json."""
    import glob
    from concurrent.futures import ThreadPoolExecutor
    m = model("fed-spend-api")
    out = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "model": "fed-spend-api", "project": PROJECT,
           "calls": [], "load": {}}
    for req in ({"zone": "South", "min_spend": 500}, {"zone": "West", "min_spend": 5000}):
        code, s, body = call(m["id"], req, timeout=300)
        r = body.get("response", body)
        rows = r.get("rows", []) if isinstance(r, dict) else []
        c = {"request": req, "http": code, "client_s": s, "row_count": r.get("row_count") if isinstance(r, dict) else None,
             "customers": sum(x[4] for x in rows) if rows else None,
             "spend_90d_sum": round(sum(x[6] for x in rows if x[6] is not None), 2) if rows else None,
             "trino_query_id": r.get("trino_query_id") if isinstance(r, dict) else None,
             "trino_user": r.get("trino_user") if isinstance(r, dict) else None,
             "server": r.get("server") if isinstance(r, dict) else None,
             "error": None if code == 200 else json.dumps(r)[:300]}
        out["calls"].append(c)
        log(f"call {req}: HTTP {code} {s} s rows {c['row_count']} customers {c['customers']} qid {c['trino_query_id']} server {c['server']}")
    zones = ("South", "West", "North", "East", "Central", "North-East")
    for conc in (2, 4):
        def one(i):
            code, s, body = call(m["id"], {"zone": zones[i % 6], "min_spend": 500}, timeout=300)
            return code, s
        t0 = time.time()
        with ThreadPoolExecutor(conc) as ex:
            res = list(ex.map(one, range(20)))
        lat = sorted(s for c_, s in res if c_ == 200)
        q = lambda p: lat[min(len(lat) - 1, int(round(p * (len(lat) - 1))))] if lat else None  # noqa: E731
        out["load"][str(conc)] = {"calls": 20, "concurrency": conc, "ok": len(lat), "errors": 20 - len(lat),
                                  "p50_s": q(0.5), "p95_s": q(0.95), "max_s": lat[-1] if lat else None,
                                  "wall_s": round(time.time() - t0, 1),
                                  "error_codes": sorted({c_ for c_, _ in res if c_ != 200})}
        log(f"load c={conc}: {out['load'][str(conc)]}")
    loc = sorted(glob.glob(str(ROOT / "federation/rfd/evidence/rfd2b/d7_params_local_*.json")))
    ref = json.loads(Path(loc[-1]).read_text())["calls"] if loc else []
    out["identity"] = {
        "trino_user_in_responses": sorted({c["trino_user"] for c in out["calls"] if c["trino_user"]}),
        "service_user_is_TRINO_USER": all(c["trino_user"] == os.environ["TRINO_USER"] for c in out["calls"] if c["trino_user"]),
        "same_rows_and_customers_as_the_service_user_run_locally": [
            (c["row_count"], c["customers"]) == (r_["row_count"], r_["customers"]) for c, r_ in zip(out["calls"], ref)],
        "note": "every call runs as the service user (TRINO_USER); its Ranger policies (manager: no row filter, clear "
                "values) apply, not the caller's"}
    p = ROOT / f"federation/rfd/evidence/rfd2b/d7_deployed_{time.strftime('%Y%m%dT%H%M%SZ', time.gmtime())}.json"
    p.write_text(json.dumps(out, indent=1, default=str))
    log(f"identity: {out['identity']}")
    log(f"saved {p.relative_to(ROOT)}")


def delete_echo():
    m = model("poc-echo")
    if m:
        wb("DELETE", f"/projects/{PID}/models/{m['id']}")
        log(f"model poc-echo {m['id']}: deleted")


if __name__ == "__main__":
    {"echo": echo, "diag": diag, "fed": fed, "demo": demo, "delete-echo": delete_echo}[sys.argv[1]]()
