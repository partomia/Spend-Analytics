"""
D7 diagnosis, run as a CAI job in project rsingh-fed-api on the model's runtime: reproduces what a
fed-spend-api replica does (install what cdsw-build.sh installs, import predict.py, call predict) using
only the TRINO_* environment variables the job run is given. Writes federation/rfd/api/d7_diag_out.json
(no secrets: host names are reported as reachable or not, the password never).
"""
import importlib.util
import json
import os
import socket
import subprocess
import sys
import time
import traceback

out = {"at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "python": sys.version.split()[0],
       "env_names": sorted(k for k in os.environ if k.startswith("TRINO_")), "steps": []}


def step(name, fn):
    t = time.time()
    try:
        r = fn()
        out["steps"].append({"step": name, "ok": True, "s": round(time.time() - t, 2), "result": r})
    except Exception as e:  # noqa: BLE001
        out["steps"].append({"step": name, "ok": False, "s": round(time.time() - t, 2),
                             "error": f"{type(e).__name__}: {str(e)[:400]}",
                             "trace": traceback.format_exc()[-1200:].replace(os.environ.get("TRINO_PASSWORD", "\0"), "***")})


here = os.path.join(os.getcwd(), "federation/rfd/api")
step("files present", lambda: {f: os.path.exists(os.path.join(here, f)) for f in ("predict.py", "cdsw-build.sh")})
step("trino installed before build", lambda: importlib.util.find_spec("trino") is not None)
step("cdsw-build.sh (as the model build runs it)",
     lambda: subprocess.run(["bash", os.path.join(here, "cdsw-build.sh")], capture_output=True, text=True, timeout=600).returncode)
step("cml.models_v1 importable", lambda: importlib.util.find_spec("cml.models_v1") is not None)
step("DNS of TRINO_HOST", lambda: socket.gethostbyname(os.environ["TRINO_HOST"]) and "resolves")
step("TCP to TRINO_HOST:TRINO_PORT",
     lambda: socket.create_connection((os.environ["TRINO_HOST"], int(os.environ.get("TRINO_PORT", 443))), timeout=10).close() or "connected")


def load_and_call():
    sys.path.insert(0, here)
    spec = importlib.util.spec_from_file_location("predict", os.path.join(here, "predict.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    fn = getattr(mod, "predict")
    r = fn({"zone": "South", "min_spend": 500})
    if isinstance(r, str):
        r = json.loads(r)
    return {"type": type(fn).__name__, "row_count": r.get("row_count"), "trino_query_id": r.get("trino_query_id"),
            "trino_user": r.get("trino_user"), "server": r.get("server"), "keys": sorted(r)[:20]}


step("import predict.py and call predict({'zone': 'South', 'min_spend': 500})", load_and_call)
with open(os.path.join(here, "d7_diag_out.json"), "w") as f:
    json.dump(out, f, indent=1, default=str)
print(json.dumps(out, default=str)[:3000])

# API v2 lists project files but does not return their content here: one empty marker file per step,
# the result in its name (no secrets), readable through the file listing
import re  # noqa: E402
mdir = os.path.join(here, "d7_diag_result")
os.makedirs(mdir, exist_ok=True)
for f in os.listdir(mdir):
    os.remove(os.path.join(mdir, f))
for i, s in enumerate(out["steps"], 1):
    txt = json.dumps(s.get("result") if s["ok"] else s.get("error"), default=str)
    name = f"{i:02d}_{'ok' if s['ok'] else 'ERR'}_{s['step'][:28]}__{txt}"
    open(os.path.join(mdir, re.sub(r"[^A-Za-z0-9_.=,:-]+", "-", name)[:200] + ".txt"), "w").close()
