#!/usr/bin/env python3
"""
Deploy subledger-scorer (Phase 5b step 3) from the registered champion: the CAI Registry's
subledger-match version (the highest, or --version) names the champion by its local_run_id (the
version's MLflow run params; CAI 2.1 keeps no tags on a version). A build of
cai/subledger/model/predict.py (cai/subledger/model/cdsw-build.sh) is deployed with
SUBL_SCORER_LOCAL_RUN_ID / SUBL_SCORER_REGISTRY_VERSION in its environment, so the replica serves that
champion or fails to start, and ci/model_deploy.py redeploys the last good build when a new one fails.

A build's git snapshot leaves out the gitignored file store, so the champion is exported into the build
first (subledger/champion_bundle.py): a build runs only in a CAI engine of the project, the job
subl-deploy-scorer; from a laptop the script stops before building (--dry-run and the no-op still work).

Idempotent: a deployment already up for the same registered version (its environment's
SUBL_SCORER_LOCAL_RUN_ID / SUBL_SCORER_REGISTRY_VERSION) is left alone, "champion unchanged, no deploy"
(exit 0; the nightly DAG's subl-deploy-scorer job, cai/subledger/jobs/deploy_scorer.py), or with --refresh
restarted so its replicas load the newest as_of. Creates the model (authentication on) when it is missing.
Standard library only. In a CAI engine it calls the API with the engine's own key (CDSW_APIV2_KEY).

  set -a; source .env; set +a
  python ci/deploy_subl_scorer.py --dry-run     # SUBL_CAI_API_KEY (SUBL_CAI_HOST / SPEND_CAI_HOST)
  python ci/deploy_subl_scorer.py

Exit codes: 0 serving the registered version; 1 the new build (or the restart) failed, the fallback's
result printed; 2 nothing registered.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ci import model_deploy  # noqa: E402
from ci.cai_jobs import RUNTIME  # noqa: E402
from ci.cai_profiles import SUBLEDGER  # noqa: E402
from ci.setup_cai import Workbench, find_project, host  # noqa: E402

REGISTERED = "subledger-match"
BUILD_SCRIPT = "cai/subledger/model/cdsw-build.sh"
# the job subl-deploy-scorer waits for both inside its own timeout (ci/cai_profiles.py), itself inside the
# DAG's deploy limit (cde/dags/subledger_dag.py CAI_JOBS); a build and its deployment take ~2 min
NEW_DEADLINE_S, FALLBACK_DEADLINE_S = 25 * 60, 15 * 60
# a new deployment "deploying" this long with no healthy replica is a failure: fall back then, not at 25 min
STALL_MIN = 8


def stall_s(arg: float | None = None) -> float:
    """--stall-min, else SUBL_DEPLOY_STALL_MIN, else STALL_MIN, in seconds."""
    v = arg if arg is not None else os.environ.get("SUBL_DEPLOY_STALL_MIN") or STALL_MIN
    return float(v) * 60


def _kv(items) -> dict:
    return {i.get("key"): i.get("value") for i in items or []}


def registered(wb: Workbench, number: int | None = None) -> dict | None:
    """{model_id, number, version_id, local_run_id} of the version asked for (default: the highest)."""
    reg = next((m for m in wb("GET", "/registry/models", params={"page_size": 100}).get("models", [])
                if m.get("name") == REGISTERED), None)
    if reg is None:
        return None
    versions, token = [], ""
    while True:
        page = wb("GET", f"/registry/models/{reg['model_id']}",
                  params={"page_size": 100, **({"page_token": token} if token else {})})
        versions += page.get("model_versions") or []
        token = page.get("next_page_token") or ""
        if not token:
            break
    pick = [v for v in versions if number is None or v.get("number") == number]
    if not pick:
        return None
    v = max(pick, key=lambda x: x.get("number") or 0)
    meta = v.get("model_version_metadata") or {}
    run = _kv((meta.get("mlflow_metadata") or {}).get("params")) | _kv(meta.get("tags"))
    return {"model_id": reg["model_id"], "number": v.get("number"), "version_id": v.get("model_version_id"),
            "local_run_id": run.get("local_run_id"), "cai_run_id": (meta.get("mlflow_metadata") or {}).get("run_id")}


def pinned_env(version: dict) -> dict:
    return {"SUBL_SCORER_LOCAL_RUN_ID": version["local_run_id"], "SUBL_SCORER_REGISTRY_VERSION": str(version["number"])}


def export_champion(version: dict) -> dict:
    """The registered version's champion into the build (subledger/champion_bundle.py); only a CAI
    engine of the project sees its file store."""
    if not os.environ.get("CDSW_PROJECT_ID"):
        raise SystemExit("a build needs the champion exported from the CAI project's file store: run the CAI "
                         "job subl-deploy-scorer (or this script in a rsingh-subledger session)")
    from subledger import champion_bundle
    return champion_bundle.export(version["local_run_id"], serving_as_of=serving_as_of())


def serving_as_of(timeout_s: float = 60):
    """R48: the latest dq-passed as_of, recorded in the bundle so the replica starts on it without an Impala
    call; None (the replica then starts on the champion's gate as_of) when Impala does not answer."""
    from subledger import gold_reader, scorer
    try:
        gold = gold_reader.connect()
        v = scorer.bounded(lambda: scorer.latest_passed_as_of(gold), timeout_s, "the latest dq-passed as_of query")
        print(f"serving as_of for the bundle: {v}")
        return v
    except Exception as e:  # noqa: BLE001
        print(f"serving as_of not read ({type(e).__name__}: {e}): the replica starts on the champion's as_of")
        return None


def workbench() -> Workbench:
    """The caller's key (.env), else, in a CAI engine, the engine's."""
    if os.environ.get(SUBLEDGER.key_env):
        return Workbench(host(SUBLEDGER), os.environ[SUBLEDGER.key_env])
    if os.environ.get("CDSW_APIV2_KEY") and os.environ.get("CDSW_DOMAIN"):
        return Workbench(f"https://{os.environ['CDSW_DOMAIN']}", os.environ["CDSW_APIV2_KEY"])
    raise SystemExit(f"set {SUBLEDGER.key_env} (source .env) first")


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--version", type=int, default=None, help="registered version (default: the highest)")
    p.add_argument("--refresh", action="store_true",
                   help="already serving the version: restart it so it loads the newest as_of")
    p.add_argument("--rebuild", action="store_true",
                   help="build and deploy even when the version already serves (a scorer code change)")
    p.add_argument("--stall-min", type=float, default=None,
                   help=f"fall back when the new deployment is deploying with no healthy replica this long "
                        f"(default SUBL_DEPLOY_STALL_MIN or {STALL_MIN})")
    args, _ = p.parse_known_args(argv)
    wb = workbench()
    pid = find_project(wb, SUBLEDGER.name)["id"]
    version = registered(wb, args.version)
    if version is None or not version.get("local_run_id"):
        print(f"{REGISTERED}{f' version {args.version}' if args.version else ''} is not registered "
              f"(or names no local_run_id): run subl-model-evaluation with SUBL_EVAL_REGISTER=1")
        return 2
    print(f"registered: {REGISTERED} version {version['number']} ({version['version_id']}), "
          f"local_run_id {version['local_run_id']}")
    m, base = SUBLEDGER.model, f"/projects/{pid}/models"
    model = next((x for x in wb("GET", base, params={"page_size": 100}).get("models", [])
                  if x["name"] == m["name"] and not x.get("deletion_status")), None)
    env = pinned_env(version)
    if model is not None:
        up = model_deploy.serving(wb, base, model["id"])
        now = model_deploy.environment(up[1]) if up else {}
        if up and all(now.get(k) == v for k, v in env.items()) and not args.rebuild:
            print(f"{m['name']}: already serving version {version['number']} (build {up[0]['id']}, "
                  f"deployment {up[1]['id']})")
            if not args.refresh or args.dry_run:
                print("champion unchanged, no deploy")
                return 0
            out = model_deploy.restart(wb, pid, model["id"])
            print(json.dumps({"model": m["name"], "registered_version": version["number"], "restart": True, **out}))
            return 0 if out["ok"] else 1
    if args.dry_run:
        print(f"would {'create ' + m['name'] + ' and ' if model is None else ''}build {m['file']} "
              f"({BUILD_SCRIPT}) and deploy it ({m['cpu']} vCPU / {m['memory']} GB) with {sorted(env)}")
        return 0
    meta = export_champion(version)
    print(f"champion exported: run {meta.get('run_id')}, file-store v{meta.get('version')}, {meta.get('packages')}")
    if model is None:
        model = wb("POST", base, body={"project_id": pid, "name": m["name"], "description": m["description"],
                                       "disable_authentication": False})
        print(f"{m['name']}: created ({model['id']})")
    build = {"file_path": m["file"], "function_name": "predict", "kernel": "python3", "runtime_identifier": RUNTIME,
             "build_script_path": BUILD_SCRIPT,
             "comment": f"{REGISTERED} v{version['number']} (local run {version['local_run_id'][:12]})"}
    cfg = {"cpu": m["cpu"], "memory": m["memory"], "replicas": 1, "environment": env}
    out = model_deploy.deploy(wb, pid, model["id"], build, cfg, deadline_s=NEW_DEADLINE_S,
                              fallback_deadline_s=FALLBACK_DEADLINE_S, stall_s=stall_s(args.stall_min))
    print(json.dumps({"model": m["name"], "registered_version": version["number"], **out}))
    return 0 if out["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
