#!/usr/bin/env python3
"""
One-off CAI setup over the API v2, from a laptop or a CAI session. Idempotent:
each step finds by name first and only creates what is missing. --profile picks the
project (ci/cai_profiles.py): spend (default, rsingh-spend-analytics) or subledger
(rsingh-subledger).

  1. The profile's project from this GitHub repo, if absent; waits for the clone.
  2. Project environment variables: the profile's (HF_HOME; GIT_BRANCH for the sub-ledger)
     and its Impala user and password (SPEND_IMPALA_* / SUBL_IMPALA_*, from the caller's
     environment, never printed).
  3. The profile's jobs (script, vCPU, memory, runtime, runtime add-ons, no arguments); a job
     with a parent runs after it (a CAI job dependency), the others are manual; an existing
     job is resized and re-parented to match.
  4. The profile's model (authentication on), built and deployed once; its URL and access key
     become <PREFIX>_URL / _ACCESS_KEY in the project environment, with <PREFIX>_API_KEY (a
     Model API key) when the caller sets it (SPEND_ENDPOINT_* / SUBL_ENDPOINT_*).
  5. The profile's application (Spend Insights Console; none for the sub-ledger yet), once
     <PREFIX>_API_KEY is set.

Prints the project and job IDs for the Airflow Variables. Standard library only.

  set -a; source .env; set +a
  python ci/setup_cai.py              # SPEND_CAI_HOST, SPEND_CAI_API_KEY, SPEND_IMPALA_*
  python ci/setup_cai.py --dry-run    # what would be created
  python ci/setup_cai.py --profile subledger --dry-run   # SUBL_CAI_API_KEY, SUBL_IMPALA_*
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ci.cai_jobs import RUNTIME  # noqa: E402
from ci.cai_profiles import PROFILES, SPEND, Profile  # noqa: E402
from ci.trigger_cai_pipeline import Api  # noqa: E402

CAI_DEFAULT_ADDON = "hadoop-cli"   # CAI attaches it to every job; never a profile's to add or remove

# the spend profile's values under their old names
CAI_PROJECT_NAME = SPEND.name
GIT_URL = SPEND.git_url
PROJECT_ENV_FROM_CALLER = SPEND.env_from_caller
PROJECT_ENV = SPEND.project_env
APP = SPEND.app


class Workbench(Api):
    """Api is rooted at /api/v2/projects/<id>; the workbench-level calls need the bare /api/v2."""

    def __init__(self, url: str, key: str):
        super().__init__(url, key, "")
        self.base = f"{url.rstrip('/')}/api/v2"


def find_project(wb: Workbench, name: str) -> dict | None:
    found = wb("GET", "/projects", params={"search_filter": json.dumps({"name": name}), "page_size": 100})
    return next((p for p in found.get("projects", []) if p["name"] == name), None)


def ensure_project(wb: Workbench, dry_run: bool, profile: Profile = SPEND) -> dict | None:
    project = find_project(wb, profile.name)
    if project:
        print(f"project {profile.name}: exists ({project['id']})")
        return project
    if dry_run:
        print(f"project {profile.name}: would create from {profile.git_url}")
        return None
    project = wb("POST", "/projects", body={
        "name": profile.name, "template": "git", "git_url": profile.git_url, "visibility": "private",
        "default_project_engine_type": "ml_runtime", "description": profile.description})
    print(f"project {profile.name}: created ({project['id']}), cloning", end="", flush=True)
    for _ in range(60):
        status = str(wb("GET", f"/projects/{project['id']}").get("creation_status", "")).lower()
        if status in ("success", "succeeded", ""):
            break
        if "fail" in status or "error" in status:
            raise SystemExit(f"\nproject creation {status}")
        print(".", end="", flush=True)
        time.sleep(5)
    print(" done")
    return project


def ensure_env(wb: Workbench, project: dict, dry_run: bool, extra: dict | None = None,
               profile: Profile = SPEND) -> None:
    missing = [k for k in profile.env_from_caller if not os.environ.get(k)]
    if missing:
        raise SystemExit(f"set {missing} in the environment (source .env) first")
    current = json.loads(wb("GET", f"/projects/{project['id']}").get("environment") or "{}")
    wanted = {**profile.project_env, **{k: os.environ[k] for k in profile.env_from_caller}, **(extra or {})}
    changed = sorted(k for k, v in wanted.items() if current.get(k) != v)
    if not changed:
        print("project environment: up to date")
        return
    if dry_run:
        print(f"project environment: would set {changed}")
        return
    wb("PATCH", f"/projects/{project['id']}", body={"environment": json.dumps({**current, **wanted})})
    print(f"project environment: set {changed}")


def _job_body(job: dict, ids: dict) -> dict:
    body = {"name": job["name"], "script": job["script"], "cpu": job["cpu"], "memory": job["memory"],
            "runtime_identifier": RUNTIME, "arguments": "", "kill_on_timeout": True}
    if job.get("timeout"):
        body["timeout"] = int(job["timeout"])
    if "resource_group_id" in job:
        body["resource_group_id"] = job["resource_group_id"]
    if job.get("addons"):
        body["runtime_addon_identifiers"] = list(job["addons"])
    if job.get("parent"):
        body["parent_job_id"] = ids[job["parent"]]
    return body


def ensure_jobs(wb: Workbench, project: dict, dry_run: bool, profile: Profile = SPEND) -> dict:
    """In list order, so a parent exists before its dependants."""
    existing = {j["name"]: j for j in wb("GET", f"/projects/{project['id']}/jobs",
                                         params={"page_size": 200}).get("jobs", [])}
    ids = {}
    for job in profile.jobs:
        after = f", after {job['parent']}" if job.get("parent") else ""
        if job["name"] in existing:
            have = existing[job["name"]]
            ids[job["name"]] = have["id"]
            size = {"cpu": job["cpu"], "memory": job["memory"]}
            addons = list(job.get("addons") or [])
            have_addons = list(have.get("runtime_addon_identifiers") or [])
            extra = [a for a in have_addons if a not in addons and not a.startswith(CAI_DEFAULT_ADDON)]
            resize = {k: have.get(k) for k in size} != size
            parent = ids.get(job["parent"], "") if job.get("parent") else ""
            reparent = (have.get("parent_id") or "") != parent
            retime = str(have.get("timeout") or 0) != str(job.get("timeout") or 0)
            regroup = "resource_group_id" in job and int(have.get("resource_group_id") or 0) != job["resource_group_id"]
            if not resize and set(addons) <= set(have_addons) and not extra and not reparent and not retime \
                    and not regroup:
                print(f"job {job['name']}: exists ({have['id']})")
                continue
            what = ", ".join([*([f"resize to {job['cpu']} vCPU / {job['memory']} GB"] if resize else []),
                              *([f"add-ons {addons}"] if not set(addons) <= set(have_addons) else []),
                              *([f"remove add-ons {extra}"] if extra else []),
                              *([f"run after {job['parent']}" if parent else "make manual"] if reparent else []),
                              *([f"set timeout {job.get('timeout') or 0} min"] if retime else []),
                              *([f"move to resource group {job.get('resource_group_id')}"] if regroup else [])])
            if dry_run:
                print(f"job {job['name']}: would {what}")
                continue
            # CAI 2.1: a PATCH without runtime_identifier fails the jobs table's engine_or_runtime check (HTTP 500);
            # a PATCH also replaces the runtime add-ons, so it sends the full list (CAI's default add-on kept)
            only_timeout = retime and not resize and set(addons) <= set(have_addons) and not extra and not reparent \
                and not regroup
            body = {**({} if only_timeout else size), "runtime_identifier": have.get("runtime_identifier") or RUNTIME}
            if retime:
                body.update({"timeout": int(job.get("timeout") or 0), "kill_on_timeout": True})
            if regroup:
                body["resource_group_id"] = job["resource_group_id"]
            if addons or extra:
                body["runtime_addon_identifiers"] = [a for a in have_addons if a.startswith(CAI_DEFAULT_ADDON)] + addons
            if reparent:   # CAI 2.1 ignores parent_job_id in a PATCH; parent_id "" clears the dependency
                body["parent_id"] = parent
            wb("PATCH", f"/projects/{project['id']}/jobs/{have['id']}", body=body)
            print(f"job {job['name']}: {what} ({have['id']})")
            continue
        if dry_run:
            addons = f", add-ons {job['addons']}" if job.get("addons") else ""
            print(f"job {job['name']}: would create ({job['script']}, {job['cpu']} vCPU / {job['memory']} GB"
                  f"{addons}{after})")
            ids[job["name"]] = f"<{job['name']}>"
            continue
        created = wb("POST", f"/projects/{project['id']}/jobs", body=_job_body(job, ids))
        ids[job["name"]] = created["id"]
        print(f"job {job['name']}: created ({created['id']}{after})")
    for name in profile.retired_jobs:
        if name not in existing:
            continue
        if dry_run:
            print(f"job {name}: would delete (retired, {existing[name]['id']})")
            continue
        wb("DELETE", f"/projects/{project['id']}/jobs/{existing[name]['id']}")
        print(f"job {name}: deleted (retired, {existing[name]['id']})")
    return ids


def ensure_model(wb: Workbench, project: dict, dry_run: bool, profile: Profile = SPEND) -> dict | None:
    """The model, with a first build that deploys itself once built (cdsw-build.sh installs requirements.txt)."""
    m, pid = profile.model, project["id"]
    model = next((x for x in wb("GET", f"/projects/{pid}/models", params={"page_size": 100}).get("models", [])
                  if x["name"] == m["name"] and not x.get("deletion_status")), None)
    if model:
        print(f"model {m['name']}: exists ({model['id']})")
        return model
    if dry_run:
        print(f"model {m['name']}: would create, build and deploy ({m['cpu']} vCPU / {m['memory']} GB)")
        return None
    model = wb("POST", f"/projects/{pid}/models", body={
        "project_id": pid, "name": m["name"], "description": m["description"], "disable_authentication": False})
    build = wb("POST", f"/projects/{pid}/models/{model['id']}/builds", body=profile.build_body(pid, model["id"]))
    print(f"model {m['name']}: created ({model['id']}), build {build['id']} deploys when built")
    return wb("GET", f"/projects/{pid}/models/{model['id']}")


def endpoint_env(wb: Workbench, model: dict | None, profile: Profile = SPEND) -> dict:
    """<PREFIX>_URL and _ACCESS_KEY from the model; _API_KEY (a Model API key) only from the caller."""
    if not model:
        return {}
    p = profile.endpoint_prefix
    host = wb.base.split("://", 1)[1].split("/", 1)[0]
    env = {f"{p}_URL": f"https://modelservice.{host}/model", f"{p}_ACCESS_KEY": model["access_key"]}
    if os.environ.get(f"{p}_API_KEY"):
        env[f"{p}_API_KEY"] = os.environ[f"{p}_API_KEY"]
    return env


def ensure_app(wb: Workbench, project: dict, ready: bool, dry_run: bool, profile: Profile = SPEND) -> None:
    app_spec, pid = profile.app, project["id"]
    if app_spec is None:
        print(f"application: none in the {profile.name} profile")
        return
    app = next((a for a in wb("GET", f"/projects/{pid}/applications", params={"page_size": 100})
                .get("applications", []) if a["name"] == app_spec["name"]), None)
    if app:
        print(f"application {app_spec['name']}: exists ({app['id']})")
    elif not ready:
        print(f"application {app_spec['name']}: waiting for {profile.endpoint_prefix}_API_KEY (without the endpoint "
              f"it runs the models in-app and needs more than {app_spec['memory']} GB)")
    elif dry_run:
        print(f"application {app_spec['name']}: would create ({app_spec['script']}, {app_spec['cpu']} vCPU / "
              f"{app_spec['memory']} GB)")
    else:
        body = {"project_id": pid, "name": app_spec["name"], "subdomain": app_spec["subdomain"],
                "script": app_spec["script"], "cpu": app_spec["cpu"], "memory": app_spec["memory"],
                "kernel": "python3", "runtime_identifier": RUNTIME, "description": app_spec["description"]}
        if "resource_group_id" in app_spec:
            body["resource_group_id"] = app_spec["resource_group_id"]
        app = wb("POST", f"/projects/{pid}/applications", body=body)
        print(f"application {app_spec['name']}: created ({app['id']}), subdomain {app_spec['subdomain']}")


def host(profile: Profile) -> str:
    url = next((os.environ[k] for k in profile.host_env if os.environ.get(k)), "")
    if not url:
        raise SystemExit(f"set one of {list(profile.host_env)} (source .env) first")
    return url


def plan_new(profile: Profile, skip_serving: bool) -> None:
    """The dry run of a project that does not exist yet: everything it would get."""
    for job in profile.jobs:
        extra = "".join([f", add-ons {job['addons']}" if job.get("addons") else "",
                         f", after {job['parent']}" if job.get("parent") else ""])
        print(f"job {job['name']}: would create ({job['script']}, {job['cpu']} vCPU / {job['memory']} GB{extra})")
    if profile.model and not skip_serving:
        m = profile.model
        print(f"model {m['name']}: would create, build and deploy ({m['file']}, {m['cpu']} vCPU / {m['memory']} GB)")
    print(f"project environment: would set {sorted([*profile.project_env, *profile.env_from_caller])}")
    if not skip_serving:
        print(f"application: {'would create ' + profile.app['name'] if profile.app else 'none'}")


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--profile", choices=sorted(PROFILES), default="spend")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--skip-serving", action="store_true",
                   help="no model or application yet (they serve the published run, so a new cluster needs one first)")
    args, _ = p.parse_known_args()
    profile = PROFILES[args.profile]
    if not os.environ.get(profile.key_env):
        raise SystemExit(f"set {profile.key_env} (source .env) first")
    wb = Workbench(host(profile), os.environ[profile.key_env])
    project = ensure_project(wb, args.dry_run, profile)
    if project is None:
        plan_new(profile, args.skip_serving)
        return 0
    ids = ensure_jobs(wb, project, args.dry_run, profile)
    model = None if args.skip_serving or not profile.model else ensure_model(wb, project, args.dry_run, profile)
    endpoint = endpoint_env(wb, model, profile)
    ensure_env(wb, project, args.dry_run, endpoint, profile)
    if not args.skip_serving:
        ensure_app(wb, project, f"{profile.endpoint_prefix}_API_KEY" in endpoint, args.dry_run, profile)
    print(f"\n{'SPEND' if profile is SPEND else 'SUBL'}_CAI_PROJECT_ID = {project['id']}")
    for name, var in profile.id_vars:
        print(f"{var} = {ids.get(name, '(not created)')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
