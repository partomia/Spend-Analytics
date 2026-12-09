"""
Build and deploy a CAI workbench model with a last-good fallback (Phase 5b step 3), shared by the
deploy scripts (ci/deploy_subl_scorer.py; Spend's ci/deploy_registered_model.py later).

deploy() notes the model's last good build (the one serving when it starts), builds the new
one with auto-deploy and waits for its deployment. If the build or the deployment fails, stays
"deploying" (no healthy replica) for stall_s, or does not come up within the deadline (that deployment
is stopped), the last good build is redeployed with its own resources and environment, and the result
says so: the model never stays down because a new build failed. Standard library only.
"""
from __future__ import annotations

import json
import time

POLL_S, DEADLINE_S = 20, 45 * 60
UP = "deployed"
STALLING = {"deploying"}                     # replicas started, none healthy yet


def environment(dep: dict) -> dict:
    """A deployment's environment as a dict (the API takes an object; a stored one may read back as JSON)."""
    env = dep.get("environment") or {}
    return json.loads(env) if isinstance(env, str) else dict(env)


def _builds(wb, base: str, model_id: str) -> list[dict]:
    return wb("GET", f"{base}/{model_id}/builds", params={"page_size": 100}).get("model_builds", [])


def _deployments(wb, base: str, model_id: str, build_id: str) -> list[dict]:
    return wb("GET", f"{base}/{model_id}/builds/{build_id}/deployments",
              params={"page_size": 100}).get("model_deployments", [])


def last_good(wb, base: str, model_id: str) -> tuple[dict, dict] | None:
    """(build, deployment) of the newest build that serves now, else None. A stopped deployment is no
    proof: CAI also reports "stopped" for one stopped while it never came up (no field says it served)."""
    for b in sorted(_builds(wb, base, model_id), key=lambda x: x.get("created_at") or "", reverse=True):
        deps = sorted(_deployments(wb, base, model_id, b["id"]), key=lambda x: x.get("created_at") or "",
                      reverse=True)
        up = [dep for dep in deps if str(dep.get("status", "")).lower() == UP]
        if up:
            return b, up[0]
    return None


def serving(wb, base: str, model_id: str) -> tuple[dict, dict] | None:
    """(build, deployment) that serves now, or None."""
    good = last_good(wb, base, model_id)
    return good if good and str(good[1].get("status", "")).lower() == UP else None


def wait(fetch, deadline_s: float = DEADLINE_S, poll_s: float = POLL_S, sleep=time.sleep, clock=time.time,
         log=print, what: str = "deployment", stall_s: float | None = None) -> tuple[str, dict]:
    """(final status, last answer) of fetch(): deployed, a failure, stopped, timedout, or stalled (with stall_s:
    "deploying" for stall_s without a healthy replica)."""
    t_end, last, ans, since = clock() + deadline_s, None, {}, None
    while clock() < t_end:
        ans = fetch()
        status = str(ans.get("status", "")).lower()
        if status != last:
            log(f"  {what}: {status}")
            last = status
        if status == UP or "fail" in status or status in {"stopped", "timedout"}:
            return status, ans
        since = (since or clock()) if status in STALLING else None
        if stall_s is not None and since is not None and clock() - since >= stall_s:
            log(f"  {what}: deploying with no healthy replica for {stall_s / 60:.0f} min")
            return "stalled", ans
        sleep(poll_s)
    return "timedout", ans


def restart(wb, project_id: str, model_id: str, *, deadline_s=DEADLINE_S, poll_s=POLL_S, sleep=time.sleep,
            clock=time.time, log=print) -> dict:
    """Restart the serving deployment (its replicas reload what they read at start-up); if it does not
    come back up, redeploy the same build. {"ok", "status", "build_id", "deployment_id", "fallback"}."""
    base = f"/projects/{project_id}/models"
    up = serving(wb, base, model_id)
    if up is None:
        return {"ok": False, "status": "not serving", "build_id": None, "deployment_id": None, "fallback": None}
    b, dep = up
    wb("POST", f"{base}/{model_id}/builds/{b['id']}/deployments/{dep['id']}:restart", body={})
    log(f"deployment {dep['id']} (build {b['id']}): restarting")
    sleep(poll_s)

    def fetch() -> dict:
        return next((x for x in _deployments(wb, base, model_id, b["id"]) if x.get("id") == dep["id"]),
                    {"status": "gone"})

    status, _ = wait(fetch, deadline_s, poll_s, sleep, clock, log)
    out = {"ok": status == UP, "status": status, "build_id": b["id"], "deployment_id": dep["id"], "fallback": None}
    if out["ok"]:
        return out
    cfg = {k: dep[k] for k in ("cpu", "memory", "replicas") if dep.get(k) not in (None, "")}
    if environment(dep):
        cfg["environment"] = environment(dep)
    log(f"fallback: redeploying build {b['id']}")
    fb = wb("POST", f"{base}/{model_id}/builds/{b['id']}/deployments", body={
        "project_id": project_id, "model_id": model_id, "build_id": b["id"], **cfg})
    fstatus, _ = wait(lambda: next((x for x in _deployments(wb, base, model_id, b["id"]) if x.get("id") == fb.get("id")),
                                   {"status": "waiting"}), deadline_s, poll_s, sleep, clock, log,
                      what="fallback deployment")
    out["fallback"] = {"build_id": b["id"], "deployment_id": fb.get("id"), "status": fstatus}
    return out


def deploy(wb, project_id: str, model_id: str, build_body: dict, deploy_cfg: dict, *, deadline_s=DEADLINE_S,
           fallback_deadline_s=None, stall_s=None, poll_s=POLL_S, sleep=time.sleep, clock=time.time,
           log=print) -> dict:
    """Build build_body (auto-deployed with deploy_cfg) and wait up to deadline_s (a deployment "deploying" for
    stall_s is a failure); on failure redeploy the last good build and wait up to fallback_deadline_s (default
    deadline_s).
    {"ok", "status", "build_id", "deployment_id", "fallback": None | {...}}."""
    base = f"/projects/{project_id}/models"
    good = last_good(wb, base, model_id)
    log(f"last good build: {good[0]['id']} ({good[1].get('status')})" if good else "last good build: none")
    build = wb("POST", f"{base}/{model_id}/builds", body={
        **build_body, "project_id": project_id, "model_id": model_id,
        "auto_deploy_model": True, "auto_deployment_config": deploy_cfg})
    log(f"build {build['id']}: created")

    def deployment() -> dict:
        b = wb("GET", f"{base}/{model_id}/builds/{build['id']}")
        if "fail" in str(b.get("status", "")).lower():
            return {"status": f"build {str(b.get('status')).lower()}"}
        deps = _deployments(wb, base, model_id, build["id"])
        return deps[0] if deps else {"status": f"build {str(b.get('status') or 'waiting').lower()}"}

    status, dep = wait(deployment, deadline_s, poll_s, sleep, clock, log, stall_s=stall_s)
    out = {"ok": status == UP, "status": status, "build_id": build["id"], "deployment_id": dep.get("id"),
           "fallback": None}
    if out["ok"]:
        return out
    if status in ("timedout", "stalled") and dep.get("id"):
        wb("POST", f"{base}/{model_id}/builds/{build['id']}/deployments/{dep['id']}:stop", body={})
        log(f"deployment {dep['id']}: stopped ({status})")
    if good is None:
        out["fallback"] = {"status": "none: the model has no earlier good build"}
        log("fallback: none (no earlier good build)")
        return out
    gb, gd = good
    cfg = {k: gd[k] for k in ("cpu", "memory", "replicas") if gd.get(k) not in (None, "")}
    if environment(gd):
        cfg["environment"] = environment(gd)
    log(f"fallback: redeploying last good build {gb['id']}")
    fb = wb("POST", f"{base}/{model_id}/builds/{gb['id']}/deployments", body={
        "project_id": project_id, "model_id": model_id, "build_id": gb["id"], **cfg})

    def fallback() -> dict:
        deps = _deployments(wb, base, model_id, gb["id"])
        return next((x for x in deps if x.get("id") == fb.get("id")), deps[0] if deps else {"status": "waiting"})

    fstatus, _ = wait(fallback, fallback_deadline_s or deadline_s, poll_s, sleep, clock, log,
                      what="fallback deployment")
    out["fallback"] = {"build_id": gb["id"], "deployment_id": fb.get("id"), "status": fstatus}
    return out
