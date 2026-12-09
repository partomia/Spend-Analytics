"""The cockpit's calls to subledger-scorer (match, classify_break, explain_balance), each with a timeout.

The endpoint is SUBL_ENDPOINT_URL / _ACCESS_KEY / _API_KEY (set on the CAI application by ci/setup_cai.py);
on a laptop with SUBL_CAI_API_KEY it is discovered once through the CAI API. Any failure (no endpoint,
timeout, HTTP error) returns {"error": ..., "unavailable": True}: the page then renders from gold and says
"scorer unavailable". An answer the scorer itself refuses carries "error" without "unavailable".
"""
from __future__ import annotations

import os
import threading

from subledger import config

TIMEOUT_S = 15.0
UNAVAILABLE = "scorer unavailable"

_lock = threading.Lock()
_endpoint: dict | None = None


def _discover() -> dict | None:
    """URL and access key of the subledger-scorer model through the CAI API (laptop runs)."""
    if not os.environ.get("SUBL_CAI_API_KEY"):
        return None
    try:
        from ci.cai_profiles import SUBLEDGER
        from ci.setup_cai import Workbench, endpoint_env, find_project, host
        wb = Workbench(host(SUBLEDGER), os.environ[SUBLEDGER.key_env])
        pid = find_project(wb, SUBLEDGER.name)["id"]
        model = next((m for m in wb("GET", f"/projects/{pid}/models", params={"page_size": 100}).get("models", [])
                      if m["name"] == SUBLEDGER.model["name"] and not m.get("deletion_status")), None)
        env = endpoint_env(wb, model, SUBLEDGER)
    except Exception:
        return None
    if not env:
        return None
    return {"url": env["SUBL_ENDPOINT_URL"], "access_key": env["SUBL_ENDPOINT_ACCESS_KEY"]}


def endpoint() -> dict | None:
    global _endpoint
    with _lock:
        if _endpoint is None:
            ep = config.settings().get("endpoint", {})
            if ep.get("url") and ep.get("access_key"):
                _endpoint = {"url": ep["url"], "access_key": ep["access_key"]}
            else:
                _endpoint = _discover() or {}
        return _endpoint or None


def call(request: dict, timeout_s: float = TIMEOUT_S) -> dict:
    ep = endpoint()
    if ep is None:
        return {"error": f"{UNAVAILABLE}: no endpoint configured", "unavailable": True}
    import requests
    headers = {"Content-Type": "application/json"}
    api_key = config.settings().get("endpoint", {}).get("api_key") or os.environ.get("SUBL_ENDPOINT_API_KEY")
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    try:
        r = requests.post(ep["url"], json={"accessKey": ep["access_key"], "request": request}, headers=headers,
                          timeout=timeout_s)
    except Exception as e:
        return {"error": f"{UNAVAILABLE}: {type(e).__name__}", "unavailable": True}
    if r.status_code != 200:
        return {"error": f"{UNAVAILABLE}: HTTP {r.status_code}", "unavailable": True}
    try:
        body = r.json()
    except ValueError:
        return {"error": f"{UNAVAILABLE}: not a JSON answer", "unavailable": True}
    body = body.get("response", body) if isinstance(body, dict) else body
    return body if isinstance(body, dict) else {"error": f"{UNAVAILABLE}: unexpected answer", "unavailable": True}


def runtime() -> dict:
    """The serving model's runtime block: an unknown action answers with an error plus the block."""
    ans = call({"action": "runtime"})
    if ans.get("unavailable"):
        return ans
    return ans.get("runtime") or {"error": ans.get("error", "no runtime block")}


def match(item_id: str, item_side: str, k: int = 5) -> dict:
    return call({"action": "match", "item_id": item_id, "item_side": item_side, "k": int(k)})


def classify_break(item_id: str, item_side: str) -> dict:
    return call({"action": "classify_break", "item_id": item_id, "item_side": item_side})


def explain_balance(account_id: str, day) -> dict:
    return call({"action": "explain_balance", "account_id": account_id, "date": str(day)})
