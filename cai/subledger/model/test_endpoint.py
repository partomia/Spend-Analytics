#!/usr/bin/env python3
"""
Contract test of subledger-scorer (R29, Phase 5b step 3): every action answers in shape, on real items.

  python cai/subledger/model/test_endpoint.py --remote                 # the CAI deployment, cluster gold (Impala)
  python cai/subledger/model/test_endpoint.py --local                  # in-process: local warehouse + champion
  python cai/subledger/model/test_endpoint.py --remote --print-request # the requests only

Items come from gold as of match_scoring_set's latest as_of (the scorer's):
  open_break       match: the top-k of an open break with candidates
  auto_pair        match: the first break (of up to --scan with a clean candidate: same normalised
                   reference, amounts within tolerance, a day apart at most) whose best candidate is
                   AUTO-matched (MATCH / MATCH_WITH_EXCEPTION); then that pair's own features as a pair
                   request, which must give the same decision
  classify_break   classify_break: an aged break (one with triage inputs)
  explain_balance  explain_balance: an account on a day the team credited it (OPS_CUSTOMER_CREDIT),
                   else its latest posting day; must tie and name its journal lines
--remote finds the model's URL and access key with SUBL_CAI_API_KEY (Bearer SUBL_ENDPOINT_API_KEY when
set) and reads gold through SUBL_IMPALA_*. Exit 0 PASS, 1 FAIL.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import timedelta
from pathlib import Path


def _repo_root() -> Path:
    try:
        return Path(__file__).resolve().parents[3]
    except NameError:
        return Path(os.getcwd())


ROOT = _repo_root()
sys.path[:0] = [str(ROOT), str(ROOT / "scripts")]

AUTO = ("MATCH", "MATCH_WITH_EXCEPTION")


def picks(gold, as_of, scan: int = 25) -> dict:
    """The real items each request is built from."""
    from subledger.feature_names import FEATURES
    from subledger.gold_reader import d
    s, a = gold.src("match_scoring_set"), d(as_of)
    tol = 0.01
    out = {"open": gold.query(f"SELECT t.item_id, t.break_side FROM {s} t WHERE t.as_of = {a} AND t.row_kind = 'PAIR' "
                              f"ORDER BY t.item_id LIMIT 1"),
           "clean": gold.query(f"SELECT t.item_id, t.break_side, t.l_id, t.stl_line_id, "
                               f"{', '.join('t.' + f for f in FEATURES)} FROM {s} t WHERE t.as_of = {a} "
                               f"AND t.row_kind = 'PAIR' AND t.same_ref_norm = 1 AND abs(t.amount_diff) <= {tol} "
                               f"AND t.day_diff <= 1 ORDER BY t.item_id, t.stl_line_id LIMIT {int(scan)}"),
           "aged": gold.query(f"SELECT t.item_id, t.break_side FROM {s} t WHERE t.as_of = {a} AND t.row_kind = 'BREAK' "
                              f"ORDER BY t.item_id LIMIT 1")}
    jl, since = gold.src("journal_line"), d(as_of - timedelta(days=30))
    acct = gold.query(f"SELECT t.account_id, t.posting_date FROM {jl} t WHERE t.event_type = 'OPS_CUSTOMER_CREDIT' "
                      f"AND t.account_id IS NOT NULL AND t.posting_date BETWEEN {since} AND {a} "
                      f"ORDER BY t.posting_date DESC, t.account_id LIMIT 1")
    if acct.empty:
        acct = gold.query(f"SELECT t.account_id, t.posting_date FROM {jl} t WHERE t.account_id IS NOT NULL "
                          f"AND t.source_kind = 'spend_event' AND t.posting_date BETWEEN {since} AND {a} "
                          f"ORDER BY t.posting_date DESC, t.account_id LIMIT 1")
    out["account"] = acct
    return out


def check(name: str, resp: dict) -> list[str]:
    """The response's contract: the fields each action promises."""
    if "error" in resp:
        return [f"{name}: {resp['error']}"]
    need = {"open_break": ["decision", "threshold", "candidates"],
            "auto_pair": ["decision", "threshold", "candidates"],
            "auto_pair_features": ["score", "threshold", "decision"],
            "classify_break": ["triage_action", "suggested_action", "best_score"],
            "explain_balance": ["opening_balance", "closing_balance", "journal_lines", "ops_adjustments", "ties"]}[name]
    bad = [f"{name}: missing {k}" for k in need if k not in resp]
    if name.startswith("auto_pair") and resp.get("decision") not in AUTO:
        bad.append(f"{name}: decision {resp.get('decision')} is not an AUTO match")
    if name == "explain_balance":
        if resp.get("ties") is False:
            bad.append(f"{name}: opening + movement != closing")
        if not resp.get("journal_lines") and not resp.get("ops_adjustments"):
            bad.append(f"{name}: no journal lines")
    return bad


def remote_caller():
    import requests

    from ci.cai_profiles import SUBLEDGER
    from ci.setup_cai import Workbench, find_project, host
    url = host(SUBLEDGER)
    wb = Workbench(url, os.environ[SUBLEDGER.key_env])
    pid = find_project(wb, SUBLEDGER.name)["id"]
    model = next(m for m in wb("GET", f"/projects/{pid}/models", params={"page_size": 100}).get("models", [])
                 if m["name"] == SUBLEDGER.model["name"] and not m.get("deletion_status"))
    endpoint = f"https://modelservice.{url.split('://', 1)[1].split('/', 1)[0]}/model"
    headers = {"Content-Type": "application/json"}
    if os.environ.get("SUBL_ENDPOINT_API_KEY"):
        headers["Authorization"] = f"Bearer {os.environ['SUBL_ENDPOINT_API_KEY']}"

    def call(req: dict) -> dict:
        r = requests.post(endpoint, json={"accessKey": model["access_key"], "request": req}, headers=headers,
                          timeout=180)
        if r.status_code != 200:
            return {"error": f"HTTP {r.status_code}: {r.text[:300]}"}
        body = r.json()
        return body.get("response", body) if isinstance(body, dict) else body
    return call


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = p.add_mutually_exclusive_group(required=True)
    mode.add_argument("--remote", action="store_true", help="the CAI deployment")
    mode.add_argument("--local", action="store_true", help="in-process on the local warehouse")
    p.add_argument("--print-request", action="store_true")
    p.add_argument("--scan", type=int, default=25, help="clean candidates tried for the AUTO pair")
    args, _ = p.parse_known_args()
    t0 = time.time()
    if args.local:
        sys.path.insert(0, str(ROOT / "cai" / "subledger" / "model"))
        import predict
        ctx = predict.context()
        gold, as_of, call = ctx.gold, ctx.as_of, predict.predict
    else:
        os.environ.setdefault("SUBL_DATABASES_PREFIX", "rsingh_spend_anl")
        from subledger import gold_reader
        gold = gold_reader.connect()
        as_of, call = gold.latest_as_of("match_scoring_set"), (None if args.print_request else remote_caller())
    pk = picks(gold, as_of, args.scan)
    print(f"as of {as_of}: items picked in {time.time() - t0:.1f}s")
    failed, results = [], {}

    def ask(name, req):
        if args.print_request:
            print(f"# {name}\n{json.dumps(req, indent=2)}")
            return {}
        t1 = time.time()
        resp = call(req)
        print(f"\n# {name}: {json.dumps(req)}\n  answered in {time.time() - t1:.2f}s")
        print(json.dumps(resp, indent=2, default=str)[:3000])
        failed.extend(check(name, resp))
        results[name] = resp
        return resp

    if pk["open"].empty:
        failed.append(f"open_break: no break with candidates as of {as_of}")
    else:
        r = pk["open"].iloc[0]
        ask("open_break", {"action": "match", "item_id": r["item_id"], "item_side": r["break_side"], "k": 3})
    found = None
    for r in pk["clean"].to_dict("records"):
        req = {"action": "match", "item_id": r["item_id"], "item_side": r["break_side"], "k": 3}
        resp = {} if args.print_request else call(req)
        best = (resp.get("candidates") or [{}])[0]
        if resp.get("decision") in AUTO and best.get("stl_line_id") == r["stl_line_id"] and best.get("l_id") == r["l_id"]:
            found = (r, req)
            break
    if found is None and not args.print_request:
        failed.append(f"auto_pair: none of {len(pk['clean'])} clean candidates is AUTO-matched as of {as_of}")
    elif found:
        r, req = found
        ask("auto_pair", req)
        from subledger.feature_names import FEATURES
        ask("auto_pair_features", {"action": "match", "pair": {f: float(r[f]) for f in FEATURES}})
    if pk["aged"].empty:
        failed.append(f"classify_break: no aged break as of {as_of}")
    else:
        r = pk["aged"].iloc[0]
        ask("classify_break", {"action": "classify_break", "item_id": r["item_id"], "item_side": r["break_side"]})
    if pk["account"].empty:
        failed.append(f"explain_balance: no account posting in the 30 days to {as_of}")
    else:
        r = pk["account"].iloc[0]
        ask("explain_balance", {"action": "explain_balance", "account_id": r["account_id"],
                                "date": str(r["posting_date"])[:10]})
    if args.print_request:
        return
    if failed:
        print("\nFAIL\n  " + "\n  ".join(failed))
        sys.exit(1)
    print(f"\nPASS all actions ({len(results)} requests, {time.time() - t0:.1f}s)")


if __name__ == "__main__":
    main()
