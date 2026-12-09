#!/usr/bin/env python3
"""
Contract test of subledger-scorer (R29, Phase 5b step 3): every action answers in shape, on real items.

  python cai/subledger/model/test_endpoint.py --remote                 # the CAI deployment, cluster gold (Impala)
  python cai/subledger/model/test_endpoint.py --local                  # in-process: local warehouse + champion
  python cai/subledger/model/test_endpoint.py --remote --print-request # the requests only

Items come from gold as of the latest dq-passed as_of (the scorer's, R48; every answer's runtime.as_of must
equal it):
  open_break       match: the top-k of an open break with candidates
  top_pair         match: the open pair the live scorer rates highest among the --scan breaks whose pairs
                   look closest (R3-suggested, same reference, smallest amount difference first); its
                   score, band, threshold and model version, the band agreeing with the score against
                   the registered champion's AUTO and SUGGEST thresholds (subl_model_run). Which band
                   it lands in is not asserted: the book decides that
  identical_pair   match (pair): a real open ledger item with a copy of itself as its settlement
                   counterpart (same reference, amount, date, channel, network, cycle, counterparty,
                   batch; features.py's definitions) must be AUTO-matched
  changed_pair     the same pair with the settlement amount 10% higher must not be, and its answer must
                   flag the amount difference
  classify_break   classify_break: an aged break (one with triage inputs)
  explain_balance  explain_balance: an account on a day the team credited it (OPS_CUSTOMER_CREDIT),
                   else its latest posting day; must tie and name its journal lines
--remote finds the model's URL and access key with SUBL_CAI_API_KEY (Bearer SUBL_ENDPOINT_API_KEY when
set) and reads gold through SUBL_IMPALA_*. Exit 0 PASS, 1 FAIL.
"""

from __future__ import annotations

import argparse
import json
import math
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
    out = {"open": gold.query(f"SELECT t.item_id, t.break_side FROM {s} t WHERE t.as_of = {a} AND t.row_kind = 'PAIR' "
                              f"ORDER BY t.item_id LIMIT 1"),
           "shortlist": gold.query(f"SELECT t.item_id, t.break_side, max(t.r3_suggested) AS r3_any, "
                                   f"max(t.same_ref_norm) AS same_ref_any, min(t.abs_amount_diff_pct) AS pct_min "
                                   f"FROM {s} t WHERE t.as_of = {a} AND t.row_kind = 'PAIR' "
                                   f"GROUP BY t.item_id, t.break_side "
                                   f"ORDER BY r3_any DESC, same_ref_any DESC, pct_min ASC, t.item_id LIMIT {int(scan)}"),
           "ledger": gold.query(f"SELECT t.item_id, t.l_amount, {', '.join('t.' + f for f in FEATURES)} FROM {s} t "
                                f"WHERE t.as_of = {a} AND t.row_kind = 'PAIR' AND t.break_is_ledger = 1 "
                                f"AND abs(t.l_amount) >= 1 ORDER BY t.item_id, t.pair_id LIMIT 1"),
           "champion": gold.query(f"SELECT t.model_version, t.match_threshold, t.suggest_threshold "
                                  f"FROM {gold.src('subl_model_run')} t WHERE t.gate_passed "
                                  f"AND t.model_version IS NOT NULL ORDER BY t.model_version DESC LIMIT 1"),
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


def identical_pair(row: dict, amount_change: float = 0.0) -> dict:
    """The features (subledger/features.py's definitions) of a ledger item paired with a copy of itself as its
    settlement counterpart, every compared field equal, the settlement amount changed by amount_change (0.1:
    10% higher). The item's own features (days open, amount, batch size) are the real row's; R3's key holds
    the amount, so a changed amount is not R3-suggested."""
    led = float(row["l_amount"])
    diff = led - led * (1 + amount_change)
    pct = diff / max(abs(led), 0.01)
    return {"amount_diff": diff, "amount_diff_pct": pct, "abs_amount_diff_pct": abs(pct), "day_diff": 0,
            "ref_jaro_winkler": 1.0, "ref_edit_distance": 0, "same_ref_norm": 1, "same_channel": 1,
            "same_network": 1, "same_cycle": 1, "counterparty_match": 1, "in_same_batch": 1,
            "batch_size": int(row.get("batch_size") or 0), "r3_suggested": int(amount_change == 0),
            "candidate_rank": 1, "n_candidates": 1, "days_open": int(row["days_open"]),
            "log_amount": math.log10(max(abs(led), 1.0)), "break_is_ledger": 1}


def band(score: float, diff: float, auto: float, suggest: float | None, tol: float) -> set[str]:
    """The decisions a score may give against the champion's thresholds (subledger/scorer.decision's bands)."""
    if score >= auto:
        return {"MATCH"} if abs(diff) <= tol else {"MATCH_WITH_EXCEPTION"}
    if suggest is not None and score >= suggest:
        return {"SUGGEST", "REVIEW_RANKED"}
    return {"NO_MATCH"}


def check_band(name: str, resp: dict, champ: dict, tol: float) -> list[str]:
    """A match answer's threshold and model version are the registered champion's, and every candidate's
    decision is the band its score falls in."""
    bad = []
    if resp.get("model_version") != champ["model_version"]:
        bad.append(f"{name}: model_version {resp.get('model_version')} != champion {champ['model_version']}")
    for k in ("threshold", "suggest_threshold"):
        want = champ["match_threshold" if k == "threshold" else k]
        if resp.get(k) is None or want is None or abs(float(resp[k]) - float(want)) > 1e-9:
            bad.append(f"{name}: {k} {resp.get(k)} != champion's {want}")
    for c in resp.get("candidates") or []:
        if "score" not in c or "decision" not in c:
            bad.append(f"{name}: candidate without score or decision: {c}")
        elif c["decision"] not in band(float(c["score"]), float(c.get("amount_diff") or 0),
                                       float(champ["match_threshold"]), champ["suggest_threshold"], tol):
            bad.append(f"{name}: score {c['score']} gives {c['decision']} against thresholds "
                       f"{champ['match_threshold']} / {champ['suggest_threshold']}")
    return bad


def check_runtime(name: str, resp: dict, champ: dict | None, numpy: str | None, as_of=None) -> list[str]:
    """Every answer names what served it: the model, its versions, the as_of answered (R48: the latest
    dq-passed as_of), numpy (the runtime's pin), scikit-learn, python."""
    rt = resp.get("runtime")
    if not isinstance(rt, dict):
        return [f"{name}: no runtime block"]
    bad = [f"{name}: runtime without {k}" for k in ("model", "registry_version", "model_version", "as_of", "numpy",
                                                    "scikit_learn", "python") if rt.get(k) is None]
    if as_of is not None and rt.get("as_of") is not None and rt.get("as_of") != str(as_of):
        bad.append(f"{name}: runtime as_of {rt.get('as_of')} != the latest dq-passed as_of {as_of}")
    if champ and rt.get("model_version") != champ["model_version"]:
        bad.append(f"{name}: runtime model_version {rt.get('model_version')} != champion {champ['model_version']}")
    if numpy and rt.get("numpy") != numpy:
        bad.append(f"{name}: runtime numpy {rt.get('numpy')} != the runtime's {numpy}")
    return bad


def check(name: str, resp: dict) -> list[str]:
    """The response's contract: the fields each action promises."""
    if "error" in resp:
        return [f"{name}: {resp['error']}"]
    need = {"open_break": ["decision", "threshold", "candidates", "model_version"],
            "top_pair": ["decision", "threshold", "suggest_threshold", "candidates", "model_version"],
            "identical_pair": ["score", "threshold", "decision", "amount_diff", "amount_diff_pct", "amount_mismatch"],
            "changed_pair": ["score", "threshold", "decision", "amount_diff", "amount_diff_pct", "amount_mismatch"],
            "classify_break": ["triage_action", "suggested_action", "best_score"],
            "explain_balance": ["opening_balance", "closing_balance", "journal_lines", "ops_adjustments", "ties"]}[name]
    bad = [f"{name}: missing {k}" for k in need if k not in resp]
    if name == "identical_pair":
        if resp.get("decision") not in AUTO:
            bad.append(f"{name}: decision {resp.get('decision')} (score {resp.get('score')}) is not an AUTO match")
        if resp.get("amount_mismatch") is not False:
            bad.append(f"{name}: amount_mismatch {resp.get('amount_mismatch')} for equal amounts")
    if name == "changed_pair":
        if resp.get("decision") in AUTO:
            bad.append(f"{name}: a 10% amount difference is AUTO-matched ({resp.get('decision')}, "
                       f"score {resp.get('score')})")
        if resp.get("amount_mismatch") is not True:
            bad.append(f"{name}: amount_mismatch {resp.get('amount_mismatch')}, not true, for a 10% difference")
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
    p.add_argument("--scan", type=int, default=25, help="breaks the live scorer ranks for the top pair")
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
        from subledger import scorer
        gold = gold_reader.connect()
        as_of = scorer.latest_passed_as_of(gold) or gold.latest_as_of("match_scoring_set")
        call = None if args.print_request else remote_caller()
    pk = picks(gold, as_of, args.scan)
    print(f"as of {as_of}: items picked in {time.time() - t0:.1f}s")
    failed, results = [], {}
    from ci.runtime_constraints import read as runtime_pins
    from subledger import config
    tol = float(config.settings()["recon"]["amount_tolerance"])
    numpy = None if args.local else runtime_pins().get("numpy")      # the CAI runtime's, R46
    champ = None if pk["champion"].empty else {k: (None if v is None or v != v else v)
                                               for k, v in pk["champion"].iloc[0].to_dict().items()}
    if champ is None:
        failed.append("no gate-passed version in subl_model_run: the thresholds to check against are unknown")
    else:
        champ["model_version"] = int(champ["model_version"])

    def ask(name, req):
        if args.print_request:
            print(f"# {name}\n{json.dumps(req, indent=2)}")
            return {}
        t1 = time.time()
        resp = call(req)
        print(f"\n# {name}: {json.dumps(req)}\n  answered in {time.time() - t1:.2f}s")
        print(json.dumps(resp, indent=2, default=str)[:3000])
        failed.extend(check(name, resp))
        failed.extend(check_runtime(name, resp, champ, numpy, as_of))
        results[name] = resp
        return resp
    if pk["open"].empty:
        failed.append(f"open_break: no break with candidates as of {as_of}")
    else:
        r = pk["open"].iloc[0]
        resp = ask("open_break", {"action": "match", "item_id": r["item_id"], "item_side": r["break_side"], "k": 3})
        if champ and resp:
            failed.extend(check_band("open_break", resp, champ, tol))

    best = None
    t1 = time.time()
    for r in pk["shortlist"].to_dict("records"):
        req = {"action": "match", "item_id": r["item_id"], "item_side": r["break_side"], "k": 1}
        resp = {} if args.print_request else call(req)
        top = (resp.get("candidates") or [None])[0]
        if top is not None and (best is None or float(top["score"]) > best[0]):
            best = (float(top["score"]), req)
    if not args.print_request:
        print(f"\nranked {len(pk['shortlist'])} breaks with the live scorer in {time.time() - t1:.1f}s "
              f"({(time.time() - t1) / max(len(pk['shortlist']), 1):.2f}s per call)")
    if best is None and not args.print_request:
        failed.append(f"top_pair: the live scorer answered no candidate for {len(pk['shortlist'])} breaks")
    elif best:
        resp = ask("top_pair", best[1])
        if champ and resp:
            failed.extend(check_band("top_pair", resp, champ, tol))
    if pk["ledger"].empty:
        failed.append(f"identical_pair: no open ledger item with candidates as of {as_of}")
    else:
        row = pk["ledger"].iloc[0].to_dict()
        ask("identical_pair", {"action": "match", "pair": identical_pair(row)})
        ask("changed_pair", {"action": "match", "pair": identical_pair(row, 0.10)})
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
