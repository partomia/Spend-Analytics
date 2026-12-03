#!/usr/bin/env python3
"""
Contract test of the sub-ledger scorer (R29): every action answers without an error and in shape.

  python cai/subledger/model/test_endpoint.py --local                  # in-process: local Spark + the champion
  python cai/subledger/model/test_endpoint.py --local --action match   # one action only
  python cai/subledger/model/test_endpoint.py --print-request          # the requests (ids picked at --local time)

Requests: a scored pair (the features of a clean exact match), the top-k of an open break (one on
the approval list if any, R25), the triage of an aged break, and the balance explanation of an
account on a day the team credited it (OPS_CUSTOMER_CREDIT, R28), else its latest posting day.
Not deployed: there is no remote endpoint yet, so --local is required to score.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path


def _repo_root() -> Path:
    try:
        return Path(__file__).resolve().parents[3]
    except NameError:
        return Path(os.getcwd())


ROOT = _repo_root()
sys.path[:0] = [str(ROOT), str(ROOT / "scripts")]

CLEAN_PAIR = {"amount_diff": 0.0, "amount_diff_pct": 0.0, "abs_amount_diff_pct": 0.0, "day_diff": 0,
              "ref_jaro_winkler": 1.0, "ref_edit_distance": 0, "same_ref_norm": 1, "same_channel": 1,
              "same_network": 1, "same_cycle": 1, "counterparty_match": 1, "in_same_batch": 1, "batch_size": 40,
              "r3_suggested": 1, "candidate_rank": 1, "n_candidates": 1, "days_open": 0, "log_amount": 3.0,
              "break_is_ledger": 1}
ACTIONS = ("match_pair", "match_item", "classify_break", "explain_balance")


def requests(ctx) -> dict:
    from pyspark.sql import functions as F

    from subledger import config
    spark, t = ctx.spark, config.table
    bq = spark.table(t("break_queue")).where(F.col("as_of") == F.lit(ctx.as_of))
    appr = (spark.table(t("model_match")).where((F.col("as_of") == F.lit(ctx.as_of)) & (F.col("status") == "APPROVAL"))
            .select(F.col("break_item_id").alias("item_id"), F.col("break_side").alias("item_side"))
            .orderBy("item_id").limit(1).collect())
    brk = appr or bq.where(F.col("status") == "BREAK").orderBy(F.col("age_days").desc(), "item_id").limit(1).collect()
    aged = bq.where((F.col("status") == "BREAK") & (F.col("age_days") >= 3)).orderBy("item_id").limit(1).collect()
    jl = spark.table(t("journal_line")).where(F.col("account_id").isNotNull())
    acct = (jl.where(F.col("event_type") == "OPS_CUSTOMER_CREDIT").orderBy("posting_date", "account_id").limit(1).collect()
            or jl.orderBy(F.col("posting_date").desc(), "account_id").limit(1).collect())
    out = {"match_pair": {"action": "match", "pair": CLEAN_PAIR}}
    if brk:
        out["match_item"] = {"action": "match", "item_id": brk[0]["item_id"], "item_side": brk[0]["item_side"], "k": 3}
    if aged:
        out["classify_break"] = {"action": "classify_break", "item_id": aged[0]["item_id"],
                                 "item_side": aged[0]["item_side"]}
    if acct:
        out["explain_balance"] = {"action": "explain_balance", "account_id": acct[0]["account_id"],
                                  "date": str(acct[0]["posting_date"])}
    return out


def check(name: str, resp: dict) -> list[str]:
    """The response's contract: the fields each action promises."""
    if "error" in resp:
        return [f"{name}: {resp['error']}"]
    need = {"match_pair": ["score", "threshold", "decision"],
            "match_item": ["decision", "threshold", "candidates"],
            "classify_break": ["triage_action", "suggested_action", "best_score"],
            "explain_balance": ["opening_balance", "closing_balance", "journal_lines", "ops_adjustments", "ties"]}[name]
    bad = [f"{name}: missing {k}" for k in need if k not in resp]
    if name == "explain_balance" and resp.get("ties") is False:
        bad.append(f"{name}: opening + movement != closing")
    return bad


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--local", action="store_true", help="score in-process (required: nothing is deployed)")
    p.add_argument("--print-request", action="store_true")
    p.add_argument("--action", choices=ACTIONS, default=None)
    args, _ = p.parse_known_args()
    if not args.local:
        sys.exit("the sub-ledger scorer is not deployed: use --local")
    t0 = time.time()
    sys.path.insert(0, str(ROOT / "cai" / "subledger" / "model"))
    import predict

    ctx = predict.context()
    print(f"context loaded in {time.time() - t0:.1f}s: champion v{ctx.version}, threshold {ctx.threshold:.6f}, "
          f"as of {ctx.as_of}")
    reqs = requests(ctx)
    if args.action:
        reqs = {args.action: reqs[args.action]}
    if args.print_request:
        for name, req in reqs.items():
            print(f"# {name}\n{json.dumps(req, indent=2)}")
        return
    failed = [f"{a}: no example found as of {ctx.as_of}" for a in (args.action and [args.action] or ACTIONS)
              if a not in reqs]
    for name, req in reqs.items():
        t1 = time.time()
        resp = predict.predict(req)
        print(f"\n# {name}: answered in {time.time() - t1:.2f}s")
        print(json.dumps(resp, indent=2, default=str)[:4000])
        failed += check(name, resp)
    if failed:
        print("\nFAIL\n  " + "\n  ".join(failed))
        sys.exit(1)
    print("\nPASS all actions")


if __name__ == "__main__":
    main()
