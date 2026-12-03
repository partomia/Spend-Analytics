"""Rule triage of an open break (R26, Decision 47), aligned with the aged-suspense resolutions (R28, R33).

Applied triage.after_days after the break date to a break still open and untouched by the team:
  MATCH            a candidate scores at least triage.match_score (the match model)
  WRITE_OFF        else |amount| <= ops.writeoff_threshold (5300)
  CLAIM            else a ledger item: claim against the network (a timeout reversal's recovery is
                   a claim too); or a settlement line with an identical twin (a duplicate copy:
                   claim it back, R33)
  CUSTOMER_CREDIT  else a settlement reversal line (deemed reversal: credit the customer), or any
                   other settlement line (missing in ledger: post the entry to the customer, R33)
  ESCALATE         a settlement line of no known record type: nothing to post it to

No answer key here; subledger/evaluation.py scores the labels against it (macro F1).
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from subledger import config

ACTIONS = ("MATCH", "WRITE_OFF", "CLAIM", "CUSTOMER_CREDIT", "ESCALATE")
SUGGESTION = {
    "MATCH": "confirm the model's counterpart (an amount difference goes to the approval list, R25)",
    "WRITE_OFF": "write off to 5300 (under the write-off threshold)",
    "CLAIM": "raise a claim against the network; recovered to 1100 or written off to 5300",
    "CUSTOMER_CREDIT": "post to the customer's deposit account from 2900 (a deemed reversal or a missing "
                       "inward credit is credited, a missing outward debit is debited, 5400 if unrecoverable)",
    "ESCALATE": "escalate; stays in 2900 with an escalation date",
}


def classify(best_score: float | None, amount: float, is_ledger: bool, record_type: str | None,
             has_twin: bool = False) -> str:
    t, ops = config.settings()["triage"], config.settings()["ops"]
    if best_score is not None and not np.isnan(best_score) and best_score >= float(t["match_score"]):
        return "MATCH"
    if abs(amount) <= float(ops["writeoff_threshold"]):
        return "WRITE_OFF"
    if is_ledger or has_twin:
        return "CLAIM"
    return "CUSTOMER_CREDIT" if record_type is not None else "ESCALATE"


def classify_frame(breaks: pd.DataFrame, best: pd.Series) -> pd.Series:
    """breaks (break_side, item_id, amount, record_type[, has_twin]); best: max candidate score per
    (break_side, item_id)."""
    b = breaks.merge(best.rename("best_score").reset_index(), on=["break_side", "item_id"], how="left")
    twin = b["has_twin"].fillna(False).astype(bool) if "has_twin" in b else pd.Series(False, index=b.index)
    return pd.Series([classify(s, a, side == "LEDGER", r, w) for s, a, side, r, w in
                      zip(b["best_score"], b["amount"], b["break_side"], b["record_type"], twin)],
                     index=breaks.index)
