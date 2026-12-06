"""The match model's feature names and definition hash (R23), without Spark: the pandas-only CAI
jobs (R44) import these; subledger/features.py builds the features and re-exports both."""

from __future__ import annotations

import hashlib

from subledger import config

FEATURES = ["amount_diff", "amount_diff_pct", "abs_amount_diff_pct", "day_diff", "ref_jaro_winkler",
            "ref_edit_distance", "same_ref_norm", "same_channel", "same_network", "same_cycle",
            "counterparty_match", "in_same_batch", "batch_size", "r3_suggested", "candidate_rank",
            "n_candidates", "days_open", "log_amount", "break_is_ledger"]
FEATURE_VERSION = "pit-1"


def feature_hash() -> str:
    r = config.settings()["recon"]
    key = "|".join([FEATURE_VERSION, *FEATURES, str(r["top_k"]), str(r["candidate_window_days"]),
                    str(r["candidate_amount_base"]), str(config.settings()["model"]["pool_horizon_days"])])
    return hashlib.sha256(key.encode()).hexdigest()[:16]
