"""Column definitions (Impala types) of every sub-ledger table, the source contract with Spend,
partitioning and the natural keys the writes MERGE on. One source for the CDE jobs, storage,
DQ and tests, as spend/schema.py is for Spend.

Money is DECIMAL(18,2) (Spend's DOUBLE amounts are rounded to paise on the way in), so the
balance checks compare exact sums. Balances and GL movements are signed DR positive.
No column is named after an Impala reserved word.
"""

MONEY = "DECIMAL(18,2)"

# What the sub-ledger reads from Spend, read-only and pinned to a snapshot id (R5 adds card_master,
# Decision 21 atm_txn).
# tests/subledger/test_contract.py checks these against build_silver.py and the bronze generator,
# so a Spend change that would break the sub-ledger fails CI.
SOURCE_CONTRACT = {
    "spend_event": [
        ("event_id", "STRING"), ("source", "STRING"), ("cif", "STRING"), ("account_id", "STRING"),
        ("txn_ts", "TIMESTAMP"), ("txn_date", "DATE"), ("amount", "DOUBLE"), ("channel", "STRING"),
        ("merchant_key", "STRING"), ("mcc", "INT"), ("payee_vpa", "STRING"), ("card_hash", "STRING"),
        ("card_type", "STRING"),
    ],
    "account": [
        ("account_id", "STRING"), ("cif", "STRING"), ("product", "STRING"), ("branch_code", "STRING"),
        ("opened_on", "DATE"), ("status", "STRING"),
    ],
    "customer": [("cif", "STRING"), ("segment", "STRING"), ("home_city_code", "STRING"), ("onboarded_on", "DATE")],
    "card_master": [
        ("card_hash", "STRING"), ("account_id", "STRING"), ("card_type", "STRING"), ("network", "STRING"),
        ("issued_on", "DATE"), ("status", "STRING"),
    ],
    # silver.spend_event has no atm_id; ATM events join it on txn_id = event_id (R7, Decision 26)
    "atm_txn": [("txn_id", "STRING"), ("card_hash", "STRING"), ("atm_id", "STRING"), ("amount", "DOUBLE"),
                ("txn_ts", "TIMESTAMP")],
    "atm_location": [("atm_id", "STRING"), ("pincode", "STRING"), ("city", "STRING"), ("city_tier", "INT")],
    # the ATM's city code, as build_silver maps ATMs (custodian branch, Decision 29)
    "pincode_geo": [("pincode", "STRING"), ("city", "STRING"), ("city_code", "STRING")],
    "calendar_weekly": [("week_end", "DATE"), ("week_start", "DATE"), ("salary_week", "INT"),
                        ("month_end_week", "INT")],
    "mcc_category": [("mcc", "INT"), ("category", "STRING")],
}

# the columns match_training_set and match_scoring_set share (R44): row_id is the pair_id of a PAIR
# row, sha of side|item of a BREAK row; the FEATURES in subledger/feature_names.py order
_SET_COLUMNS = [
    ("as_of", "DATE"), ("row_kind", "STRING"), ("row_id", "STRING"), ("pair_id", "STRING"),
    ("break_side", "STRING"), ("item_id", "STRING"), ("l_id", "STRING"), ("stl_line_id", "STRING"),
    ("score_date", "DATE"), ("gl_code", "STRING"), ("l_amount", "DOUBLE"), ("s_amount", "DOUBLE"),
    ("amount_diff", "DOUBLE"), ("amount_diff_pct", "DOUBLE"), ("abs_amount_diff_pct", "DOUBLE"), ("day_diff", "INT"),
    ("ref_jaro_winkler", "DOUBLE"), ("ref_edit_distance", "INT"), ("same_ref_norm", "INT"), ("same_channel", "INT"),
    ("same_network", "INT"), ("same_cycle", "INT"), ("counterparty_match", "INT"), ("in_same_batch", "INT"),
    ("batch_size", "INT"), ("r3_suggested", "INT"), ("candidate_rank", "INT"), ("n_candidates", "INT"),
    ("days_open", "INT"), ("log_amount", "DOUBLE"), ("break_is_ledger", "INT"),
    # both sides' raw external references: evaluation's clean-pair rule compares them
    ("l_ext_ref", "STRING"), ("s_ext_ref", "STRING"),
    # BREAK rows: the triage inputs (R26)
    ("amount", "DOUBLE"), ("record_type", "STRING"), ("has_twin", "BOOLEAN"),
]

TABLES = {
    # ---------------------------------------------------------------- subl_ref
    "gl_chart": [
        ("gl_code", "STRING"), ("gl_name", "STRING"), ("gl_type", "STRING"), ("normal_balance", "STRING"),
        ("control_for", "STRING"), ("is_clearing", "BOOLEAN"), ("net_zero_daily", "BOOLEAN"),
        ("sub_key", "STRING"), ("rules_version", "STRING"),
    ],
    "posting_rules": [
        ("event_type", "STRING"), ("rule_order", "INT"), ("source_kind", "STRING"), ("match_json", "STRING"),
        ("leg", "STRING"), ("line_no", "INT"), ("side", "STRING"), ("gl_code", "STRING"), ("party", "STRING"),
        ("sub_key", "STRING"), ("amount_basis", "STRING"), ("rules_version", "STRING"),
    ],
    "card_account": [
        ("card_account_id", "STRING"), ("card_hash", "STRING"), ("cif", "STRING"),
        ("primary_account_id", "STRING"), ("network", "STRING"), ("issued_on", "DATE"), ("status", "STRING"),
        ("credit_limit", MONEY), ("statement_day", "INT"), ("created_run_id", "STRING"),
    ],
    # first assignment wins (R3): a VPA keeps its account as new accounts open
    "onus_vpa_account": [
        ("payee_vpa", "STRING"), ("account_id", "STRING"), ("cif", "STRING"), ("first_txn_date", "DATE"),
        ("n_eligible", "INT"), ("assigned_run_id", "STRING"),
    ],
    # branch that holds an own-bank ATM's cash (R10, Decision 29); HO when its city has no branch
    "atm_custodian": [
        ("atm_id", "STRING"), ("city", "STRING"), ("city_code", "STRING"), ("is_offus", "BOOLEAN"),
        ("custodian_branch", "STRING"), ("created_run_id", "STRING"),
    ],
    # answer keys: evaluation code only (tests/subledger/test_truth_isolation.py)
    "break_truth": [
        ("break_id", "STRING"), ("break_type", "STRING"), ("stl_file", "STRING"), ("journal_id", "STRING"),
        ("stl_line_id", "STRING"), ("group_id", "STRING"), ("ext_ref", "STRING"), ("ledger_amount", MONEY),
        ("settled_amount", MONEY), ("txn_date", "DATE"), ("settle_date", "DATE"), ("detail", "STRING"),
        # the first day the break exists (prefix comparison, Decision 36)
        ("known_on", "DATE"),
        # the clearing GL and the ledger item (journal_id#line_no) the break concerns (R19)
        ("gl_code", "STRING"), ("item_id", "STRING"), ("run_id", "STRING"),
    ],
    "anomaly_truth": [
        ("anomaly_id", "STRING"), ("anomaly_type", "STRING"), ("journal_id", "STRING"), ("account_id", "STRING"),
        ("gl_code", "STRING"), ("posting_date", "DATE"), ("amount", MONEY), ("detail", "STRING"),
        ("run_id", "STRING"),
    ],
    # same layout as Spend's ref.dq_results (cde/jobs/dq_check.py RESULT_SCHEMA)
    "dq_results": [
        ("pipeline_run", "STRING"), ("run_id", "STRING"), ("run_ts", "TIMESTAMP"), ("as_of", "DATE"),
        ("layer", "STRING"), ("table_name", "STRING"), ("check_name", "STRING"), ("expectation_type", "STRING"),
        ("column_name", "STRING"), ("severity", "STRING"), ("success", "BOOLEAN"), ("observed_value", "STRING"),
        ("element_count", "BIGINT"), ("unexpected_count", "BIGINT"), ("unexpected_pct", "DOUBLE"),
        ("kwargs", "STRING"), ("table_snapshot_id", "BIGINT"), ("gx_version", "STRING"),
    ],
    "source_snapshot": [
        ("run_id", "STRING"), ("as_of", "DATE"), ("source_table", "STRING"), ("snapshot_id", "BIGINT"),
        ("snapshot_ts", "TIMESTAMP"), ("row_count", "BIGINT"), ("pinned_at", "TIMESTAMP"),
        ("generator_version", "STRING"),
    ],
    # a CAI job's crash (subledger/job_log.run), append-only: the console log and the project files
    # are not readable with an API v2 key
    "job_errors": [
        ("error_ts", "TIMESTAMP"), ("app", "STRING"), ("job_run_id", "STRING"), ("engine_id", "STRING"),
        ("as_of", "STRING"), ("run_id", "STRING"), ("error_type", "STRING"), ("message", "STRING"),
        ("traceback", "STRING"), ("memory", "STRING"), ("python", "STRING"),
    ],
    # ---------------------------------------------------------------- subl_bronze
    "generated_leg": [
        ("leg_id", "STRING"), ("leg_type", "STRING"), ("account_id", "STRING"), ("card_account_id", "STRING"),
        ("cif", "STRING"), ("value_date", "DATE"), ("txn_ts", "TIMESTAMP"), ("amount", MONEY), ("gst", MONEY),
        ("ext_ref", "STRING"), ("counterparty", "STRING"), ("atm_id", "STRING"), ("network", "STRING"),
        ("source_event_id", "STRING"),
        # set only on legs with no party: interest accrual (account branch), ATM cash (custodian)
        ("branch_code", "STRING"),
        # the posted spend_event a reversal or chargeback leg undoes (R15)
        ("orig_event_id", "STRING"),
        # the clearing GL a reconciliation team journal books on (gl: CLEARING, R19)
        ("clearing_gl", "STRING"),
        # a late-posted entry's original value date (R33: missing in ledger); NULL = value_date
        ("effective_date", "DATE"), ("run_id", "STRING"),
    ],
    "stl_npci_upi": [
        ("file_id", "STRING"), ("line_no", "INT"), ("settle_date", "DATE"), ("cycle", "INT"), ("rrn", "STRING"),
        ("txn_ts", "TIMESTAMP"), ("direction", "STRING"), ("txn_type", "STRING"), ("amount", MONEY),
        ("response_code", "STRING"), ("payer_handle", "STRING"), ("payee_handle", "STRING"),
        ("ingested_at", "TIMESTAMP"),
    ],
    "stl_card_network": [
        ("file_id", "STRING"), ("line_no", "INT"), ("network", "STRING"), ("settle_date", "DATE"),
        ("batch_id", "STRING"), ("arn", "STRING"), ("record_type", "STRING"), ("txn_date", "DATE"),
        ("amount", MONEY), ("interchange", MONEY), ("net_amount", MONEY), ("mcc", "INT"),
        ("ingested_at", "TIMESTAMP"),
    ],
    "stl_atm_switch": [
        ("file_id", "STRING"), ("line_no", "INT"), ("settle_date", "DATE"), ("cycle", "INT"), ("rrn", "STRING"),
        ("atm_id", "STRING"), ("txn_ts", "TIMESTAMP"), ("record_type", "STRING"), ("amount", MONEY),
        ("ingested_at", "TIMESTAMP"),
    ],
    "stl_bbps": [
        ("file_id", "STRING"), ("line_no", "INT"), ("settle_date", "DATE"), ("batch_id", "STRING"),
        ("utr", "STRING"), ("biller_name", "STRING"), ("txn_date", "DATE"), ("amount", MONEY),
        ("ingested_at", "TIMESTAMP"),
    ],
    "stl_neft_inward": [
        ("file_id", "STRING"), ("line_no", "INT"), ("settle_date", "DATE"), ("batch_id", "STRING"),
        ("utr", "STRING"), ("beneficiary_account", "STRING"), ("remitter_name", "STRING"), ("value_date", "DATE"),
        ("amount", MONEY), ("ingested_at", "TIMESTAMP"),
    ],
    # ---------------------------------------------------------------- subl_silver
    "journal_line": [
        ("journal_id", "STRING"), ("line_no", "INT"), ("event_type", "STRING"), ("leg", "STRING"),
        ("source_kind", "STRING"), ("source_id", "STRING"), ("posting_date", "DATE"), ("value_date", "DATE"),
        ("txn_ts", "TIMESTAMP"), ("gl_code", "STRING"), ("gl_sub_key", "STRING"), ("account_id", "STRING"),
        ("card_account_id", "STRING"), ("cif", "STRING"), ("product", "STRING"), ("branch_code", "STRING"),
        ("dr_amount", MONEY), ("cr_amount", MONEY), ("ext_ref", "STRING"), ("channel", "STRING"),
        ("narration", "STRING"),
        # payee VPA, merchant, ATM or remitter of the source row (recon tier R3, Decision 37)
        ("counterparty", "STRING"), ("rules_version", "STRING"), ("run_id", "STRING"),
    ],
    # balances in the customer's sign: CR - DR, negative = owed to the bank (Decision 28)
    "account_balance_daily": [
        ("account_id", "STRING"), ("balance_date", "DATE"), ("cif", "STRING"), ("product", "STRING"),
        ("branch_code", "STRING"), ("gl_code", "STRING"), ("opening_balance", MONEY), ("dr_total", MONEY),
        ("cr_total", MONEY), ("closing_balance", MONEY), ("n_lines", "INT"),
        ("insufficient_funds_flag", "BOOLEAN"), ("overdrawn_flag", "BOOLEAN"), ("run_id", "STRING"),
    ],
    # DR - CR: the amount the cardholder owes
    "card_account_balance_daily": [
        ("card_account_id", "STRING"), ("balance_date", "DATE"), ("cif", "STRING"), ("network", "STRING"),
        ("opening_balance", MONEY), ("dr_total", MONEY), ("cr_total", MONEY), ("closing_balance", MONEY),
        ("credit_limit", MONEY), ("statement_balance", MONEY), ("min_due", MONEY), ("due_date", "DATE"),
        ("n_lines", "INT"), ("run_id", "STRING"),
    ],
    # the five settlement files normalised to one shape
    "settlement_line": [
        ("stl_line_id", "STRING"), ("stl_file", "STRING"), ("file_id", "STRING"), ("line_no", "INT"),
        ("settle_date", "DATE"), ("txn_date", "DATE"), ("ext_ref", "STRING"), ("ext_ref_norm", "STRING"),
        ("record_type", "STRING"), ("amount", MONEY), ("fee_amount", MONEY), ("net_amount", MONEY),
        ("gl_code", "STRING"), ("channel", "STRING"), ("network", "STRING"), ("cycle", "INT"),
        ("batch_id", "STRING"), ("counterparty", "STRING"), ("run_id", "STRING"),
    ],
    # ---------------------------------------------------------------- subl_gold
    "trial_balance_daily": [
        ("balance_date", "DATE"), ("gl_code", "STRING"), ("gl_sub_key", "STRING"), ("branch_code", "STRING"),
        ("product", "STRING"), ("opening_balance", MONEY), ("dr_total", MONEY), ("cr_total", MONEY),
        ("closing_balance", MONEY), ("n_lines", "BIGINT"), ("run_id", "STRING"),
    ],
    # R1 exact pairs, stored once (R22): prefix-stable on matched_on
    "recon_match_exact": [
        ("match_id", "STRING"), ("match_group_id", "STRING"), ("journal_id", "STRING"), ("line_no", "INT"),
        ("gl_code", "STRING"), ("stl_line_id", "STRING"), ("rule_tier", "STRING"), ("score", "DOUBLE"),
        ("amount_diff", MONEY), ("day_diff", "INT"), ("matched_on", "DATE"), ("late_days", "INT"),
        ("run_id", "STRING"),
    ],
    # a snapshot per as_of (R17) of the R2-R4 and OPS groups (R22); amount_diff is the group's
    # ledger - settlement, on its first row; stl_line_id is NULL on a ledger-only group (a write-off)
    "recon_match": [
        ("as_of", "DATE"), ("match_id", "STRING"), ("match_group_id", "STRING"), ("journal_id", "STRING"),
        ("line_no", "INT"), ("gl_code", "STRING"), ("stl_line_id", "STRING"), ("rule_tier", "STRING"),
        ("score", "DOUBLE"), ("amount_diff", MONEY), ("day_diff", "INT"), ("matched_on", "DATE"),
        ("late_days", "INT"), ("run_id", "STRING"),
    ],
    "break_queue": [
        ("item_id", "STRING"), ("item_side", "STRING"), ("journal_id", "STRING"), ("line_no", "INT"),
        ("stl_line_id", "STRING"), ("gl_code", "STRING"), ("ext_ref", "STRING"), ("amount", MONEY),
        ("txn_date", "DATE"), ("opened_on", "DATE"), ("as_of", "DATE"), ("age_days", "INT"),
        ("ageing_bucket", "STRING"), ("predicted_type", "STRING"), ("status", "STRING"),
        # status SUSPENSE: moved to 2900 on transferred_on; suspense_amount = its DR-positive balance there (R21)
        ("transferred_on", "DATE"), ("suspense_amount", MONEY),
        # R28: escalated items stay in 2900
        ("escalated_on", "DATE"),
        ("run_id", "STRING"),
    ],
    # score_breaks' as_of snapshots (R32): the champion's pairs on reconcile_rules' queue, and the triage
    "model_match": [
        ("as_of", "DATE"), ("match_id", "STRING"), ("journal_id", "STRING"), ("line_no", "INT"),
        ("stl_line_id", "STRING"), ("gl_code", "STRING"), ("break_side", "STRING"), ("break_item_id", "STRING"),
        # band AUTO_MATCH | SUGGEST (R30); status MATCHED | APPROVAL (R25) | REVIEW_RANKED (R34) | SUGGESTED
        ("band", "STRING"), ("status", "STRING"), ("score", "DOUBLE"), ("amount_diff", MONEY), ("day_diff", "INT"),
        ("proposed_gl", "STRING"), ("proposed_amount", MONEY), ("model_version", "INT"), ("run_id", "STRING"),
    ],
    "break_triage": [
        ("as_of", "DATE"), ("item_id", "STRING"), ("item_side", "STRING"), ("age_days", "INT"),
        ("best_score", "DOUBLE"), ("triage_action", "STRING"), ("model_version", "INT"), ("run_id", "STRING"),
    ],
    # the simulated reconciliation team's decisions (R19), generator output; never a break_id
    "ops_resolution": [
        ("action_id", "STRING"), ("action_group_id", "STRING"), ("action_date", "DATE"), ("action_type", "STRING"),
        ("reason", "STRING"), ("journal_id", "STRING"), ("line_no", "INT"), ("stl_line_id", "STRING"),
        ("gl_code", "STRING"), ("amount", MONEY), ("leg_id", "STRING"), ("contra_gl", "STRING"),
        ("opened_on", "DATE"), ("run_id", "STRING"),
    ],
    "match_candidate": [
        ("candidate_id", "STRING"), ("item_id", "STRING"), ("item_side", "STRING"), ("journal_id", "STRING"),
        ("line_no", "INT"), ("stl_line_id", "STRING"), ("candidate_rank", "INT"), ("as_of", "DATE"),
        ("run_id", "STRING"),
    ],
    "match_features": [
        ("candidate_id", "STRING"), ("as_of", "DATE"), ("amount_diff", "DOUBLE"), ("amount_diff_pct", "DOUBLE"),
        ("day_diff", "INT"), ("ref_jaro_winkler", "DOUBLE"), ("ref_edit_distance", "INT"),
        ("same_channel", "INT"), ("same_network", "INT"), ("same_cycle", "INT"), ("counterparty_match", "INT"),
        ("in_same_batch", "INT"), ("batch_size", "INT"),
        # the pair is R3's unique attribute match, suggested rather than matched (R18)
        ("r3_suggested", "INT"), ("run_id", "STRING"),
    ],
    # build_training_set's as_of snapshots (R44): PAIR rows (a candidate pair, its features and the
    # team's label; the train window keeps only labelled pairs) and BREAK rows (triage inputs)
    # R45: the point-in-time PAIR rows, once per break (as_of: the run that built them); no label
    "match_training_set": [("break_month", "STRING")] + [
        c for c in _SET_COLUMNS if c[0] not in ("amount", "record_type", "has_twin")] + [("run_id", "STRING")],
    # R45: what training and evaluation read (R44's match_training_set): an as_of snapshot
    "match_training_labelled": _SET_COLUMNS + [
        ("split_window", "STRING"), ("label", "INT"), ("ops_date", "DATE"), ("open_at_triage", "BOOLEAN"),
        ("run_id", "STRING"),
    ],
    "match_scoring_set": _SET_COLUMNS + [("age_days", "INT"), ("run_id", "STRING")],
    "posting_anomaly_score": [
        ("run_date", "DATE"), ("run_id", "STRING"), ("journal_id", "STRING"), ("account_id", "STRING"),
        ("gl_code", "STRING"), ("posting_date", "DATE"), ("score", "DOUBLE"), ("score_rank", "INT"),
        ("reasons", "STRING"),
    ],
    "cash_forecast": [
        ("run_date", "DATE"), ("run_id", "STRING"), ("series_id", "STRING"), ("series_type", "STRING"),
        ("forecast_date", "DATE"), ("horizon_day", "INT"), ("p10", "DOUBLE"), ("p50", "DOUBLE"), ("p90", "DOUBLE"),
        ("naive", "DOUBLE"), ("model_id", "STRING"),
    ],
    "subl_model_run": [
        ("run_date", "DATE"), ("run_id", "STRING"), ("run_ts", "TIMESTAMP"), ("triggered_by", "STRING"),
        ("source_snapshot_json", "STRING"), ("rules_version", "STRING"), ("feature_hash", "STRING"),
        ("n_journal_lines", "BIGINT"), ("n_open_items", "BIGINT"), ("rules_close_rate", "DOUBLE"),
        ("model_close_rate", "DOUBLE"), ("match_threshold", "DOUBLE"), ("auto_match_precision", "DOUBLE"),
        ("triage_macro_f1", "DOUBLE"), ("anomaly_precision_at_k", "DOUBLE"), ("wape_model", "DOUBLE"),
        ("wape_naive", "DOUBLE"), ("wape_ratio", "DOUBLE"), ("gate_passed", "BOOLEAN"), ("gate_detail", "STRING"),
        ("outputs_published", "BOOLEAN"), ("mlflow_run_id", "STRING"), ("duration_s", "DOUBLE"),
        # the match model's gate detail (R24, R27): registry versions, test-window KPIs vs the truth
        ("model_version", "INT"), ("champion_version", "INT"), ("model_precision_wilson_lb", "DOUBLE"),
        ("model_false_matches", "BIGINT"), ("model_matches", "BIGINT"), ("combined_precision", "DOUBLE"),
        ("automation_share", "DOUBLE"), ("median_days_saved", "DOUBLE"), ("candidate_coverage", "DOUBLE"),
        ("ops_precision_validate", "DOUBLE"), ("ops_precision_test", "DOUBLE"), ("test_positives", "BIGINT"),
        ("test_window_from", "DATE"), ("test_window_to", "DATE"), ("kpis_json", "STRING"),
        # the two bands (R30, R31); match_threshold is AUTO_MATCH's
        ("suggest_threshold", "DOUBLE"), ("noise_gap", "DOUBLE"), ("suggest_matches", "BIGINT"),
        ("suggest_precision", "DOUBLE"), ("suggest_share", "DOUBLE"),
        # the evaluated model's training engine, as its MLflow run recorded it (R46)
        ("train_numpy", "STRING"), ("train_pandas", "STRING"), ("train_scikit_learn", "STRING"),
        ("train_scipy", "STRING"), ("train_cloudpickle", "STRING"), ("train_python", "STRING"),
        # R49: refits on permuted orders of the training rows; min / median / max across them, per run in the json
        ("stability_runs", "INT"), ("stability_passed_runs", "INT"),
        ("stability_auto_threshold_min", "DOUBLE"), ("stability_auto_threshold_median", "DOUBLE"),
        ("stability_auto_threshold_max", "DOUBLE"), ("stability_matches_min", "DOUBLE"),
        ("stability_matches_median", "DOUBLE"), ("stability_matches_max", "DOUBLE"),
        ("stability_false_matches_min", "DOUBLE"), ("stability_false_matches_median", "DOUBLE"),
        ("stability_false_matches_max", "DOUBLE"), ("stability_precision_min", "DOUBLE"),
        ("stability_precision_median", "DOUBLE"), ("stability_precision_max", "DOUBLE"),
        ("stability_wilson_lb_min", "DOUBLE"), ("stability_wilson_lb_median", "DOUBLE"),
        ("stability_wilson_lb_max", "DOUBLE"), ("stability_duration_s", "DOUBLE"), ("stability_json", "STRING"),
    ],
}

LAYER = {
    **{t: "ref" for t in ("gl_chart", "posting_rules", "card_account", "onus_vpa_account", "atm_custodian",
                          "break_truth",
                          "anomaly_truth", "dq_results", "source_snapshot", "job_errors")},
    **{t: "bronze" for t in ("generated_leg", "stl_npci_upi", "stl_card_network", "stl_atm_switch", "stl_bbps",
                             "stl_neft_inward")},
    **{t: "silver" for t in ("journal_line", "account_balance_daily", "card_account_balance_daily",
                             "settlement_line")},
    **{t: "gold" for t in ("trial_balance_daily", "recon_match", "recon_match_exact", "ops_resolution",
                           "break_queue", "match_candidate", "match_features", "model_match", "break_triage",
                           "match_training_set", "match_training_labelled", "match_scoring_set",
                           "posting_anomaly_score", "cash_forecast", "subl_model_run")},
}

# Iceberg partition transform per table: (transform, column); None = unpartitioned
PARTITION = {
    "gl_chart": None, "posting_rules": None, "card_account": None, "onus_vpa_account": None,
    "atm_custodian": None,
    "break_truth": ("month", "txn_date"), "anomaly_truth": ("month", "posting_date"), "dq_results": None,
    "source_snapshot": None, "job_errors": None,
    "generated_leg": ("month", "value_date"),
    **{t: ("month", "settle_date") for t in ("stl_npci_upi", "stl_card_network", "stl_atm_switch", "stl_bbps",
                                             "stl_neft_inward", "settlement_line")},
    "journal_line": ("month", "posting_date"),
    "account_balance_daily": ("month", "balance_date"),
    "card_account_balance_daily": ("month", "balance_date"),
    "trial_balance_daily": ("month", "balance_date"),
    "recon_match": ("identity", "as_of"),
    "recon_match_exact": ("month", "matched_on"), "ops_resolution": ("month", "action_date"),
    "break_queue": ("identity", "as_of"), "match_candidate": ("identity", "as_of"),
    "match_features": ("identity", "as_of"),
    "model_match": ("identity", "as_of"), "break_triage": ("identity", "as_of"),
    "match_training_set": ("identity", "break_month"), "match_training_labelled": ("identity", "as_of"),
    "match_scoring_set": ("identity", "as_of"),
    "posting_anomaly_score": ("identity", "run_date"), "cash_forecast": ("identity", "run_date"),
    "subl_model_run": ("identity", "run_date"),
}

# Iceberg write.{merge,update,delete}.mode (Phase 4a, B3 scratch test on the cluster): merge-on-read for
# the high-volume tables whose daily MERGE touches a small share of rows; copy-on-write (Iceberg's
# default) for the rest, so the small gold tables Impala and the app read carry no delete files.
# Merge-on-read tables need rewrite_data_files / rewrite_position_delete_files in maintenance.
MERGE_ON_READ = frozenset({"generated_leg", "stl_npci_upi", "stl_card_network", "stl_atm_switch", "stl_bbps",
                           "stl_neft_inward", "journal_line", "account_balance_daily",
                           "card_account_balance_daily", "settlement_line"})


def write_mode(table: str) -> str:
    return "merge-on-read" if table in MERGE_ON_READ else "copy-on-write"


# Natural keys: every write is an idempotent MERGE on these (ground rule 5). dq_results and job_errors
# are append-only.
MERGE_KEYS = {
    "gl_chart": ["gl_code"],
    "posting_rules": ["event_type", "leg", "line_no"],
    "card_account": ["card_account_id"],
    "onus_vpa_account": ["payee_vpa"],
    "atm_custodian": ["atm_id"],
    "break_truth": ["break_id"],
    "anomaly_truth": ["anomaly_id"],
    "dq_results": None,
    "source_snapshot": ["run_id", "source_table"],
    "job_errors": None,
    "generated_leg": ["leg_id"],
    "stl_npci_upi": ["file_id", "line_no"],
    "stl_card_network": ["file_id", "line_no"],
    "stl_atm_switch": ["file_id", "line_no"],
    "stl_bbps": ["file_id", "line_no"],
    "stl_neft_inward": ["file_id", "line_no"],
    "journal_line": ["journal_id", "line_no"],
    "account_balance_daily": ["account_id", "balance_date"],
    "card_account_balance_daily": ["card_account_id", "balance_date"],
    "settlement_line": ["stl_line_id"],
    "trial_balance_daily": ["balance_date", "gl_code", "gl_sub_key", "branch_code", "product"],
    "recon_match": ["as_of", "match_id"],
    "recon_match_exact": ["match_id"],
    "ops_resolution": ["action_id"],
    "break_queue": ["as_of", "item_id"],
    "match_candidate": ["as_of", "candidate_id"],
    "match_features": ["as_of", "candidate_id"],
    "model_match": ["as_of", "match_id"],
    "break_triage": ["as_of", "item_id"],
    "match_training_set": ["break_month", "row_id"],
    "match_training_labelled": ["as_of", "row_id"],
    "match_scoring_set": ["as_of", "row_id"],
    "posting_anomaly_score": ["run_date", "journal_id"],
    "cash_forecast": ["run_date", "series_id", "forecast_date"],
    "subl_model_run": ["run_date", "run_id"],
}

# Tables only evaluation code may read (ground rule 6)
TRUTH_TABLES = ("break_truth", "anomaly_truth")

# Impala type -> Spark DDL type, for the CDE jobs and the contract test
SPARK_TYPE = {"STRING": "string", "DOUBLE": "double", "INT": "int", "BIGINT": "bigint", "DATE": "date",
              "TIMESTAMP": "timestamp", "BOOLEAN": "boolean", MONEY: "decimal(18,2)"}


def spark_ddl(table: str) -> str:
    cols = SOURCE_CONTRACT[table] if table in SOURCE_CONTRACT and table not in TABLES else TABLES[table]
    return ", ".join(f"{c} {SPARK_TYPE[t]}" for c, t in cols)
