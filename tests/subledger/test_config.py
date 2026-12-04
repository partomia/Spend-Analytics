"""config/subledger.yaml, gl_chart.yaml and posting_rules.yaml: the accounting is consistent
before any data is posted, and subledger/config.py loads it the way spend/config.py does."""

import itertools
from collections import defaultdict

import pytest

from subledger import config, posting, schema

RULES = config.posting_rules()
CHART = config.gl_chart()
DERIVED_MATCH_KEYS = {"onus", "atm_offus"}        # computed by build_journal, not silver columns
PARTIES = {"customer", "payee", "card", "none"}


def _lines():
    for name, rule in RULES["rules"].items():
        for leg in ("posting", "settlement"):
            for i, line in enumerate(rule.get(leg) or [], 1):
                yield name, leg, i, line


def _first_match(event: dict, source_kind: str) -> str | None:
    for name, rule in RULES["rules"].items():
        if rule["source"] == source_kind and all(event.get(k) == v for k, v in rule["match"].items()):
            return name
    return None


@pytest.mark.parametrize("name", list(RULES["rules"]))
def test_every_journal_balances_by_construction(name):
    bases = RULES["amount_bases"]
    for leg in ("posting", "settlement"):
        lines = RULES["rules"][name].get(leg)
        if not lines:
            continue
        assert len(lines) >= 2
        net = defaultdict(float)
        for line in lines:
            sign = 1 if line["side"] == "DR" else -1
            for component, coef in bases[line["amount"]].items():
                net[component] += sign * coef
        assert all(abs(v) < 1e-12 for v in net.values()), f"{name}.{leg} does not balance: {dict(net)}"


def test_every_line_is_well_formed():
    for name, leg, i, line in _lines():
        where = f"{name}.{leg}[{i}]"
        assert line["side"] in ("DR", "CR"), where
        assert line["amount"] in RULES["amount_bases"], where
        party = line.get("party", "none")
        assert party in PARTIES, where
        if line["gl"] == "DEPOSIT":
            assert party in ("customer", "payee"), f"{where}: a DEPOSIT line needs a customer or payee account"
        if party == "card":
            assert line["gl"] == "1200", f"{where}: card lines post to the card receivables control"


def test_every_line_has_a_branch_party():
    """Decision 29: a GL-only line books in the branch of the party it pairs with; a journal with two
    parties names it (branch_of), so rule_lines() never has to guess."""
    posting.rule_lines("settlement")
    lines = {(r["event_type"], r["line_no"]): r for r in posting.rule_lines("posting")}
    assert [lines[("UPI_ONUS", i)]["pair"] for i in (1, 2, 3, 4)] == ["customer", "customer", "payee", "payee"]
    assert {lines[("ATM_FEE", i)]["pair"] for i in (1, 2, 3)} == {"customer"}
    assert lines[("INTEREST_ACCRUAL", 1)]["pair"] is None and lines[("ATM_REPLENISH", 1)]["pair"] is None
    with pytest.raises(ValueError, match="branch_of"):
        posting.branch_party([{"party": "customer"}, {"gl": "2390"}, {"party": "payee"}], 1)


def test_every_gl_referenced_exists_in_the_chart():
    used = {line["gl"] for *_, line in _lines()} | {RULES["unresolved_gl"]}
    unknown = used - set(CHART) - {"DEPOSIT", "CLEARING"}
    assert not unknown, f"GL codes not in gl_chart.yaml: {sorted(unknown)}"
    for product in config.deposit_products():
        assert CHART[config.control_gl(product)]["type"] == "LIABILITY"
    assert config.control_gl("CARD") == "1200"


def test_sub_keys_agree_with_the_chart():
    for name, leg, i, line in _lines():
        gl = CHART.get(line["gl"], {})
        assert line.get("sub") == gl.get("sub_key"), f"{name}.{leg}[{i}] gl {line['gl']}"


def test_chart_flags():
    controls = [p for a in CHART.values() for p in a.get("control_for") or []]
    assert sorted(controls) == sorted(config.deposit_products() + ["CARD"]), "one control GL per product"
    assert [c for c, a in CHART.items() if a.get("net_zero_daily")] == ["2390"]
    for code, a in CHART.items():
        assert a["type"] in ("ASSET", "LIABILITY", "EQUITY", "INCOME", "EXPENSE"), code
        assert a["normal"] == ("DR" if a["type"] in ("ASSET", "EXPENSE") else "CR"), code
    settled = {line["gl"] for _, leg, _, line in _lines() if leg == "settlement"}
    for code in (c for c, a in CHART.items() if a.get("clearing")):
        assert code in settled, f"clearing GL {code} is never settled, so its breaks could never explain it"


def test_every_spend_event_shape_matches_exactly_one_rule():
    channels = {"CARD": ["CARD_POS", "CARD_ECOM"], "UPI": ["UPI_P2M", "UPI_P2P"], "NB": ["NETBANKING"],
                "ATM": ["ATM_CASH"]}
    for source, chans in channels.items():
        for channel, card_type, onus, offus in itertools.product(chans, ["DEBIT", "CREDIT", None], [True, False],
                                                                 [True, False]):
            if source != "CARD" and card_type is not None:
                continue
            ev = dict(source=source, channel=channel, card_type=card_type, onus=onus, atm_offus=offus)
            assert _first_match(ev, "spend_event"), f"no posting rule for {ev}"
    assert _first_match(dict(source="CARD", card_type="CREDIT"), "spend_event") == "CARD_CREDIT"
    assert _first_match(dict(source="UPI", channel="UPI_P2P", onus=True), "spend_event") == "UPI_ONUS"
    assert _first_match(dict(source="UPI", channel="UPI_P2M", onus=True), "spend_event") == "UPI_OUTWARD"


def test_match_keys_are_contract_columns_or_derived():
    silver = {c for c, _ in schema.SOURCE_CONTRACT["spend_event"]}
    leg_types = set()
    for name, rule in RULES["rules"].items():
        assert rule["source"] in ("spend_event", "generated_leg"), name
        keys = set(rule["match"])
        if rule["source"] == "spend_event":
            assert keys <= silver | DERIVED_MATCH_KEYS, f"{name}: {keys - silver - DERIVED_MATCH_KEYS}"
        else:
            assert keys == {"leg_type"} and rule["match"]["leg_type"] == name, name
            leg_types.add(name)
    assert len(leg_types) == sum(r["source"] == "generated_leg" for r in RULES["rules"].values())


def _rate_keys(cfg):
    for section, values in cfg.items():
        if not isinstance(values, dict) or section in ("databases", "tables"):
            continue
        for key, v in values.items():
            if section in ("breaks", "anomalies") or key.endswith(("_rate", "_share", "_pct", "_target", "_apr")) \
                    or key.startswith(("overdraft_", "interest_rate_", "interchange_rate_")):
                yield f"{section}.{key}", v


def test_rates_are_within_0_and_1():
    found = dict(_rate_keys(config.settings()))
    assert len(found) >= 25
    bad = {k: v for k, v in found.items() if not (isinstance(v, (int, float)) and 0 <= v <= 1)}
    assert not bad, bad
    g, dq = config.settings()["generator"], config.settings()["dq"]
    assert dq["overdraft_min"] <= g["overdraft_target"] <= dq["overdraft_max"]
    assert sum(v for k, v in found.items() if k.startswith("breaks.")) < 0.25


def test_onus_handle_and_gate():
    s = config.settings()
    assert s["generator"]["onus_handle"] == "@dbnk"
    assert s["gate"]["auto_match_precision_min"] == 0.995 and s["gate"]["triage_macro_f1_min"] == 0.85


def test_schema_covers_every_configured_table():
    s = config.settings()
    dbs, tables = s["databases"], s["tables"]
    own = {k for k in tables if not k.startswith("src_")}
    assert own == set(schema.TABLES) == set(schema.LAYER) == set(schema.PARTITION) == set(schema.MERGE_KEYS)
    for t in own:
        assert tables[t] == f"{dbs[schema.LAYER[t]]}.{t}"
        assert tables[t].startswith(f"{dbs['prefix']}_subl_"), "the sub-ledger writes only its own databases"
        cols = [c for c, _ in schema.TABLES[t]]
        assert len(cols) == len(set(cols)), t
        assert all(ty in schema.SPARK_TYPE for _, ty in schema.TABLES[t]), t
        for k in schema.MERGE_KEYS[t] or []:
            assert k in cols, f"{t}: merge key {k}"
        if schema.PARTITION[t]:
            assert schema.PARTITION[t][1] in cols, t
    assert schema.MERGE_KEYS["journal_line"] == ["journal_id", "line_no"]
    assert [c for c, _ in schema.TABLES["dq_results"]] == [
        p.split()[0] for p in "".join(_spend_dq_schema()).split(", ")]


def _spend_dq_schema():
    import ast
    from tests.conftest import ROOT
    tree = ast.parse((ROOT / "cde" / "jobs" / "dq_check.py").read_text())
    for node in tree.body:
        if isinstance(node, ast.Assign) and getattr(node.targets[0], "id", "") == "RESULT_SCHEMA":
            return ast.literal_eval(node.value)
    raise AssertionError("RESULT_SCHEMA not found")


@pytest.fixture
def fresh(monkeypatch):
    config.settings.cache_clear()
    yield monkeypatch
    config.settings.cache_clear()


def test_env_overrides_are_typed_and_names_follow_the_prefix(fresh):
    fresh.setenv("SUBL_BREAKS_TIMING_RATE", "0.02")
    fresh.setenv("SUBL_STORAGE_BACKEND", "impala")
    fresh.setenv("SUBL_DQ_BALANCE_SAMPLE_ACCOUNTS", "50")
    fresh.setenv("SUBL_GATE_MUST_BEAT_RULES_BASELINE", "false")
    fresh.setenv("SUBL_DATABASES_PREFIX", "scratch")
    s = config.settings()
    assert s["breaks"]["timing_rate"] == 0.02 and s["storage"]["backend"] == "impala"
    assert s["dq"]["balance_sample_accounts"] == 50 and s["gate"]["must_beat_rules_baseline"] is False
    assert config.table("journal_line") == "scratch_subl_silver.journal_line"
    assert config.table("src_spend_event") == "scratch_silver.spend_event"


def test_db_prefix_arg_renames_every_database(fresh):
    fresh.setenv("SUBL_DATABASES_PREFIX", "rsingh_spend_anl")    # restored after the test
    config.use_db_prefix(None)
    assert config.table("journal_line") == "rsingh_spend_anl_subl_silver.journal_line"
    config.use_db_prefix("scratch")
    assert config.table("journal_line") == "scratch_subl_silver.journal_line"
    assert config.table("src_card_master") == "scratch_bronze.card_master"


def test_every_cde_job_takes_db_prefix():
    import ast
    from tests.conftest import ROOT
    for path in sorted((ROOT / "cde" / "jobs" / "subledger").glob("*.py")):
        text = path.read_text()
        assert '"--db-prefix"' in text and "config.use_db_prefix(args.db_prefix)" in text, path.name
        ast.parse(text)


def test_spend_env_vars_do_not_leak_into_the_subledger(fresh):
    fresh.setenv("SPEND_STORAGE_BACKEND", "impala")
    fresh.setenv("SPEND_DATABASES_PREFIX", "other")
    assert config.settings()["storage"]["backend"] == "parquet"
    assert config.table("journal_line") == "rsingh_spend_anl_subl_silver.journal_line"


def test_a_sample_run_writes_only_its_own_smoke_outputs(fresh):
    """R35: a sample moves the sub-ledger's databases, artifacts and experiment, never Spend's names."""
    assert config.sample_fraction() == 1.0 and config.table("journal_line") == "rsingh_spend_anl_subl_silver.journal_line"
    config.settings.cache_clear()
    fresh.setenv("SUBL_SAMPLE_FRACTION", "0.1")
    s = config.settings()
    assert config.sample_fraction() == 0.1
    assert config.table("journal_line") == "rsingh_spend_anl_subl_silver_smoke.journal_line"
    assert config.table("break_truth") == "rsingh_spend_anl_subl_ref_smoke.break_truth"
    assert config.table("src_spend_event") == "rsingh_spend_anl_silver.spend_event"
    assert s["storage"]["artifacts_dir"] == "artifacts/subledger_smoke" and s["tracking"]["experiment"] == "subledger_smoke"
    assert s["tracking"]["uri"] == "mlruns/subledger"          # the champion is read from the full book's registry


def test_rules_version_is_stable():
    assert config.rules_version() == config.rules_version() and len(config.rules_version()) == 12
