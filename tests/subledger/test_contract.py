"""The sub-ledger's source contract with Spend (subledger/schema.py SOURCE_CONTRACT).

Spend's silver is built here from empty bronze frames typed exactly as the generator writes
them, so a renamed, dropped or retyped column in build_silver.py or the generator fails CI
before it can break the sub-ledger. The export rules of the three Phase 0 columns are pinned too.
"""

import yaml

from subledger import config, schema
from tests.conftest import ROOT


def _bronze(spark, generator):
    out = {}
    for _, name, _, cols in generator.OUTPUTS:
        layer, table = name.split(".")
        if layer == "bronze":
            ddl = ", ".join(f"{c} {t}" for c, t in cols) + ", ingested_at timestamp"
            out[table] = spark.createDataFrame([], ddl)
    return out


def _ref(spark, generator, table):
    return spark.createDataFrame([], generator.REF_SCHEMAS[table])


def _types(df) -> dict[str, str]:
    return {f.name: f.dataType.simpleString() for f in df.schema.fields}


def _assert_contract(table, have: dict[str, str]):
    want = {c: schema.SPARK_TYPE[t] for c, t in schema.SOURCE_CONTRACT[table]}
    missing = sorted(set(want) - set(have))
    assert not missing, f"{table}: Spend no longer provides {missing}"
    wrong = {c: (have[c], t) for c, t in want.items() if have[c] != t}
    assert not wrong, f"{table}: (Spend type, contract type) differ: {wrong}"


def test_silver_spend_event_customer_account(spark, silver_job, generator):
    bronze = _bronze(spark, generator)
    geo, atms = _ref(spark, generator, "pincode_geo"), _ref(spark, generator, "atm_location")
    customer = silver_job.conform_customer(bronze["crm_customer"], geo)
    account = (silver_job.dedupe(bronze["cbs_accounts"], "account_id")
               .select("account_id", "cif", "product", "branch_code", "opened_on", "status"))
    events = silver_job.spend_events(bronze, account, customer, geo, atms)
    _assert_contract("spend_event", _types(events))
    _assert_contract("customer", _types(customer))
    _assert_contract("account", _types(account))


def test_bronze_card_master_and_atm_txn(spark, generator):
    bronze = _bronze(spark, generator)
    _assert_contract("card_master", _types(bronze["card_master"]))
    _assert_contract("atm_txn", _types(bronze["atm_txn"]))
    assert "ingested_at" in bronze["atm_txn"].columns, "deduped with build_silver.dedupe()"


def test_spend_ref_tables(spark, generator):
    for table in ("atm_location", "pincode_geo", "calendar_weekly", "mcc_category"):
        _assert_contract(table, _types(_ref(spark, generator, table)))


def test_contract_names_are_configured_source_tables():
    tables = config.settings()["tables"]
    assert {k.removeprefix("src_") for k in tables if k.startswith("src_")} == set(schema.SOURCE_CONTRACT)
    prefix = config.settings()["databases"]["prefix"]
    assert tables["src_spend_event"] == f"{prefix}_silver.spend_event"
    assert tables["src_card_master"] == f"{prefix}_bronze.card_master"
    assert tables["src_atm_txn"] == f"{prefix}_bronze.atm_txn"
    assert all(not v.split(".")[0].startswith(f"{prefix}_subl") for k, v in tables.items() if k.startswith("src_"))


def test_phase0_columns_are_in_silver_and_the_export_rules(silver_job):
    added = ["payee_vpa", "card_hash", "card_type"]
    assert silver_job.EVENT_COLUMNS[-3:] == added, "additive: appended after Spend's original columns"
    with open(ROOT / "config" / "export.yaml") as f:
        rules = yaml.safe_load(f)["tables"]["silver.spend_event"]["columns"]
    assert {c: rules[c] for c in added} == {"payee_vpa": "encrypt", "card_hash": "drop", "card_type": "keep"}
