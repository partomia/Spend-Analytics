"""Posting rules applied in Spark: classify each event (first match wins, Decision 13) and expand
it into the balanced journal lines of config/posting_rules.yaml.

Input rows have the shape of sources.posting_events() / sources.leg_events(). A line whose party
(customer, payee or card account) does not resolve posts to unresolved_gl (2900) without an
account, so its journal still balances (Decision 12). journal_id is 'P|' + source id for the
posting journal, 'S|' + batch_id|gl for a settlement batch (Decision 31). Every line carries a branch: its own
party's, or for a GL-only line the party it pairs with, else the leg's branch_code, else head
office (Decision 29), so each branch's journal lines balance.
"""

from __future__ import annotations

import json
from functools import reduce

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from subledger import config, schema

LEG_PREFIX = {"posting": "P", "settlement": "S"}
COMPONENTS = ("amount", "interchange", "gst")


def _cond(match: dict) -> F.Column:
    return reduce(lambda a, b: a & b, [F.col(k) == F.lit(v) for k, v in match.items()])


def classify(df: DataFrame) -> DataFrame:
    """Add event_type: the first rule of the row's source_kind whose match holds (NULL if none)."""
    rules = config.posting_rules()["rules"]
    expr = None
    for name, rule in rules.items():
        cond = (F.col("source_kind") == rule["source"]) & F.coalesce(_cond(rule["match"]), F.lit(False))
        expr = F.when(cond, F.lit(name)) if expr is None else expr.when(cond, F.lit(name))
    return df.withColumn("event_type", expr)


def branch_party(lines: list[dict], i: int) -> str | None:
    """The party whose branch rule line i (0-based) books in (Decision 29): its own party, the party
    of its branch_of line, or the journal's only party; None for a journal without a party."""
    line = lines[i]
    if line.get("party", "none") != "none":
        return line["party"]
    if "branch_of" in line:
        return lines[int(line["branch_of"]) - 1]["party"]
    parties = {x.get("party", "none") for x in lines} - {"none"}
    if len(parties) > 1:
        raise ValueError(f"GL-only line {i + 1} of a journal with parties {sorted(parties)} needs branch_of")
    return parties.pop() if parties else None


def rule_lines(leg: str = "posting") -> list[dict]:
    """One dict per rule line: event_type, line_no, side, gl, party, sub, the party whose branch the
    line books in, and the basis coefficients."""
    rules = config.posting_rules()
    out = []
    for name, rule in rules["rules"].items():
        lines = rule.get(leg) or []
        for i, line in enumerate(lines):
            coef = rules["amount_bases"][line["amount"]]
            out.append(dict(event_type=name, line_no=i + 1, side=line["side"], gl=line["gl"],
                            party=line.get("party", "none"), sub=line.get("sub"), basis=line["amount"],
                            pair=branch_party(lines, i), **{f"c_{c}": float(coef.get(c, 0)) for c in COMPONENTS}))
    return out


def journal_lines(spark: SparkSession, events: DataFrame, parties: DataFrame, leg: str = "posting") -> DataFrame:
    """events: classified rows; parties: sources.party_dim(). Returns journal_line columns except
    rules_version and run_id."""
    unresolved = str(config.posting_rules()["unresolved_gl"])
    head_office = str(config.settings()["generator"]["head_office_branch"])
    controls = {p: config.control_gl(p) for p in [*config.deposit_products(), "CARD"]}
    lines = spark.createDataFrame(rule_lines(leg), "event_type string, line_no int, side string, gl string, "
                                  "party string, sub string, basis string, pair string, c_amount double, "
                                  "c_interchange double, c_gst double")
    dec = "decimal(18,2)"
    amt = sum((F.col(c) * F.col(f"c_{c}").cast("decimal(4,0)") for c in COMPONENTS), F.lit(0).cast(dec)).cast(dec)

    def account_of(role: str) -> F.Column:
        return (F.when(F.col(role) == "customer", F.col("customer_account_id"))
                .when(F.col(role) == "payee", F.col("payee_account_id"))
                .when(F.col(role) == "card", F.col("card_account_id")))

    dim = parties.select("party_id", F.col("product").alias("p_product"), F.col("cif").alias("p_cif"))
    pair_dim = parties.select(F.col("party_id").alias("pair_id"), F.col("branch_code").alias("pair_branch"))
    x = (events.where(F.col("event_type").isNotNull())
         .join(F.broadcast(lines), "event_type")
         .withColumn("party_id", account_of("party"))
         .withColumn("pair_id", account_of("pair"))
         .join(F.broadcast(dim), "party_id", "left")
         .join(F.broadcast(pair_dim), "pair_id", "left")
         .withColumn("resolved", (F.col("party") == "none") | F.col("p_product").isNotNull()))
    control = F.coalesce(*[F.when(F.col("p_product") == p, F.lit(gl)) for p, gl in controls.items()])
    gl = (F.when(~F.col("resolved"), F.lit(unresolved))
          .when(F.col("gl") == "DEPOSIT", control)
          .when(F.col("gl") == "CLEARING", F.col("clearing_gl")).otherwise(F.col("gl")))
    clearing_card = (F.col("gl") == "CLEARING") & (F.col("clearing_gl") == "2320")
    on_party = F.col("resolved") & (F.col("party") != "none")
    return x.select(
        F.concat(F.lit(LEG_PREFIX[leg] + "|"), F.col("source_id")).alias("journal_id"), "line_no", "event_type",
        F.lit(leg).alias("leg"), "source_kind", "source_id", "posting_date", "value_date", "txn_ts",
        gl.alias("gl_code"),
        F.when((F.col("sub") == "network") | clearing_card, F.col("network"))
        .when(F.col("sub") == "atm_id", F.col("atm_id")).alias("gl_sub_key"),
        F.when(on_party & F.col("party").isin("customer", "payee"), F.col("party_id")).alias("account_id"),
        F.when(on_party & (F.col("party") == "card"), F.col("party_id")).alias("card_account_id"),
        F.when(on_party, F.col("p_cif")).alias("cif"), F.when(on_party, F.col("p_product")).alias("product"),
        F.coalesce("pair_branch", "branch_code", F.lit(head_office)).alias("branch_code"),
        # a negative amount (a settlement batch of reversals) posts on the other side
        F.when((F.col("side") == "DR") == (amt >= 0), F.abs(amt)).otherwise(F.lit(0).cast(dec)).alias("dr_amount"),
        F.when((F.col("side") == "CR") == (amt >= 0), F.abs(amt)).otherwise(F.lit(0).cast(dec)).alias("cr_amount"),
        "ext_ref", F.coalesce("channel", "leg_type").alias("channel"),
        F.concat_ws(" ", "event_type", "narration").alias("narration"), "counterparty")


def gl_chart_rows(run_rules_version: str) -> list[tuple]:
    return [(code, a["name"], a["type"], a["normal"], ",".join(a.get("control_for") or []) or None,
             bool(a.get("clearing", False)), bool(a.get("net_zero_daily", False)), a.get("sub_key"),
             run_rules_version) for code, a in config.gl_chart().items()]


def posting_rule_rows(run_rules_version: str) -> list[tuple]:
    rules = config.posting_rules()["rules"]
    order = {name: i for i, name in enumerate(rules, 1)}
    out = []
    for leg in LEG_PREFIX:
        for r in rule_lines(leg):
            rule = rules[r["event_type"]]
            out.append((r["event_type"], order[r["event_type"]], rule["source"], json.dumps(rule["match"], sort_keys=True),
                        leg, r["line_no"], r["side"], r["gl"], r["party"], r["sub"], r["basis"], run_rules_version))
    return out


def ref_frames(spark: SparkSession) -> dict[str, DataFrame]:
    v = config.rules_version()
    return {"gl_chart": spark.createDataFrame(gl_chart_rows(v), schema.spark_ddl("gl_chart")),
            "posting_rules": spark.createDataFrame(posting_rule_rows(v), schema.spark_ddl("posting_rules"))}
