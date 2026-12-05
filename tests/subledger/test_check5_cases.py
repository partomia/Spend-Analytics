"""Check 5 on a small hand-built book that reproduces the three cluster cases of 2026-12-03 (Phase 4c
step 1): on 2320, two missing-in-settlement card items that the truncated-reference step paired
with an unrelated card line (one item still in 2900, one resolved from it), and on 2340, three
identical BBPS lines where a duplicate's open copy was another item's line. The real team, posting,
trial balance and recon run on it; check 5 and the suspense check fail with the 4b rules (R2
without R41, open_copy without R42) and pass with them. R43: an item in 2900 that the team then
confirms returns to its clearing GL."""

from datetime import date, datetime, timedelta

import pytest
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from subledger import balances, checks, config, posting, recon, sources
from tests.conftest import ROOT, _load
from tests.subledger.test_jobs import two_roles

AS_OF = date(2026, 3, 31)
JOBS = ROOT / "cde" / "jobs" / "subledger"
RUN = "t-check5"
DEC = "decimal(18,2)"
CARD_A = ("CA", "74123456116988092217185", "864.29", AS_OF - timedelta(days=140), "MASTERCARD")
LINE_A = ("LA", "7412345611", "864.28", CARD_A[3] - timedelta(days=2), "RUPAY")
CARD_B = ("CB", "74123456300887790398255", "1528.42", AS_OF - timedelta(days=40), "VISA")
LINE_B = ("LB", "7412345630", "1528.43", CARD_B[3] + timedelta(days=3), "MASTERCARD")
# the card lines' own items, reference noise the team confirms (on the cluster, a one-to-many part)
OWNERS = (("XA", "74199900000000000000011", LINE_A), ("XB", "74199900000000000000022", LINE_B))
BBPS_DAY = AS_OF - timedelta(days=60)
BBPS_REF, BBPS_AMT = "DBNKN60375", "5200.00"
# the item behind the duplicate (N1134185733: its own line Laa65, the copy Ldb8f) and the item
# whose own line is the third identical one (N0894174833: Ldda3)
BBPS_ITEMS = (("N1134185733", "XB1134185733Q"), ("N0894174833", "XB0894174833Q"))


@pytest.fixture(scope="module")
def jobs():
    pytest.importorskip("pyspark")
    return _load(JOBS / "generate_ops_actions.py"), _load(JOBS / "reconcile_rules.py")


def _orig_lines(spark) -> DataFrame:
    """The posting journal of each clearing item: line 1 the contra (1100), line 2 the clearing GL,
    booked CR (2320 and 2340 settle to the network: sign -1, so the item is positive)."""
    rows = []
    items = [(f"P|{j}", "2320", ref, amt, d, net) for j, ref, amt, d, net in (CARD_A, CARD_B)]
    items += [(f"P|{j}", "2320", ref, line[2], line[3], line[4]) for j, ref, line in OWNERS]
    items += [(f"P|{n}", "2340", ref, BBPS_AMT, BBPS_DAY, None) for n, ref in BBPS_ITEMS]
    for jid, gl, ref, amt, d, net in items:
        ts = datetime(d.year, d.month, d.day, 11, 0)
        for line_no, g, dr, cr in ((1, "1100", amt, "0"), (2, gl, "0", amt)):
            rows.append((jid, line_no, "FIXTURE", "posting", "spend_event", jid[2:], d, d, ts, g,
                         net if g == "2320" else None, None, None, None, None, "B001", dr, cr, ref, "FIXTURE",
                         "fixture", None))
    ddl = ("journal_id string, line_no int, event_type string, leg string, source_kind string, source_id string, "
           "posting_date date, value_date date, txn_ts timestamp, gl_code string, gl_sub_key string, "
           "account_id string, card_account_id string, cif string, product string, branch_code string, "
           "dr_amount string, cr_amount string, ext_ref string, channel string, narration string, counterparty string")
    return (spark.createDataFrame(rows, ddl).withColumn("dr_amount", F.col("dr_amount").cast(DEC))
            .withColumn("cr_amount", F.col("cr_amount").cast(DEC)))


def _settlement(spark) -> DataFrame:
    rows = []
    for sid, ref, amt, d, net in (LINE_A, LINE_B):
        s = d + timedelta(days=1)
        rows.append((sid, "card_network", ref, amt, d, s, "2320", net, f"CARD|{net}|{s:%Y%m%d}"))
    s = BBPS_DAY + timedelta(days=1)
    for sid in ("Laa65", "Ldb8f", "Ldda3"):
        rows.append((sid, "bbps", BBPS_REF, BBPS_AMT, BBPS_DAY, s, "2340", None, f"BBPS|{s:%Y%m%d}"))
    df = spark.createDataFrame(rows, "stl_line_id string, stl_file string, ext_ref string, amount string, "
                                     "txn_date date, settle_date date, gl_code string, network string, "
                                     "batch_id string")
    return df.select(
        "stl_line_id", "stl_file", F.lit("F1").alias("file_id"), F.lit(1).alias("line_no"), "settle_date", "txn_date",
        "ext_ref", recon.ref_norm("ext_ref").alias("ext_ref_norm"), F.lit("SALE").alias("record_type"),
        F.col("amount").cast(DEC).alias("amount"), F.lit(0).cast(DEC).alias("fee_amount"),
        F.col("amount").cast(DEC).alias("net_amount"), "gl_code", F.lit("FIXTURE").alias("channel"), "network",
        F.lit(1).alias("cycle"), "batch_id", F.lit(None).cast("string").alias("counterparty"),
        F.lit(RUN).alias("run_id"))


def _truth(spark, dup_line: str = "Ldb8f") -> DataFrame:
    """The answer key. dup_line: the line the duplicate row names (the generator's own copy, Ldb8f;
    the 4b cluster's open_copy chose Ldda3)."""
    rows = []
    for j, ref, amt, d, _ in (CARD_A, CARD_B):
        rows.append((f"MISSING_IN_SETTLEMENT|{j}", "MISSING_IN_SETTLEMENT", "card_network", f"P|{j}", None, None,
                     ref, amt, None, d, d + timedelta(days=1), None, d, "2320", f"P|{j}#2"))
    for j, ref, (sid, _, amt, d, _) in OWNERS:
        s = d + timedelta(days=1)
        rows.append((f"REFERENCE_NOISE|{j}", "REFERENCE_NOISE", "card_network", f"P|{j}", sid, None, ref, amt, amt,
                     d, s, "prefix", d, "2320", f"P|{j}#2"))
    s = BBPS_DAY + timedelta(days=1)
    (n1, r1), (n2, r2) = BBPS_ITEMS
    rows += [(f"REFERENCE_NOISE|{n1}", "REFERENCE_NOISE", "bbps", f"P|{n1}", "Laa65", None, r1, BBPS_AMT, BBPS_AMT,
              BBPS_DAY, s, "prefix", BBPS_DAY, "2340", f"P|{n1}#2"),
             (f"DUPLICATE|{n1}", "DUPLICATE", "bbps", f"P|{n1}", dup_line, None, r1, BBPS_AMT, BBPS_AMT,
              BBPS_DAY, s, None, s, "2340", f"P|{n1}#2"),
             (f"REFERENCE_NOISE|{n2}", "REFERENCE_NOISE", "bbps", f"P|{n2}", "Ldda3", None, r2, BBPS_AMT, BBPS_AMT,
              BBPS_DAY, s, "prefix", BBPS_DAY, "2340", f"P|{n2}#2")]
    df = spark.createDataFrame(rows, "break_id string, break_type string, stl_file string, journal_id string, "
                                     "stl_line_id string, group_id string, ext_ref string, ledger_amount string, "
                                     "settled_amount string, txn_date date, settle_date date, detail string, "
                                     "known_on date, gl_code string, item_id string")
    return (df.withColumn("ledger_amount", F.col("ledger_amount").cast(DEC))
            .withColumn("settled_amount", F.col("settled_amount").cast(DEC)).withColumn("run_id", F.lit(RUN)))


def _old_truncated_ref(led, stl, tol):
    """The 4b step: prefix, amount within tolerance, txn dates within date_window_days, unique both ways."""
    n, window = int(config.settings()["recon"]["prefix_min_length"]), int(config.settings()["recon"]["date_window_days"])
    li = (led.withColumn("_c", recon.clean_ref("ext_ref")).where(F.length("_c") > n)
          .withColumn("_len", F.explode(F.sequence(F.lit(n), F.length("_c") - 1)))
          .select("item_id", "gl_code", "amount", "txn_date", F.col("_c").substr(F.lit(1), F.col("_len")).alias("_p")))
    si = stl.select("stl_line_id", F.col("gl_code").alias("_g"), F.col("amount").alias("_sa"),
                    F.col("txn_date").alias("_sd"), recon.clean_ref("ext_ref").alias("_p"))
    cand = (li.join(si, (F.col("gl_code") == F.col("_g")) & (li["_p"] == si["_p"]))
            .where((F.abs(F.col("amount") - F.col("_sa")) <= F.lit(tol)) & (F.abs(F.datediff("_sd", "txn_date")) <= window))
            .select("item_id", "stl_line_id").distinct())
    return recon._unique_both(cand, "R2")


def _old_open_copy(truth, sl):
    """The 4b open copy: the highest of the identical lines, whoever else names it."""
    key = ["gl_code", "ext_ref", "amount", "txn_date"]
    lines = sl.select("stl_line_id", *key)
    sib = (lines.withColumnRenamed("stl_line_id", "_dup").join(lines.withColumnRenamed("stl_line_id", "_sib"), key)
           .groupBy("_dup").agg(F.max("_sib").alias("_open")))
    dup = truth.where(F.col("break_type") == "DUPLICATE").join(sib, F.col("stl_line_id") == F.col("_dup"), "left")
    dup = dup.withColumn("stl_line_id", F.coalesce("_open", "stl_line_id")).drop("_dup", "_open")
    return truth.where(F.col("break_type") != "DUPLICATE").unionByName(dup)


def _book(spark, jobs, as_of: date, truth: DataFrame | None = None) -> dict:
    ops_job, rec_job = jobs
    sl = _settlement(spark)
    truth = _truth(spark) if truth is None else truth
    worked = ops_job.build(truth, sl, as_of, RUN)
    ops = worked["ops_resolution"].localCheckpoint()
    dim = spark.createDataFrame([], "party_id string, product string, branch_code string, cif string")
    jl = (_orig_lines(spark)
          .unionByName(posting.journal_lines(spark, posting.classify(sources.leg_events(worked["generated_leg"])), dim))
          .unionByName(posting.journal_lines(spark, recon.settlement_events(sl, as_of), dim, leg="settlement"))
          .where(F.col("posting_date") <= F.lit(as_of)).localCheckpoint())
    tb = balances.trial_balance(jl, as_of, RUN).localCheckpoint()
    rec = {k: v.localCheckpoint() for k, v in rec_job.build(jl, sl, as_of, RUN, ops).items()}
    return {"jl": jl, "tb": tb, "ops": ops, **rec}


def _diffs(b: dict, as_of: date) -> dict:
    five, _ = checks.clearing_check(b["tb"], b["recon_match"], b["break_queue"], as_of)
    sus, _ = checks.suspense_check(b["jl"], b["tb"], b["break_queue"], as_of)
    out = {r["gl_code"]: float(r["diff"]) for r in five["clearing_gl"].collect()}
    out.update({f"2900|{r['bucket']}": float(r["diff"]) for r in sus["suspense_ageing"].collect()})
    return {k: round(v, 2) for k, v in out.items() if abs(v) > 0.005}


def test_the_4b_rules_fail_check_5_on_the_three_cluster_cases(spark, jobs, monkeypatch):
    monkeypatch.setattr(recon, "_truncated_ref", _old_truncated_ref)
    monkeypatch.setattr(jobs[0], "open_copy", _old_open_copy)
    monkeypatch.setattr(jobs[0], "suspense_lifecycle", lambda d: d)
    b = _book(spark, jobs, AS_OF)
    r2 = {r["journal_id"]: r["stl_line_id"] for r in b["recon_match"].where("rule_tier = 'R2'").collect()}
    assert r2 == {"P|CA": "LA", "P|CB": "LB"}
    diffs = _diffs(b, AS_OF)
    # 2320: the transfers of items A (resolved from 2900) and B (held there) stay on the clearing GL
    # while R2 closed their items; 2340: the duplicate's transfer of Ldda3, which the team confirmed
    # with N0894174833 (sign x, as on the cluster: +2,392.71 and -5,200.00)
    assert diffs.get("2320") == 2392.71 and diffs.get("2340") == -5200.00, diffs
    assert two_roles(b["ops"]) == ["Ldda3"]


def test_r41_r42_pass_check_5_and_the_suspense_check(spark, jobs):
    b = _book(spark, jobs, AS_OF)
    assert b["recon_match"].where("rule_tier = 'R2'").count() == 0
    assert _diffs(b, AS_OF) == {}
    ops = b["ops"]
    assert two_roles(ops) == []
    dup = ops.where("action_type = 'AGED_TRANSFER' AND gl_code = '2340'").collect()
    assert [r["stl_line_id"] for r in dup] == ["Ldb8f"]
    conf = {(r["journal_id"], r["stl_line_id"]) for r in ops.where("action_type = 'CONFIRM_MATCH'").collect()}
    assert conf == {("P|N0894174833", "Ldda3"), ("P|XA", "LA"), ("P|XB", "LB")}
    # card item B and the copy are in suspense; item A has been resolved from it
    sus = {r["item_id"] for r in b["break_queue"].where("status = 'SUSPENSE'").collect()}
    assert sus == {"P|CB#2", "Ldb8f"}


def test_r42_open_copy_never_takes_another_items_line(spark, jobs):
    ops_job, _ = jobs
    truth = _truth(spark, dup_line="Laa65")
    out = {r["break_id"]: r["stl_line_id"] for r in ops_job.open_copy(truth, _settlement(spark)).collect()}
    assert out["DUPLICATE|N1134185733"] == "Ldb8f"
    assert out["REFERENCE_NOISE|N0894174833"] == "Ldda3"


@pytest.fixture()
def late_confirmation(monkeypatch, jobs):
    """R43: the team confirms reference noise 40 days after it opens, after the duplicate's
    aged transfer of the same line (the 4b open copy, Ldda3) at 30."""
    ops = config.settings()["ops"]
    lags = ",".join(p if not p.startswith("REFERENCE_NOISE") else "REFERENCE_NOISE:40-40"
                    for p in str(ops["lag_days"]).split(","))
    monkeypatch.setitem(ops, "lag_days", lags)
    monkeypatch.setattr(jobs[0], "open_copy", lambda truth, sl: truth)


@pytest.mark.parametrize("days", [35, 45])
def test_r43_a_transferred_line_matched_later_returns_from_suspense(spark, jobs, late_confirmation, days):
    opened = BBPS_DAY + timedelta(days=1)
    as_of = opened + timedelta(days=days)
    b = _book(spark, jobs, as_of, _truth(spark, dup_line="Ldda3"))
    assert _diffs(b, as_of) == {}
    acts = {(r["action_type"], r["stl_line_id"]): r["action_date"]
            for r in b["ops"].where("gl_code = '2340' AND stl_line_id = 'Ldda3'").collect()}
    assert acts[("AGED_TRANSFER", "Ldda3")] == opened + timedelta(days=30)
    bq = {r["item_id"]: r["status"] for r in b["break_queue"].collect()}
    tiers = {r["stl_line_id"]: r["rule_tier"] for r in b["recon_match"].collect()}
    if days == 35:
        assert ("TRANSFER_BACK", "Ldda3") not in acts and bq["Ldda3"] == "SUSPENSE"
        assert "Ldda3" not in tiers
    else:
        assert acts[("TRANSFER_BACK", "Ldda3")] == opened + timedelta(days=40)
        assert acts[("CONFIRM_MATCH", "Ldda3")] == opened + timedelta(days=40)
        assert "Ldda3" not in bq and tiers["Ldda3"] == "OPS"
        # the transfer and its return leave the queue together
        legs = [f"P|{r['leg_id']}#1" for r in b["ops"].where("stl_line_id = 'Ldda3' AND leg_id IS NOT NULL").collect()]
        assert len(legs) == 2 and not set(legs) & set(bq)


def test_r43_a_line_confirmed_before_its_transfer_is_never_transferred(spark, jobs, monkeypatch):
    monkeypatch.setattr(jobs[0], "open_copy", lambda truth, sl: truth)
    b = _book(spark, jobs, AS_OF, _truth(spark, dup_line="Ldda3"))
    assert _diffs(b, AS_OF) == {}
    types = {r["action_type"] for r in b["ops"].where("stl_line_id = 'Ldda3'").collect()}
    assert "CONFIRM_MATCH" in types and not types & {"AGED_TRANSFER", "TRANSFER_BACK", "CLAIM_RAISED"}
