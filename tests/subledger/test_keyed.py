"""subledger/keyed.py: the Python draws (simulation) and the Spark draws (jobs) agree, and the
external references have their formats."""

from datetime import date, datetime

from subledger import keyed

SEED = 20261202


def test_u_is_deterministic_uniform_and_keyed():
    draws = [keyed.u(SEED, "s", i) for i in range(5000)]
    assert draws == [keyed.u(SEED, "s", i) for i in range(5000)]
    assert all(0 <= d < 1 for d in draws)
    assert abs(sum(draws) / len(draws) - 0.5) < 0.02
    assert keyed.u(SEED, "s", 1) != keyed.u(SEED, "t", 1) != keyed.u(SEED + 1, "s", 1)


def test_reference_formats():
    ts = datetime(2026, 2, 3, 14, 5)
    assert keyed.rrn(SEED, "U0001", ts)[:6] == "603414" and len(keyed.rrn(SEED, "U0001", ts)) == 12
    arn = keyed.arn(SEED, "C0001", ts.date())
    assert len(arn) == 23 and arn.startswith("7" + keyed.ACQUIRER_BIN + "6034") and arn.isdigit()
    utr = keyed.utr(SEED, "N0001", date(2025, 12, 31))
    assert len(utr) == 16 and utr.startswith("DBNKN5365")


def test_spark_forms_agree_with_python(spark):
    from pyspark.sql import functions as F

    rows = [(f"E{i:05d}", datetime(2025, 4, 1 + i % 28, i % 24, 7), date(2025, 4, 1 + i % 28)) for i in range(200)]
    df = spark.createDataFrame(rows, "id string, ts timestamp, d date")
    got = df.select("id", F.date_format("ts", "yyyy-MM-dd HH:mm:ss").alias("utc"), "d",
                    keyed.u_col(SEED, F.lit("s"), "id").alias("u"),
                    keyed.rrn_col(SEED, "id", "ts").alias("rrn"), keyed.arn_col(SEED, "id", "d").alias("arn"),
                    keyed.utr_col(SEED, "id", "d").alias("utr")).collect()
    for r in got:
        assert r["u"] == keyed.u(SEED, "s", r["id"])
        # the jobs run in UTC; collect() would turn ts into the laptop's zone
        assert r["rrn"] == keyed.rrn(SEED, r["id"], datetime.fromisoformat(r["utc"]))
        assert r["arn"] == keyed.arn(SEED, r["id"], r["d"])
        assert r["utr"] == keyed.utr(SEED, r["id"], r["d"])
