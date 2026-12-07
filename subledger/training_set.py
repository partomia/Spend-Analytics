"""The match model's training and scoring sets, built in CDE Spark (R44, Decision 64; R45, Decision 65).

pit(...)       the point-in-time PAIR rows of the breaks scored in [start, end]: every candidate
               with its features (features.build) and both sides' raw references, no label. A row
               depends only on data dated on or before its score date, so match_training_set keeps
               it once, partitioned by break_month (backfill by month, then night by night).
labelled(...)  match_training_labelled, what training and evaluation read: the lookback's PIT rows
               with the team's labels as of as_of (labels.attach), the window of their score date
               (match_model.split_counts on the labelled and positive pairs per day: only those
               counts reach the driver), the train window's labelled pairs only and every candidate
               of the validate and test windows, plus BREAK rows: the test window's breaks with
               their triage inputs.
scoring(...)   the candidates of the as_of breaks (score date as_of), as score_breaks scored them,
               and BREAK rows for the breaks at least triage.after_days old.

Both sides' raw external references go with each pair (evaluation's clean-pair rule). No answer key
(ground rule 6): the labels are the team's record. stage(df, name) keeps an intermediate: the cache
by default, a gold scratch table in the CDE job (never localCheckpoint, R45).
"""

from __future__ import annotations

from datetime import date, timedelta

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from subledger import config, features, labels, match_model, spark_io
from subledger.feature_names import FEATURES

PAIR, BREAK = "PAIR", "BREAK"


def lookback_start(as_of: date) -> date:
    """The first score date of the training history: the first day of the month
    training.lookback_months before as_of's month (R45)."""
    n = int(config.settings()["training"]["lookback_months"])
    m = as_of.year * 12 + as_of.month - 1 - n
    return date(m // 12, m % 12 + 1, 1)


def month_span(month: str, as_of: date) -> tuple[date, date]:
    """[first day, last day] of a yyyy-MM month, the last day capped at as_of."""
    y, m = map(int, month.split("-"))
    first = date(y, m, 1)
    nxt = date(y + (m == 12), m % 12 + 1, 1)
    return first, min(nxt - timedelta(days=1), as_of)


def months(start: date, end: date) -> list[str]:
    out, y, m = [], start.year, start.month
    while (y, m) <= (end.year, end.month):
        out.append(f"{y:04d}-{m:02d}")
        y, m = y + (m == 12), m % 12 + 1
    return out


def _refs(pairs: DataFrame, jl: DataFrame, sl: DataFrame) -> DataFrame:
    """pairs with l_ext_ref (the ledger item's line) and s_ext_ref (the settlement line)."""
    lr = jl.select(F.concat_ws("#", "journal_id", F.col("line_no").cast("string")).alias("l_id"),
                   F.col("ext_ref").alias("l_ext_ref"))
    sr = sl.select("stl_line_id", F.col("ext_ref").alias("s_ext_ref"))
    return pairs.join(lr, "l_id", "left").join(sr, "stl_line_id", "left")


def _break_rows(b: DataFrame) -> DataFrame:
    return b.select(F.lit(BREAK).alias("row_kind"),
                    F.sha2(F.concat_ws("|", "break_side", "item_id"), 256).substr(1, 24).alias("row_id"), "*")


def windows(lab: DataFrame) -> dict:
    """match_model.split on the per-day counts of the labelled pairs."""
    per_day = (lab.where(F.col("label").isNotNull()).groupBy("score_date")
               .agg(F.count("*").alias("labelled"), F.sum((F.col("label") == 1).cast("int")).alias("positives"))
               .toPandas())
    per_day["score_date"] = pd.to_datetime(per_day["score_date"]).dt.date
    return match_model.split_counts(per_day.set_index("score_date"))


def window_of(score_date: F.Column, s: dict) -> F.Column:
    return (F.when(score_date <= F.lit(s["train_end"]), F.lit("train"))
            .when(score_date <= F.lit(s["val_end"]), F.lit("validate")).otherwise(F.lit("test")))


def pit(jl: DataFrame, sl: DataFrame, rule_matches: DataFrame, ops: DataFrame, as_of: date,
        start: date | None, end: date, stage=features.cached) -> DataFrame:
    """match_training_set rows (without as_of and run_id) of the breaks scored in [start, end]."""
    cands, _ = features.build(jl, sl, rule_matches, ops, as_of, start, end, stage)
    return (_refs(cands, jl, sl)
            .select(F.date_format("score_date", "yyyy-MM").alias("break_month"), F.lit(PAIR).alias("row_kind"),
                    F.col("pair_id").alias("row_id"), "*"))


def labelled(pit_rows: DataFrame, jl: DataFrame, sl: DataFrame, rule_matches: DataFrame, ops: DataFrame,
             as_of: date, stage=features.cached) -> tuple[DataFrame, dict]:
    """(match_training_labelled rows without as_of and run_id, the split) from match_training_set's
    rows: those scored from lookback_start(as_of) to as_of, labelled as of as_of."""
    start = lookback_start(as_of)
    rows = features.in_days(pit_rows, start, as_of).drop("break_month", "row_kind", "row_id", "as_of", "run_id")
    lab = stage(labels.attach(rows, ops), "labelled")
    s = windows(lab)
    pairs = (lab.withColumn("split_window", window_of(F.col("score_date"), s))
             .where((F.col("split_window") != "train") | F.col("label").isNotNull()))
    pairs = pairs.select(F.lit(PAIR).alias("row_kind"), F.col("pair_id").alias("row_id"), "*")
    led, stl = features.items(jl, sl, rule_matches, ops, as_of)
    led, stl = stage(led, "led"), stage(stl, "stl")
    tb = (features.in_days(features.break_frame(led, stl, as_of), start, as_of)
          .where(F.col("score_date") > F.lit(s["val_end"])).withColumn("split_window", F.lit("test")))
    return pairs.unionByName(_break_rows(tb), allowMissingColumns=True), s


def training(jl: DataFrame, sl: DataFrame, rule_matches: DataFrame, ops: DataFrame, as_of: date,
             stage=features.cached) -> tuple[DataFrame, dict]:
    """The one-shot build: labelled() on pit() of the whole lookback at once."""
    rows = pit(jl, sl, rule_matches, ops, as_of, lookback_start(as_of), as_of, stage)
    return labelled(rows, jl, sl, rule_matches, ops, as_of, stage)


def scoring(jl: DataFrame, sl: DataFrame, rule_matches: DataFrame, ops: DataFrame, bq: DataFrame, as_of: date,
            stage=features.cached) -> DataFrame:
    """match_scoring_set rows without as_of and run_id, from reconcile_rules' as_of queue bq."""
    led, stl = features.items(jl, sl, rule_matches, ops, as_of)
    led, stl = stage(led, "led"), stage(stl, "stl")
    open_ = bq.where(F.col("status") == "BREAK").select(F.col("item_id").alias("id"), "item_side")

    def pick(x, side):
        return (x.join(open_.where(F.col("item_side") == side).select("id"), "id")
                .withColumn("score_date", F.lit(as_of)))

    cands = features.candidates(led, stl, as_of, pick(led, "LEDGER"), pick(stl, "SETTLEMENT"))
    pairs = _refs(cands, jl, sl).select(F.lit(PAIR).alias("row_kind"), F.col("pair_id").alias("row_id"), "*")
    after = int(config.settings()["triage"]["after_days"])
    old = bq.where((F.col("status") == "BREAK") & (F.col("age_days") >= after)).select(
        F.col("item_side").alias("break_side"), "item_id", "age_days", F.col("amount").cast("double").alias("amount"))
    lines = stl.join(old.where(F.col("break_side") == "SETTLEMENT").select(F.col("item_id").alias("id")), "id")
    twin = features.with_twin(lines, stl, F.lit(as_of)).select(F.col("id").alias("item_id"), "record_type", "has_twin")
    b = (old.join(twin, "item_id", "left")
         .withColumn("has_twin", F.coalesce("has_twin", F.lit(False))))
    return pairs.unionByName(_break_rows(b), allowMissingColumns=True)


def conformed(spark, rows: DataFrame, table: str, as_of: date, run_id: str) -> DataFrame:
    return spark_io.conform(rows.withColumn("as_of", F.lit(as_of)).withColumn("run_id", F.lit(run_id)), table)


__all__ = ["FEATURES", "PAIR", "BREAK", "pit", "labelled", "training", "scoring", "windows", "conformed",
           "lookback_start", "month_span", "months"]
