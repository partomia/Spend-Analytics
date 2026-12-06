"""The match model's training and scoring sets, built in CDE Spark (R44, Decision 64).

training(...)  every break up to as_of with its point-in-time candidates and features
               (features.build), the team's labels (labels.attach) and the window of its break date
               (match_model.split_counts on the labelled and positive pairs per day: only those
               counts reach the driver). PAIR rows: the labelled pairs of the train window, and every
               candidate of the validate and test windows. BREAK rows: the test window's breaks with
               their triage inputs.
scoring(...)   the candidates of the as_of breaks (score date as_of), as score_breaks scored them,
               and BREAK rows for the breaks at least triage.after_days old.

Both sides' raw external references go with each pair (evaluation's clean-pair rule). No answer key
(ground rule 6): the labels are the team's record.
"""

from __future__ import annotations

from datetime import date

import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from subledger import config, features, labels, match_model, spark_io
from subledger.feature_names import FEATURES

PAIR, BREAK = "PAIR", "BREAK"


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


def training(jl: DataFrame, sl: DataFrame, rule_matches: DataFrame, ops: DataFrame, as_of: date
             ) -> tuple[DataFrame, dict]:
    """(match_training_set rows without as_of and run_id, the split)."""
    cands, brk = features.build(jl, sl, rule_matches, ops, as_of)
    lab = labels.attach(cands, ops).localCheckpoint()
    s = windows(lab)
    w = window_of(F.col("score_date"), s)
    pairs = (lab.withColumn("split_window", w)
             .where((F.col("split_window") != "train") | F.col("label").isNotNull()))
    pairs = _refs(pairs, jl, sl).select(F.lit(PAIR).alias("row_kind"), F.col("pair_id").alias("row_id"), "*")
    tb = brk.where(F.col("score_date") > F.lit(s["val_end"])).withColumn("split_window", F.lit("test"))
    return pairs.unionByName(_break_rows(tb), allowMissingColumns=True), s


def scoring(jl: DataFrame, sl: DataFrame, rule_matches: DataFrame, ops: DataFrame, bq: DataFrame, as_of: date
            ) -> DataFrame:
    """match_scoring_set rows without as_of and run_id, from reconcile_rules' as_of queue bq."""
    led, stl = features.items(jl, sl, rule_matches, ops, as_of)
    led, stl = led.localCheckpoint(), stl.localCheckpoint()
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


__all__ = ["FEATURES", "PAIR", "BREAK", "training", "scoring", "windows", "conformed"]
