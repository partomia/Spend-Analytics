"""Labels of the match model from the reconciliation team's record only (R23, Decision 44).

A candidate pair is
  1  when the team confirmed it (CONFIRM_MATCH, wrong confirmations included: the labels are the
     team's, noise and all);
  0  when the team rejected it (REJECT_CANDIDATE), or when either side was confirmed with a
     different counterpart;
  unlabelled (NULL) otherwise: suspense, write-offs and items still open teach nothing, and are
     left out of training and of the ops-label precision.
"""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def attach(cands: DataFrame, ops: DataFrame) -> DataFrame:
    """cands (l_id, stl_line_id, ...) with label and ops_date (the confirmation's action date)."""
    item = F.concat_ws("#", "journal_id", F.col("line_no").cast("string"))
    conf = ops.where((F.col("action_type") == "CONFIRM_MATCH") & F.col("journal_id").isNotNull()
                     & F.col("stl_line_id").isNotNull())
    pos = conf.groupBy(item.alias("l_id"), "stl_line_id").agg(F.min("action_date").alias("ops_date"))
    rej = (ops.where(F.col("action_type") == "REJECT_CANDIDATE").select(item.alias("l_id"), "stl_line_id")
           .distinct().withColumn("_rej", F.lit(1)))
    conf_l = conf.select(item.alias("l_id")).distinct().withColumn("_cl", F.lit(1))
    conf_s = conf.select("stl_line_id").distinct().withColumn("_cs", F.lit(1))
    out = (cands.join(pos, ["l_id", "stl_line_id"], "left").join(rej, ["l_id", "stl_line_id"], "left")
           .join(conf_l, "l_id", "left").join(conf_s, "stl_line_id", "left"))
    label = (F.when(F.col("ops_date").isNotNull(), F.lit(1))
             .when(F.col("_rej").isNotNull() | F.col("_cl").isNotNull() | F.col("_cs").isNotNull(), F.lit(0)))
    return out.withColumn("label", label.cast("int")).drop("_rej", "_cl", "_cs")
