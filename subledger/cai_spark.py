"""
The Spark session of a sub-ledger CAI job (Phase 5b): on CAI, the Spark 3.5.4 runtime add-on
reads the Data Lake's Iceberg tables through the Hive metastore, executors on Kubernetes;
anywhere else, the plain builder (local runs and tests set their own catalog).

SUBL_SPARK_MAX_EXECUTORS caps the executors (2 vCPU / 8 GB each, inside the user quota).
"""
from __future__ import annotations

import os

from pyspark.sql import SparkSession

WAREHOUSE_FS = "s3a://federal-buk-574bcea0"
OPTIONAL_LIB = "/opt/spark/optional-lib"


def on_cai() -> bool:
    return bool(os.environ.get("CDSW_PROJECT_ID"))


def cai_conf() -> dict[str, str]:
    return {
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.spark_catalog": "org.apache.iceberg.spark.SparkSessionCatalog",
        "spark.sql.catalog.spark_catalog.type": "hive",
        "spark.jars": f"{OPTIONAL_LIB}/iceberg-spark-runtime.jar,{OPTIONAL_LIB}/iceberg-hive-runtime.jar",
        "spark.kerberos.access.hadoopFileSystems": os.environ.get("SUBL_WAREHOUSE_FS", WAREHOUSE_FS),
        "spark.executor.cores": "2",
        "spark.executor.memory": "8g",
        "spark.dynamicAllocation.enabled": "true",
        "spark.dynamicAllocation.shuffleTracking.enabled": "true",
        "spark.dynamicAllocation.maxExecutors": os.environ.get("SUBL_SPARK_MAX_EXECUTORS", "8"),
        "spark.driver.maxResultSize": "8g",          # the candidate pairs come to the driver as pandas
        "spark.sql.execution.arrow.pyspark.enabled": "true",
        "spark.sql.session.timeZone": "UTC",
    }


def session(app: str) -> SparkSession:
    builder = SparkSession.builder.appName(app)
    if on_cai():
        for k, v in cai_conf().items():
            builder = builder.config(k, v)
    return builder.getOrCreate()
