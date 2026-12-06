"""
The Spark session of a sub-ledger CAI job (Phase 5b): on CAI, the Spark 3.5.4 runtime add-on
reads the Data Lake's Iceberg tables through the Hive metastore, executors on Kubernetes;
anywhere else, the plain builder (local runs and tests set their own catalog).

On CAI the job's log and any traceback also go to artifacts/subledger/logs/<app>-<utc>.log in
the project (readable over the API v2 files endpoint; the run's console log is not).

SUBL_SPARK_MAX_EXECUTORS caps the executors (2 vCPU / 12 GB + 2 GB each, inside the user quota);
SUBL_SPARK_DRIVER_MEMORY is the driver JVM, inside the job's engine memory.
"""
from __future__ import annotations

import logging
import os
import sys
import traceback
from datetime import datetime, timezone
from pathlib import Path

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
        "spark.driver.memory": os.environ.get("SUBL_SPARK_DRIVER_MEMORY", "12g"),
        "spark.executor.cores": "2",
        "spark.executor.memory": "12g",
        "spark.executor.memoryOverhead": "2g",
        "spark.sql.shuffle.partitions": "800",
        "spark.dynamicAllocation.enabled": "true",
        "spark.dynamicAllocation.shuffleTracking.enabled": "true",
        "spark.dynamicAllocation.maxExecutors": os.environ.get("SUBL_SPARK_MAX_EXECUTORS", "8"),
        "spark.driver.maxResultSize": "8g",          # the candidate pairs come to the driver as pandas
        "spark.sql.execution.arrow.pyspark.enabled": "true",
        "spark.sql.session.timeZone": "UTC",
    }


def log_to_project(app: str) -> Path:
    """The job's logging and an uncaught exception's traceback into a project file."""
    from subledger import config
    folder = config.ROOT / "artifacts" / "subledger" / "logs"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{app}-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}.log"
    handler = logging.FileHandler(path)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    logging.getLogger().addHandler(handler)
    previous = sys.excepthook

    def hook(kind, value, tb):
        with path.open("a") as fh:
            fh.write("".join(traceback.format_exception(kind, value, tb)))
        previous(kind, value, tb)

    sys.excepthook = hook
    return path


def session(app: str) -> SparkSession:
    builder = SparkSession.builder.appName(app)
    if on_cai():
        log_to_project(app)
        for k, v in cai_conf().items():
            builder = builder.config(k, v)
    return builder.getOrCreate()
