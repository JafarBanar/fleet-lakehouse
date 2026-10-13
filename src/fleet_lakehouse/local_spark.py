"""A local Spark session with Delta Lake, for running the pipeline and the tests off Databricks."""
from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession


def local_spark(warehouse: str | Path, app: str = "fleet-lakehouse") -> SparkSession:
    from delta import configure_spark_with_delta_pip

    # Python workers must run the same interpreter as the driver.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)

    builder = (SparkSession.builder.master("local[2]").appName(app)
               .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
               .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
               .config("spark.sql.warehouse.dir", str(Path(warehouse).resolve()))
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "4")
               .config("spark.ui.enabled", "false"))
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
