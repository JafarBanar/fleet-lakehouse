# Databricks notebook source
# Shared setup, run by the other notebooks with %run ./_common
import os
import sys

sys.path.insert(0, os.path.abspath("../src"))   # the repo's src/ folder (Git folder in the workspace)

import fleet_lakehouse
from fleet_lakehouse import config, pipeline

# foreachBatch functions run in a separate Python process on serverless compute. Pickle this
# package by value so that process does not need to import it from the workspace.
try:
    from pyspark import cloudpickle
    cloudpickle.register_pickle_by_value(fleet_lakehouse)
except Exception as e:  # older runtimes: classic compute imports it from the Git folder
    print("pickle-by-value not registered:", e)

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "fleet")
lh = config.databricks(dbutils.widgets.get("catalog"), dbutils.widgets.get("schema"))
spark.conf.set("spark.sql.session.timeZone", "UTC")
print(lh)
