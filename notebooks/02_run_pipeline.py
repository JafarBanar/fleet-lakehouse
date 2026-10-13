# Databricks notebook source
# MAGIC %md
# MAGIC # 02 Run the pipeline
# MAGIC Bronze (Auto Loader) -> silver and quarantine -> alerts and vehicle state -> gold.
# MAGIC Each stream uses `availableNow`: it processes the files that are new since the last run,
# MAGIC then stops. Schedule this notebook as a job to run it incrementally.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

import time

t0 = time.perf_counter()
pipeline.run_all(spark, lh)
print(f"pipeline finished in {time.perf_counter() - t0:.1f} s")

for t in (lh.bronze, lh.silver, lh.quarantine, lh.alerts, lh.vehicle_state, lh.kpi_5min, lh.alert_episodes):
    print(f"{t:45s} {spark.table(t).count():>7,d} rows")
