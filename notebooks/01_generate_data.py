# Databricks notebook source
# MAGIC %md
# MAGIC # 01 Generate telemetry
# MAGIC Writes simulated vehicle telemetry into the landing volume, one JSON-lines file per minute
# MAGIC of readings. The feed has the faults a real one has: re-sent duplicates, late readings,
# MAGIC invalid readings and vehicles on the old schema. The manifest (ground truth) is saved
# MAGIC next to the files so notebook 03 can check the pipeline's output.
# MAGIC
# MAGIC Run it again with a higher `start_batch` to simulate new files arriving.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

import json
from pathlib import Path

from fleet_lakehouse.simulate import generate

dbutils.widgets.text("batches", "6")
dbutils.widgets.text("start_batch", "0")
batches, start = int(dbutils.widgets.get("batches")), int(dbutils.widgets.get("start_batch"))

manifest = generate(lh.landing, batches=batches, start_batch=start, seed=7 + start)
path = Path(lh.landing).parent / "manifests" / f"manifest_{start:05d}.json"
path.parent.mkdir(parents=True, exist_ok=True)
path.write_text(json.dumps(manifest))
print({k: v for k, v in manifest.items() if k != "clean"})
display(dbutils.fs.ls(lh.landing))
