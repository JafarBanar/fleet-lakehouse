# Databricks notebook source
# MAGIC %md
# MAGIC # 03 Checks and Delta Lake features
# MAGIC 1. Compare the tables with the simulator's ground truth.
# MAGIC 2. Look at quarantine, alert episodes and vehicle state.
# MAGIC 3. Delta Lake: table history, time travel, OPTIMIZE with liquid clustering, constraints.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

import json
from pathlib import Path

from fleet_lakehouse.run_local import check

manifests = [json.loads(p.read_text()) for p in sorted((Path(lh.landing).parent / "manifests").glob("*.json"))]
combined = {"lines": sum(m["lines"] for m in manifests),
            "valid_unique": sum(m["valid_unique"] for m in manifests),
            "invalid": {"all": sum(sum(m["invalid"].values()) for m in manifests)},
            "clean": [r for m in manifests for r in m["clean"]]}
result = check(spark, lh, combined)
print(json.dumps(result, indent=1))
assert result["ok"], "pipeline output does not match the ground truth"

# COMMAND ----------

# MAGIC %md ## Quarantine: every rejected reading, with the rules it failed

# COMMAND ----------

display(spark.sql(f"SELECT failed_rules, raw, _source_file FROM {lh.quarantine}"))

# COMMAND ----------

# MAGIC %md ## Alert episodes: one row per incident instead of one alert per reading

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {lh.alert_episodes} ORDER BY started"))
display(spark.sql(f"SELECT vehicle_id, event_ts, speed, engine_temp, fuel_level, schema_version FROM {lh.vehicle_state} ORDER BY vehicle_id"))

# COMMAND ----------

# MAGIC %md ## Delta Lake: history, time travel, OPTIMIZE

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {lh.silver}")
        .select("version", "timestamp", "operation", "operationMetrics"))

# COMMAND ----------

first_merge = (spark.sql(f"DESCRIBE HISTORY {lh.silver}").where("operation = 'MERGE'")
               .agg({"version": "min"}).first()[0])
print("rows after the first MERGE:", spark.sql(f"SELECT count(*) FROM {lh.silver} VERSION AS OF {first_merge}").first()[0])
print("rows now:", spark.table(lh.silver).count())

# COMMAND ----------

display(spark.sql(f"OPTIMIZE {lh.silver}"))          # clusters by (vehicle_id, event_ts): CLUSTER BY in the DDL
display(spark.sql(f"SHOW TBLPROPERTIES {lh.silver}").where("key LIKE 'delta.constraints%'"))
