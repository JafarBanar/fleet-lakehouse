# Databricks notebook source
# MAGIC %md
# MAGIC # 00 Setup
# MAGIC Creates the schema, the landing and checkpoint volumes, and the Delta tables.
# MAGIC Safe to run more than once. Set `reset` to `yes` to drop everything and start over.

# COMMAND ----------

# MAGIC %run ./_common

# COMMAND ----------

dbutils.widgets.dropdown("reset", "no", ["no", "yes"])
cat_schema = lh.namespace
if dbutils.widgets.get("reset") == "yes":
    spark.sql(f"DROP SCHEMA IF EXISTS {cat_schema} CASCADE")

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {cat_schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {cat_schema}.landing")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {cat_schema}.checkpoints")
pipeline.create_tables(spark, lh)
display(spark.sql(f"SHOW TABLES IN {cat_schema}"))
