"""Medallion pipeline: landing files -> bronze -> silver (+ quarantine) -> alerts and vehicle state -> gold.

Every streaming step uses `Trigger.AvailableNow`: process everything new, then stop. That is the
trigger Databricks serverless supports, and it makes each run an incremental batch job.

Writes after bronze are MERGEs on a natural key inside `foreachBatch`, so re-processing a batch
(after a failure, or a re-sent file) never creates duplicates. Only Spark Connect-compatible
APIs are used (no RDDs, no caching), so the same code runs on Databricks serverless.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .config import Lakehouse
from .rules import CORRELATION_READINGS, QUALITY_RULES, THRESHOLDS
from .schema import TELEMETRY_SCHEMA

SILVER_COLUMNS = ["vehicle_id", "event_ts", "speed", "engine_temp", "sync_offset", "fuel_level", "rpm",
                  "latitude", "longitude", "modulation", "signal_strength", "schema_version",
                  "_source_file", "_ingested_at"]


# ---------------------------------------------------------------- tables

def create_tables(spark: SparkSession, lh: Lakehouse) -> None:
    """Create the target tables (idempotent). Bronze is created by its stream."""
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {lh.namespace}")
    reading_cols = """vehicle_id STRING NOT NULL, event_ts TIMESTAMP NOT NULL, speed DOUBLE,
        engine_temp DOUBLE, sync_offset DOUBLE, fuel_level DOUBLE, rpm INT, latitude DOUBLE,
        longitude DOUBLE, modulation STRING, signal_strength DOUBLE, schema_version STRING,
        _source_file STRING, _ingested_at TIMESTAMP"""
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {lh.silver} ({reading_cols}, _processed_at TIMESTAMP)
        USING DELTA CLUSTER BY (vehicle_id, event_ts)
        COMMENT 'Clean, de-duplicated telemetry; one row per vehicle and event time'""")
    _add_check(spark, lh.silver, "speed_in_range", QUALITY_RULES["speed_in_range"])
    _add_check(spark, lh.silver, "engine_temp_in_range", QUALITY_RULES["engine_temp_in_range"])
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {lh.quarantine} (record_id STRING NOT NULL,
        failed_rules ARRAY<STRING>, raw STRING, _source_file STRING, _ingested_at TIMESTAMP,
        _quarantined_at TIMESTAMP) USING DELTA
        COMMENT 'Readings that failed a data-quality rule, with the rules they failed'""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {lh.alerts} (vehicle_id STRING NOT NULL,
        event_ts TIMESTAMP NOT NULL, alert_type STRING NOT NULL, severity STRING, metric STRING,
        value DOUBLE, threshold DOUBLE, message STRING, detected_at TIMESTAMP)
        USING DELTA CLUSTER BY (vehicle_id, event_ts)""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {lh.vehicle_state} ({reading_cols}, updated_at TIMESTAMP)
        USING DELTA COMMENT 'Latest reading per vehicle; late readings never overwrite newer ones'""")


def _add_check(spark: SparkSession, table: str, name: str, condition: str) -> None:
    props = {r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {table}").collect()}
    if f"delta.constraints.{name}" not in props:
        spark.sql(f"ALTER TABLE {table} ADD CONSTRAINT {name} CHECK ({condition})")


def _merge(df: DataFrame, target: str, on: list[str], view: str, extra: str = "") -> None:
    """Insert rows whose key is not in the target yet (plus optional extra clauses)."""
    df.createOrReplaceTempView(view)
    cond = " AND ".join(f"t.{k} = s.{k}" for k in on)
    df.sparkSession.sql(f"MERGE INTO {target} t USING {view} s ON {cond} {extra} "
                        f"WHEN NOT MATCHED THEN INSERT *")


# ---------------------------------------------------------------- bronze

def run_bronze(spark: SparkSession, lh: Lakehouse) -> None:
    """Landing files -> bronze, append-only, with ingestion metadata. Nothing is dropped here."""
    if lh.autoloader:
        reader = (spark.readStream.format("cloudFiles").option("cloudFiles.format", "json")
                  .option("rescuedDataColumn", "_rescued_data"))
    else:
        reader = spark.readStream.format("json")
    if lh.max_files_per_trigger:
        reader = reader.option("maxFilesPerTrigger", lh.max_files_per_trigger)
    raw = (reader.schema(TELEMETRY_SCHEMA).load(lh.landing)
           .withColumn("_source_file", F.col("_metadata.file_path"))
           .withColumn("_ingested_at", F.current_timestamp()))
    q = (raw.writeStream.format("delta").option("checkpointLocation", lh.checkpoint("bronze"))
         .trigger(availableNow=True).toTable(lh.bronze))
    q.awaitTermination()


# ---------------------------------------------------------------- silver

def validate(bronze: DataFrame) -> DataFrame:
    """Parse and flatten bronze rows and list the quality rules each row fails."""
    df = (bronze
          .withColumn("event_ts", F.try_to_timestamp(F.col("timestamp")))
          .withColumn("latitude", F.col("location.latitude"))
          .withColumn("longitude", F.col("location.longitude"))
          .withColumn("schema_version", F.when(F.col("signal_strength").isNull()
                                               & F.col("modulation").isNull(), "v1").otherwise("v2")))
    checks = [F.when(~F.coalesce(F.expr(cond), F.lit(False)), F.lit(name))
              for name, cond in QUALITY_RULES.items()]
    return df.withColumn("failed_rules", F.filter(F.array(*checks), lambda x: x.isNotNull()))


def upsert_silver(batch: DataFrame, batch_id: int, lh: Lakehouse) -> None:
    df = validate(batch)
    good = (df.where(F.size("failed_rules") == 0).select(*SILVER_COLUMNS)
            .dropDuplicates(["vehicle_id", "event_ts"])
            .withColumn("_processed_at", F.current_timestamp()))
    _merge(good, lh.silver, ["vehicle_id", "event_ts"], "silver_src")
    bad = (df.where(F.size("failed_rules") > 0)
           .withColumn("raw", F.to_json(F.struct(*[c.name for c in TELEMETRY_SCHEMA.fields])))
           .withColumn("record_id", F.sha2(F.concat_ws("|", "raw", "_source_file"), 256))
           .select("record_id", "failed_rules", "raw", "_source_file", "_ingested_at",
                   F.current_timestamp().alias("_quarantined_at"))
           .dropDuplicates(["record_id"]))
    _merge(bad, lh.quarantine, ["record_id"], "quarantine_src")


def _read_table(spark: SparkSession, lh: Lakehouse, table: str) -> DataFrame:
    r = spark.readStream
    if lh.max_files_per_trigger:
        r = r.option("maxFilesPerTrigger", lh.max_files_per_trigger)
    return r.table(table)


def run_silver(spark: SparkSession, lh: Lakehouse) -> None:
    q = (_read_table(spark, lh, lh.bronze).writeStream
         .foreachBatch(lambda b, i: upsert_silver(b, i, lh))
         .option("checkpointLocation", lh.checkpoint("silver"))
         .trigger(availableNow=True).start())
    q.awaitTermination()


# ---------------------------------------------------------------- alerts and vehicle state

def point_alerts(df: DataFrame) -> DataFrame:
    """Single-reading alerts, same thresholds and severities as the original consumer."""
    T = THRESHOLDS
    rules = [
        ("SYNC_OFFSET_HIGH", "sync_offset", F.col("sync_offset") > T["sync_offset"],
         F.when(F.col("sync_offset") > 8.0, "HIGH").otherwise("MEDIUM"), T["sync_offset"], "ms"),
        ("ENGINE_TEMP_HIGH", "engine_temp", F.col("engine_temp") > T["engine_temp"],
         F.when(F.col("engine_temp") > 110.0, "CRITICAL").otherwise("HIGH"), T["engine_temp"], "C"),
        ("LOW_FUEL", "fuel_level", F.col("fuel_level") < T["fuel_level"],
         F.when(F.col("fuel_level") < 5.0, "HIGH").otherwise("MEDIUM"), T["fuel_level"], "%%"),
        ("WEAK_SIGNAL", "signal_strength", F.col("signal_strength") < T["signal_strength"],
         F.lit("MEDIUM"), T["signal_strength"], "dBm"),
    ]
    parts = [df.where(cond).select(
        "vehicle_id", "event_ts", F.lit(kind).alias("alert_type"), sev.alias("severity"),
        F.lit(metric).alias("metric"), F.col(metric).alias("value"), F.lit(thr).alias("threshold"),
        F.format_string(f"%s {metric.replace('_', ' ')} %.1f {unit} (threshold {thr:g})",
                        "vehicle_id", F.col(metric)).alias("message"))
        for kind, metric, cond, sev, thr, unit in rules]
    out = parts[0]
    for p in parts[1:]:
        out = out.unionByName(p)
    return out


def correlation_alerts(history: DataFrame) -> DataFrame:
    """Speed drop together with a temperature rise within the last N readings of a vehicle.

    The original consumer used max - min over the window for both, which also fires when a
    vehicle speeds up. Here the drop is (window max speed - current speed) and the rise is
    (current temperature - window min temperature).
    """
    n = CORRELATION_READINGS
    w = Window.partitionBy("vehicle_id").orderBy("event_ts").rowsBetween(-(n - 1), 0)
    df = (history
          .withColumn("_n", F.count("*").over(w))
          .withColumn("speed_drop", F.max("speed").over(w) - F.col("speed"))
          .withColumn("temp_rise", F.col("engine_temp") - F.min("engine_temp").over(w)))
    return (df.where((F.col("_n") == n) & (F.col("speed_drop") > THRESHOLDS["speed_drop"])
                     & (F.col("temp_rise") > THRESHOLDS["temp_rise"]))
            .select("vehicle_id", "event_ts", F.lit("SPEED_TEMP_CORRELATION").alias("alert_type"),
                    F.lit("MEDIUM").alias("severity"), F.lit("speed_temp_correlation").alias("metric"),
                    F.col("speed_drop").alias("value"), F.lit(THRESHOLDS["speed_drop"]).alias("threshold"),
                    F.format_string("%s speed dropped %.1f km/h while engine temperature rose %.1f C",
                                    "vehicle_id", "speed_drop", "temp_rise").alias("message")))


def process_silver_batch(batch: DataFrame, batch_id: int, lh: Lakehouse,
                         lookback: str = "10 MINUTES") -> None:
    spark = batch.sparkSession
    batch = batch.select(*SILVER_COLUMNS)
    if batch.isEmpty():
        return
    _merge(point_alerts(batch).withColumn("detected_at", F.current_timestamp())
           .dropDuplicates(["vehicle_id", "event_ts", "alert_type"]),
           lh.alerts, ["vehicle_id", "event_ts", "alert_type"], "point_alerts_src")

    # The correlation rule looks at each vehicle's last N readings, which may sit in earlier
    # batches, and a late reading changes the window of the readings after it. So the rule is
    # re-evaluated over silver around this batch: new alerts are inserted, and alerts in the
    # re-evaluated range that no longer hold are retracted (WHEN NOT MATCHED BY SOURCE).
    fmt = "yyyy-MM-dd HH:mm:ss"
    span = batch.agg(F.date_format(F.min("event_ts"), fmt).alias("lo"),
                     F.date_format(F.max("event_ts"), fmt).alias("hi")).first()
    lo, hi = f"TIMESTAMP'{span['lo']}'", f"TIMESTAMP'{span['hi']}'"
    vehicles = [r["vehicle_id"] for r in batch.select("vehicle_id").distinct().collect()]
    history = (spark.table(lh.silver).where(F.col("vehicle_id").isin(vehicles))
               .where(f"event_ts BETWEEN {lo} - INTERVAL {lookback} AND {hi} + INTERVAL {lookback}")
               .select(*SILVER_COLUMNS))
    corr = (correlation_alerts(history).where(f"event_ts >= {lo}")   # full windows only
            .withColumn("detected_at", F.current_timestamp()))
    corr.createOrReplaceTempView("corr_alerts_src")
    in_list = ", ".join("'" + v.replace("'", "''") + "'" for v in vehicles)
    spark.sql(f"""MERGE INTO {lh.alerts} t USING corr_alerts_src s
        ON t.vehicle_id = s.vehicle_id AND t.event_ts = s.event_ts AND t.alert_type = s.alert_type
        WHEN NOT MATCHED THEN INSERT *
        WHEN NOT MATCHED BY SOURCE AND t.alert_type = 'SPEED_TEMP_CORRELATION'
             AND t.vehicle_id IN ({in_list})
             AND t.event_ts BETWEEN {lo} AND {hi} + INTERVAL {lookback} THEN DELETE""")

    latest = (batch.withColumn("_rn", F.row_number().over(
                  Window.partitionBy("vehicle_id").orderBy(F.col("event_ts").desc())))
              .where("_rn = 1").drop("_rn").withColumn("updated_at", F.current_timestamp()))
    latest.createOrReplaceTempView("state_src")
    spark.sql(f"""MERGE INTO {lh.vehicle_state} t USING state_src s ON t.vehicle_id = s.vehicle_id
        WHEN MATCHED AND s.event_ts > t.event_ts THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")


def run_alerts(spark: SparkSession, lh: Lakehouse) -> None:
    q = (_read_table(spark, lh, lh.silver).writeStream
         .foreachBatch(lambda b, i: process_silver_batch(b, i, lh))
         .option("checkpointLocation", lh.checkpoint("alerts"))
         .trigger(availableNow=True).start())
    q.awaitTermination()


# ---------------------------------------------------------------- gold

def build_gold(spark: SparkSession, lh: Lakehouse) -> None:
    """Batch gold tables, rebuilt from silver and alerts, so late readings are always included."""
    spark.sql(f"""CREATE OR REPLACE TABLE {lh.kpi_5min} USING DELTA AS
        SELECT vehicle_id, window(event_ts, '5 minutes').start AS window_start,
               count(*) AS readings,
               round(avg(speed), 1) AS avg_speed, max(speed) AS max_speed,
               round(avg(engine_temp), 1) AS avg_engine_temp, max(engine_temp) AS max_engine_temp,
               round(avg(sync_offset), 2) AS avg_sync_offset, max(sync_offset) AS max_sync_offset,
               min(fuel_level) AS min_fuel_level, min(signal_strength) AS min_signal_strength
        FROM {lh.silver} GROUP BY vehicle_id, window(event_ts, '5 minutes')""")
    # Alert episodes: consecutive alerts of one type for one vehicle, split where the gap
    # between two alerts is over 30 seconds (gaps and islands). One row per incident instead of
    # one alert per reading.
    spark.sql(f"""CREATE OR REPLACE TABLE {lh.alert_episodes} USING DELTA AS
        WITH a AS (
          SELECT *, CASE WHEN event_ts - INTERVAL 30 SECONDS
                        > lag(event_ts) OVER (PARTITION BY vehicle_id, alert_type ORDER BY event_ts)
                         OR lag(event_ts) OVER (PARTITION BY vehicle_id, alert_type ORDER BY event_ts) IS NULL
                    THEN 1 ELSE 0 END AS new_episode
          FROM {lh.alerts}),
        b AS (SELECT *, sum(new_episode) OVER (PARTITION BY vehicle_id, alert_type ORDER BY event_ts) AS episode
              FROM a)
        SELECT vehicle_id, alert_type, episode, min(event_ts) AS started, max(event_ts) AS last_seen,
               count(*) AS alerts,
               CASE max(CASE severity WHEN 'CRITICAL' THEN 3 WHEN 'HIGH' THEN 2 ELSE 1 END)
                    WHEN 3 THEN 'CRITICAL' WHEN 2 THEN 'HIGH' ELSE 'MEDIUM' END AS peak_severity,
               CASE WHEN alert_type IN ('LOW_FUEL', 'WEAK_SIGNAL') THEN min(value) ELSE max(value) END AS worst_value
        FROM b GROUP BY vehicle_id, alert_type, episode""")


def run_all(spark: SparkSession, lh: Lakehouse) -> None:
    create_tables(spark, lh)
    run_bronze(spark, lh)
    run_silver(spark, lh)
    run_alerts(spark, lh)
    build_gold(spark, lh)
