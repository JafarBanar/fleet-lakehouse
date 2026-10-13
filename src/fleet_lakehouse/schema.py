"""Telemetry schema for the JSON files in the landing folder.

The record layout is the Avro schema of the original Kafka project (`vehicle_kpi.avsc`):
`modulation` and `signal_strength` were added in schema v2, so older vehicles send them as null.
"""
from pyspark.sql.types import (DoubleType, IntegerType, StringType, StructField, StructType)

TELEMETRY_SCHEMA = StructType([
    StructField("vehicle_id", StringType()),
    StructField("timestamp", StringType()),          # ISO 8601, parsed in silver
    StructField("speed", DoubleType()),              # km/h
    StructField("engine_temp", DoubleType()),        # Celsius
    StructField("sync_offset", DoubleType()),        # ms
    StructField("fuel_level", DoubleType()),         # percent
    StructField("rpm", IntegerType()),
    StructField("location", StructType([
        StructField("latitude", DoubleType()),
        StructField("longitude", DoubleType()),
    ])),
    StructField("modulation", StringType()),         # schema v2
    StructField("signal_strength", DoubleType()),    # dBm, schema v2
])
