import pytest
from pyspark.sql import Row
from pyspark.sql import functions as F

from fleet_lakehouse import pipeline
from fleet_lakehouse.run_local import check
from fleet_lakehouse.simulate import generate


def test_end_to_end_matches_ground_truth_and_replay_is_idempotent(spark, lh):
    manifest = generate(lh.landing, batches=2, seed=3)
    pipeline.run_all(spark, lh)
    first = check(spark, lh, manifest)
    assert first["ok"], first
    # New files arrive: the next incremental run picks up only those.
    more = generate(lh.landing, batches=1, seed=3, start_batch=10)
    pipeline.run_all(spark, lh)
    assert spark.table(lh.bronze).count() == manifest["lines"] + more["lines"]
    # Re-processing everything from scratch (checkpoints lost) must not change any table.
    import shutil
    before = {t: spark.table(t).count() for t in (lh.silver, lh.quarantine, lh.alerts)}
    for name in ("silver", "alerts"):
        shutil.rmtree(lh.checkpoint(name))
    pipeline.run_silver(spark, lh)
    pipeline.run_alerts(spark, lh)
    assert {t: spark.table(t).count() for t in (lh.silver, lh.quarantine, lh.alerts)} == before


def _silver_rows(spark, rows):
    """rows: (seconds, speed, temp). Builds silver-shaped rows for vehicle V1."""
    out = [Row(vehicle_id="V1", event_ts=f"2026-01-15 06:00:{s:02d}", speed=float(sp), engine_temp=float(t),
               sync_offset=1.0, fuel_level=50.0, rpm=1500, latitude=57.7, longitude=11.9,
               modulation="QPSK", signal_strength=-70.0, schema_version="v2", _source_file="test")
           for s, sp, t in rows]
    return (spark.createDataFrame(out).withColumn("event_ts", F.to_timestamp("event_ts"))
            .withColumn("rpm", F.col("rpm").cast("int"))
            .withColumn("_ingested_at", F.current_timestamp())
            .select(*pipeline.SILVER_COLUMNS))


def _correlation_alerts(spark, lh):
    return [r["ts"] for r in spark.table(lh.alerts).where("alert_type = 'SPEED_TEMP_CORRELATION'")
            .selectExpr("date_format(event_ts, 'HH:mm:ss') AS ts").collect()]


def test_late_reading_retracts_a_correlation_alert_and_never_rewinds_state(spark, lh):
    pipeline.create_tables(spark, lh)
    on_time = _silver_rows(spark, [(0, 70, 84), (3, 60, 90), (6, 55, 95), (9, 52, 99), (12, 48, 102)])
    on_time.withColumn("_processed_at", F.current_timestamp()).writeTo(lh.silver).append()
    pipeline.process_silver_batch(on_time, 0, lh)
    assert _correlation_alerts(spark, lh) == ["06:00:12"]       # drop 22 km/h, rise 18 C

    # A reading from 06:00:10 arrives late. Now the last five readings before 06:00:12 start at
    # 60 km/h, so the drop is 12 km/h and the alert no longer holds.
    late = _silver_rows(spark, [(10, 50, 100)])
    late.withColumn("_processed_at", F.current_timestamp()).writeTo(lh.silver).append()
    pipeline.process_silver_batch(late, 1, lh)
    assert _correlation_alerts(spark, lh) == []
    state = spark.table(lh.vehicle_state).selectExpr("date_format(event_ts, 'HH:mm:ss') AS ts").first()
    assert state["ts"] == "06:00:12"                              # the late reading did not rewind it


def test_validation_names_every_failed_rule(spark):
    bad = spark.createDataFrame([("V1", "not-a-time", -3.0, 85.0, 1.0, 50.0, 1500, None, None)],
                                "vehicle_id string, timestamp string, speed double, engine_temp double, "
                                "sync_offset double, fuel_level double, rpm int, modulation string, "
                                "signal_strength double")
    bad = bad.withColumn("location", F.struct(F.lit(57.7).alias("latitude"), F.lit(11.9).alias("longitude")))
    rules = pipeline.validate(bad).first()["failed_rules"]
    assert sorted(rules) == ["speed_in_range", "timestamp_parses"]


def test_silver_check_constraint_rejects_bad_rows(spark, lh):
    pipeline.create_tables(spark, lh)
    row = _silver_rows(spark, [(0, -5, 85)]).withColumn("_processed_at", F.current_timestamp())
    with pytest.raises(Exception, match="(?i)constraint"):
        row.writeTo(lh.silver).append()
