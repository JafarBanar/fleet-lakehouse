from fleet_lakehouse.rules import expected_alerts, point_alerts
from fleet_lakehouse.simulate import clean_records, generate


def reading(ts, speed=60.0, temp=85.0, sync=1.0, fuel=50.0, signal=-70.0, vid="V1"):
    return {"vehicle_id": vid, "event_ts": ts, "speed": speed, "engine_temp": temp,
            "sync_offset": sync, "fuel_level": fuel, "signal_strength": signal}


def test_point_alert_severities_match_the_original_consumer():
    assert point_alerts(reading("t", sync=6.0)) == [("SYNC_OFFSET_HIGH", "MEDIUM")]
    assert point_alerts(reading("t", sync=8.5)) == [("SYNC_OFFSET_HIGH", "HIGH")]
    assert point_alerts(reading("t", temp=105.0)) == [("ENGINE_TEMP_HIGH", "HIGH")]
    assert point_alerts(reading("t", temp=111.0)) == [("ENGINE_TEMP_HIGH", "CRITICAL")]
    assert point_alerts(reading("t", fuel=4.0)) == [("LOW_FUEL", "HIGH")]
    assert point_alerts(reading("t", signal=-95.0)) == [("WEAK_SIGNAL", "MEDIUM")]
    assert point_alerts(reading("t", signal=None)) == []          # schema v1: no signal field


def test_correlation_needs_a_drop_not_just_a_range():
    rising = [reading(f"t{i}", speed=40.0 + 7 * i, temp=84.0 + 4.5 * i) for i in range(5)]
    falling = [reading(f"t{i}", speed=70.0 - 7 * i, temp=84.0 + 4.5 * i) for i in range(5)]
    def corr(rows):
        return {a for a in expected_alerts(rows) if a[2] == "SPEED_TEMP_CORRELATION"}
    assert not corr(rising)                            # speeding up: the original rule fired here
    assert corr(falling) == {("V1", "t4", "SPEED_TEMP_CORRELATION", "MEDIUM")}


def test_simulator_is_deterministic_and_manifest_adds_up(tmp_path):
    a = generate(tmp_path / "a", batches=3, seed=11)
    b = generate(tmp_path / "b", batches=3, seed=11)
    assert a["clean"] == b["clean"]
    files = sorted((tmp_path / "a").glob("*.json"))
    lines = sum(len(f.read_text().splitlines()) for f in files)
    assert lines == a["lines"] == a["valid_unique"] + a["duplicates"] + sum(a["invalid"].values())
    assert len(clean_records(a)) == a["valid_unique"]
