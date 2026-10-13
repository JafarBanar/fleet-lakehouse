"""Data-quality rules and alert rules. Plain Python, so the simulator and the reference checker
can use them without Spark.
"""

KEY = ["vehicle_id", "event_ts"]

# Data-quality rules for silver: name -> SQL condition that a valid row satisfies.
# A row that fails any rule goes to quarantine with the names of the rules it failed.
QUALITY_RULES = {
    "vehicle_id_present": "vehicle_id IS NOT NULL AND vehicle_id <> ''",
    "timestamp_parses": "event_ts IS NOT NULL",
    "speed_in_range": "speed BETWEEN 0 AND 200",
    "engine_temp_in_range": "engine_temp BETWEEN -40 AND 150",
    "fuel_level_in_range": "fuel_level BETWEEN 0 AND 100",
    "rpm_in_range": "rpm BETWEEN 0 AND 6000",
}

# Alert thresholds and severities, as in the original consumer (analyze_kpis.py).
THRESHOLDS = {
    "sync_offset": 5.0,          # ms, HIGH above 8
    "engine_temp": 100.0,        # Celsius, CRITICAL above 110
    "fuel_level": 10.0,          # percent, HIGH below 5
    "signal_strength": -90.0,    # dBm
    "speed_drop": 20.0,          # km/h within the last 5 readings
    "temp_rise": 15.0,           # Celsius within the last 5 readings
}
CORRELATION_READINGS = 5


def point_alerts(r: dict) -> list[tuple[str, str]]:
    """Single-reading alerts for one clean record: [(alert_type, severity)]."""
    out = []
    if r["sync_offset"] is not None and r["sync_offset"] > THRESHOLDS["sync_offset"]:
        out.append(("SYNC_OFFSET_HIGH", "HIGH" if r["sync_offset"] > 8.0 else "MEDIUM"))
    if r["engine_temp"] > THRESHOLDS["engine_temp"]:
        out.append(("ENGINE_TEMP_HIGH", "CRITICAL" if r["engine_temp"] > 110.0 else "HIGH"))
    if r["fuel_level"] < THRESHOLDS["fuel_level"]:
        out.append(("LOW_FUEL", "HIGH" if r["fuel_level"] < 5.0 else "MEDIUM"))
    if r["signal_strength"] is not None and r["signal_strength"] < THRESHOLDS["signal_strength"]:
        out.append(("WEAK_SIGNAL", "MEDIUM"))
    return out


def expected_alerts(records: list[dict]) -> set[tuple]:
    """Reference implementation of every alert rule, in plain Python.

    `records` are the clean, de-duplicated readings (what silver should hold), each with a
    datetime `event_ts`. Returns {(vehicle_id, event_ts, alert_type, severity)}. The tests compare
    the Spark pipeline's alerts table with this set.
    """
    out = set()
    by_vehicle: dict[str, list[dict]] = {}
    for r in records:
        by_vehicle.setdefault(r["vehicle_id"], []).append(r)
        for kind, sev in point_alerts(r):
            out.add((r["vehicle_id"], r["event_ts"], kind, sev))
    n = CORRELATION_READINGS
    for vid, rows in by_vehicle.items():
        rows.sort(key=lambda r: r["event_ts"])
        for i in range(n - 1, len(rows)):
            win = rows[i - n + 1: i + 1]
            cur = rows[i]
            speed_drop = max(w["speed"] for w in win) - cur["speed"]
            temp_rise = cur["engine_temp"] - min(w["engine_temp"] for w in win)
            if speed_drop > THRESHOLDS["speed_drop"] and temp_rise > THRESHOLDS["temp_rise"]:
                out.add((vid, cur["event_ts"], "SPEED_TEMP_CORRELATION", "MEDIUM"))
    return out
