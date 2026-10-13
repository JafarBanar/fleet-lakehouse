"""Vehicle telemetry simulator: writes JSON-lines files into the landing folder.

Ported from the producer of the original Kafka project (simulate_vehicles.py): 10 vehicles,
one reading every 3 seconds, the same fields and value ranges. Two changes make the output
useful for testing a pipeline:

* Event time is simulated from a fixed start and a seeded random generator, so every run with
  the same seed produces the same data.
* The faults a real feed has are injected on purpose and counted in a manifest: re-sent
  duplicates (at-least-once delivery), late readings, invalid readings, and vehicles on the old
  schema (v1, without modulation and signal strength). A few incidents are scripted so every
  alert rule fires.

No Spark needed: on Databricks the landing folder is a Unity Catalog volume, written with
ordinary file I/O.
"""
from __future__ import annotations

import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

VEHICLE_TYPES = [
    {"type": "heavy-haul", "max_speed": 90, "normal_temp": 85, "normal_rpm": 1800},
    {"type": "regional", "max_speed": 85, "normal_temp": 82, "normal_rpm": 1700},
    {"type": "distribution", "max_speed": 80, "normal_temp": 80, "normal_rpm": 1600},
    {"type": "city", "max_speed": 75, "normal_temp": 78, "normal_rpm": 1500},
]
START = datetime(2026, 1, 15, 6, 0, 0, tzinfo=timezone.utc)
INTERVAL_S = 3
V1_VEHICLES = {"V0009", "V0010"}   # older firmware: schema v1


def _iso(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


class Fleet:
    def __init__(self, n_vehicles: int = 10, seed: int = 7):
        self.rng = random.Random(seed)
        self.vehicles = []
        for i in range(n_vehicles):
            t = self.rng.choice(VEHICLE_TYPES)
            self.vehicles.append({
                "id": f"V{i + 1:04d}", **t,
                "speed": self.rng.uniform(30, t["max_speed"] * 0.8),
                "temp": float(t["normal_temp"]), "rpm": float(t["normal_rpm"]),
                "fuel": self.rng.uniform(40, 95),
                "lat": self.rng.uniform(57.6, 57.8), "lon": self.rng.uniform(11.8, 12.1),
                "sync": self.rng.uniform(0, 2), "signal": self.rng.uniform(-80, -65),
                "modulation": self.rng.choice(["QPSK", "BPSK", "8PSK"]),
            })
        by_id = {v["id"]: v for v in self.vehicles}
        if "V0007" in by_id:
            by_id["V0007"]["fuel"] = 11.0      # will run low

    def _step(self, v: dict, tick: int) -> None:
        r = self.rng
        v["speed"] = max(0.0, min(v["max_speed"], v["speed"] + r.uniform(-5, 5)))
        # Mean-reverting temperature, so healthy vehicles stay below the alert threshold.
        v["temp"] += r.uniform(-1.5, 1.5) + 0.2 * (v["normal_temp"] - v["temp"])
        v["rpm"] = max(800.0, min(2500.0, v["rpm"] + r.uniform(-100, 100)))
        v["fuel"] = max(0.0, v["fuel"] - r.uniform(0.01, 0.05))
        v["lat"] += r.uniform(-0.001, 0.001)
        v["lon"] += r.uniform(-0.001, 0.001)
        v["sync"] = max(0.0, min(4.5, v["sync"] + r.uniform(-0.3, 0.3)))
        v["signal"] = max(-88.0, min(-55.0, v["signal"] + r.uniform(-2, 2)))
        # Scripted incidents, so every alert rule has something to find.
        vid = v["id"]
        if vid == "V0003" and tick >= 40:                      # overheating
            v["temp"] = min(113.0, 95.0 + 0.5 * (tick - 40))
        if vid == "V0005" and tick >= 30:                      # clock sync drifting
            v["sync"] = min(9.5, 3.0 + 0.08 * (tick - 30))
        if vid == "V0002" and 50 <= tick < 70:                 # weak signal (tunnel)
            v["signal"] = -95.0 + r.uniform(-2, 2)
        if vid == "V0004" and 80 <= tick < 85:                 # sudden slowdown with temperature spike
            k = tick - 79
            v["speed"] = max(0.0, 70.0 - 7.0 * k)
            v["temp"] = 84.0 + 4.5 * k

    def reading(self, v: dict, ts: datetime) -> dict:
        rec = {
            "vehicle_id": v["id"], "timestamp": _iso(ts),
            "speed": round(v["speed"], 1), "engine_temp": round(v["temp"], 1),
            "sync_offset": round(v["sync"], 2), "fuel_level": round(v["fuel"], 1),
            "rpm": int(v["rpm"]),
            "location": {"latitude": round(v["lat"], 6), "longitude": round(v["lon"], 6)},
        }
        if v["id"] not in V1_VEHICLES:
            rec["modulation"] = v["modulation"]
            rec["signal_strength"] = round(v["signal"], 1)
        return rec


def _corrupt(rec: dict, rng: random.Random) -> tuple[dict, str]:
    rec = json.loads(json.dumps(rec))
    kind = rng.choice(["missing_vehicle_id", "negative_speed", "sensor_glitch_temp", "bad_timestamp"])
    if kind == "missing_vehicle_id":
        rec["vehicle_id"] = None
    elif kind == "negative_speed":
        rec["speed"] = -12.0
    elif kind == "sensor_glitch_temp":
        rec["engine_temp"] = 999.0
    else:
        rec["timestamp"] = "not-a-time"
    return rec, kind


def generate(landing: str | Path, batches: int = 6, ticks_per_batch: int = 20, seed: int = 7,
             duplicate_rate: float = 0.03, late_rate: float = 0.02, invalid_rate: float = 0.01,
             start_batch: int = 0, fleet: Fleet | None = None) -> dict:
    """Write `batches` files of telemetry into `landing`. Returns the manifest (ground truth).

    A file is one delivery from the gateway: about one minute of readings from every vehicle.
    """
    landing = Path(landing)
    landing.mkdir(parents=True, exist_ok=True)
    fleet = fleet or Fleet(seed=seed)
    rng = random.Random(seed + 1)
    held: list[tuple[int, dict]] = []      # late readings, released in a later file
    resend: list[dict] = []                # duplicates, re-sent in the next file
    clean: dict[tuple, dict] = {}          # what silver should hold: valid, unique readings
    m = {"files": 0, "lines": 0, "valid_unique": 0, "duplicates": 0, "late": 0,
         "invalid": {}, "schema_v1_lines": 0}

    for b in range(start_batch, start_batch + batches):
        lines = []
        for t in range(ticks_per_batch):
            tick = b * ticks_per_batch + t
            ts = START + timedelta(seconds=tick * INTERVAL_S)
            for v in fleet.vehicles:
                fleet._step(v, tick)
                rec = fleet.reading(v, ts)
                if rng.random() < invalid_rate:
                    bad, kind = _corrupt(rec, rng)
                    m["invalid"][kind] = m["invalid"].get(kind, 0) + 1
                    lines.append(bad)
                    continue
                clean[(rec["vehicle_id"], rec["timestamp"])] = rec
                if rng.random() < late_rate:
                    held.append((b + 2, rec))      # arrives two files later
                    m["late"] += 1
                    continue
                lines.append(rec)
                if rng.random() < duplicate_rate:
                    resend.append(rec)
                    m["duplicates"] += 1
        lines += resend
        resend = []
        lines += [r for due, r in held if due <= b]
        held = [(due, r) for due, r in held if due > b]
        _write(landing / f"telemetry_{b:05d}.json", lines)
        m["files"] += 1
        m["lines"] += len(lines)
    if held or resend:                         # flush what is still in flight
        rest = [r for _, r in held] + resend
        _write(landing / f"telemetry_{start_batch + batches:05d}_flush.json", rest)
        m["files"] += 1
        m["lines"] += len(rest)
    m["valid_unique"] = len(clean)
    m["schema_v1_lines"] = sum(1 for k in clean if k[0] in V1_VEHICLES)
    m["clean"] = list(clean.values())
    return m


def _write(path: Path, records: list[dict]) -> None:
    tmp = path.with_name("." + path.name + ".tmp")
    tmp.write_text("".join(json.dumps(r) + "\n" for r in records))
    tmp.rename(path)                           # readers never see half-written files


def clean_records(manifest: dict) -> list[dict]:
    """The manifest's clean readings in the shape the reference checker expects.

    `event_ts` stays an ISO string (it sorts correctly), which avoids time-zone conversion when
    comparing with timestamps collected from Spark.
    """
    return [{**r, "event_ts": r["timestamp"], "signal_strength": r.get("signal_strength")}
            for r in manifest["clean"]]
