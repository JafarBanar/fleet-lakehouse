"""Run the whole pipeline locally and check it against the simulator's ground truth.

    fleet-lakehouse --batches 6

1. The simulator writes telemetry files (with duplicates, late and invalid readings).
2. Bronze, silver, alerts and gold run as incremental AvailableNow jobs.
3. The script then checks: silver holds exactly the valid unique readings, quarantine holds
   exactly the invalid ones, the alerts table equals a plain-Python implementation of the
   rules, and a second run over the same files changes nothing (idempotence).
"""
from __future__ import annotations

import argparse
import json
import shutil
import time
from pathlib import Path

from . import config, pipeline
from .rules import expected_alerts
from .simulate import clean_records, generate


def check(spark, lh, manifest) -> dict:
    """Compare the tables with the manifest. Returns named results; ok=True only if all pass."""
    silver = spark.table(lh.silver)
    q = spark.table(lh.quarantine)
    fmt = "yyyy-MM-dd'T'HH:mm:ss'Z'"
    got = {(r["vehicle_id"], r["ts"], r["alert_type"], r["severity"]) for r in
           spark.table(lh.alerts).selectExpr("vehicle_id", f"date_format(event_ts, \"{fmt}\") AS ts",
                                             "alert_type", "severity").collect()}
    want = expected_alerts(clean_records(manifest))
    n_invalid = sum(manifest["invalid"].values())
    res = {
        "landing_lines": manifest["lines"],
        "bronze_rows": spark.table(lh.bronze).count(),
        "silver_rows": silver.count(),
        "expected_silver_rows": manifest["valid_unique"],
        "silver_duplicate_keys": silver.groupBy("vehicle_id", "event_ts").count().where("count > 1").count(),
        "quarantine_rows": q.count(),
        "expected_quarantine_rows": n_invalid,
        "alerts": len(got),
        "expected_alerts": len(want),
        "alerts_missing": len(want - got),
        "alerts_unexpected": len(got - want),
    }
    res["ok"] = (res["bronze_rows"] == res["landing_lines"]
                 and res["silver_rows"] == res["expected_silver_rows"]
                 and res["silver_duplicate_keys"] == 0
                 and res["quarantine_rows"] == res["expected_quarantine_rows"]
                 and res["alerts_missing"] == 0 and res["alerts_unexpected"] == 0)
    return res


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--root", default="data", help="local folder for landing files, tables and checkpoints")
    ap.add_argument("--batches", type=int, default=6, help="landing files to generate (about one minute each)")
    ap.add_argument("--seed", type=int, default=7)
    args = ap.parse_args(argv)

    root = Path(args.root)
    if root.exists():
        shutil.rmtree(root)                       # each local run starts from an empty lakehouse
    lh = config.local(root)
    from .local_spark import local_spark
    spark = local_spark(root / "warehouse")

    manifest = generate(lh.landing, batches=args.batches, seed=args.seed)
    t0 = time.perf_counter()
    pipeline.run_all(spark, lh)
    seconds = round(time.perf_counter() - t0, 1)
    first = check(spark, lh, manifest)

    # Idempotence: clear the silver and alerts checkpoints so the same data is processed again.
    versions = {t: spark.sql(f"DESCRIBE HISTORY {t}").count() for t in (lh.silver, lh.alerts)}
    for name in ("silver", "alerts"):
        shutil.rmtree(lh.checkpoint(name), ignore_errors=True)
    pipeline.run_silver(spark, lh)
    pipeline.run_alerts(spark, lh)
    second = check(spark, lh, manifest)
    replay_same = all(first[k] == second[k] for k in ("silver_rows", "quarantine_rows", "alerts"))

    print(json.dumps({k: v for k, v in manifest.items() if k != "clean"}, indent=1))
    print(json.dumps(first, indent=1))
    print(f"pipeline seconds: {seconds}")
    print(f"replay after clearing checkpoints: same row counts = {replay_same} "
          f"(history versions before replay: {versions})")
    spark.sql(f"SELECT alert_type, peak_severity, count(*) AS episodes, sum(alerts) AS alerts "
              f"FROM {lh.alert_episodes} GROUP BY ALL ORDER BY alert_type").show(truncate=False)
    return 0 if first["ok"] and replay_same else 1


if __name__ == "__main__":
    raise SystemExit(main())
