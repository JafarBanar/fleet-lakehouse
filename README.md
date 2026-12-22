# fleet-lakehouse

[![CI](https://github.com/JafarBanar/fleet-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/JafarBanar/fleet-lakehouse/actions/workflows/ci.yml)
![Spark](https://img.shields.io/badge/Spark-4.0-orange)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-4.0-blue)

A vehicle telemetry lakehouse built with **Spark Structured Streaming and Delta Lake**, made to
run on **Databricks Free Edition** (serverless) and on a laptop with the same code.

It is a rebuild of an earlier project of mine, a Kafka streaming platform (Kafka, Schema
Registry, Kafka Connect, PostgreSQL, Grafana), as a medallion lakehouse. The focus is on what
makes a pipeline trustworthy: the bronze, silver, quarantine and alert tables are checked against
ground truth, and re-processing the same data does not change their row counts.

```mermaid
flowchart LR
    S[Simulator<br/>10 vehicles, 3 s readings<br/>+ duplicates, late, invalid,<br/>old-schema records] --> L[(Landing<br/>JSON files<br/>UC volume)]
    L -- Auto Loader<br/>availableNow --> B[(bronze_telemetry<br/>append-only, raw)]
    B -- foreachBatch<br/>validate + MERGE --> SV[(silver_telemetry<br/>clean, unique,<br/>CHECK constraints)]
    B -- failed rules --> Q[(quarantine_telemetry<br/>+ rules failed)]
    SV -- foreachBatch<br/>rules + MERGE --> A[(alerts)]
    SV -- MERGE, newer wins --> VS[(vehicle_state)]
    SV --> G1[(gold_vehicle_kpi_5min)]
    A --> G2[(gold_alert_episodes)]
```

## What it shows

| | How |
|---|---|
| **Incremental ingestion** | Auto Loader (`cloudFiles`) on Databricks, the file source locally; every stream uses `Trigger.AvailableNow`, the trigger serverless supports, so each run processes only new files and stops. |
| **Data quality** | Six named rules in silver. Failing rows go to a quarantine table with the list of rules they failed; nothing is silently dropped. Delta `CHECK` constraints on silver speed and engine temperature reject out-of-range rows even if the rules are bypassed. |
| **Exactly-once results** | Silver, quarantine, alerts and vehicle state are written with `MERGE`s on natural keys inside `foreachBatch`; gold is rebuilt from silver and alerts. Duplicates from at-least-once delivery collapse, and re-running a batch after a failure is harmless. |
| **Late data** | A late reading is inserted in event-time order; `vehicle_state` only moves forward (`WHEN MATCHED AND s.event_ts > t.event_ts`). Alerts that depend on the last five readings are re-evaluated around the late reading, and ones that no longer hold are retracted with `WHEN NOT MATCHED BY SOURCE ... DELETE`. |
| **Schema evolution** | Vehicles on the old schema (v1) send no `modulation` or `signal_strength`; they are kept and tagged `schema_version = v1`. On Databricks, fields outside the schema land in `_rescued_data`. |
| **Gold** | 5-minute KPIs per vehicle, and alert episodes (gaps-and-islands in SQL): one row per incident instead of one alert per reading. |
| **Delta Lake** | Liquid clustering (`CLUSTER BY`), `OPTIMIZE`, table history and time travel (notebook 03). |

The alert rules and thresholds are those of the original consumer (sync offset > 5 ms, engine
temperature > 100 C, fuel < 10 %, signal < -90 dBm, speed drop with temperature rise). One rule
was corrected: the original measured "speed drop" as max minus min over the window, which also
fired when a vehicle sped up.

## Results (local run, verified against ground truth)

The simulator records what it injected, so every number can be checked. Default run: 6 files
(about 6 minutes of fleet time), seed 7, Spark 4.0.1 and Delta 4.0.1 on an Apple M3 Pro.

| Check | Expected (from the simulator) | Pipeline |
|---|---|---|
| Lines landed (incl. 38 re-sent duplicates, 31 late, 12 invalid) | 1,238 | bronze: 1,238 |
| Valid, unique readings | 1,188 | silver: 1,188, no duplicate keys |
| Invalid readings (missing id 5, negative speed 4, sensor glitch 2, bad timestamp 1) | 12 | quarantine: 12 |
| Alerts, compared one by one with the reference implementation | 235 | 235 (0 missing, 0 unexpected) |
| Silver, quarantine and alert row counts after deleting the silver and alerts checkpoints and re-processing | no change | no change |
| Old-schema (v1) readings kept | 236 | tagged `v1` in silver |

The 235 alerts collapse into 6 incidents in `gold_alert_episodes` (overheating, a short
temperature spike, low fuel, clock-sync drift, weak signal, and a slowdown with rising
temperature), all of them scripted in the simulator; healthy vehicles raise none. The local run
takes about 3.5 minutes, because each stream deliberately reads one file per micro-batch; it
is a correctness run, not a throughput benchmark.

`fleet-lakehouse` exits with an error if the row counts or alerts do not match, and CI runs it (with 4 files) on every push.
The alerts are compared with an independent plain-Python implementation of the same rules
([`rules.py`](src/fleet_lakehouse/rules.py)), run on the clean readings.

## Run it on Databricks Free Edition

1. Sign up for [Databricks Free Edition](https://www.databricks.com/learn/free-edition).
2. Workspace > Create > Git folder, with this repository's URL.
3. Run the notebooks in [`notebooks/`](notebooks/) in order, on serverless compute:
   `00_setup` (schema, volumes, tables), `01_generate_data`, `02_run_pipeline`,
   `03_checks_and_delta` (ground-truth check, quarantine, episodes, history, time travel,
   OPTIMIZE). `04_dashboard_queries.sql` has the queries for an AI/BI dashboard.
4. To see incremental processing, run `01_generate_data` again with `start_batch = 10`, then
   `02_run_pipeline`: only the new files are processed.

Tables go to `workspace.fleet`, files to the volumes `workspace.fleet.landing` and
`workspace.fleet.checkpoints`.

**Status:** the pipeline code is tested locally and in CI. The notebooks are written for Free
Edition's serverless compute (only `availableNow` triggers, no caching or RDDs, files in
volumes), but a recorded Databricks run is not in this repository yet.

## Run it locally

Requirements: Python 3.10+, Java 17.

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[local,dev]"
fleet-lakehouse            # simulate, run the pipeline, check against ground truth, replay
pytest -q                  # unit and pipeline tests
```

Locally each stream reads one file per micro-batch, so the logic that spans batches (late
readings, alerts that need earlier readings) is exercised on every run.

## Tests

* The end-to-end run matches the ground truth; new files are picked up incrementally; clearing
  the silver and alerts checkpoints and re-processing leaves the silver, quarantine and alert row
  counts unchanged.
* A late reading retracts a correlation alert that no longer holds, and does not move
  `vehicle_state` back in time.
* Validation names every rule a row fails; the silver `CHECK` constraint rejects a bad row.
* Alert severities match the original consumer; the corrected correlation rule ignores a vehicle
  that speeds up; the simulator is deterministic and its manifest adds up.

## Project layout

```text
src/fleet_lakehouse/
  simulate.py      telemetry simulator with injected faults and a ground-truth manifest
  rules.py         quality rules, alert thresholds, plain-Python reference implementation
  schema.py        telemetry schema (from the original Avro schema)
  pipeline.py      bronze, silver + quarantine, alerts + vehicle state, gold
  config.py        table names and paths: local or Databricks (Unity Catalog)
  run_local.py     full local run with checks and an idempotence replay
notebooks/         Databricks notebooks (source format) and dashboard SQL
tests/             pytest on local Spark
```

## License

MIT
