-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04 Dashboard queries
-- MAGIC SQL for an AI/BI dashboard on the gold tables (the Kafka project used Grafana for this).

-- COMMAND ----------

-- Fleet overview: latest reading per vehicle
SELECT vehicle_id, event_ts, speed, engine_temp, fuel_level, sync_offset, signal_strength, schema_version
FROM workspace.fleet.vehicle_state ORDER BY vehicle_id;

-- COMMAND ----------

-- Open incidents by severity
SELECT peak_severity, alert_type, count(*) AS incidents, sum(alerts) AS alerts
FROM workspace.fleet.gold_alert_episodes GROUP BY ALL ORDER BY peak_severity, alert_type;

-- COMMAND ----------

-- Engine temperature per vehicle, 5-minute windows
SELECT window_start, vehicle_id, avg_engine_temp, max_engine_temp
FROM workspace.fleet.gold_vehicle_kpi_5min ORDER BY window_start, vehicle_id;

-- COMMAND ----------

-- Data quality: rejected readings by rule
SELECT rule, count(*) AS readings
FROM workspace.fleet.quarantine_telemetry LATERAL VIEW explode(failed_rules) r AS rule
GROUP BY rule ORDER BY readings DESC;
