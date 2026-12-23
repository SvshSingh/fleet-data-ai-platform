-- Layers: raw (everything valid, duplicates included) -> telemetry (clean) -> aggregates.
-- Every query on these tables filters by time and usually by robot, hence
-- partition by day, cluster by robot. require_partition_filter is off so that the
-- question-to-SQL layer can answer all-time questions; its cost cap is per query.
CREATE TABLE IF NOT EXISTS telemetry_raw (
  event_id STRING NOT NULL, robot_id STRING NOT NULL, robot_type STRING,
  event_ts TIMESTAMP NOT NULL, x FLOAT64, y FLOAT64, status STRING, battery FLOAT64,
  motor_temp_c FLOAT64, vibration_g FLOAT64, ingested_at TIMESTAMP
) PARTITION BY DATE(event_ts) CLUSTER BY robot_id
OPTIONS (partition_expiration_days = 90);

CREATE TABLE IF NOT EXISTS telemetry (
  event_id STRING NOT NULL, robot_id STRING NOT NULL, robot_type STRING,
  event_ts TIMESTAMP NOT NULL, x FLOAT64, y FLOAT64, status STRING, battery FLOAT64,
  motor_temp_c FLOAT64, vibration_g FLOAT64, processed_at TIMESTAMP
) PARTITION BY DATE(event_ts) CLUSTER BY robot_id;

CREATE TABLE IF NOT EXISTS dead_letter (
  received_at TIMESTAMP NOT NULL, error STRING, payload STRING
) PARTITION BY DATE(received_at)
OPTIONS (partition_expiration_days = 30);

CREATE TABLE IF NOT EXISTS robot_minute (
  robot_id STRING NOT NULL, minute TIMESTAMP NOT NULL, samples INT64, error_samples INT64,
  active_samples INT64,  avg_battery FLOAT64, min_battery FLOAT64, avg_motor_temp_c FLOAT64, avg_vibration_g FLOAT64,
  emitted_at TIMESTAMP
) PARTITION BY DATE(minute) CLUSTER BY robot_id;

CREATE TABLE IF NOT EXISTS kpi_daily (
  day DATE NOT NULL, robot_id STRING NOT NULL, robot_type STRING, samples INT64,
  uptime_pct FLOAT64, faults INT64, avg_battery FLOAT64, min_battery FLOAT64,
  max_motor_temp_c FLOAT64
) PARTITION BY day CLUSTER BY robot_id;

CREATE TABLE IF NOT EXISTS model_registry (
  trained_at TIMESTAMP NOT NULL, threshold FLOAT64, metrics STRING
);
