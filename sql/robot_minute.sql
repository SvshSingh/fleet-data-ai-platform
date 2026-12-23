-- Batch twin of PerRobotMinute in pipeline/transforms.py, used to backfill history.
-- tests/test_pipeline.py checks that the two agree.
SELECT
  robot_id,
  TIMESTAMP_TRUNC(event_ts, MINUTE) AS minute,
  COUNT(*) AS samples,
  COUNTIF(status = 'error') AS error_samples,
  COUNTIF(status IN ('active', 'on_mission')) AS active_samples,
  AVG(battery) AS avg_battery,
  MIN(battery) AS min_battery,
  AVG(motor_temp_c) AS avg_motor_temp_c,
  AVG(vibration_g) AS avg_vibration_g
FROM telemetry
GROUP BY robot_id, minute
