-- One snapshot per robot every 10 minutes, for training and for live prediction, so
-- the two cannot drift apart. Features look back at most 3 hours; the label looks
-- forward 1 hour. Windows are RANGE over a minute number, not ROWS, so a gap in the
-- data shortens a window instead of silently stretching it.
WITH latest AS (  -- the stream re-emits a minute when late events arrive
  SELECT * FROM robot_minute
  WHERE minute >= @since
  QUALIFY ROW_NUMBER() OVER (PARTITION BY robot_id, minute ORDER BY emitted_at DESC) = 1
),
numbered AS (
  SELECT *, CAST(FLOOR(UNIX_SECONDS(minute) / 60) AS INT64) AS m FROM latest
),
windows AS (
  SELECT
    robot_id, minute, m, error_samples, avg_battery,
    -- Work heats a motor too; without this the model mistakes a busy robot for a sick one.
    AVG(active_samples / samples) OVER (last15) AS activity_15m,
    AVG(avg_motor_temp_c) OVER (last15) AS temp_15m,
    AVG(avg_motor_temp_c) OVER (last180) AS temp_180m,
    AVG(avg_vibration_g) OVER (last15) AS vib_15m,
    AVG(avg_vibration_g) OVER (last180) AS vib_180m,
    SUM(error_samples) OVER (last180) AS recent_error_samples,
    SUM(error_samples) OVER (next60) AS future_error_samples,
    MAX(m) OVER () AS newest_m
  FROM numbered
  WINDOW
    last15 AS (PARTITION BY robot_id ORDER BY m RANGE BETWEEN 14 PRECEDING AND CURRENT ROW),
    last180 AS (PARTITION BY robot_id ORDER BY m RANGE BETWEEN 179 PRECEDING AND CURRENT ROW),
    next60 AS (PARTITION BY robot_id ORDER BY m RANGE BETWEEN 1 FOLLOWING AND 60 FOLLOWING)
)
SELECT
  robot_id,
  minute,
  temp_15m,
  temp_15m - temp_180m AS temp_rise,
  vib_15m,
  vib_15m - vib_180m AS vib_rise,
  activity_15m,
  avg_battery AS battery,
  CASE WHEN recent_error_samples > 0 THEN 1 ELSE 0 END AS recent_fault,
  CASE WHEN COALESCE(future_error_samples, 0) > 0 THEN 1 ELSE 0 END AS fault_next_hour,
  m + 60 <= newest_m AS label_complete
FROM windows
WHERE error_samples = 0 AND MOD(m, 10) = 0
