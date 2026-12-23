-- One row per robot per day in [@first_day, @last_day].
-- A fault is a change into 'error', not an error sample: one breakdown lasting 20
-- minutes is one fault. A fault that is already under way at midnight counts for the
-- day it began.
WITH ordered AS (
  SELECT
    DATE(event_ts) AS day, robot_id, robot_type, status, battery, motor_temp_c,
    LAG(status) OVER (PARTITION BY robot_id ORDER BY event_ts) AS previous_status
  FROM telemetry
  -- One day earlier, so that the first sample of @first_day has a previous status.
  WHERE event_ts >= TIMESTAMP(DATE_SUB(@first_day, INTERVAL 1 DAY))
    AND event_ts < TIMESTAMP(DATE_ADD(@last_day, INTERVAL 1 DAY))
)
SELECT
  day,
  robot_id,
  MIN(robot_type) AS robot_type,
  COUNT(*) AS samples,
  ROUND(100 * COUNTIF(status NOT IN ('error', 'maintenance', 'offline')) / COUNT(*), 2)
    AS uptime_pct,
  COUNTIF(status = 'error' AND previous_status IS NOT NULL AND previous_status != 'error')
    AS faults,
  ROUND(AVG(battery), 2) AS avg_battery,
  MIN(battery) AS min_battery,
  MAX(motor_temp_c) AS max_motor_temp_c
FROM ordered
WHERE day >= @first_day
GROUP BY day, robot_id
