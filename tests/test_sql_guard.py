import pytest

from api.sql_guard import MAX_ROWS, UnsafeSQL, check


@pytest.mark.parametrize("sql", [
    "SELECT robot_id, SUM(faults) AS n FROM kpi_daily GROUP BY robot_id ORDER BY n DESC",
    "WITH t AS (SELECT * FROM kpi_daily) SELECT AVG(uptime_pct) FROM t",
    "SELECT COUNT(*) FROM telemetry WHERE DATE(event_ts) = '2026-11-01' -- comment",
    "SELECT day FROM kpi_daily UNION ALL SELECT DATE(event_ts) FROM telemetry",
    "SELECT k.day FROM kpi_daily k JOIN telemetry t ON t.robot_id = k.robot_id;",
    "SELECT day, faults - LAG(faults) OVER (PARTITION BY robot_id ORDER BY day) FROM kpi_daily",
    "SELECT * FROM kpi_daily WHERE day >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)",
])
def test_reads_are_allowed_and_limited(sql):
    assert check(sql).endswith(f"LIMIT {MAX_ROWS}")


@pytest.mark.parametrize("sql", [
    "DELETE FROM telemetry WHERE TRUE",
    "DROP TABLE telemetry",
    "UPDATE kpi_daily SET faults = 0 WHERE TRUE",
    "INSERT INTO kpi_daily (day) VALUES ('2026-01-01')",
    "MERGE kpi_daily USING telemetry ON FALSE WHEN NOT MATCHED THEN INSERT ROW",
    "CREATE TABLE x AS SELECT * FROM kpi_daily",
    "SELECT 1; DROP TABLE telemetry",
    "EXPORT DATA OPTIONS(uri='gs://x/*', format='CSV') AS SELECT * FROM telemetry",
    "GRANT `roles/bigquery.admin` ON SCHEMA fleet TO 'user:x@example.com'",
    "EXECUTE IMMEDIATE 'DROP TABLE telemetry'",
    "CALL proc()",
    "DECLARE x INT64",
    "",
    "not sql at all",
])
def test_anything_but_one_select_is_rejected(sql):
    with pytest.raises(UnsafeSQL):
        check(sql)


@pytest.mark.parametrize("sql", [
    "SELECT * FROM dead_letter",
    "SELECT * FROM telemetry_raw",
    "SELECT * FROM fleet.telemetry",
    "SELECT * FROM `other-project.private.salaries`",
    "SELECT * FROM INFORMATION_SCHEMA.TABLES",
    "SELECT * FROM fleet.INFORMATION_SCHEMA.COLUMNS",
    "SELECT * FROM EXTERNAL_QUERY('conn', 'SELECT 1')",
    "SELECT * FROM ML.PREDICT(MODEL fault_model, (SELECT * FROM telemetry))",
    "SELECT (SELECT MAX(threshold) FROM model_registry) FROM kpi_daily",
    "WITH t AS (SELECT * FROM model_registry) SELECT * FROM t",
])
def test_other_tables_are_rejected(sql):
    with pytest.raises(UnsafeSQL):
        check(sql)


@pytest.mark.parametrize("sql", [
    "WITH dead_letter AS (SELECT * FROM dead_letter) SELECT * FROM dead_letter",
    "SELECT * FROM (WITH model_registry AS (SELECT 1 AS a) SELECT a FROM model_registry) "
    "CROSS JOIN model_registry",
])
def test_cte_cannot_hide_a_real_table(sql):
    """A CTE's name only shadows a table where the CTE is visible."""
    with pytest.raises(UnsafeSQL):
        check(sql)


def test_invented_column_is_rejected_with_its_name():
    with pytest.raises(UnsafeSQL, match="customer"):
        check("SELECT customer FROM kpi_daily")
