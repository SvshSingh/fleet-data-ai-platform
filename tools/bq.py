"""BigQuery side of the platform: tables, history, KPIs, model, measurements.

    python -m tools.bq <setup|load|kpis|train|benchmark|stream-stats> --project P

Runs in Cloud Shell as it is. Results go to results/*.json, which is where every number
in the README and on a resume must come from.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
from datetime import UTC, date, datetime
from pathlib import Path

from fleet.warehouse import BigQueryWarehouse, load_sql
from ml.evaluate import FEATURES, LABEL, cutoffs, report, split_of

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
RESULTS = Path("results")


def save(name: str, data: dict) -> None:
    RESULTS.mkdir(exist_ok=True)
    data = {**data, "run_on": date.today().isoformat(), "where": "BigQuery"}
    (RESULTS / f"{name}.json").write_text(json.dumps(data, indent=2, default=str) + "\n")
    print(json.dumps(data, indent=2, default=str))


def run(wh: BigQueryWarehouse, sql: str, params: dict | None = None):
    job = wh.job(sql, params, maximum_bytes_billed=20_000_000_000)
    job.result()
    return job


def setup(wh: BigQueryWarehouse, args) -> None:
    dataset = wh._bq.Dataset(wh.dataset)
    dataset.location = args.location
    wh.client.create_dataset(dataset, exists_ok=True)
    run(wh, load_sql("ddl"))
    print("tables:", ", ".join(t.table_id for t in wh.client.list_tables(wh.dataset)))


def load(wh: BigQueryWarehouse, args) -> None:
    """Replace the history with `--days` of simulated telemetry (a load job, so free)."""
    with tempfile.TemporaryDirectory() as tmp:
        path = f"{tmp}/history.jsonl"
        subprocess.run([sys.executable, "-m", "fleet.simulator", "history",
                        "--days", str(args.days), "--out", path], check=True)
        run(wh, "TRUNCATE TABLE telemetry; TRUNCATE TABLE robot_minute")
        with open(path, "rb") as fh:
            job = wh.client.load_table_from_file(
                fh, f"{wh.dataset}.telemetry",
                job_config=wh._bq.LoadJobConfig(
                    source_format="NEWLINE_DELIMITED_JSON", write_disposition="WRITE_APPEND",
                    # Columns the file lacks (processed_at) stay NULL, which marks backfill.
                    schema=[f for f in wh.client.get_table(f"{wh.dataset}.telemetry").schema
                            if f.name != "processed_at"]))
            job.result()
    print(f"loaded {job.output_rows} events")
    run(wh, "INSERT INTO robot_minute (robot_id, minute, samples, error_samples, active_samples, "
            "avg_battery, "
            "min_battery, avg_motor_temp_c, avg_vibration_g, emitted_at) "
            f"SELECT *, CURRENT_TIMESTAMP() FROM ({load_sql('robot_minute')})")
    kpis(wh, args)


def kpis(wh: BigQueryWarehouse, args) -> None:
    """Rebuild every day of kpi_daily. The nightly job does one day (infra/deploy.sh)."""
    span = wh.query("SELECT MIN(DATE(event_ts)) AS a, MAX(DATE(event_ts)) AS b FROM telemetry")[0]
    run(wh, f"TRUNCATE TABLE kpi_daily; INSERT INTO kpi_daily {load_sql('kpi_daily')}",
        {"first_day": span["a"], "last_day": span["b"]})
    print(f"kpi_daily rebuilt for {span['a']} to {span['b']}")


def _literal(sql: str, **times: datetime) -> str:
    """Inline our own timestamps: CREATE MODEL is not a place to rely on parameters."""
    for name, t in times.items():
        sql = sql.replace(f"@{name}", f"TIMESTAMP '{t.astimezone(UTC).isoformat()}'")
    return sql


def nightly_sql(dataset: str) -> str:
    """The scheduled query: yesterday only, delete then insert, so a re-run is safe."""
    body = load_sql("kpi_daily").replace("@first_day", "target").replace("@last_day", "target")
    return ("DECLARE target DATE DEFAULT DATE_SUB(@run_date, INTERVAL 1 DAY);\n"
            f"SET @@dataset_id = '{dataset}';\n"
            "BEGIN TRANSACTION;\n"
            "DELETE FROM kpi_daily WHERE day = target;\n"
            f"INSERT INTO kpi_daily {body};\n"
            "COMMIT TRANSACTION;")


def train(wh: BigQueryWarehouse, args) -> None:
    features = load_sql("fault_features")
    span = wh.query(f"SELECT MIN(minute) AS a, MAX(minute) AS b FROM ({features}) "
                    "WHERE label_complete", {"since": EPOCH})[0]
    cuts = cutoffs(span["a"], span["b"])
    columns = ", ".join(FEATURES)
    job = run(wh, _literal(f"""
        CREATE OR REPLACE MODEL fault_model
        OPTIONS (model_type = 'LOGISTIC_REG', input_label_cols = ['{LABEL}'],
                 data_split_method = 'NO_SPLIT') AS
        SELECT {columns}, {LABEL} FROM ({features})
        WHERE label_complete AND minute < TIMESTAMP_SUB(@train_end, INTERVAL 3 HOUR)""",
                           since=EPOCH, train_end=cuts[0]))
    rows = wh.query(f"""
        SELECT robot_id, minute, {LABEL},
          (SELECT prob FROM UNNEST(predicted_{LABEL}_probs) WHERE label = 1) AS p
        FROM ML.PREDICT(MODEL fault_model,
          (SELECT * FROM ({features}) WHERE label_complete AND minute >= @train_end))""",
                    {"since": EPOCH, "train_end": cuts[0]})
    for r in rows:
        r["split"] = split_of(r["minute"], cuts)
    metrics = {"model": "BigQuery ML LOGISTIC_REG", "data": "simulated",
               "train_seconds": (job.ended - job.started).total_seconds(), **report(rows)}
    run(wh, "INSERT INTO model_registry (trained_at, threshold, metrics) "
            "VALUES (CURRENT_TIMESTAMP(), @threshold, @metrics)",
        {"threshold": metrics["threshold"], "metrics": json.dumps(metrics)})
    save("ml_bigquery", metrics)


QUERIES = {
    "one_robot_one_day": "SELECT AVG(motor_temp_c), MAX(vibration_g) FROM {table} WHERE "
        "event_ts >= TIMESTAMP(@day) AND event_ts < TIMESTAMP(DATE_ADD(@day, INTERVAL 1 DAY)) "
        "AND robot_id = 'r3'",
    "fleet_last_7_days": "SELECT robot_id, AVG(battery) FROM {table} WHERE "
        "event_ts >= TIMESTAMP(DATE_SUB(@day, INTERVAL 6 DAY)) GROUP BY robot_id",
}


def benchmark(wh: BigQueryWarehouse, args) -> None:
    """The same queries on the partitioned table and on a plain copy, cache off, 5 runs."""
    run(wh, "CREATE OR REPLACE TABLE telemetry_flat AS SELECT * FROM telemetry")
    day = wh.query("SELECT MAX(DATE(event_ts)) AS d FROM telemetry")[0]["d"]
    out = {}
    for name, sql in QUERIES.items():
        out[name] = {}
        for label, table in (("before", "telemetry_flat"), ("after", "telemetry")):
            jobs = [wh.job(sql.format(table=table), {"day": day}, use_query_cache=False)
                    for _ in range(5)]
            for job in jobs:
                job.result()
            times = sorted((j.ended - j.started).total_seconds() * 1000 for j in jobs)
            # bytes processed is what the layout saves; bytes billed has a 10 MB floor
            # that hides the difference on a table this small.
            out[name][label] = {"bytes_processed": jobs[0].total_bytes_processed,
                                "bytes_billed": jobs[0].total_bytes_billed,
                                "median_ms": round(times[2])}
        b, a = (out[name][k]["bytes_processed"] for k in ("before", "after"))
        out[name]["scan_reduction_pct"] = round(100 * (1 - a / b), 1)
    run(wh, "DROP TABLE telemetry_flat")
    save("benchmark", {"rows": wh.client.get_table(f"{wh.dataset}.telemetry").num_rows, **out})


def stream_stats(wh: BigQueryWarehouse, args) -> None:
    """Latency, throughput and correctness of the last hour of streaming."""
    recent = "event_ts >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)"
    stats = wh.query(f"""
        SELECT COUNT(*) AS clean_events, COUNT(DISTINCT event_id) AS distinct_events,
          ROUND(COUNT(*) / NULLIF(TIMESTAMP_DIFF(MAX(event_ts), MIN(event_ts), SECOND), 0), 1)
            AS events_per_s,
          APPROX_QUANTILES(TIMESTAMP_DIFF(processed_at, event_ts, MILLISECOND), 100)[OFFSET(50)]
            AS latency_ms_p50,
          APPROX_QUANTILES(TIMESTAMP_DIFF(processed_at, event_ts, MILLISECOND), 100)[OFFSET(95)]
            AS latency_ms_p95
        FROM telemetry WHERE processed_at IS NOT NULL AND {recent}""")[0]
    stats["raw_events"] = wh.query(
        f"SELECT COUNT(*) AS n FROM telemetry_raw WHERE {recent}")[0]["n"]
    stats["dead_letters"] = wh.query(
        "SELECT COUNT(*) AS n FROM dead_letter WHERE received_at >= "
        "TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 1 HOUR)")[0]["n"]
    save("streaming", {"latency_is": "robot timestamp to just before the BigQuery write",
                       **stats})


COMMANDS = {"setup": setup, "load": load, "kpis": kpis, "train": train,
            "benchmark": benchmark, "stream-stats": stream_stats}


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("command", choices=[*COMMANDS, "nightly-sql"])
    p.add_argument("--project")
    p.add_argument("--dataset", default="fleet")
    p.add_argument("--location", default="asia-south1")
    p.add_argument("--days", type=float, default=60)
    args = p.parse_args()
    if args.command == "nightly-sql":
        print(nightly_sql(args.dataset))
        return
    if not args.project:
        p.error("--project is required")
    COMMANDS[args.command](
        BigQueryWarehouse(args.project, args.dataset, args.location), args)


if __name__ == "__main__":
    main()
