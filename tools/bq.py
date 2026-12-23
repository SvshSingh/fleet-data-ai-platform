"""BigQuery side of the platform: tables, history, KPIs, model, measurements.

    python -m tools.bq <setup|load|kpis|train|predict|benchmark|stream-stats|sandbox> --project P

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

from fleet.schema import TELEMETRY_FIELDS
from fleet.warehouse import BigQueryWarehouse, load_sql
from ml.evaluate import FEATURES, LABEL, cutoffs, report, split_of
from ml.predict import fault_risk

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
    """Replace the history with `--days` of simulated telemetry.

    Load jobs and CREATE TABLE AS only, no INSERT or DELETE: the free BigQuery sandbox
    does not allow those, and this way both kinds of project run the same code.
    """
    bq = wh._bq
    types = {"event_ts": "TIMESTAMP", "x": "FLOAT64", "y": "FLOAT64", "battery": "FLOAT64",
             "motor_temp_c": "FLOAT64", "vibration_g": "FLOAT64"}
    with tempfile.TemporaryDirectory() as tmp:
        path = f"{tmp}/history.jsonl"
        subprocess.run([sys.executable, "-m", "fleet.simulator", "history",
                        "--days", str(args.days), "--out", path], check=True)
        with open(path, "rb") as fh:
            job = wh.client.load_table_from_file(
                fh, f"{wh.dataset}.telemetry",
                job_config=bq.LoadJobConfig(
                    source_format="NEWLINE_DELIMITED_JSON", write_disposition="WRITE_TRUNCATE",
                    # The file has no processed_at; it stays NULL, which marks backfill.
                    schema=[bq.SchemaField(f, types.get(f, "STRING")) for f in TELEMETRY_FIELDS]
                    + [bq.SchemaField("processed_at", "TIMESTAMP")],
                    time_partitioning=bq.TimePartitioning(field="event_ts"),
                    clustering_fields=["robot_id"]))
            job.result()
    print(f"loaded {job.output_rows} events")
    run(wh, "CREATE OR REPLACE TABLE robot_minute PARTITION BY DATE(minute) CLUSTER BY robot_id "
            f"AS SELECT *, CURRENT_TIMESTAMP() AS emitted_at FROM ({load_sql('robot_minute')})")
    kpis(wh, args)


def kpis(wh: BigQueryWarehouse, args) -> None:
    """Rebuild every day of kpi_daily. The nightly job does one day (infra/deploy.sh)."""
    span = wh.query("SELECT MIN(DATE(event_ts)) AS a, MAX(DATE(event_ts)) AS b FROM telemetry")[0]
    run(wh, "CREATE OR REPLACE TABLE kpi_daily PARTITION BY day CLUSTER BY robot_id AS "
            + load_sql("kpi_daily"), {"first_day": span["a"], "last_day": span["b"]})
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
    # A table first, because CREATE MODEL rejects the QUALIFY clause in the feature query.
    run(wh, "CREATE OR REPLACE TABLE fault_training AS SELECT * FROM "
            f"({load_sql('fault_features')}) WHERE label_complete", {"since": EPOCH})
    span = wh.query("SELECT MIN(minute) AS a, MAX(minute) AS b FROM fault_training")[0]
    cuts = cutoffs(span["a"], span["b"])
    job = run(wh, _literal(f"""
        CREATE OR REPLACE MODEL fault_model
        OPTIONS (model_type = 'LOGISTIC_REG', input_label_cols = ['{LABEL}'],
                 data_split_method = 'NO_SPLIT') AS
        SELECT {", ".join(FEATURES)}, {LABEL} FROM fault_training
        WHERE minute < TIMESTAMP_SUB(@train_end, INTERVAL 3 HOUR)""", train_end=cuts[0]))
    rows = wh.query(f"""
        SELECT robot_id, minute, temp_15m, {LABEL},
          (SELECT prob FROM UNNEST(predicted_{LABEL}_probs) WHERE label = 1) AS p
        FROM ML.PREDICT(MODEL fault_model,
          (SELECT * FROM fault_training WHERE minute >= @train_end))""", {"train_end": cuts[0]})
    for r in rows:
        r["split"] = split_of(r["minute"], cuts)
    metrics = {"model": "BigQuery ML LOGISTIC_REG", "data": "simulated",
               "train_seconds": (job.ended - job.started).total_seconds(), **report(rows),
               "baseline_temp_rule": report(rows, score="temp_15m")}
    wh.client.load_table_from_json(
        [{"trained_at": datetime.now(UTC).isoformat(), "threshold": metrics["threshold"],
          "metrics": json.dumps(metrics)}],
        f"{wh.dataset}.model_registry", job_config=wh._bq.LoadJobConfig(
            write_disposition="WRITE_APPEND", schema=[
                wh._bq.SchemaField("trained_at", "TIMESTAMP"),
                wh._bq.SchemaField("threshold", "FLOAT64"),
                wh._bq.SchemaField("metrics", "STRING")])).result()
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


def predict(wh: BigQueryWarehouse, args) -> None:
    """What GET /fault-risk returns, straight from BigQuery ML."""
    for row in fault_risk(wh):
        print(row)


def sandbox(wh: BigQueryWarehouse, args) -> None:
    """Everything that works without a billing account, in one go."""
    # Sandbox partitions expire at 60 days old; stay clear of the edge.
    args.days = min(args.days, 55)
    dataset = wh._bq.Dataset(wh.dataset)
    dataset.location = args.location
    wh.client.create_dataset(dataset, exists_ok=True)
    for step in (load, train, predict, benchmark):
        print(f"--- {step.__name__}", flush=True)
        step(wh, args)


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
            "benchmark": benchmark, "predict": predict, "sandbox": sandbox,
            "stream-stats": stream_stats}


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
