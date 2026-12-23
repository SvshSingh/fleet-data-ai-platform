"""Pub/Sub -> Dataflow -> BigQuery.

    python -m pipeline.main --project P --subscription fleet-telemetry-dataflow \
        --runner DataflowRunner --region asia-south1 --streaming --setup_file ./setup.py
"""

from __future__ import annotations

import argparse
import logging
from datetime import UTC, datetime

import apache_beam as beam
from apache_beam.io.gcp.bigquery import BigQueryDisposition, WriteToBigQuery
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions

from pipeline.transforms import DEAD, VALID, DropDuplicates, ParseAndValidate, PerRobotMinute


def _stamp(field: str):
    return lambda row: {**row, field: datetime.now(UTC).isoformat()}


def _write(table: str):
    # Tables come from sql/ddl.sql. CREATE_NEVER, because a table Beam created would
    # silently lack the partitioning and clustering.
    return WriteToBigQuery(
        table,
        method=WriteToBigQuery.Method.STREAMING_INSERTS,
        create_disposition=BigQueryDisposition.CREATE_NEVER,
        write_disposition=BigQueryDisposition.WRITE_APPEND,
    )


def run(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--subscription", required=True)
    p.add_argument("--dataset", default="fleet")
    args, rest = p.parse_known_args(argv)
    options = PipelineOptions(rest, save_main_session=False)
    options.view_as(StandardOptions).streaming = True
    project = options.get_all_options()["project"]
    if not project:
        p.error("--project is required")
    dataset = f"{project}:{args.dataset}"

    with beam.Pipeline(options=options) as pipe:
        payloads = pipe | "Read" >> beam.io.ReadFromPubSub(
            subscription=f"projects/{project}/subscriptions/{args.subscription}",
            timestamp_attribute="event_ts",  # event time, not arrival time
        )
        parsed = payloads | "Validate" >> beam.ParDo(ParseAndValidate()).with_outputs(
            DEAD, main=VALID)

        parsed[DEAD] | "WriteDead" >> _write(f"{dataset}.dead_letter")
        (parsed[VALID]
         | "StampRaw" >> beam.Map(_stamp("ingested_at"))
         | "WriteRaw" >> _write(f"{dataset}.telemetry_raw"))

        clean = parsed[VALID] | "Dedup" >> DropDuplicates()
        (clean
         | "StampClean" >> beam.Map(_stamp("processed_at"))
         | "WriteClean" >> _write(f"{dataset}.telemetry"))
        (clean
         | "PerMinute" >> PerRobotMinute()
         | "StampMinute" >> beam.Map(_stamp("emitted_at"))
         | "WriteMinute" >> _write(f"{dataset}.robot_minute"))


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()
