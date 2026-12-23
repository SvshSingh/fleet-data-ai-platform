"""One query interface over BigQuery and a local DuckDB file.

SQL is written once, in BigQuery's dialect. Locally it is translated with sqlglot, so
the KPI and feature queries can be run and tested without a cloud project.
"""

from __future__ import annotations

import os
from datetime import date, datetime
from pathlib import Path
from typing import Any, Protocol

import sqlglot

SQL_DIR = Path(__file__).resolve().parent.parent / "sql"


def load_sql(name: str) -> str:
    return (SQL_DIR / f"{name}.sql").read_text(encoding="utf-8")


class QueryTooExpensive(RuntimeError):
    pass


class Warehouse(Protocol):
    def query(self, sql: str, params: dict[str, Any] | None = None) -> list[dict]: ...


class BigQueryWarehouse:
    def __init__(self, project: str, dataset: str = "fleet", location: str | None = None,
                 max_bytes: int = 1_000_000_000):
        from google.cloud import bigquery

        self._bq = bigquery
        self.client = bigquery.Client(project=project, location=location)
        self.dataset = f"{project}.{dataset}"
        self.max_bytes = max_bytes

    def job(self, sql: str, params: dict[str, Any] | None = None, **config: Any):
        types = {bool: "BOOL", int: "INT64", float: "FLOAT64", str: "STRING",
                 datetime: "TIMESTAMP", date: "DATE"}
        config.setdefault("maximum_bytes_billed", self.max_bytes)
        return self.client.query(sql, job_config=self._bq.QueryJobConfig(
            default_dataset=self.dataset,
            query_parameters=[self._bq.ScalarQueryParameter(k, types[type(v)], v)
                              for k, v in (params or {}).items()],
            **config,
        ))

    def query(self, sql: str, params: dict[str, Any] | None = None) -> list[dict]:
        from google.api_core.exceptions import GoogleAPICallError

        try:
            return [dict(row) for row in self.job(sql, params).result()]
        except GoogleAPICallError as exc:
            if "bytesBilledLimitExceeded" in str(exc) or "bytes billed" in str(exc):
                raise QueryTooExpensive(str(exc)) from exc
            raise


class LocalWarehouse:
    def __init__(self, path: str = ":memory:", read_only: bool = False):
        import duckdb

        self.con = duckdb.connect(path, read_only=read_only)
        self.con.execute("SET TimeZone = 'UTC'")

    def query(self, sql: str, params: dict[str, Any] | None = None) -> list[dict]:
        translated = sqlglot.transpile(sql, read="bigquery", write="duckdb")[0]
        used = {k: v for k, v in (params or {}).items() if f"${k}" in translated}
        # A cursor per query: FastAPI runs handlers on several threads.
        cursor = self.con.cursor()
        cursor.execute("SET TimeZone = 'UTC'")
        result = cursor.execute(translated, used or None)
        names = [c[0] for c in result.description]
        return [dict(zip(names, row, strict=True)) for row in result.fetchall()]


def from_env() -> Warehouse:
    if os.getenv("LOCAL_DB"):
        return LocalWarehouse(os.environ["LOCAL_DB"], read_only=True)
    return BigQueryWarehouse(os.environ["GOOGLE_CLOUD_PROJECT"],
                             os.getenv("DATASET", "fleet"), os.getenv("BQ_LOCATION"),
                             int(os.getenv("MAX_BYTES_BILLED", "1000000000")))
