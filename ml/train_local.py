"""Build a local warehouse from simulated history, then train and evaluate the model.

    python -m ml.train_local --days 60

Same SQL, features, split and algorithm as the BigQuery ML path, so the whole flow can
be checked before spending anything.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from datetime import UTC, date, datetime
from pathlib import Path

from fleet.schema import TELEMETRY_FIELDS, validate
from fleet.simulator import simulate
from fleet.warehouse import LocalWarehouse, load_sql
from ml.evaluate import FEATURES, LABEL, cutoffs, report, split_of
from ml.predict import local_score

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def build(wh: LocalWarehouse, days: float, seed: int = 7, start: float = 1_790_812_800) -> int:
    """start is fixed (2026-10-01) so that results are reproducible."""
    import pandas as pd

    events = pd.DataFrame([validate(e) for e in simulate(start, days * 86400, 30, seed)],
                          columns=list(TELEMETRY_FIELDS))
    events["event_ts"] = pd.to_datetime(events["event_ts"], utc=True, format="ISO8601")
    wh.con.register("events", events)
    wh.con.execute("CREATE OR REPLACE TABLE telemetry AS SELECT * FROM events")
    wh.con.unregister("events")
    materialise(wh)
    return len(events)


def materialise(wh: LocalWarehouse) -> None:
    import sqlglot

    minute = sqlglot.transpile(load_sql("robot_minute"), read="bigquery", write="duckdb")[0]
    wh.con.execute(f"CREATE OR REPLACE TABLE robot_minute AS SELECT *, now() AS emitted_at "
                   f"FROM ({minute})")
    kpi = sqlglot.transpile(load_sql("kpi_daily"), read="bigquery", write="duckdb")[0]
    first, last = wh.con.execute(
        "SELECT min(event_ts)::DATE, max(event_ts)::DATE FROM telemetry").fetchone()
    wh.con.execute(f"CREATE OR REPLACE TABLE kpi_daily AS {kpi}",
                   {"first_day": first, "last_day": last})


def train(wh: LocalWarehouse) -> tuple[dict, dict]:
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler

    rows = [r for r in wh.query(load_sql("fault_features"), {"since": EPOCH})
            if r["label_complete"]]
    cuts = cutoffs(min(r["minute"] for r in rows), max(r["minute"] for r in rows))
    for r in rows:
        r["split"] = split_of(r["minute"], cuts)
    fit = [r for r in rows if r["split"] == "train"]
    scaler = StandardScaler().fit([[r[f] for f in FEATURES] for r in fit])
    clf = LogisticRegression(max_iter=1000).fit(
        scaler.transform([[r[f] for f in FEATURES] for r in fit]), [r[LABEL] for r in fit])
    model = {"features": FEATURES, "intercept": float(clf.intercept_[0]),
             "coef": clf.coef_[0].tolist(), "mean": scaler.mean_.tolist(),
             "scale": scaler.scale_.tolist()}
    for r in rows:
        r["p"] = local_score(model, r)
    metrics = {"model": report(rows),
               # What a rule on the temperature gauge alone would have achieved.
               "baseline_temp_rule": report(rows, score="temp_15m"),
               "train_snapshots": len(fit)}
    model["threshold"] = metrics["model"]["threshold"]
    return model, metrics


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--days", type=float, default=60)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--db", default="local.duckdb")
    a = p.parse_args()
    Path("results").mkdir(exist_ok=True)
    if os.path.exists(a.db):
        os.remove(a.db)
    began = time.monotonic()
    wh = LocalWarehouse(a.db)
    count = build(wh, a.days, a.seed)
    model, metrics = train(wh)
    metrics |= {"events": count, "days": a.days, "seed": a.seed, "data": "simulated",
                "where": "local (DuckDB + scikit-learn)", "run_on": date.today().isoformat(),
                "seconds": round(time.monotonic() - began, 1)}
    Path("results/model_local.json").write_text(json.dumps(model, indent=2) + "\n")
    Path("results/ml_local.json").write_text(json.dumps(metrics, indent=2) + "\n")
    print(json.dumps(metrics, indent=2))


if __name__ == "__main__":
    main()
