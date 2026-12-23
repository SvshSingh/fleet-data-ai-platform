"""Latest fault risk per robot, from BigQuery ML or from the local model file."""

from __future__ import annotations

import json
import math
from datetime import UTC, datetime, timedelta

from fleet.warehouse import BigQueryWarehouse, Warehouse, load_sql
from ml.evaluate import FEATURES

LATEST = """
SELECT * FROM ({features})
QUALIFY ROW_NUMBER() OVER (PARTITION BY robot_id ORDER BY minute DESC) = 1
"""


def local_score(model: dict, row: dict) -> float:
    z = model["intercept"] + sum(
        c * (row[f] - mean) / scale for f, c, mean, scale in
        zip(FEATURES, model["coef"], model["mean"], model["scale"], strict=True))
    return 1 / (1 + math.exp(-z))


def fault_risk(wh: Warehouse, model_path: str | None = None) -> list[dict]:
    newest = wh.query("SELECT MAX(minute) AS t FROM robot_minute")[0]["t"]
    if newest is None:
        return []
    # Four hours covers the 3-hour look-back and prunes to one or two partitions.
    params = {"since": newest.astimezone(UTC) - timedelta(hours=4)}
    latest = LATEST.format(features=load_sql("fault_features"))
    if isinstance(wh, BigQueryWarehouse):
        rows = wh.query(
            "SELECT robot_id, minute, (SELECT prob FROM UNNEST(predicted_fault_next_hour_probs) "
            f"WHERE label = 1) AS p FROM ML.PREDICT(MODEL fault_model, ({latest}))", params)
        threshold = wh.query("SELECT threshold FROM model_registry "
                             "ORDER BY trained_at DESC LIMIT 1")[0]["threshold"]
    else:
        with open(model_path or "results/model_local.json", encoding="utf-8") as fh:
            model = json.load(fh)
        threshold = model["threshold"]
        rows = [{**r, "p": local_score(model, r)} for r in wh.query(latest, params)]
    return sorted(
        ({"robot_id": r["robot_id"], "as_of": _iso(r["minute"]), "risk": round(r["p"], 3),
          "alert": r["p"] >= threshold} for r in rows),
        key=lambda r: -r["risk"])


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat()
