"""Splitting, threshold choice and metrics, shared by the local and BigQuery ML models."""

from __future__ import annotations

from datetime import datetime, timedelta

FEATURES = [
    "temp_15m", "temp_rise", "vib_15m", "vib_rise", "activity_15m", "battery", "recent_fault",
]
LABEL = "fault_next_hour"


def cutoffs(first: datetime, last: datetime) -> tuple[datetime, datetime]:
    """60% train, 20% validation, 20% test, in time order.

    A random split would put snapshots ten minutes apart, from the same breakdown, on
    both sides and overstate the result.
    """
    span = last - first
    return first + span * 0.6, first + span * 0.8


def split_of(minute: datetime, cuts: tuple[datetime, datetime]) -> str | None:
    """Drops the 3 hours before each cut: their labels and features straddle it."""
    for name, cut in zip(("train", "validation"), cuts, strict=True):
        if minute < cut - timedelta(hours=3):
            return name
        if minute < cut:
            return None
    return "test"


def confusion(rows: list[dict], threshold: float, score: str = "p") -> dict:
    tp = sum(r[score] >= threshold and r[LABEL] == 1 for r in rows)
    fp = sum(r[score] >= threshold and r[LABEL] == 0 for r in rows)
    fn = sum(r[score] < threshold and r[LABEL] == 1 for r in rows)
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"precision": round(precision, 3), "recall": round(recall, 3), "f1": round(f1, 3),
            "tp": tp, "fp": fp, "fn": fn, "snapshots": len(rows)}


def best_threshold(validation: list[dict], score: str = "p") -> float:
    """Highest F1 on validation data; the test set plays no part in the choice."""
    values = sorted({round(r[score], 3) for r in validation})
    step = max(1, len(values) // 200)
    return max(values[::step], key=lambda t: confusion(validation, t, score)["f1"])


def fault_recall(rows: list[dict], threshold: float, score: str = "p") -> dict:
    """Share of separate breakdowns that got at least one alert in the hour before."""
    caught: list[bool] = []
    previous: dict[str, datetime] = {}
    for r in sorted((r for r in rows if r[LABEL] == 1), key=lambda r: (r["robot_id"], r["minute"])):
        before = previous.get(r["robot_id"])
        if before is None or r["minute"] - before > timedelta(minutes=10):
            caught.append(False)
        previous[r["robot_id"]] = r["minute"]
        caught[-1] = caught[-1] or r[score] >= threshold
    return {"faults": len(caught), "warned": sum(caught),
            "share_warned": round(sum(caught) / len(caught), 3) if caught else 0.0}


def report(rows: list[dict], score: str = "p") -> dict:
    """rows need: robot_id, minute, split, the label and a score."""
    parts = {s: [r for r in rows if r["split"] == s] for s in ("validation", "test")}
    threshold = best_threshold(parts["validation"], score)
    test = parts["test"]
    return {"threshold": threshold, "test": confusion(test, threshold, score),
            "test_faults": fault_recall(test, threshold, score),
            "test_base_rate": round(sum(r[LABEL] for r in test) / len(test), 3)}
