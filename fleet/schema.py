"""One definition of the telemetry contract, shared by the simulator, Beam and the API."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

STATUSES = {
    "idle", "active", "on_mission", "blocked", "charging", "maintenance", "error", "offline",
}

TELEMETRY_FIELDS = (
    "event_id", "robot_id", "robot_type", "event_ts", "x", "y",
    "status", "battery", "motor_temp_c", "vibration_g",
)

# Tables and columns the question-to-SQL layer may read. Raw events, dead letters
# and ML features are deliberately absent.
QUERYABLE = {
    "telemetry": {
        "event_id": "STRING", "robot_id": "STRING", "robot_type": "STRING",
        "event_ts": "TIMESTAMP", "x": "FLOAT64", "y": "FLOAT64", "status": "STRING",
        "battery": "FLOAT64", "motor_temp_c": "FLOAT64", "vibration_g": "FLOAT64",
    },
    "kpi_daily": {
        "day": "DATE", "robot_id": "STRING", "robot_type": "STRING", "samples": "INT64",
        "uptime_pct": "FLOAT64", "faults": "INT64", "avg_battery": "FLOAT64",
        "min_battery": "FLOAT64", "max_motor_temp_c": "FLOAT64",
    },
}

MAX_FUTURE = timedelta(minutes=5)


class InvalidEvent(ValueError):
    """The record can never be processed; send it to the dead-letter table."""


def _number(event: dict, field: str, low: float, high: float) -> float:
    value = event.get(field)
    # bool is an int in Python, and `"battery": true` is not a battery level.
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise InvalidEvent(f"{field}: expected a number, got {value!r}")
    if not low <= value <= high:  # also rejects NaN
        raise InvalidEvent(f"{field}: {value} outside [{low}, {high}]")
    return float(value)


def validate(event: object, now: datetime | None = None) -> dict:
    """Return a clean event with a deterministic id, or raise InvalidEvent."""
    if not isinstance(event, dict):
        raise InvalidEvent("payload is not a JSON object")
    for field in ("robot_id", "robot_type", "session"):
        if not isinstance(event.get(field), str) or not event[field]:
            raise InvalidEvent(f"{field}: missing or not a string")
    seq = event.get("seq")
    if isinstance(seq, bool) or not isinstance(seq, int) or seq < 1:
        raise InvalidEvent(f"seq: expected a positive integer, got {seq!r}")
    if event.get("status") not in STATUSES:
        raise InvalidEvent(f"status: unknown value {event.get('status')!r}")

    now = now or datetime.now(UTC)
    ts = datetime.fromtimestamp(_number(event, "ts", 1.5e9, 4e9), UTC)
    if ts > now + MAX_FUTURE:
        raise InvalidEvent(f"ts: {ts.isoformat()} is in the future")

    return {
        # session changes when a robot restarts, so (session, seq) identifies one
        # sample for ever: a redelivery matches, a restart does not.
        "event_id": f"{event['robot_id']}:{event['session']}:{seq}",
        "robot_id": event["robot_id"],
        "robot_type": event["robot_type"],
        "event_ts": ts.isoformat(),
        "x": _number(event, "x", -1e5, 1e5),
        "y": _number(event, "y", -1e5, 1e5),
        "status": event["status"],
        "battery": _number(event, "battery", 0, 100),
        "motor_temp_c": _number(event, "motor_temp_c", -40, 200),
        "vibration_g": _number(event, "vibration_g", 0, 50),
    }
