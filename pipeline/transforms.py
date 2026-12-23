"""Beam transforms: validate, de-duplicate, window. No I/O here, so all of it is testable."""

from __future__ import annotations

import json
import math
from datetime import UTC, datetime

import apache_beam as beam
from apache_beam.transforms import trigger, window
from apache_beam.transforms.deduplicate import DeduplicatePerKey
from apache_beam.utils.timestamp import Duration

from fleet.schema import InvalidEvent, validate

VALID, DEAD = "valid", "dead"
MOVING = ("active", "on_mission")


def _now() -> str:
    return datetime.now(UTC).isoformat()


class ParseAndValidate(beam.DoFn):
    """bytes -> clean event on the main output, or a dead-letter row on DEAD."""

    def process(self, payload: bytes):
        try:
            event = validate(json.loads(payload.decode("utf-8")))
        except (UnicodeDecodeError, json.JSONDecodeError, InvalidEvent) as exc:
            yield beam.pvalue.TaggedOutput(DEAD, {
                "received_at": _now(),
                "error": f"{type(exc).__name__}: {exc}"[:500],
                "payload": payload.decode("utf-8", "replace")[:10_000],
            })
            return
        yield event


class DropDuplicates(beam.PTransform):
    """Keep the first copy of each event_id seen within `minutes` of processing time.

    Pub/Sub delivers at least once and robots resend after a reconnect. State expires
    after the window, so memory stays bounded; a copy arriving later than that is
    caught by the duplicate check in tools/measure.py, not here.
    """

    def __init__(self, minutes: int = 10):
        super().__init__()
        self.minutes = minutes

    def expand(self, events):
        return (
            events
            | "KeyById" >> beam.Map(lambda e: (e["event_id"], e))
            | "FirstOnly" >> DeduplicatePerKey(processing_time_duration=Duration(self.minutes * 60))
            | "DropKey" >> beam.Values()
        )


class MinuteStats(beam.CombineFn):
    """Mergeable per-robot aggregate: only sums, counts and extremes."""

    def create_accumulator(self):
        return (0, 0, 0, 0.0, math.inf, 0.0, 0.0)

    def add_input(self, acc, e):
        n, errors, active, battery, low, temp, vib = acc
        return (n + 1, errors + (e["status"] == "error"),
                active + (e["status"] in MOVING), battery + e["battery"],
                min(low, e["battery"]), temp + e["motor_temp_c"], vib + e["vibration_g"])

    def merge_accumulators(self, accs):
        n, errors, active, battery, low, temp, vib = zip(*accs, strict=True)
        return (sum(n), sum(errors), sum(active), sum(battery), min(low), sum(temp), sum(vib))

    def extract_output(self, acc):
        n, errors, active, battery, low, temp, vib = acc
        if not n:
            return None
        return {"samples": n, "error_samples": errors, "active_samples": active,
                "avg_battery": battery / n,
                "min_battery": low, "avg_motor_temp_c": temp / n, "avg_vibration_g": vib / n}


class _ToRow(beam.DoFn):
    def process(self, item, win=beam.DoFn.WindowParam):
        robot_id, stats = item
        yield {"robot_id": robot_id,
               "minute": win.start.to_utc_datetime(has_tz=True).isoformat(), **stats}


class PerRobotMinute(beam.PTransform):
    """One row per robot per event-time minute.

    Late events (up to `lateness_s`) re-fire the window with a complete, accumulated
    row, and closing the window may repeat the last row unchanged. The table is therefore
    append-only with repeats; readers take the newest row per (robot_id, minute), as
    sql/fault_features.sql does.
    """

    def __init__(self, lateness_s: int = 120):
        super().__init__()
        self.lateness_s = lateness_s

    def expand(self, events):
        return (
            events
            | "Minute" >> beam.WindowInto(
                window.FixedWindows(60),
                trigger=trigger.AfterWatermark(late=trigger.AfterCount(1)),
                accumulation_mode=trigger.AccumulationMode.ACCUMULATING,
                allowed_lateness=self.lateness_s)
            | "ByRobot" >> beam.Map(lambda e: (e["robot_id"], e))
            | "Stats" >> beam.CombinePerKey(MinuteStats())
            | "Row" >> beam.ParDo(_ToRow())
        )
