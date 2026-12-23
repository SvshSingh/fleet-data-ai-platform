import json
from datetime import UTC, datetime

import apache_beam as beam
import pytest
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions
from apache_beam.testing.test_pipeline import TestPipeline
from apache_beam.testing.test_stream import TestStream
from apache_beam.testing.util import assert_that, equal_to
from apache_beam.transforms.window import TimestampedValue

from fleet.schema import InvalidEvent, validate
from fleet.simulator import simulate
from fleet.warehouse import LocalWarehouse, load_sql
from pipeline.transforms import DEAD, VALID, DropDuplicates, ParseAndValidate, PerRobotMinute

T0 = 1_790_812_800
GOOD = next(simulate(T0, 30))


def streaming():
    options = PipelineOptions()
    options.view_as(StandardOptions).streaming = True
    return TestPipeline(options=options)


@pytest.mark.parametrize("change", [
    {"battery": "full"}, {"battery": 940}, {"battery": True}, {"battery": float("nan")},
    {"status": "flying"}, {"seq": 0}, {"seq": None}, {"robot_id": ""}, {"ts": 5}, {"ts": 3.9e9},
])
def test_validate_rejects(change):
    with pytest.raises(InvalidEvent):
        validate({**GOOD, **change}, now=datetime.fromtimestamp(T0, UTC))


def test_same_sample_same_id_but_restart_gets_a_new_one():
    now = datetime.fromtimestamp(T0, UTC)
    assert validate(GOOD, now)["event_id"] == validate(dict(GOOD), now)["event_id"]
    assert validate(GOOD, now)["event_id"] != validate({**GOOD, "session": "b"}, now)["event_id"]


def test_bad_payloads_go_to_dead_letter_and_good_ones_pass():
    past = {**GOOD, "ts": T0 - 86400 * 30}
    payloads = [json.dumps(past).encode(), b"\xff\xfe", b'{"robot', b"[1]",
                json.dumps({**past, "battery": 940}).encode()]
    with TestPipeline() as p:
        out = (p | beam.Create(payloads)
               | beam.ParDo(ParseAndValidate(), ).with_outputs(DEAD, main=VALID))
        assert_that(out[VALID] | beam.Map(lambda e: e["robot_id"]), equal_to(["r1"]), "valid")
        assert_that(out[DEAD] | beam.Map(lambda d: d["error"].split(":")[0]),
                    equal_to(["UnicodeDecodeError", "JSONDecodeError",
                              "InvalidEvent", "InvalidEvent"]), "dead")


def event(seq, offset, battery=50.0):
    return TimestampedValue(
        {"event_id": f"r1:s:{seq}", "robot_id": "r1", "status": "idle", "battery": battery,
         "motor_temp_c": 40.0, "vibration_g": 0.2}, T0 + offset)


def test_redelivered_event_is_dropped():
    stream = (TestStream().advance_watermark_to(T0)
              .add_elements([event(1, 0), event(2, 5)])
              .add_elements([event(1, 0)])
              .advance_watermark_to_infinity())
    with streaming() as p:
        out = p | stream | DropDuplicates() | beam.Map(lambda e: e["event_id"])
        assert_that(out, equal_to(["r1:s:1", "r1:s:2"]))


def test_late_event_re_emits_a_complete_minute_and_too_late_is_dropped():
    stream = (TestStream().advance_watermark_to(T0)
              .add_elements([event(1, 0, 60.0), event(2, 30, 50.0)])
              .advance_watermark_to(T0 + 70)       # the minute closes
              .add_elements([event(3, 40, 40.0)])  # late, within 2 minutes
              .advance_watermark_to(T0 + 600)
              .add_elements([event(4, 50, 10.0)])  # beyond allowed lateness
              .advance_watermark_to_infinity())
    with streaming() as p:
        out = (p | stream | PerRobotMinute()
               | beam.Map(lambda r: (r["samples"], r["avg_battery"], r["min_battery"])))
        assert_that(out, equal_to([(2, 55.0, 50.0), (3, 50.0, 40.0)]))


def test_stream_and_batch_aggregates_agree():
    """robot_minute is filled by Beam live and by SQL for history; they must match."""
    import pandas as pd

    clean = [validate(e) for e in simulate(T0 - 86400 * 30, 1800, step_s=10)]
    wh = LocalWarehouse()
    frame = pd.DataFrame(clean)
    frame["event_ts"] = pd.to_datetime(frame["event_ts"], utc=True, format="ISO8601")
    wh.con.register("frame", frame)
    wh.con.execute("CREATE TABLE telemetry AS SELECT * FROM frame")

    def key(r):
        minute = r["minute"]
        if isinstance(minute, str):
            minute = datetime.fromisoformat(minute)
        return (r["robot_id"], int(minute.timestamp()),
                r["samples"], r["error_samples"], r["active_samples"],
                *(round(r[c], 6) for c in
                  ("avg_battery", "min_battery", "avg_motor_temp_c", "avg_vibration_g")))

    expected = [key(r) for r in wh.query(load_sql("robot_minute"))]
    assert len(expected) == 8 * 30
    with TestPipeline() as p:
        out = (p | beam.Create(clean)
               | beam.Map(lambda e: TimestampedValue(
                   e, datetime.fromisoformat(e["event_ts"]).timestamp()))
               | PerRobotMinute() | beam.Map(key))

        def same_rows(actual):
            # A runner may repeat a finished minute unchanged when it closes the window;
            # it must never emit a different one.
            assert set(actual) == set(expected), set(actual) ^ set(expected)

        assert_that(out, same_rows)
