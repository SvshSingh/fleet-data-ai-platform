import json
from datetime import UTC, date, datetime, timedelta

import pandas as pd

from eval.run_eval import QUESTIONS, evaluate, load, matches
from fleet.warehouse import LocalWarehouse, load_sql
from ml.evaluate import LABEL, best_threshold, confusion, fault_recall, split_of
from ml.train_local import EPOCH, train

DAY = datetime(2026, 11, 2, tzinfo=UTC)


def kpis(samples):
    wh = LocalWarehouse()
    frame = pd.DataFrame([{"robot_id": "r1", "robot_type": "picker", "event_ts": ts,
                           "status": s, "battery": 50.0, "motor_temp_c": 40.0}
                          for ts, s in samples])
    wh.con.register("frame", frame)
    wh.con.execute("CREATE TABLE telemetry AS SELECT * FROM frame")
    return wh.query(load_sql("kpi_daily"), {"first_day": DAY.date(), "last_day": DAY.date()})


def test_one_long_breakdown_is_one_fault():
    rows = kpis([(DAY + timedelta(minutes=i), s) for i, s in
                 enumerate(["idle", "error", "error", "error", "maintenance", "idle", "error",
                            "idle"])])
    assert [(r["faults"], r["samples"], r["uptime_pct"]) for r in rows] == [(2, 8, 37.5)]


def test_fault_across_midnight_counts_once_for_the_day_it_began():
    rows = kpis([(DAY - timedelta(minutes=1), "error"), (DAY, "error"),
                 (DAY + timedelta(minutes=1), "idle")])
    assert [(r["day"], r["faults"]) for r in rows] == [(date(2026, 11, 2), 0)]


def test_label_looks_forward_only_and_features_never_see_the_future(warehouse):
    rows = warehouse.query(load_sql("fault_features"), {"since": EPOCH})
    cut = min(r["minute"] for r in rows) + timedelta(hours=30)
    # Rebuild from data that ends at the cut: features up to it must not change.
    past = LocalWarehouse()
    past.con.register("m", warehouse.con.execute("SELECT * FROM robot_minute").df())
    past.con.execute("CREATE TABLE robot_minute AS SELECT * FROM m WHERE minute <= ?", [cut])
    before = {(r["robot_id"], r["minute"]): r
              for r in past.query(load_sql("fault_features"), {"since": EPOCH})}
    checked = 0
    for r in rows:
        if r["minute"] <= cut:
            twin = before[r["robot_id"], r["minute"]]
            assert all(abs(r[f] - twin[f]) < 1e-9 for f in ("temp_15m", "temp_rise", "vib_rise"))
            assert r["recent_fault"] == twin["recent_fault"]
            checked += 1
    assert checked > 500


def test_labels_match_the_raw_events(warehouse):
    errors = {}
    for r in warehouse.query("SELECT robot_id, minute FROM robot_minute WHERE error_samples > 0"):
        errors.setdefault(r["robot_id"], []).append(r["minute"])
    rows = warehouse.query(load_sql("fault_features"), {"since": EPOCH})
    assert any(r[LABEL] for r in rows)
    for r in rows:
        ahead = any(r["minute"] < e <= r["minute"] + timedelta(hours=1)
                    for e in errors.get(r["robot_id"], []))
        assert r[LABEL] == ahead


def test_splits_do_not_touch():
    cuts = (DAY, DAY + timedelta(days=5))
    assert split_of(DAY - timedelta(hours=4), cuts) == "train"
    assert split_of(DAY - timedelta(hours=1), cuts) is None
    assert split_of(DAY, cuts) == "validation"
    assert split_of(DAY + timedelta(days=5), cuts) == "test"


def test_metrics_on_a_case_worked_by_hand():
    rows = [{"robot_id": "r1", "minute": DAY + timedelta(minutes=10 * i), "p": p, LABEL: y}
            for i, (p, y) in enumerate([(.9, 1), (.2, 1), (.8, 0), (.1, 0), (.1, 0), (.3, 1)])]
    assert confusion(rows, 0.5) | {"f1": 0} == {
        "precision": 0.5, "recall": 0.333, "f1": 0, "tp": 1, "fp": 1, "fn": 2, "snapshots": 6}
    assert fault_recall(rows, 0.5) == {"faults": 2, "warned": 1, "share_warned": 0.5}
    assert best_threshold(rows) == 0.2


def test_training_runs_end_to_end(warehouse):
    model, metrics = train(warehouse)
    assert 0 < model["threshold"] < 1
    assert metrics["model"]["test"]["snapshots"] > 100


class Scripted:
    """Stands in for Gemini: replays fixed answers."""

    def __init__(self, answers):
        self.answers, self.prompts = list(answers), []

    def draft(self, prompt):
        from api.ask import Draft
        self.prompts.append(prompt)
        return Draft(sql=self.answers.pop(0) or "", reason="scripted")


def test_eval_scores_reference_answers_100_and_wrong_ones_0(warehouse):
    questions, _ = load(warehouse)
    assert len(questions) == len(json.loads(QUESTIONS.read_text(encoding="utf-8"))) == 20
    good = evaluate(warehouse, Scripted(q["sql"] for q in questions))
    assert [r for r in good["results"] if not r["correct"]] == []
    bad = evaluate(warehouse, Scripted("SELECT -1.5 AS x" for _ in range(40)))
    assert bad["correct"] == 0


def test_matches_ignores_order_and_extra_columns_but_not_values():
    want = [{"a": "r1", "b": 1.0}, {"a": "r2", "b": 2}]
    assert matches(want, [{"x": 2.0, "y": "r2", "z": 9}, {"x": 1, "y": "r1", "z": 9}])
    assert not matches(want, [{"x": 2.0, "y": "r2"}, {"x": 3, "y": "r1"}])
