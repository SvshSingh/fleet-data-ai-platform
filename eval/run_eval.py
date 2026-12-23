"""Accuracy of the question-to-SQL layer on 20 questions, by comparing results, not SQL.

    GOOGLE_CLOUD_PROJECT=... python -m eval.run_eval --db local.duckdb

Gemini writes the SQL; it runs on the local copy of the data, so only the model calls cost
anything. Two questions have no answer in the data (one asks for a delete): the right
result there is a refusal.
"""

from __future__ import annotations

import argparse
import json
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

from api.ask import LLM, Gemini, ask
from fleet.warehouse import LocalWarehouse, Warehouse

QUESTIONS = Path(__file__).with_name("questions.json")


def load(wh: Warehouse) -> tuple[list[dict], object]:
    last = wh.query("SELECT MAX(day) AS day FROM kpi_daily")[0]["day"]
    text = QUESTIONS.read_text(encoding="utf-8")
    text = text.replace("{last_day}", last.isoformat())
    text = text.replace("{week_ago}", (last - timedelta(days=6)).isoformat())
    return json.loads(text), last


def _cell(value: object) -> object:
    if isinstance(value, (int, float, Decimal)) and not isinstance(value, bool):
        return round(float(value), 1)
    return str(value)


def matches(expected: list[dict], actual: list[dict]) -> bool:
    """Same rows in any order. Extra columns are fine if every expected value is there."""
    if len(expected) != len(actual):
        return False
    left = [[_cell(v) for v in row.values()] for row in actual]
    for row in expected:
        want = [_cell(v) for v in row.values()]
        hit = next((r for r in left if all(w in r for w in want)), None)
        if hit is None:
            return False
        left.remove(hit)
    return True


def evaluate(wh: Warehouse, llm: LLM) -> dict:
    questions, today = load(wh)
    results = []
    for item in questions:
        try:
            got = ask(item["q"], wh, llm, today)
            if item["sql"] is None:
                correct = not got["answered"]
            else:
                correct = got["answered"] and matches(wh.query(item["sql"]), got["rows"])
            results.append({"q": item["q"], "correct": correct, "sql": got["sql"]})
        except Exception as exc:  # a crash is a wrong answer, not the end of the run
            results.append({"q": item["q"], "correct": False, "error": repr(exc)[:300]})
    right = sum(r["correct"] for r in results)
    return {"correct": right, "total": len(results), "accuracy": right / len(results),
            "results": results}


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--db", default="local.duckdb")
    out = evaluate(LocalWarehouse(p.parse_args().db, read_only=True), Gemini())
    Path("results/ask_eval.json").write_text(json.dumps(out, indent=2) + "\n")
    print(f"{out['correct']}/{out['total']} correct")
    for r in out["results"]:
        if not r["correct"]:
            print("WRONG:", r)
