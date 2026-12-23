"""FastAPI service on Cloud Run: fleet KPIs, fault risk and plain-English questions."""

from __future__ import annotations

from datetime import date, timedelta
from functools import lru_cache
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from api.ask import LLM, Gemini, ask
from fleet.warehouse import QueryTooExpensive, Warehouse, from_env
from ml.predict import fault_risk

app = FastAPI(title="Fleet Data & AI Platform")


@lru_cache
def get_warehouse() -> Warehouse:
    return from_env()


@lru_cache
def get_llm() -> LLM:
    return Gemini()


Db = Annotated[Warehouse, Depends(get_warehouse)]


class Question(BaseModel):
    question: str = Field(min_length=3, max_length=500)


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/kpis")
def kpis(db: Db, days: Annotated[int, Query(ge=1, le=90)] = 7, robot_id: str | None = None):
    newest = db.query("SELECT MAX(day) AS day FROM kpi_daily")[0]["day"]
    if newest is None:
        return []
    params: dict = {"since": newest - timedelta(days=days - 1)}
    where = "day >= @since"
    if robot_id:
        where += " AND robot_id = @robot_id"
        params["robot_id"] = robot_id
    return db.query(f"SELECT * FROM kpi_daily WHERE {where} ORDER BY day, robot_id", params)


@app.get("/fault-risk")
def risk(db: Db):
    """Probability that each running robot breaks down within the next hour.

    A robot that is already in error has nothing to predict; its row is from before."""
    return fault_risk(db)


@app.post("/ask")
def question(body: Question, db: Db, llm: Annotated[LLM, Depends(get_llm)]):
    try:
        return ask(body.question, db, llm, date.today())
    except QueryTooExpensive as exc:
        raise HTTPException(422, "That question would scan too much data; "
                                 "try a shorter period.") from exc
