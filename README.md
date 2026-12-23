# Fleet Data & AI Platform

Streaming and batch data platform for a robot fleet on Google Cloud: telemetry through
Pub/Sub and Dataflow into BigQuery, a fault-prediction model, and an API that also answers
plain-English questions with checked SQL.

The telemetry is **simulated**. The fleet (8 robots, their ids and messages) comes from
[fleet-management-backend](https://github.com/SvshSingh/fleet-management-backend).

```mermaid
flowchart LR
  R[8 simulated robots] --> PS[Pub/Sub]
  PS --> DF[Dataflow: validate, de-duplicate, window]
  DF -->|every valid event| RAW[(telemetry_raw)]
  DF -->|de-duplicated| T[(telemetry)]
  DF -->|per robot per minute| M[(robot_minute)]
  DF -->|bad records| DL[(dead_letter)]
  T -->|nightly query| K[(kpi_daily)]
  M --> ML[BigQuery ML fault model]
  K & ML --> API[FastAPI on Cloud Run]
  G[Gemini] <-->|question / SQL| API
```

## Results

| What | Result | Where measured |
|---|---|---|
| Fault model on unseen days | precision 0.51, recall 0.477 (38 of 54 breakdowns got a warning in the hour before) | Local, 60 simulated days |
| Same, using a temperature limit alone | precision 0.465, recall 0.291 (26 of 54) | Local, same days |
| Fault model in BigQuery ML | not run yet | `results/ml_bigquery.json` |
| Streaming rate and latency | not run yet | `results/streaming.json` |
| Bytes scanned, before and after partitioning | not run yet | `results/benchmark.json` |
| Question-to-SQL accuracy, 20 questions | not run yet | `results/ask_eval.json` |

About 30% of simulated faults come without any warning, so no model could catch them all.
How faults are simulated is described in `fleet/simulator.py`. These figures show that the
method works on this simulation; they say nothing about real robots.

## Run it on Google Cloud

In [Cloud Shell](https://shell.cloud.google.com), with a project that has billing and a
**budget alert** set:

```bash
git clone https://github.com/SvshSingh/fleet-data-ai-platform && cd fleet-data-ai-platform
python3 -m venv .venv && . .venv/bin/activate && pip install -r requirements-dev.txt
gcloud config set project YOUR_PROJECT
bash infra/setup.sh                      # tables, topic, 60 days of history
bash infra/deploy.sh                     # model, nightly query, API
bash infra/stream.sh                     # 10 minutes of streaming, then stops itself
python -m tools.bq benchmark --project YOUR_PROJECT
bash infra/teardown.sh                   # delete everything
```

Only the streaming job costs money by the hour. `infra/stream.sh` stops it on exit, also after
an error or Ctrl+C; if Cloud Shell itself disconnects, check the Dataflow page.

## Run it locally

No cloud account needed: the same SQL runs on DuckDB.

```bash
pip install -r requirements-dev.txt
python -m ml.train_local --seed 11       # builds local.duckdb, trains, prints the metrics
LOCAL_DB=local.duckdb uvicorn api.main:app
curl localhost:8000/fault-risk
pytest
```

`POST /ask` needs Gemini, so it only works with a Google Cloud project.

## Why it is built this way

- **Pub/Sub** separates robots from processing: while the pipeline is down, messages wait
  (up to a day here) and are not lost.
- **Dataflow** handles event time, late data and de-duplication. Pub/Sub can deliver twice, so
  each event gets an id from robot, session and sequence number, and copies within 10 minutes
  are dropped. Raw events are kept, so the clean table can be checked and rebuilt.
- **Bad records** go to `dead_letter` with the reason. One broken robot cannot stop the stream.
- **BigQuery** tables are partitioned by day and clustered by robot, because nearly every
  query filters on those.
- **Training and prediction share one query** (`sql/fault_features.sql`), so they cannot drift
  apart. The split is by time: a random split would put moments from the same breakdown on both
  sides and overstate the result.
- **Model-written SQL is never trusted.** It is parsed; anything but one `SELECT` on two allowed
  tables with real columns is rejected (`api/sql_guard.py`). Behind that, the service account
  can only read, and every query has a byte limit.
- **Cloud Run** scales to zero. The API is private, since a public one would let anyone spend
  the Gemini quota.

## Limits

- Dead-letter records are stored but not replayed automatically.
- A duplicate that arrives more than 10 minutes late gets through; `tools.bq stream-stats`
  shows clean against distinct events.
- The question-to-SQL layer can return a valid query that answers the wrong question. The
  response always includes the SQL so it can be checked.

Moving an existing PostgreSQL and Kafka setup to this design: [docs/migration.md](docs/migration.md).
