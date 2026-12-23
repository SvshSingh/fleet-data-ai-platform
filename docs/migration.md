# Moving an on-premise PostgreSQL and Kafka setup to this design

A worked plan for a customer who has robots writing to Kafka, consumers writing to
PostgreSQL, and nightly reports in SQL. It is a design note: this repository has not
carried out such a migration.

## What maps to what

| On premise | Google Cloud | What changes |
|---|---|---|
| Kafka topic | Pub/Sub topic | No partitions to size. Order is not guaranteed unless ordering keys are set; this pipeline does not need it, because it works on event time |
| Consumer offsets | Subscription acknowledgements | To replay, seek the subscription to a time or snapshot |
| Consumer application | Dataflow (Beam) | De-duplication, windows and late data move from custom code to the framework |
| PostgreSQL fact table | BigQuery, partitioned by day, clustered by robot | Indexes go away; filters on the partition and cluster columns take their place |
| PostgreSQL rows updated in place | Append, then read the newest row | BigQuery is poor at many small updates |
| cron and SQL reports | BigQuery scheduled queries | Each run replaces a whole day, so it can be repeated safely |
| Application lookups by key | Stay in PostgreSQL (Cloud SQL) | A warehouse should not serve single-row lookups |

## Order of work

1. **Assess.** List tables, sizes, growth, consumers and report deadlines. Agree with the
   customer how much downtime and data delay is acceptable. Pick one report as the pilot.
2. **Copy history.** Export to files in Cloud Storage and load them (load jobs are free), or
   use Datastream for continuous change capture if tables are updated in place.
3. **Run both.** Bridge Kafka to Pub/Sub (Kafka Connect has a Pub/Sub sink). Both systems get
   every event; the old one is still the one people use.
4. **Compare.** Every day, compare row counts and KPI totals for each robot and day. Agree the
   tolerance before looking at the results. `event_id` makes it possible to list the exact
   missing or extra events.
5. **Switch readers** one report at a time, then producers. The old path stays on for an
   agreed period, so going back means changing a setting.
6. **Switch off** Kafka and the old tables once that period has passed.

## Risks to raise early

- **PostgreSQL SQL that does not carry over:** `DISTINCT ON`, `jsonb` operators and time-zone
  handling differ. BigQuery Migration Service translates much of it; the rest needs tests.
- **Cost model:** a query without a partition filter costs money each time it runs. Set
  `maximum_bytes_billed` and per-user quotas before opening access.
- **Delivery guarantees:** redelivery is normal. A consumer that assumed "exactly once" needs a
  stable event id first, as `fleet/schema.py` builds here.
- **Location and access:** agree the region (data residency) and who may read which dataset
  before any data moves.
