# Real-Time CDC Lakehouse Pipeline

A production-pattern data engineering pipeline: change data capture from a
live Postgres database, streamed through Kafka, transformed by Spark into an
Iceberg lakehouse, modeled with dbt, and orchestrated by Airflow — with data
quality tests and failure alerting built in.

This isn't a "read a CSV, write to a database" tutorial project. It mirrors
the architecture real companies run in production, at a smaller scale.

## Architecture

```
Postgres (OLTP) → Debezium + Kafka (CDC) → Spark Structured Streaming
    → Iceberg on MinIO (REST catalog) → Trino → dbt → Airflow
```

- **Postgres** — source of truth, with logical replication enabled
- **Debezium + Kafka** (KRaft mode) — captures every insert/update/delete as
  a change event, in near real-time, without extra load on the source DB
- **Spark Structured Streaming** — consumes the CDC stream, deduplicates
  same-key events within a microbatch, and upserts into Iceberg via `MERGE INTO`
- **Iceberg + MinIO** — the lakehouse storage layer, with a REST catalog for
  schema/snapshot management
- **Trino** — fast interactive SQL engine for querying the lakehouse
- **dbt** — staging models, a business-facing mart, and automated data
  quality tests (including one that caught a real bad row — see below)
- **Airflow** — schedules `dbt run` + `dbt test` hourly, with a row-count
  sanity check between Postgres and Iceberg, retries, and failure alerting

## Running it locally

```bash
docker compose up -d
python seed.py       # one-time baseline data
python mutate.py     # simulates live application traffic
```

Detailed step-by-step setup for each layer is in `/docs`:
[Day 1 — Postgres](docs/DAY1_README.md) ·
[Day 2 — Kafka/Debezium](docs/DAY2_README.md) ·
[Day 3 — Spark/Iceberg](docs/DAY3_README.md) ·
[Day 4 — Trino/dbt](docs/DAY4_README.md) ·
[Day 5 — Airflow](docs/DAY5_README.md)

## Notable engineering challenges (and how they were resolved)

Real infrastructure has real failure modes. A few worth highlighting:

- **Debezium's default decimal encoding.** Postgres `NUMERIC` columns are
  encoded as base64 binary by default, not plain numbers — silently
  corrupting `total_amount` downstream until `decimal.handling.mode: double`
  was set on the connector.
- **MinIO's path-style addressing.** Both Spark's and the Iceberg REST
  catalog's S3 clients default to virtual-hosted-style bucket addressing
  (`bucket.endpoint`), which MinIO doesn't support — each needed
  `s3.path-style-access=true` set independently.
- **Deduplication within a CDC microbatch.** A naive `MERGE INTO` fails if
  the same row changes twice within one streaming trigger window. The
  pipeline uses a windowed `row_number()` to keep only the latest event per
  key before merging.
- **A stale root-owned directory surviving multiple container recreations.**
  A single-file Docker bind mount silently became a directory on Windows;
  deleting the compose mount didn't remove it because it lived inside a
  *named volume*, not the container filesystem — and it was owned by root,
  invisible to the non-root Airflow process trying to clean it up.

## Data quality in action

The dbt test suite isn't decorative — it was verified to actually catch bad
data: a deliberately-inserted row with an invalid `status` value was caught
by the `accepted_values` test, and Airflow's row-count check is designed to
catch a silently-stalled Spark job before it produces stale-looking-fresh
dashboards.

## Tech stack
Postgres 16 · Debezium 2.7 · Apache Kafka 3.7 (KRaft mode) · Apache Spark 3.5
(Structured Streaming) · Apache Iceberg 1.8 · MinIO · Trino · dbt-core 1.12 ·
Apache Airflow 3.3 · Docker Compose