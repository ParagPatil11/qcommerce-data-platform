# CLAUDE.md — qcommerce-data-platform

Portfolio data-engineering project for **QuickBasket**, a fictional 10-minute grocery
delivery company (12 dark stores in Mumbai, Pune, Bengaluru, Delhi). Every file should be
readable and explainable on its own: clear names, short functions, docstrings that say why.
Full blueprint: `docs/blueprint.md`.

## Stack (pinned)
- Runtime: GitHub Codespaces (2-core, 8 GB) + Docker Compose. Keep memory lean.
- Postgres 17: `oltp` (source app DB), `sim` (generator internals, never ingested),
  `ctl` (pipeline metadata + logs). Airflow metadata lives in database `airflow`.
- MinIO via `cgr.dev/chainguard/minio` (official MinIO images stopped Oct 2025).
  Buckets: landing, bronze, silver, quarantine.
- Airflow 3.4.1, `airflow standalone`, LocalExecutor, TaskFlow API (`from airflow.sdk import dag, task`).
- PySpark 4.3.0 local mode + delta-spark 4.5.0 (Bronze -> Silver).
- dbt-core 1.12.8 + dbt-duckdb 1.11.1 in `/opt/airflow/dbt_venv` (Silver -> Gold); Cosmos 1.16.0 runs dbt in Airflow.
- Snowflake as an optional second dbt target (`--target snowflake`, see docs/snowflake.md).

## Layout
- `generator/` synthetic source data (`python -m generator --help`). `sim.py` is pure logic.
- `common/` settings (env vars `QC_*`) and object storage wrapper (S3 or local folder).
- `ingestion/extractors/` source extractors (postgres, files, Open-Meteo API).
- `spark_jobs/` Bronze -> Silver jobs + shared utils (dedupe, contracts, quarantine, SCD2).
- `contracts/` one YAML data contract per Silver table.
- `dags/` Airflow DAGs. `dbt/qcommerce/` dbt project. `sql/init/` DDL run by Postgres on first start.
- `tests/` pytest (must pass without Docker). `docs/` blueprint, decisions, runbook.

## Rules
1. Metadata-driven: never hard-code a source in a DAG. Sources come from `ctl.ingest_config`;
   watermarks from `ctl.watermarks`; every task writes `ctl.run_log`.
2. Idempotent and rerunnable: a retried task must not duplicate data. Update the watermark
   only after the data is written, in the same transaction as the run_log row.
3. All timestamps are UTC (`timestamptz`); the business day is IST. Normalise mixed-offset
   strings to UTC in Silver.
4. Bad rows go to the `quarantine` bucket with `rule_failed` and `batch_id`; never drop silently.
5. Spark memory: driver <= 1.5 GB, `local[2]`, small shuffle partitions (4).
6. Every design choice gets a short entry in `docs/decisions.md` (what, why, alternative rejected).
7. Code style: ruff (line length 125), type hints, docstrings that explain *why*. Keep functions small.
8. Tests: pure functions get pytest tests; run `make test` and `make lint` before committing.
9. After each step, summarise what was built and why in plain words.

## Injected data problems Silver must handle (see `generator/config.py` MessConfig)
duplicate events (same event_id), late events (up to 24 h), out-of-order statuses, typo statuses
("DELIVERD", lower-case), null order_id, negative quantity, duplicate order lines (`-1b` ids),
bad phone numbers, schema drift from sim day 3 (`orders.promo_code` added; event field
`rider_id` renamed `riderId`), mixed `Z` / `+05:30` timestamps, soft-deleted customers,
daily price changes (SCD2), inventory CSV duplicate lines.

## Commands
`make up` · `make init` · `make backfill DAYS=23` · `make step HOURS=24` · `make status` ·
`make ingest` · `make silver` · `make gold` · `make recon` · `make pipeline` · `make psql` · `make test` · `make lint` · `make logs` · `make down` · `make clean` (deletes data)

## Status
- [x] Docker stack, control tables, simulator with injected data problems, weather extractor
- [x] Metadata-driven Bronze ingestion; PySpark + Delta Silver (contracts, quarantine, SCD2, late events)
- [x] dbt Gold on DuckDB (star schema, incremental, snapshot, tests); Cosmos; asset-driven DAGs; alerts; reconciliation
- [x] Snowflake target, CI with dbt on sample data, architecture docs and runbook
- [ ] Roadmap: see README (log-based CDC, file manifest, streaming, Iceberg, lineage)
