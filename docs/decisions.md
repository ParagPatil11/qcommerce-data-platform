# Design decisions

Short log of every choice that matters: what, why, and the alternative we rejected.
Newest at the bottom.

## D1. dbt + Airflow at the centre, Snowflake as a second target
- **Why:** most data engineer job posts ask for dbt and Airflow; Snowflake shows up next.
- **How:** dbt runs on DuckDB by default (free forever); the same models run on a 30-day
  Snowflake trial via a second dbt target. This proves the models are warehouse-agnostic.
- **Rejected:** Snowflake only (project would stop working after 30 days).

## D2. Run everything in GitHub Codespaces
- **Why:** the full stack (Postgres, MinIO, Airflow, Spark) needs more memory than a typical
  laptop can spare. Codespaces gives a free 2-core / 8 GB Linux box within GitHub's monthly
  free quota.
- **Consequence:** one Airflow container (`airflow standalone`), Spark in local mode, no Kafka,
  memory limits on every container.

## D3. MinIO image from Chainguard
- **Why:** MinIO stopped publishing free community Docker images in October 2025, and
  `minio/minio` / `minio/mc` were removed from Docker Hub. Chainguard publishes a free,
  maintained build of the same server.
- **Consequence:** no `mc` client container; buckets are created with boto3
  (`scripts/init_storage.py`).

## D4. Synthetic data with a simulation clock
- **Why:** free public APIs don't produce realistic order, inventory and price-change data,
  and SCD2 / incremental loads need data that keeps changing.
- **How:** `sim.clock` holds a simulated "now" that starts 30 days in the past. Each
  `generator step` moves it forward and writes everything that happened in that window.
  Running a step before each pipeline run gives a realistic daily history (price changes
  captured one day at a time, so SCD2 has real versions).
- **Capped at real time:** the clock never passes the real current time, so weather data
  exists for every simulated day.

## D5. Two clocks per status event
- `event_ts` (when it happened) drives the OLTP `orders.status` update.
- `arrival_ts` (when the event file lands) drives which landing file it goes into.
- Late events: arrival up to 24 h after event_ts. Anything not yet due at the window end is
  kept in `sim.pending_events` and released in a later step. This produces genuinely late
  and out-of-order data for Silver to handle.

## D6. Deterministic, idempotent generator steps
- Each step seeds its random generator from the window start, so a rerun of the same window
  produces the same rows and the same file keys.
- Files are written first, then the database transaction commits. If the commit fails, a
  rerun overwrites the same files. No duplicates, no gaps.

## D7. Query-based CDC on `updated_at` (not Debezium) for the core build
- **Why:** fits in 8 GB and 4 days; every OLTP table has `updated_at` + an index on it.
- **Known limits:** hard deletes are invisible (we use soft
  deletes), and a long-running transaction that commits late with an older `updated_at` could
  be missed. Mitigation: overlap the watermark by a few minutes and dedupe in Silver.
- **Stretch goal:** Debezium + Redpanda log-based CDC.

## D8. No foreign keys in the source DB
- Real app databases often lack them, and it lets the generator create orphan and invalid
  rows that the Silver data contracts must catch.

## D9. Metadata-driven ingestion
- One row per source in `ctl.ingest_config` (type, object, load type, watermark column,
  primary key, target path, contract, priority). One generic DAG maps a task per active row.
- Adding a source = one config row + one contract YAML, no DAG code.
