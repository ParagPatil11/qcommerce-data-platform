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

## D10. Bronze for files is schema-on-read
- JSONL events land in Bronze as one raw string per line (`raw`); CSV lands as all-string
  columns. Parsing happens in Silver.
- **Why:** a malformed line or a renamed field can never break ingestion or be lost;
  Silver decides what is valid and quarantines the rest with a reason.
- **Rejected:** parsing JSON during ingestion (a single bad line would fail the whole load).

## D11. Watermark overlap on Postgres extracts
- Extracts read `updated_at > watermark - 2 minutes`. The re-read rows are duplicates by
  design and are removed in Silver (`dedupe_latest` + MERGE only when newer).
- **Why:** covers rows committed late with an older `updated_at`. Cheap insurance.

## D12. Data contracts in YAML, applied by one generic function
- Each Silver table has `contracts/<table>.yml`: types, required columns, allowed values,
  value fixes (`DELIVERD -> DELIVERED`), field aliases (`riderId -> rider_id`) and rules.
- `reject` rules send rows to quarantine with every failed rule listed; `flag` rules keep the
  row and tag it in `dq_flags` (a bad phone number should not delete a customer).
- Casting uses `try_cast`: Spark 4 runs in ANSI mode, where a plain cast of a bad value
  crashes the job instead of returning NULL.

## D13. Circuit breaker on reject rate
- If a batch rejects more than the contract's `max_reject_pct` (5 %), the rejects are written
  to quarantine, a critical alert is logged, and the task fails **without updating Silver or
  the watermark**. Fix upstream, rerun, and the same batch is reprocessed.
- **Why:** a broken upstream release should stop at the Silver gate, not flow into reports.

## D14. Order status rebuilt from full event history
- `order_status_current` is recomputed for every order that received an event in the batch,
  from all of that order's events, ordered by `event_ts` (status rank breaks ties).
- **Why:** late and out-of-order events then correct old orders automatically. Using arrival
  order would leave orders stuck at the wrong status.

## D15. Silver incremental reads use a per-table watermark on `_ingested_at`
- `ctl.layer_watermarks` stores the newest Bronze `_ingested_at` each Silver table has
  processed. Each run reads only newer Bronze rows (partition pruning on `ingest_date` first).
- Watermarks are formatted by Spark in UTC; collecting timestamps into Python would shift them
  into the machine's local time zone.

## D16. SCD Type 2 with one MERGE (staged updates)
- Changed products are sent to MERGE twice: once with the real key (closes the current
  version) and once with a NULL key (inserts the new version). New products insert directly.
- A row hash over the tracked columns decides "changed"; `updated_at` alone is not enough.

## D17. One ingest failure does not block the rest
- `publish` in `dag_ingest_bronze` uses `trigger_rule="all_done"`: if the weather API is down,
  that task fails and alerts, but orders and events still reach Silver.

## D18. Spark jars downloaded at image build
- Delta and `hadoop-aws` versions are derived from the installed packages and fetched while
  building the image (`docker/airflow/warm_spark.py`). A version mismatch fails the build, not
  a pipeline run, and runs never wait on Maven.

## D19. dbt reads Silver Delta tables in place (no copy into the warehouse)
- dbt-duckdb sources point at `delta_scan('s3://silver/<table>')` through one variable,
  `silver_location`. Staging models are views over those scans; marts are DuckDB tables.
- The same variable switches the project to local Parquet for tests and CI, so the models are
  tested without MinIO.

## D20. IST conversion in one macro, dispatched per warehouse
- Silver is UTC; reports are by India day/hour. `to_ist()` and `minutes_between()` use
  `adapter.dispatch`, with DuckDB and Snowflake versions, so the models are warehouse-agnostic.
- `to_ist()` casts to TIMESTAMPTZ first: a naive UTC timestamp passed straight to `timezone()`
  would be read as Kolkata local time and shifted the wrong way.

## D21. Point-in-time join to the SCD2 product dimension
- `fct_order_items` joins each line to the product version where
  `valid_from <= order_ts < valid_to`, and stores that version's `product_sk`.
- The first version of each product is stretched back to `created_at`, because history
  tracking started at the first Silver load, after the product already existed.

## D22. Incremental facts keyed on "what changed in Silver"
- `fct_orders` rebuilds orders whose Silver row was re-ingested OR whose event-based status was
  rebuilt (`_rebuilt_at`), using `delete+insert` on `order_id`. A late event therefore updates an
  old order in Gold too, not only in Silver.

## D23. Two SCD2 implementations, on purpose
- Products: Spark + Delta MERGE (high-churn attribute, engineered in the pipeline).
- Dark stores: a dbt snapshot (`snap_dark_stores`, check strategy). Shows both approaches and
  when each fits.

## D24. Own generic tests instead of dbt packages
- `expect_between` (range check) is a 10-line generic test in `tests/generic/`. Fewer external
  packages means nothing to download at run time and nothing to break on upgrade.
- Singular tests cover cross-row rules: no delivery before placement, SCD2 versions never
  overlap, store mart GMV equals the order fact.

## D25. Cosmos renders dbt inside Airflow, one task per model
- `TestBehavior.BUILD`: each task runs `dbt build` for its model, so the model's tests run right
  after it, and a failed test stops everything downstream of that model only.
- DuckDB has a single writer, so `dag_gold_dbt` runs one task at a time.

## D26. Reconciliation between layers, separate from dbt tests
- dbt tests check rules inside a model. `quality/recon.py` checks the layers still agree:
  order and line counts, and delivered GMV, Silver vs Gold. Results go to `ctl.recon_log`; any
  `fail` fails the DAG and alerts.

## D27. Data-aware scheduling
- Only `dag_master_daily` runs on a clock. It simulates the day and triggers ingestion; Silver
  and Gold start when their input asset (`bronze`, `silver`) is updated. Any layer can be rerun on
  its own without the clock.

## D28. Portable SQL and a committed sample dataset for CI
- Engine-specific SQL lives in small dispatched macros (`count_if`, `percentile`,
  `iso_day_of_week`, `to_ist`, `minutes_between`), so the same models run on DuckDB and Snowflake.
- `dbt/qcommerce/ci_fixture/` holds two simulated days of Silver output (~1.4 MB Parquet). CI builds
  every model, the snapshot and all tests against it, then reruns the incremental models, with no
  Docker, MinIO or Spark needed.
