# Runbook

How to operate the pipeline and what to do when something fails.

## Daily operation

`dag_master_daily` runs at 06:30 IST: it simulates the previous day, then ingestion, Silver and
Gold follow automatically. Check:

```sql
-- latest runs per layer
SELECT layer, source_name, status, rows_read, rows_written, rows_quarantined, ended_at
FROM ctl.run_log ORDER BY run_id DESC LIMIT 30;

-- did the layers agree?
SELECT check_name, expected, actual, diff_pct, status FROM ctl.recon_log ORDER BY recon_id DESC LIMIT 4;

-- anything alerted?
SELECT sent_at, severity, dag_id, task_id, message FROM ctl.alert_log ORDER BY alert_id DESC LIMIT 10;
```

## Common tasks

| Task | Command |
| --- | --- |
| Start / stop the stack | `make up` / `make down` (data is kept; `make clean` deletes it) |
| Catch up several simulated days | trigger `dag_master_daily` with `hours=72`, or `make step HOURS=72` then `make ingest` |
| Rerun one layer | `make silver GROUP=facts`, `make gold`, `make recon` (or clear the task in Airflow) |
| Rerun one Silver table | `docker compose exec airflow python -m spark_jobs.silver --tables orders` |
| Add a source | INSERT a row into `ctl.ingest_config` + add `contracts/<table>.yml` + a Silver `TableJob` |
| Pause a source | `UPDATE ctl.ingest_config SET is_active = false WHERE source_name = '...'` |
| Browse dbt docs / lineage | `make docs`, then open `dbt/qcommerce/target/index.html` |

## Failure playbook

| Symptom | Likely cause | Action |
| --- | --- | --- |
| `weather_hourly` ingest failed, others fine | Open-Meteo unreachable | nothing urgent; the next run re-reads 2 days back and catches up |
| Silver task failed with `DataQualityError` | > 5 % of a batch broke its contract (upstream change) | read `run_log.details.reject_reasons` and the files under `quarantine/<table>/batch_id=...`; fix the contract or the source; rerun the task. Silver and the watermark were not touched |
| dbt model test failed | a real data problem reached Gold logic | check the failing test's SQL output in the task log; downstream models were skipped, reports still show the last good build |
| `source_freshness` failed | Silver has not updated for 50 h | check `dag_silver` / `dag_ingest_bronze` runs and alerts |
| Reconciliation `fail` | Gold lost or doubled rows vs Silver | compare `expected` and `actual` in `ctl.recon_log`; usually a join change in a mart |
| `Lock` error from DuckDB | something else holds the warehouse file (e.g. a `duckdb` shell) | close it; Gold runs one writer at a time |
| Spark out of memory | 8 GB machine shared by everything | `make down && make up`, or lower `QC_SPARK_DRIVER_MEMORY` |

## Reprocessing history

Bronze keeps raw data indefinitely, so any period can be rebuilt:

1. Reset the Silver watermark for the table:
   `DELETE FROM ctl.layer_watermarks WHERE layer = 'silver' AND table_name = 'orders';`
2. Run `make silver` (MERGE makes replaying old batches safe), then `make gold`.
3. To undo a bad Silver write instead, use Delta time travel
   (`RESTORE TABLE delta.\`s3a://silver/orders\` TO VERSION AS OF <n>`), then rerun Gold.

## Resetting everything

```bash
make clean && make up && make init && make backfill DAYS=23 && make pipeline
```
