# Blueprint (condensed)

Goal: a code-first, metadata-driven quick-commerce data platform centred on Airflow and dbt,
running free in GitHub Codespaces.

## Business questions the Gold layer answers
1. Delivery SLA: share of orders delivered within 10 minutes, by store, hour, city.
2. Stockouts: which products run out where, and revenue lost to out-of-stock lines.
3. Dark-store performance: orders, GMV, AOV, pick-to-dispatch time per store per day.
4. Rider efficiency: deliveries per rider-hour, late deliveries per rider.
5. Price changes: how product price history (SCD2) affects units sold.
6. Weather impact: does rain raise order volume and delivery time?

## Sources
| Source | Location | Load |
| --- | --- | --- |
| OLTP: customers, products, dark_stores, riders, orders, order_items | Postgres `oltp` | incremental on `updated_at` |
| Order status events | MinIO `landing/events/dt=YYYY-MM-DD/hour=HH/*.jsonl` (UTC buckets, 15 min) | incremental by object key |
| Inventory snapshots | MinIO `landing/inventory/snapshot_date=YYYY-MM-DD/<store>.csv` | daily snapshot |
| Weather | Open-Meteo API, hourly per city | incremental by date (2-day lookback) |

## Layers
**Bronze** — MinIO `bronze/`, Parquet, append-only, partitioned by `ingest_date`;
audit columns `_batch_id`, `_ingested_at`, `_source_system`, `_source_file`.

**Silver** — MinIO `silver/`, Delta Lake, written by PySpark:
| Table | Grain | Logic |
| --- | --- | --- |
| customers | customer | MERGE on customer_id, latest updated_at wins; phone validated |
| products_scd2 | product version | SCD2 on selling_price/category: valid_from, valid_to, is_current, row hash |
| dark_stores, riders | entity | MERGE |
| orders | order | dedupe, UTC, soft-delete flag, promo_code nullable (drift) |
| order_items | order line | dedupe `-Nb` double-taps, quantity > 0 |
| order_events | order × status | dedupe on event_id; coalesce(rider_id, riderId); status normalised |
| order_status_current | order | latest status by event_ts, status-rank tie-break |
| inventory_daily | store × product × day | dedupe |
| weather_hourly | city × hour | MERGE |
| quarantine/* | rejected rows | original row + rule_failed + batch_id |

**Gold** — dbt on DuckDB (later also Snowflake): `dim_customer`, `dim_store`, `dim_rider`,
`dim_date`, `dim_time`, `dim_product` (SCD2), `snap_dark_stores` (dbt snapshot),
`fct_orders` (incremental, SLA minutes + flag), `fct_order_items` (incremental, joined to the
product version valid at order time), `fct_deliveries`, `fct_inventory_daily`, marts:
`mart_store_daily_performance`, `mart_stockouts`, `mart_rider_efficiency`,
`mart_price_elasticity`, `mart_weather_demand`.

**Control tables:** `ctl.ingest_config`, `ctl.watermarks` (Bronze), `ctl.layer_watermarks` (Silver),
`ctl.run_log`, `ctl.recon_log`, `ctl.alert_log`.

## Quality gates
1. Ingest: count > 0, schema check (additive drift allowed), watermark moved forward.
2. Contract (Silver): required columns, types, not-null, ranges, allowed values, uniqueness →
   quarantine; quarantine rate > 5 % fails the run.
3. dbt: unique, not_null, relationships, accepted_values, dbt-expectations, source freshness,
   singular tests (e.g. no delivery before placement).
4. Reconciliation: row counts source → Bronze → Silver (+ quarantine), GMV Silver vs Gold →
   `ctl.recon_log`.

## DAGs
| DAG | Trigger | Does |
| --- | --- | --- |
| dag_generate_data | manual / master | advance simulation N hours |
| dag_ingest_bronze | hourly | dynamic task mapping over active `ctl.ingest_config` rows; emits asset `bronze` |
| dag_silver | asset `bronze` | Spark jobs, dims before facts; emits asset `silver` |
| dag_gold_dbt | asset `silver` | Cosmos: source freshness, dbt build, recon |
| dag_maintenance | daily | Delta OPTIMIZE/VACUUM, log retention |

Alerts: `on_failure_callback` → Slack webhook + `ctl.alert_log`. Retries with exponential backoff
and execution timeouts on every task.
