# qcommerce-data-platform

End-to-end, metadata-driven data platform for **QuickBasket**, a fictional 10-minute grocery
delivery company. Built with **Airflow, PySpark + Delta Lake, dbt (DuckDB and Snowflake),
Postgres and MinIO**, running free in GitHub Codespaces.

> Status: Days 1–3 of 4 done — synthetic sources, metadata-driven Bronze ingestion, PySpark/Delta
> Silver with data contracts, dbt Gold star schema + business marts, end-to-end orchestration.

## Architecture
```
 Postgres oltp ─┐
 Event files ───┤   generic ingest DAG          PySpark + Delta        dbt (DuckDB / Snowflake)
 Inventory CSV ─┼─► (driven by ctl.ingest_config) ─► Bronze ─► Silver ─────► Gold star schema + marts
 Open-Meteo ────┘                                         └─► quarantine
                     Airflow 3 orchestrates · ctl tables log every run · Slack alerts
```
Details: [docs/blueprint.md](docs/blueprint.md) · decisions: [docs/decisions.md](docs/decisions.md)

## Quick start (GitHub Codespaces)
1. **Code → Codespaces → Create codespace on main** (2-core machine is enough).
   The container installs Python tools and Claude Code automatically.
2. In the terminal:
   ```bash
   make up                # build + start Postgres, MinIO, Airflow (first build ~5-8 min)
   make init              # create buckets, seed the source database
   make backfill DAYS=23  # 23 simulated days of history (~50k orders)
   make status
   ```
3. Open the **Ports** tab: Airflow UI on 8080 (no login in local dev), MinIO console on 9001
   (minioadmin / minioadmin).
4. Run the pipeline:
   * in Airflow: trigger `dag_master_daily` (or just `dag_ingest_bronze`). Silver and Gold start
     by themselves when their input data updates.
   * or from the terminal: `make ingest`, `make silver`, `make gold`, `make recon`
5. Advance the world and repeat: `make pipeline` = one simulated day through every layer.

Stop the codespace when you are not using it — free hours only count while it runs.

## The synthetic data
`generator/` simulates 12 dark stores in 4 cities, 240 products, ~6,000 customers and 120 riders.
About 2,000 orders a day, with full status lifecycles, stockouts, daily price changes, weather-driven
demand (real Open-Meteo rainfall), and deliberately messy data: duplicates, late and out-of-order
events, invalid values, mixed time zones and schema drift on simulated day 3. See `CLAUDE.md` for
the full list and `docs/decisions.md` (D4–D6) for how the simulation clock works.

## How the pipeline works
* **Bronze** (`dag_ingest_bronze`): reads `ctl.ingest_config`, maps one task per source, extracts
  only new data (watermarks), writes Parquet with audit columns, logs every run in `ctl.run_log`.
* **Silver** (`dag_silver`, triggered by the `bronze` asset): applies a YAML data contract per table,
  quarantines bad rows with the reason, dedupes, and writes Delta tables with MERGE; products keep
  full price history (SCD Type 2); order status is rebuilt from event time, so late events fix old
  orders. A batch rejecting more than 5 % stops before touching Silver.
* **Gold** (`dag_gold_dbt`, triggered by the `silver` asset): dbt on DuckDB, rendered in Airflow by
  Cosmos (one task per model, tests right after each model). Star schema (`dim_*`, `fct_*`) plus
  one mart per business question, then a Silver-vs-Gold reconciliation into `ctl.recon_log`.

| Business question | Mart |
| --- | --- |
| Are we delivering in 10 minutes? | `gold.mart_store_daily_performance` (`sla_met_pct`) |
| What runs out of stock, and what does it cost? | `gold.mart_stockouts` |
| How do stores compare? | `gold.mart_store_daily_performance` |
| How productive are riders? | `gold.mart_rider_efficiency` |
| How do price changes affect sales? | `gold.mart_price_elasticity` |
| Does rain change demand and delivery time? | `gold.mart_weather_demand` |

Query Gold: `make gold` builds it into `data/warehouse/qcommerce.duckdb`; open that file with any
DuckDB client (or `duckdb data/warehouse/qcommerce.duckdb` in the Codespace).

Inspect it: `make psql`, then
```sql
SELECT source_name, layer, status, rows_written, rows_quarantined FROM ctl.run_log ORDER BY run_id DESC LIMIT 20;
SELECT * FROM ctl.watermarks;
SELECT * FROM ctl.layer_watermarks;
```

## Repo layout
```
generator/   synthetic source data            common/      settings + object storage
ingestion/   Bronze: config-driven extractors spark_jobs/  Silver: PySpark + Delta jobs
contracts/   one YAML contract per table      dags/        Airflow DAGs
dbt/         dbt project: Gold layer          sql/init/    DDL: oltp, sim, ctl
quality/     Silver vs Gold reconciliation
tests/       pytest                           docs/        blueprint, decisions
```

## Development
```bash
make test   # unit tests, no Docker needed
make lint   # ruff
make psql   # SQL shell on the source DB
```
