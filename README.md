# QuickBasket Data Platform

[![ci](../../actions/workflows/ci.yml/badge.svg)](../../actions/workflows/ci.yml)
![python](https://img.shields.io/badge/python-3.12-blue)
![airflow](https://img.shields.io/badge/Airflow-3.4-017CEE)
![spark](https://img.shields.io/badge/PySpark-4.3-E25A1C)
![delta](https://img.shields.io/badge/Delta%20Lake-4.5-00ADD4)
![dbt](https://img.shields.io/badge/dbt-1.12-FF694B)
![duckdb](https://img.shields.io/badge/DuckDB-Gold-FFF000)
![license](https://img.shields.io/badge/license-MIT-green)

An end-to-end, **metadata-driven medallion data platform** for **QuickBasket**, a fictional
10-minute grocery delivery company with 12 dark stores in Mumbai, Pune, Bengaluru and Delhi.

It ingests four kinds of source (an app database, event files, store CSVs and a weather API),
cleans them with **PySpark + Delta Lake** behind YAML data contracts, models them with **dbt** into
a tested star schema, and orchestrates everything with **Airflow 3** using data-aware scheduling.
A built-in simulator produces ~2,000 orders a day **with realistic data problems injected on
purpose**: duplicates, late and out-of-order events, typos, invalid values, mixed time zones and
schema drift. The whole stack runs free in GitHub Codespaces.

---

## Highlights

- **Metadata-driven ingestion.** One generic DAG reads `ctl.ingest_config` and creates one task per
  source at run time. Adding a source is a config row and a contract file, not a code change.
- **Safe to retry and replay.** Watermarks move only after data is written, in the same transaction
  as the run log; deterministic file names and `MERGE`-if-newer make every retry and replay safe.
- **Data contracts with quarantine.** Every rejected row is kept with *every* rule it failed; a batch
  rejecting more than 5 % stops at the Silver gate before it can reach reports.
- **SCD Type 2 in a single Delta `MERGE`**, plus a dbt snapshot for comparison, and a
  **point-in-time join** so each order line uses the price that was valid when it was ordered.
- **Late events fix history.** Order status is rebuilt from event time, and incremental Gold models
  pick up the correction.
- **Warehouse-agnostic dbt.** DuckDB by default; the same models target Snowflake through
  dispatched macros.
- **Observable.** `run_log`, `recon_log` and `alert_log` tables, Slack alerts, source freshness and
  a Silver-vs-Gold reconciliation after every build.

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        PG[(Postgres<br/>app DB)]
        EV[Event files<br/>JSONL]
        CSV[Store stock<br/>CSV]
        API[Weather<br/>API]
    end
    PG & EV & CSV & API --> B["Bronze<br/>Parquet on MinIO<br/><i>metadata-driven ingest</i>"]
    B -->|asset| S["Silver<br/>PySpark + Delta<br/><i>contracts · MERGE · SCD2</i>"]
    S --> Q[(Quarantine)]
    S -->|asset| G["Gold<br/>dbt on DuckDB<br/><i>star schema · marts · tests</i>"]
    G --> R[Reconciliation]
```

Detailed diagrams (data flow, orchestration, Gold ER model, quality gates):
**[docs/architecture.md](docs/architecture.md)**

| Layer | Technology | What happens |
| --- | --- | --- |
| Sources | Postgres 17, JSONL/CSV files, Open-Meteo API | simulated app database, event stream and store files; real weather |
| Bronze | Python extractors → Parquet on MinIO (S3 API) | incremental by watermark (timestamp, object key or date), raw + audit columns |
| Silver | PySpark 4.3 + Delta Lake 4.5 | contracts, quarantine, dedupe, UTC, MERGE, SCD2, event-time status |
| Gold | dbt 1.12 on DuckDB (+ Snowflake target) | staging → intermediate → star schema + 5 business marts, 35 tests |
| Orchestration | Airflow 3.4 + Astronomer Cosmos | asset-triggered DAGs, dynamic task mapping, retries, alerts |
| Quality | YAML contracts, dbt tests, reconciliation | three gates between source and report |
| Runtime | Docker Compose in GitHub Codespaces | one command to start; memory-lean for a 2-core / 8 GB machine |

## Business questions answered

| Question | Gold table |
| --- | --- |
| Are we delivering within the 10-minute promise? | `gold.mart_store_daily_performance` (`sla_met_pct`, avg / p90 minutes) |
| Which products run out of stock, and what does it cost? | `gold.mart_stockouts` (`lost_revenue`) |
| How do dark stores compare? | `gold.mart_store_daily_performance` (orders, GMV, AOV, pick time) |
| How productive are riders? | `gold.mart_rider_efficiency` (deliveries per active hour) |
| How do price changes affect sales? | `gold.mart_price_elasticity` (units per day per price version) |
| Does rain change demand and delivery time? | `gold.mart_weather_demand` |

```sql
-- example: worst stores by SLA over the last 7 days
SELECT store_name, city, round(avg(sla_met_pct), 1) AS sla_pct, sum(lost_revenue) AS lost_to_stockouts
FROM gold.mart_store_daily_performance
WHERE order_date_ist >= current_date - 7
GROUP BY 1, 2 ORDER BY sla_pct LIMIT 5;
```

## How messy data is handled

| Injected problem | Handled in | How |
| --- | --- | --- |
| Duplicate events (same `event_id`) | Silver | insert only unseen keys |
| Events up to 24 h late / out of order | Silver → Gold | status rebuilt by `event_ts`; `_rebuilt_at` drives the incremental fact |
| Status typos (`DELIVERD`, lower case) | Silver | contract normalisation + value map |
| Null keys, negative quantity, double-tapped lines | Silver | quarantined with reasons |
| Bad phone numbers | Silver | flagged in `dq_flags`, row kept |
| New column `promo_code` (schema drift) | Bronze + Silver | lands via `SELECT *`; declared in the contract |
| Renamed field `rider_id` → `riderId` | Silver | contract alias |
| Mixed `Z` / `+05:30` timestamps | Silver | cast to UTC; IST only in Gold |
| Daily price changes | Silver + Gold | SCD2 + point-in-time join |
| Rows re-read by watermark overlap | Silver | dedupe + `MERGE` only when newer |

## Quick start

Requires only a GitHub account (Codespaces free tier) or Docker locally.

1. **Code → Codespaces → Create codespace on main** (2-core is enough).
2. Start and seed:

   ```bash
   make up                # build + start Postgres, MinIO, Airflow (first build ~10 min)
   make init              # buckets + seed the source database (sim clock 30 days back)
   make backfill DAYS=23  # ~23 days of history (~50k orders)
   ```

3. Run the pipeline, either
   - in **Airflow** (Ports tab → 8080): trigger `dag_master_daily`; Silver and Gold start by themselves, or
   - from the terminal: `make pipeline` (= step → ingest → silver → gold → recon).
4. Explore: MinIO console on port 9001 (`minioadmin` / `minioadmin`), `make psql` for the control
   tables, any DuckDB client on `data/warehouse/qcommerce.duckdb` for Gold, `make docs` for dbt lineage.

`make help` lists every command. Stop the codespace when you are done: free hours only count while
it runs.

## Testing and CI

| Level | What | Where |
| --- | --- | --- |
| Unit | simulator behaviour, ingestion helpers, contracts, Spark transforms, reconciliation (33 tests) | `tests/`, `make test` |
| Data | 35 dbt tests: keys, relationships, accepted values, ranges, cross-row rules | `dbt/qcommerce` |
| Pipeline | contract gates, freshness, Silver-vs-Gold reconciliation on every run | `ctl.run_log`, `ctl.recon_log` |
| CI | ruff + pytest (with PySpark) and a full `dbt build` + incremental rerun on a sample Silver dataset | `.github/workflows/ci.yml` |

## Repository layout

```
generator/        simulated source systems + injected data problems
ingestion/        Bronze: control-table access, extractors (postgres / files / API), runner
spark_jobs/       Silver: contracts engine, transforms, Delta writers (MERGE, SCD2), maintenance
contracts/        one YAML data contract per Silver table
dbt/qcommerce/    Gold: staging, intermediate, marts, snapshot, macros, tests, CI fixture
quality/          Silver vs Gold reconciliation
dags/             Airflow DAGs (master, ingest, silver, gold, maintenance, generator)
common/           settings, object storage, alerts
sql/init/         DDL: oltp (source), sim (simulator), ctl (metadata + logs)
docs/             architecture, design decisions, runbook, Snowflake guide
docker/           Airflow image (Java for Spark, dbt in its own virtualenv, jars pre-fetched)
scripts/          bucket setup, Snowflake loader
```

## Documentation

- **[Architecture](docs/architecture.md)**: diagrams, DAGs, data model, quality gates, control tables
- **[Design decisions](docs/decisions.md)**: 28 decisions with the reason and the alternative rejected
- **[Runbook](docs/runbook.md)**: daily checks, failure playbook, reprocessing history
- **[Snowflake](docs/snowflake.md)**: running the Gold layer on Snowflake
- **[Blueprint](docs/blueprint.md)**: the original plan

## Roadmap

- Log-based CDC (Debezium + Kafka/Redpanda) to capture hard deletes and every intermediate change
- A processed-files manifest so late-uploaded files with older names are never skipped
- Streaming path for order events (Spark Structured Streaming)
- Apache Iceberg alongside Delta; Terraform for the Snowflake objects
- Lineage with OpenLineage and a pipeline-health dashboard on `ctl.run_log`

## License

MIT. All company names and data are fictional and generated by the simulator.
