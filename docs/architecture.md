# Architecture

## Data flow

```mermaid
flowchart TB
    subgraph SRC["Sources (simulated QuickBasket systems)"]
        PG[("Postgres oltp<br/>customers · products · stores<br/>riders · orders · order_items")]
        EV["Order status events<br/>JSONL every 15 min"]
        INV["Stock counts<br/>daily CSV per store"]
        WX["Open-Meteo API<br/>hourly weather"]
    end

    subgraph BRONZE["Bronze · Parquet on MinIO"]
        ING["dag_ingest_bronze<br/>one mapped task per row of ctl.ingest_config<br/>watermarks · audit columns"]
    end

    subgraph SILVER["Silver · PySpark + Delta Lake"]
        SJ["dag_silver<br/>YAML contracts · dedupe · UTC<br/>MERGE · SCD2 · status from event time"]
        Q[("quarantine<br/>rows + every rule failed")]
    end

    subgraph GOLD["Gold · dbt on DuckDB (Snowflake target)"]
        STG["staging views"] --> INT["intermediate"] --> MARTS["star schema + business marts<br/>35 tests"]
        REC["reconciliation<br/>Silver vs Gold"]
    end

    PG --> ING
    EV --> ING
    INV --> ING
    WX --> ING
    ING -- "asset: bronze" --> SJ
    SJ --> Q
    SJ -- "asset: silver" --> STG
    MARTS --> REC

    CTL[("ctl schema<br/>ingest_config · watermarks · layer_watermarks<br/>run_log · recon_log · alert_log")]
    ING -.-> CTL
    SJ -.-> CTL
    REC -.-> CTL
```

Only `dag_master_daily` runs on a clock (simulate the day, trigger ingestion). Silver and Gold
are scheduled on Airflow **assets**: each starts when its input layer has new data.

## Orchestration

```mermaid
flowchart LR
    M["dag_master_daily<br/>06:30 IST"] -->|trigger| B["dag_ingest_bronze"]
    B -->|"asset bronze"| S["dag_silver<br/>dims → facts → events"]
    S -->|"asset silver"| G["dag_gold_dbt<br/>freshness → dbt (Cosmos) → recon"]
    MT["dag_maintenance<br/>04:00 IST"] -.->|OPTIMIZE / VACUUM| S
```

| DAG | Trigger | Tasks | Notes |
| --- | --- | --- | --- |
| `dag_master_daily` | cron 01:00 UTC | generate day, trigger ingest | `hours` param for catch-up |
| `dag_ingest_bronze` | master / manual | list sources → mapped `ingest` → `publish` | `max_active_runs=1`, publish runs `all_done` |
| `dag_silver` | asset `bronze` | dims → facts → events | one Spark session per group |
| `dag_gold_dbt` | asset `silver` | source freshness → 27 Cosmos tasks → reconcile | one task at a time (DuckDB single writer) |
| `dag_maintenance` | cron 22:30 UTC | Delta OPTIMIZE + VACUUM (7 days) | |
| `dag_generate_data` | manual | advance simulation N hours | |

Every task: retries with exponential backoff, execution timeout, `on_failure_callback` →
`ctl.alert_log` (+ Slack when `QC_SLACK_WEBHOOK_URL` is set).

## Gold data model

```mermaid
erDiagram
    fct_orders }o--|| dim_store : store_id
    fct_orders }o--|| dim_customer : customer_id
    fct_orders }o--o| dim_rider : rider_id
    fct_orders }o--|| dim_date : order_date_ist
    fct_orders ||--|{ fct_order_items : order_id
    fct_order_items }o--|| dim_product : "product_sk (version valid at order time)"
    fct_orders ||--o| fct_deliveries : order_id
    fct_inventory_daily }o--|| dim_store : store_id
    fct_inventory_daily }o--|| dim_date : snapshot_date

    fct_orders {
        string order_id PK
        timestamp order_ts
        string order_status
        decimal gmv
        double pick_minutes
        double travel_minutes
        double delivery_minutes
        boolean is_sla_met
    }
    fct_order_items {
        string order_item_id PK
        string product_sk FK
        int quantity
        decimal unit_price
        decimal lost_revenue
    }
    dim_product {
        string product_sk PK
        string product_id
        decimal selling_price
        timestamp valid_from
        timestamp valid_to
        boolean is_current
    }
```

| Mart | Business question |
| --- | --- |
| `mart_store_daily_performance` | Are we delivering within 10 minutes? How do stores compare? |
| `mart_stockouts` | What runs out of stock, and how much revenue does it cost? |
| `mart_rider_efficiency` | How productive are riders (deliveries per active hour, late deliveries)? |
| `mart_price_elasticity` | How do price changes affect units sold (needs SCD2 history)? |
| `mart_weather_demand` | Does rain change order volume and delivery time? |

## Data quality gates

| Gate | Where | Checks | On failure |
| --- | --- | --- | --- |
| Ingest | Bronze task | extract succeeds, watermark moves forward | retry ×3, then alert; other sources continue |
| Contract | Silver job | types (`try_cast`), required, allowed values, custom rules | rows → quarantine with reasons; > 5 % rejected → stop before writing Silver |
| Freshness | `dag_gold_dbt` | `dbt source freshness` on `_ingested_at` | warn 26 h, error 50 h |
| Model tests | dbt (per model, Cosmos `BUILD`) | unique, not_null, relationships, accepted_values, ranges, cross-row rules | downstream models skipped, alert |
| Reconciliation | after dbt | order / line counts and delivered GMV, Silver vs Gold | `ctl.recon_log`, fail + alert |

## Control tables (`ctl` schema)

| Table | Written by | Purpose |
| --- | --- | --- |
| `ingest_config` | you | one row per source; drives the ingest DAG |
| `watermarks` | Bronze | last loaded timestamp / object key / date per source |
| `layer_watermarks` | Silver | newest Bronze `_ingested_at` processed per Silver table |
| `run_log` | Bronze, Silver | every run: status, rows read / written / quarantined, watermark from → to, error, details |
| `recon_log` | reconciliation | expected vs actual per check, pass / warn / fail |
| `alert_log` | every failed task | severity, task, message, channel |
