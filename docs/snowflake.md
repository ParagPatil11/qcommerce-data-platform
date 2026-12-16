# Running Gold on Snowflake

The dbt project is warehouse-agnostic: SQL that differs between engines lives in macros with
`adapter.dispatch` (`to_ist`, `minutes_between`, `percentile`, `iso_day_of_week`), and the
`snowflake` target in `profiles.yml` uses the same models.

DuckDB is the default (free, always on). Snowflake is optional, on a free trial account.

## Steps

1. Create a Snowflake trial account (30 days or the free credit, whichever ends first).
2. Add these as Codespaces secrets (or to `.env`, which is git-ignored):

   ```
   SNOWFLAKE_ACCOUNT=<account identifier, e.g. abc12345.ap-south-1.aws>
   SNOWFLAKE_USER=...
   SNOWFLAKE_PASSWORD=...
   SNOWFLAKE_WAREHOUSE=COMPUTE_WH        # optional
   SNOWFLAKE_DATABASE=QUICKBASKET        # optional
   SNOWFLAKE_ROLE=ACCOUNTADMIN           # optional; use a smaller role outside a trial
   ```

   `docker-compose.yml` passes them into the Airflow container; restart with `make restart`.
3. Copy Silver into Snowflake (`SILVER` schema):

   ```bash
   make snowflake-load
   ```

4. Build Gold on Snowflake:

   ```bash
   make gold-snowflake
   ```

## How the copy works and what you would do at scale

`scripts/load_silver_to_snowflake.py` reads each Delta table with DuckDB and writes it with the
connector's `write_pandas` (staged PUT + COPY INTO). That is fine for this data size. At scale you
would not copy: point Snowflake at the lake instead (external stage over S3 with Iceberg or Delta
tables, or Snowpipe for continuous loading).

## Cost control on a trial

- Use an X-Small warehouse with `AUTO_SUSPEND = 60`.
- The full build is 27 dbt nodes on small tables and should finish in a few minutes on X-Small.
