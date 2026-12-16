"""Copy the Silver Delta tables from MinIO into Snowflake (schema SILVER), so the same
dbt models can run with `--target snowflake`.

Reads each table with DuckDB (delta_scan over the S3 API) and writes it with the
Snowflake connector's `write_pandas` (staged PUT + COPY INTO), replacing the table.
Fine for this data size; at scale you would point a Snowflake external stage / Iceberg
table at the lake instead of copying.

Run inside the dbt virtualenv (it has the Snowflake connector):
    make snowflake-load
Needs SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER, SNOWFLAKE_PASSWORD (+ optional ROLE, WAREHOUSE, DATABASE).
"""

from __future__ import annotations

import os

import duckdb
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas

TABLES = ["dark_stores", "riders", "customers", "products", "orders", "order_items", "order_events",
          "order_status_current", "inventory_daily", "weather_hourly"]


def duck() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    endpoint = os.getenv("QC_S3_ENDPOINT", "http://minio:9000")
    con.execute("SET TimeZone = 'UTC'")
    con.execute(f"SET extension_directory = '{os.getenv('QC_DUCKDB_EXT_DIR', '/opt/project/data/duckdb_extensions')}'")
    con.execute("INSTALL httpfs; LOAD httpfs; INSTALL delta; LOAD delta;")
    con.execute(f"""CREATE SECRET (TYPE s3, KEY_ID '{os.getenv("QC_S3_ACCESS_KEY", "minioadmin")}',
                    SECRET '{os.getenv("QC_S3_SECRET_KEY", "minioadmin")}',
                    ENDPOINT '{endpoint.split("://")[-1]}', URL_STYLE 'path',
                    USE_SSL {str(endpoint.startswith("https")).lower()}, REGION 'us-east-1')""")
    return con


def snowflake_conn():
    database = os.getenv("SNOWFLAKE_DATABASE", "QUICKBASKET")
    conn = snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"], user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"], role=os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"))
    cur = conn.cursor()
    cur.execute(f"CREATE DATABASE IF NOT EXISTS {database}")
    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {database}.SILVER")
    cur.execute(f"USE SCHEMA {database}.SILVER")
    return conn


def main() -> None:
    con, sf = duck(), snowflake_conn()
    for table in TABLES:
        df = con.execute(f"SELECT * FROM delta_scan('s3://silver/{table}')").df()
        df.columns = [c.upper() for c in df.columns]
        ok, _, rows, _ = write_pandas(sf, df, table.upper(), auto_create_table=True, overwrite=True,
                                      quote_identifiers=False, use_logical_type=True)
        print(f"SILVER.{table.upper():<22} {rows:>8,} rows  {'ok' if ok else 'FAILED'}")
    sf.close()


if __name__ == "__main__":
    main()
