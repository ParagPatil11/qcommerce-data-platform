"""Bronze -> Silver with PySpark + Delta Lake. Triggered when the `bronze` asset updates.

Three tasks in dependency order, each its own Spark session (memory is freed
between them on a small machine):
  dims   -> dark_stores, riders, customers, products (SCD2)
  facts  -> orders, order_items, inventory_daily, weather_hourly
  events -> order_events, then order_status_current (rebuilt from full history)
Updates the `silver` asset when done, which triggers dag_gold_dbt.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import Asset, dag, get_current_context, task

from common.alerts import on_failure_callback

BRONZE = Asset(name="bronze", uri="s3://bronze/")
SILVER = Asset(name="silver", uri="s3://silver/")

DEFAULT_ARGS = {
    "owner": "data-eng",
    "retries": 1,                 # a data-quality failure will not fix itself on retry
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=40),
    "on_failure_callback": on_failure_callback,
}


def _run_group(group: str) -> list[dict]:
    from ingestion.control import safe_batch_id
    from spark_jobs.silver import run

    ctx = get_current_context()
    return run(groups=[group], batch_id=safe_batch_id(ctx["run_id"]), dag_id=ctx["dag"].dag_id)


@dag(
    dag_id="dag_silver",
    schedule=[BRONZE],
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["silver", "spark", "delta"],
    doc_md=__doc__,
)
def dag_silver():
    @task
    def silver_dims() -> list[dict]:
        return _run_group("dims")

    @task
    def silver_facts() -> list[dict]:
        return _run_group("facts")

    @task(outlets=[SILVER])
    def silver_events() -> list[dict]:
        return _run_group("events")

    silver_dims() >> silver_facts() >> silver_events()


dag_silver()
