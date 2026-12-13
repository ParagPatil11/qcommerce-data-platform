"""Metadata-driven ingestion: every active row in ctl.ingest_config -> Bronze.

The DAG never names a source. `list_sources` reads the config table and
dynamic task mapping creates one `ingest` task per row at run time, so adding a
source is an INSERT into ctl.ingest_config, not a code change.

Each mapped task: read watermark -> extract new data -> write Parquet to Bronze
-> run_log + new watermark in one transaction. When the DAG finishes it updates
the `bronze` asset, which triggers dag_silver.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import Asset, dag, get_current_context, task

from common.alerts import on_failure_callback

BRONZE = Asset(name="bronze", uri="s3://bronze/")

DEFAULT_ARGS = {
    "owner": "data-eng",
    "retries": 3,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": on_failure_callback,
}


@dag(
    dag_id="dag_ingest_bronze",
    schedule=None,              # started by dag_master (Day 3) or manually
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,          # two runs reading the same watermark would double-load
    default_args=DEFAULT_ARGS,
    tags=["bronze", "ingestion", "metadata-driven"],
    doc_md=__doc__,
)
def dag_ingest_bronze():
    @task
    def list_sources() -> list[dict]:
        from dataclasses import asdict

        from common.settings import get_settings
        from ingestion import control

        with control.connect(get_settings().pg_dsn) as conn:
            return [asdict(s) for s in control.active_sources(conn)]

    @task(map_index_template="{{ source_name }}", max_active_tis_per_dag=3)
    def ingest(source: dict) -> dict:
        from ingestion.control import Source, safe_batch_id
        from ingestion.runner import ingest_source

        ctx = get_current_context()
        ctx["source_name"] = source["source_name"]     # label in the UI: ingest [oltp_orders]
        return ingest_source(Source(**source), safe_batch_id(ctx["run_id"]),
                             dag_id=ctx["dag"].dag_id, task_id=ctx["task"].task_id)

    @task(outlets=[BRONZE], trigger_rule="all_done")
    def publish(results: list[dict | None]) -> dict:
        """Runs even if one source failed (that task already alerted), so a broken
        weather API never blocks orders from reaching Silver."""
        done = [r for r in results if r]
        summary = {"sources_ok": len(done), "rows": sum(r["rows"] for r in done)}
        print(summary)
        return summary

    publish(ingest.expand(source=list_sources()))


dag_ingest_bronze()
