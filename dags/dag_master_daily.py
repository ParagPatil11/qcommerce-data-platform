"""Daily entry point: simulate the day, then start the event-driven chain.

  generate_day -> trigger dag_ingest_bronze
                    -> (asset bronze) dag_silver
                         -> (asset silver) dag_gold_dbt

Only the first hop is an explicit trigger. Every later DAG starts when the data it
needs is updated (data-aware scheduling with Airflow assets), so each layer can
also be rerun on its own without the others.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import Param, dag, task

from common.alerts import on_failure_callback

DEFAULT_ARGS = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=20),
    "on_failure_callback": on_failure_callback,
}


@dag(
    dag_id="dag_master_daily",
    schedule="0 1 * * *",          # 01:00 UTC = 06:30 IST, after the business day closes
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    params={"hours": Param(24, type="number", minimum=0.5, maximum=240,
                           description="Simulated hours to generate before ingesting")},
    tags=["master", "orchestration"],
    doc_md=__doc__,
)
def dag_master_daily():
    @task
    def generate_day(params: dict | None = None) -> dict:
        from common.settings import get_settings
        from common.storage import get_store
        from generator import db
        from generator.__main__ import run_step

        settings = get_settings()
        with db.connect(settings.pg_dsn) as conn:
            moved = run_step(conn, get_store(settings), float(params["hours"]), allow_future=False)
        return {"moved": moved}

    start_ingest = TriggerDagRunOperator(task_id="trigger_ingest_bronze", trigger_dag_id="dag_ingest_bronze")

    generate_day() >> start_ingest


dag_master_daily()
