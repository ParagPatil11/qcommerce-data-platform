"""Daily housekeeping: Delta OPTIMIZE + VACUUM on every Silver table."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import dag, task

from common.alerts import on_failure_callback


@dag(
    dag_id="dag_maintenance",
    schedule="30 22 * * *",       # 22:30 UTC = 04:00 IST, the quietest hour
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-eng", "retries": 1, "retry_delay": timedelta(minutes=5),
                  "execution_timeout": timedelta(minutes=30), "on_failure_callback": on_failure_callback},
    tags=["maintenance", "delta"],
    doc_md=__doc__,
)
def dag_maintenance():
    @task
    def optimize_and_vacuum() -> list[dict]:
        from spark_jobs.maintenance import run

        return run()

    optimize_and_vacuum()


dag_maintenance()
