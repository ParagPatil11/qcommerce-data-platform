"""Advance the simulated QuickBasket world by N hours.

Trigger manually from the UI (set `hours` in the trigger form) or let the
master DAG (`dag_master_daily`) call it before each ingest run. Each run is one database
transaction plus a set of landing files, so retries are safe.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import Param, dag, task

DEFAULT_ARGS = {
    "owner": "data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=20),
}


@dag(
    dag_id="dag_generate_data",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,          # the sim clock must move forward one step at a time
    default_args=DEFAULT_ARGS,
    params={"hours": Param(24, type="number", minimum=0.5, maximum=240,
                           description="How many simulated hours to generate")},
    tags=["generator", "source"],
    doc_md=__doc__,
)
def dag_generate_data():
    @task
    def step(params: dict | None = None) -> dict:
        from common.settings import get_settings
        from common.storage import get_store
        from generator import db
        from generator.__main__ import run_step

        settings = get_settings()
        with db.connect(settings.pg_dsn) as conn:
            if not db.is_seeded(conn):
                raise RuntimeError("Source DB is not seeded yet: run `make init` first.")
            moved = run_step(conn, get_store(settings), float(params["hours"]), allow_future=False)
            _, sim_ts = db.load_state(conn)
        return {"moved": moved, "sim_ts": sim_ts.isoformat()}

    step()


dag_generate_data()
