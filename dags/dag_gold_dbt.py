"""Silver -> Gold with dbt on DuckDB. Triggered when the `silver` asset updates.

  source_freshness  -> fails fast if Silver stopped updating
  dbt_gold          -> Cosmos renders every dbt model/snapshot as its own Airflow task;
                       each task runs `dbt build` for that node (model + its tests), so a
                       failing test stops everything downstream of it
  reconcile         -> Silver vs Gold counts and GMV into ctl.recon_log; updates `gold` asset

DuckDB allows one writer at a time, so the DAG runs one task at a time.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Asset, dag, get_current_context, task
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import LoadMode, TestBehavior

from common.alerts import on_failure_callback

SILVER = Asset(name="silver", uri="s3://silver/")
GOLD = Asset(name="gold", uri="duckdb://gold")

DBT_PROJECT = "/opt/project/dbt/qcommerce"
DBT_BIN = "/opt/airflow/dbt_venv/bin/dbt"

DEFAULT_ARGS = {
    "owner": "analytics-eng",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=20),
    "on_failure_callback": on_failure_callback,
}

profile_config = ProfileConfig(profile_name="qcommerce", target_name="dev",
                               profiles_yml_filepath=f"{DBT_PROJECT}/profiles.yml")


@dag(
    dag_id="dag_gold_dbt",
    schedule=[SILVER],
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,          # single DuckDB writer
    default_args=DEFAULT_ARGS,
    tags=["gold", "dbt", "duckdb"],
    doc_md=__doc__,
)
def dag_gold_dbt():
    freshness = BashOperator(
        task_id="source_freshness",
        bash_command=f"mkdir -p /opt/project/data/warehouse && cd {DBT_PROJECT} && "
                     f"{DBT_BIN} source freshness --profiles-dir .",
    )

    dbt_gold = DbtTaskGroup(
        group_id="dbt_gold",
        project_config=ProjectConfig(DBT_PROJECT),
        profile_config=profile_config,
        execution_config=ExecutionConfig(dbt_executable_path=DBT_BIN),
        render_config=RenderConfig(load_method=LoadMode.DBT_LS, test_behavior=TestBehavior.BUILD),
        operator_args={"install_deps": False},
    )

    @task(outlets=[GOLD])
    def reconcile() -> list[dict]:
        from ingestion.control import safe_batch_id
        from quality.recon import run

        return run(safe_batch_id(get_current_context()["run_id"]))

    freshness >> dbt_gold >> reconcile()


dag_gold_dbt()
