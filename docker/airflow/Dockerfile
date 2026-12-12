# Airflow + Java (for PySpark) + project libraries.
# dbt lives in its own virtualenv so its dependencies never fight Airflow's.
FROM apache/airflow:3.4.1-python3.12

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends default-jre-headless procps \
 && apt-get clean && rm -rf /var/lib/apt/lists/*

USER airflow
COPY requirements-airflow.txt /tmp/requirements-airflow.txt
# keep Airflow itself pinned while adding our libraries
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements-airflow.txt

RUN python -m venv /opt/airflow/dbt_venv \
 && /opt/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-core==1.12.8 dbt-duckdb==1.11.1

WORKDIR /opt/project
