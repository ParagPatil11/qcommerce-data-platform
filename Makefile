# Everything runs inside the Airflow container, so the Codespace itself needs only Docker.
DC   = docker compose
EXEC = $(DC) exec airflow
DAYS ?= 23
HOURS ?= 24

.PHONY: help env up down restart logs init storage seed backfill step status ingest silver gold recon docs snowflake-load gold-snowflake pipeline psql test lint clean

help:            ## list commands
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  make %-10s %s\n", $$1, $$2}'

env:             ## create .env with your user id (needed for file permissions)
	@test -f .env || (cp .env.example .env && echo "AIRFLOW_UID=$$(id -u)" >> .env && echo "created .env")

up: env          ## build and start Postgres, MinIO, Airflow
	$(DC) up -d --build
	@echo "Airflow UI -> port 8080 (Ports tab), MinIO console -> port 9001"

down:            ## stop containers (data is kept)
	$(DC) down

restart: down up ## restart the stack

logs:            ## follow Airflow logs
	$(DC) logs -f airflow

init: storage seed  ## first-time setup: buckets + seed source DB

storage:         ## create MinIO buckets
	$(EXEC) python scripts/init_storage.py

seed:            ## seed reference data; sim clock starts 30 days ago
	$(EXEC) python -m generator seed

backfill:        ## simulate DAYS days of history (default 23)
	$(EXEC) python -m generator backfill --days $(DAYS)

step:            ## advance the simulation HOURS hours (default 24)
	$(EXEC) python -m generator step --hours $(HOURS)

status:          ## sim clock and row counts
	$(EXEC) python -m generator status

ingest:          ## Bronze: ingest all active sources from ctl.ingest_config
	$(EXEC) python -m ingestion.runner

silver:          ## Silver: run all PySpark jobs (GROUP=dims|facts|events to run one group)
	$(EXEC) python -m spark_jobs.silver $(if $(GROUP),--group $(GROUP),)

DBT = $(EXEC) bash -c 'mkdir -p /opt/project/data/warehouse && cd dbt/qcommerce && /opt/airflow/dbt_venv/bin/dbt $(1) --profiles-dir .'

gold:            ## Gold: dbt build (models + snapshot + tests) on DuckDB
	$(call DBT,build)

recon:           ## Silver vs Gold reconciliation -> ctl.recon_log
	$(EXEC) python -m quality.recon

docs:            ## generate dbt docs (open target/index.html, or serve on port 8081)
	$(call DBT,docs generate)

snowflake-load:  ## copy Silver into Snowflake (needs SNOWFLAKE_* variables, see docs/snowflake.md)
	$(EXEC) /opt/airflow/dbt_venv/bin/python scripts/load_silver_to_snowflake.py

gold-snowflake:  ## run the same dbt project on Snowflake
	$(call DBT,build --target snowflake)

pipeline: step ingest silver gold recon  ## one full cycle from the command line

psql:            ## open psql on the source database
	$(DC) exec postgres psql -U qcommerce -d qcommerce

test:            ## unit tests (runs in the Codespace, no Docker needed)
	python -m pytest -q

lint:            ## ruff
	ruff check .

clean:           ## stop and DELETE all data volumes
	$(DC) down -v
