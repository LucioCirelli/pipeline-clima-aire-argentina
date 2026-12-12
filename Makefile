# Atajos de desarrollo y operación. `make help` lista los comandos.

COMPOSE := docker compose
AIRFLOW := $(COMPOSE) exec airflow-scheduler airflow
comma := ,

# Despausa el DAG (la ingesta diaria se crea pausada) y lo dispara: $(call trigger,dag_id[,conf_json])
trigger = $(AIRFLOW) dags unpause $(1) > /dev/null && $(AIRFLOW) dags trigger $(1) $(if $(2),-c '$(2)')

.PHONY: help up down logs lint format typecheck docstrings test test-db check \
	ingesta backfill transformar check-warehouse

help: ## Lista los comandos disponibles
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "}; {printf "  %-16s %s\n", $$1, $$2}'

up: ## Levanta Airflow, la base auxiliar y sus dependencias
	$(COMPOSE) up -d --build

down: ## Detiene los servicios (los datos se conservan)
	$(COMPOSE) down

logs: ## Sigue los logs del scheduler
	$(COMPOSE) logs -f airflow-scheduler

lint: ## Lint y formato (ruff)
	uv run ruff check .
	uv run ruff format --check .

format: ## Corrige lint y formato
	uv run ruff check --fix .
	uv run ruff format .

typecheck: ## Tipado estricto (mypy)
	uv run mypy

docstrings: ## Cobertura de docstrings (interrogate)
	uv run interrogate src dags scripts

test: ## Tests; integración y e2e necesitan `make test-db` y dbt (DBT_BIN)
	uv run pytest

test-db: ## Postgres efímero para los tests, en el puerto 5433
	docker start clima-test-pg 2> /dev/null || \
		docker run -d --rm --name clima-test-pg -e POSTGRES_PASSWORD=postgres -p 5433:5432 postgres:16

check: lint typecheck docstrings test ## Todo lo que corre CI

ingesta: ## Dispara la ingesta del último día completo
	$(call trigger,ingesta_clima_aire)

backfill: ## Carga histórica: make backfill DESDE=2026-06-01 [HASTA=2026-12-11]
	$(if $(DESDE),,$(error Falta DESDE=AAAA-MM-DD))
	$(call trigger,carga_historica,{"desde": "$(DESDE)"$(if $(HASTA),$(comma) "hasta": "$(HASTA)")})

transformar: ## Corre dbt (snapshot, modelos y tests) desde Airflow
	$(call trigger,transformacion_dbt)

check-warehouse: ## Verifica credenciales y permisos del warehouse (lee .env)
	uv run python scripts/check_warehouse.py
