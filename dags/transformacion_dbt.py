"""Transformación en el warehouse con dbt: snapshot SCD2 -> staging -> estrella -> marts.

Se dispara cuando la ingesta actualiza el Asset ``raw_clima_aire``. Cosmos convierte cada
modelo de dbt en una tarea seguida de sus tests: si un test falla se frenan solo los modelos
que dependen de él, y un reintento repite únicamente lo que falló.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from typing import Any

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag, task
from clima_aire_common import RAW_DATA, WAREHOUSE_CONN_ID, warehouse_settings
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import InvocationMode, SourceRenderingBehavior
from cosmos.profiles import PostgresUserPasswordProfileMapping, RedshiftUserPasswordProfileMapping

DBT_PROJECT_DIR = os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt")
DBT_EXECUTABLE = "/opt/dbt_venv/bin/dbt"
WAREHOUSE_TYPE = os.environ.get("WAREHOUSE_TYPE", "redshift")

# Cosmos arma el profiles.yml desde la Connection: las credenciales no se duplican.
_PROFILE_MAPPINGS = {
    "redshift": RedshiftUserPasswordProfileMapping,
    "postgres": PostgresUserPasswordProfileMapping,
}
PROFILE = ProfileConfig(
    profile_name="clima_aire",
    target_name=WAREHOUSE_TYPE,
    profile_mapping=_PROFILE_MAPPINGS[WAREHOUSE_TYPE](
        conn_id=WAREHOUSE_CONN_ID,
        profile_args={"schema": os.environ.get("WAREHOUSE_SCHEMA", ""), "threads": 1},
    ),
)
# dbt está en otro virtualenv: Cosmos lo invoca como subproceso, al renderizar y al ejecutar.
DBT_EXECUTION = ExecutionConfig(
    dbt_executable_path=DBT_EXECUTABLE, invocation_mode=InvocationMode.SUBPROCESS
)
DBT_RENDER = RenderConfig(
    dbt_executable_path=DBT_EXECUTABLE,
    invocation_mode=InvocationMode.SUBPROCESS,
    # Tareas propias para los tests de las fuentes raw_* y para los que cruzan dos modelos.
    source_rendering_behavior=SourceRenderingBehavior.WITH_TESTS_OR_FRESHNESS,
    should_detach_multiple_parents_tests=True,
)


@dag(
    dag_id="transformacion_dbt",
    schedule=[RAW_DATA],
    start_date=datetime(2026, 6, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=20)},
    tags=["transformacion", "dbt"],
    doc_md=__doc__,
)
def transformacion_dbt() -> None:
    """Modelos dbt (una tarea por modelo, con sus tests) y un reporte al cerrar cada semana."""
    dbt = DbtTaskGroup(
        group_id="dbt",
        project_config=ProjectConfig(DBT_PROJECT_DIR),
        profile_config=PROFILE,
        execution_config=DBT_EXECUTION,
        render_config=DBT_RENDER,
        operator_args={
            # Parámetro de negocio editable desde la UI (Admin > Variables).
            "vars": {"umbral_pm25": "{{ var.value.get('umbral_pm25', 15) }}"},
            # Un modelo por vez: en Redshift, crear vistas en paralelo se bloquea.
            "pool": "dbt_warehouse",
        },
    )

    @task.branch
    def es_cierre_de_semana() -> str:
        """Si el último día cargado es domingo, la semana está completa: toca el reporte."""
        from clima_aire.warehouse import transaction

        with transaction(warehouse_settings()) as cursor:
            cursor.execute("SELECT MAX(fecha) FROM mart_clima_diario_ciudad")
            last_day = cursor.fetchone()[0]
        is_sunday = last_day is not None and last_day.weekday() == 6
        return "reporte_semanal" if is_sunday else "sin_reporte"

    @task
    def reporte_semanal() -> list[dict[str, Any]]:
        """Lee el ranking de calidad del aire de la última semana desde el mart."""
        from clima_aire.warehouse import transaction

        query = (
            "SELECT ranking, ciudad, pm2_5_promedio, dias_sobre_guia "
            "FROM mart_ranking_calidad_aire ORDER BY ranking"
        )
        with transaction(warehouse_settings()) as cursor:
            cursor.execute(query)
            columns = [column[0] for column in cursor.description]
            return [dict(zip(columns, row, strict=True)) for row in cursor.fetchall()]

    sin_reporte = EmptyOperator(task_id="sin_reporte")
    dbt >> es_cierre_de_semana() >> [reporte_semanal(), sin_reporte]


transformacion_dbt()
