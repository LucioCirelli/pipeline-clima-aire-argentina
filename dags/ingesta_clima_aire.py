"""Ingesta diaria de clima y calidad del aire: Open-Meteo -> Bronze -> Silver -> ``raw_*``.

Cada corrida procesa su ``data_interval`` (un día UTC) extendido ``dias_solapamiento`` días
hacia atrás, porque la API corrige datos recientes. Re-ejecutar una fecha reemplaza esa ventana
en todas las capas, así que reintentos y backfills no duplican datos.

El catálogo de ciudades se toma siempre en su versión vigente: un backfill extrae las
ciudades activas hoy, y su historia de cambios queda en el snapshot SCD2 de dbt.
"""

from __future__ import annotations

from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.sdk import Variable, dag, task
from airflow.sdk.types import DagRunProtocol
from airflow.timetables.interval import CronDataIntervalTimetable
from clima_aire_common import BRONZE_DIR, RAW_DATA, SILVER_DIR, aux_db_conninfo, warehouse_settings

from clima_aire.window import Window

SOURCES = ("clima", "aire")


@dag(
    dag_id="ingesta_clima_aire",
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=datetime(2026, 6, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=20)},
    tags=["ingesta"],
    doc_md=__doc__,
)
def ingesta_clima_aire() -> None:
    """Catálogo + extracción por fuente en paralelo, con calidad bloqueante antes de cargar.

    Las librerías pesadas (pandas) se importan dentro de cada tarea: el DAG processor
    re-lee este archivo cada pocos segundos y así el parseo se mantiene liviano.
    """

    @task
    def calcular_ventana(
        data_interval_start: datetime | None = None,
        data_interval_end: datetime | None = None,
        dag_run: DagRunProtocol | None = None,
    ) -> dict[str, str]:
        """Ventana de la corrida: el data_interval más los días de solapamiento."""
        if data_interval_start and data_interval_end:
            window = Window.covering(data_interval_start, data_interval_end)
        else:
            # Corrida manual sin fecha lógica: procesa el último día completo antes de lanzarla.
            assert dag_run is not None
            yesterday = (dag_run.run_after.astimezone(UTC) - timedelta(days=1)).date()
            window = Window.for_days(yesterday, yesterday)
        window = window.extended(int(Variable.get("dias_solapamiento", 2)))
        return {"start": window.start.isoformat(), "end": window.end.isoformat()}

    @task
    def sincronizar_catalogo() -> list[dict[str, Any]]:
        """Replica el catálogo de la base auxiliar en raw_ciudades; devuelve las activas."""
        from clima_aire.catalog import active_cities, read_catalog
        from clima_aire.load import RAW_CITIES, replace_table

        catalog = read_catalog(aux_db_conninfo())
        cities = active_cities(catalog)
        if not cities:
            raise ValueError("El catálogo no tiene ciudades activas")
        replace_table(
            warehouse_settings(), RAW_CITIES, catalog.assign(ingestado_en=datetime.now(UTC))
        )
        return [asdict(city) for city in cities]

    @task
    def extraer(
        fuente: str,
        ciudades: list[dict[str, Any]],
        ventana: dict[str, str],
        run_id: str | None = None,
    ) -> str:
        """Descarga la ventana de la API y la guarda cruda en Bronze."""
        from clima_aire.extract import extract_to_bronze
        from clima_aire.open_meteo import SOURCES as API_SOURCES
        from clima_aire.open_meteo import City

        path = extract_to_bronze(
            API_SOURCES[fuente],
            [City(**ciudad) for ciudad in ciudades],
            _window(ventana),
            bronze_dir=BRONZE_DIR,
            run_id=run_id or "manual",
            ingested_at=datetime.now(UTC),
        )
        return str(path)

    @task
    def transformar_y_validar(bronze_file: str) -> int:
        """Bronze -> checks de calidad (frenan la corrida si fallan) -> Silver en Parquet."""
        from clima_aire.pipeline import transform_to_silver

        min_completeness = float(Variable.get("completitud_minima", 0.95))
        return transform_to_silver(Path(bronze_file), SILVER_DIR, min_completeness)

    @task
    def cargar(fuente: str, ventana: dict[str, str]) -> int:
        """Reemplaza la ventana en la tabla raw_* del warehouse."""
        from clima_aire.pipeline import load_silver

        return load_silver(fuente, _window(ventana), SILVER_DIR, warehouse_settings())

    @task(outlets=[RAW_DATA])
    def publicar_raw() -> None:
        """Marca el Asset raw_clima_aire: dispara el DAG de transformación."""

    ventana = calcular_ventana()
    ciudades = sincronizar_catalogo()
    cargas = []
    for fuente in SOURCES:
        bronze = extraer.override(task_id=f"extraer_{fuente}")(fuente, ciudades, ventana)
        silver = transformar_y_validar.override(task_id=f"transformar_y_validar_{fuente}")(bronze)
        carga = cargar.override(task_id=f"cargar_{fuente}")(fuente, ventana)
        silver >> carga
        cargas.append(carga)
    cargas >> publicar_raw()


def _window(ventana: dict[str, str]) -> Window:
    return Window(datetime.fromisoformat(ventana["start"]), datetime.fromisoformat(ventana["end"]))


ingesta_clima_aire()
