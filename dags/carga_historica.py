"""Carga histórica a demanda: reprocesa un rango de fechas en tramos de hasta 31 días.

Usa los mismos pasos que la ingesta diaria (Bronze -> calidad -> Silver -> ``raw_*``), pero
con una tarea por tramo y fuente en lugar de una corrida por día, y publica el Asset una sola
vez al final: dbt corre una vez para todo el rango. Es idempotente como la ingesta diaria y
puede coincidir con ella: cada partición de Silver se escribe de forma atómica y cada carga
reemplaza su ventana bajo LOCK, así que el resultado no depende del orden.

Se lanza desde la UI (Trigger con parámetros) o con
``airflow dags trigger carga_historica -c '{"desde": "2026-06-01"}'``.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from typing import Any

from airflow.sdk import Param, Variable, dag, task
from airflow.sdk.types import DagRunProtocol
from clima_aire_common import (
    BRONZE_DIR,
    DEFAULT_ARGS,
    SILVER_DIR,
    alertar_exito,
    publicar_raw,
    sincronizar_catalogo,
    warehouse_settings,
)

from clima_aire.window import Window

SOURCES = ["clima", "aire"]
DIAS_POR_TRAMO = 31


@dag(
    dag_id="carga_historica",
    schedule=None,
    # Sin horario: solo corre cuando lo disparan, así que puede nacer activo.
    is_paused_upon_creation=False,
    start_date=datetime(2026, 6, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    on_success_callback=alertar_exito,
    params={
        "desde": Param("2026-06-01", type="string", format="date", description="Primer día"),
        "hasta": Param(
            None,
            type=["null", "string"],
            format="date",
            description="Último día (vacío: ayer)",
        ),
    },
    tags=["ingesta", "backfill"],
    doc_md=__doc__,
)
def carga_historica() -> None:
    """Una tarea por tramo y fuente, en paralelo acotado para no saturar API ni warehouse."""

    @task
    def planificar_tramos(
        params: dict[str, Any] | None = None, dag_run: DagRunProtocol | None = None
    ) -> list[dict[str, str]]:
        """Divide el rango pedido en tramos; rechaza rangos invertidos o que incluyan hoy."""
        assert params is not None and dag_run is not None
        today = dag_run.run_after.astimezone(UTC).date()
        first_day = date.fromisoformat(params["desde"])
        last_day = date.fromisoformat(params["hasta"]) if params["hasta"] else today - timedelta(1)
        if not first_day <= last_day < today:
            raise ValueError(
                f"Rango inválido: {first_day} a {last_day} (debe terminar antes de hoy)"
            )
        return [
            {"start": tramo.start.isoformat(), "end": tramo.end.isoformat()}
            for tramo in Window.for_days(first_day, last_day).split(DIAS_POR_TRAMO)
        ]

    @task(max_active_tis_per_dag=4)
    def procesar_tramo(
        fuente: str,
        tramo: dict[str, str],
        ciudades: list[dict[str, Any]],
        run_id: str | None = None,
    ) -> int:
        """Extrae, valida y carga un tramo de una fuente. Devuelve las filas cargadas."""
        from clima_aire.extract import extract_to_bronze
        from clima_aire.open_meteo import SOURCES as API_SOURCES
        from clima_aire.open_meteo import City
        from clima_aire.pipeline import load_silver, transform_to_silver

        window = Window(
            datetime.fromisoformat(tramo["start"]), datetime.fromisoformat(tramo["end"])
        )
        bronze_file = extract_to_bronze(
            API_SOURCES[fuente],
            [City(**ciudad) for ciudad in ciudades],
            window,
            bronze_dir=BRONZE_DIR,
            run_id=run_id or "manual",
            ingested_at=datetime.now(UTC),
        )
        min_completeness = float(Variable.get("completitud_minima", 0.95))
        transform_to_silver(bronze_file, SILVER_DIR, min_completeness)
        return load_silver(fuente, window, SILVER_DIR, warehouse_settings())

    tramos = planificar_tramos()
    ciudades = sincronizar_catalogo()
    cargas = procesar_tramo.partial(ciudades=ciudades).expand(fuente=SOURCES, tramo=tramos)
    cargas >> publicar_raw()


carga_historica()
