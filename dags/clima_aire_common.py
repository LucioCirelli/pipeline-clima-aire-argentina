"""Piezas compartidas por los DAGs: conexiones, rutas, el Asset que los une, tareas y alertas."""

from __future__ import annotations

import logging
import os
from dataclasses import asdict
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.sdk import Asset, Connection, Variable, task
from psycopg.conninfo import make_conninfo

from clima_aire.config import WarehouseSettings

log = logging.getLogger(__name__)

WAREHOUSE_CONN_ID = "warehouse"
AUX_DB_CONN_ID = "aux_db"

DATA_DIR = Path(os.environ.get("PIPELINE_DATA_DIR", "/opt/airflow/data"))
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"

# La ingesta lo actualiza al terminar de cargar raw_*; eso dispara el DAG de transformación.
RAW_DATA = Asset("raw_clima_aire")


def warehouse_settings() -> WarehouseSettings:
    """Credenciales del warehouse tomadas de la Connection ``warehouse`` (nunca del código)."""
    conn = Connection.get(WAREHOUSE_CONN_ID)
    return WarehouseSettings(
        type=conn.conn_type,
        host=conn.host,
        port=conn.port,
        database=conn.schema,
        user=conn.login,
        password=conn.password,
        schema=conn.extra_dejson["schema"],
    )


def aux_db_conninfo() -> str:
    """Cadena de conexión a la base auxiliar, desde la Connection ``aux_db``."""
    conn = Connection.get(AUX_DB_CONN_ID)
    return make_conninfo(
        host=conn.host,
        port=conn.port,
        dbname=conn.schema,
        user=conn.login,
        password=conn.password,
    )


@task
def sincronizar_catalogo() -> list[dict[str, Any]]:
    """Replica el catálogo de la base auxiliar en raw_ciudades; devuelve las activas."""
    from clima_aire.catalog import active_cities, read_catalog
    from clima_aire.load import RAW_CITIES, replace_table

    catalog = read_catalog(aux_db_conninfo())
    cities = active_cities(catalog)
    if not cities:
        raise ValueError("El catálogo no tiene ciudades activas")
    replace_table(warehouse_settings(), RAW_CITIES, catalog.assign(ingestado_en=datetime.now(UTC)))
    return [asdict(city) for city in cities]


@task(outlets=[RAW_DATA])
def publicar_raw() -> None:
    """Marca el Asset raw_clima_aire: dispara el DAG de transformación."""


def alertas_activas() -> bool:
    """Interruptor ``alertas_slack_activas``, tolerante a cómo se escriba el valor en la UI."""
    value = str(Variable.get("alertas_slack_activas", "true")).strip().lower()
    return value not in {"false", "0", "no", "off"}


def notificar(text: str) -> None:
    """Envía ``text`` a Slack si hay webhook y las alertas están activas.

    Nunca lanza excepciones: una alerta que falla no debe tapar el error que reporta
    ni hacer fallar una corrida que salió bien. Si no se envía, el texto queda en el log.
    """
    webhook_url = os.environ.get("SLACK_WEBHOOK_URL", "")
    try:
        if not webhook_url or not alertas_activas():
            log.info("Alertas de Slack desactivadas; mensaje: %s", text)
            return
        from clima_aire.alerts import send_slack

        send_slack(webhook_url, text)
        log.info("Alerta enviada a Slack")
    except Exception:
        log.exception("No se pudo enviar la alerta a Slack; mensaje: %s", text)


def alertar_fallo(context: Any) -> None:
    """Callback de tarea: avisa cuando una tarea falla después de sus reintentos."""
    try:
        from clima_aire.alerts import failure_message

        ti = context["ti"]
        text = failure_message(
            ti.dag_id, ti.task_id, ti.run_id, context.get("exception"), ti.log_url
        )
    except Exception:
        log.exception("No se pudo armar la alerta de fallo")
        return
    notificar(text)


def alertar_exito(context: Any) -> None:
    """Callback de DAG: avisa cuando una corrida termina bien."""
    try:
        from clima_aire.alerts import success_message

        dag_run = context["dag_run"]
        duration = None
        if dag_run.start_date and dag_run.end_date:
            duration = (dag_run.end_date - dag_run.start_date).total_seconds()
        text = success_message(dag_run.dag_id, dag_run.run_id, duration)
    except Exception:
        log.exception("No se pudo armar la alerta de éxito")
        return
    notificar(text)


# Reintentos y alertas comunes a todas las tareas.
DEFAULT_ARGS: dict[str, Any] = {
    "retries": 2,
    "retry_delay": timedelta(seconds=20),
    "on_failure_callback": alertar_fallo,
}
