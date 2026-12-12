"""Piezas compartidas por los DAGs: conexiones, rutas del data lake y el Asset que los une."""

from __future__ import annotations

import os
from pathlib import Path

from airflow.sdk import Asset, Connection
from psycopg.conninfo import make_conninfo

from clima_aire.config import WarehouseSettings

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
