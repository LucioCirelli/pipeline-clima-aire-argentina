"""Carga de Silver a las tablas ``raw_*`` del warehouse, de forma idempotente."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import numpy as np
import pandas as pd

from clima_aire.config import WarehouseSettings, WarehouseType
from clima_aire.decorators import log_duration
from clima_aire.warehouse import transaction
from clima_aire.window import Window

INSERT_BATCH_ROWS = 500

_AUDIT_COLUMNS = {"fecha": "DATE", "run_id": "VARCHAR(256)", "ingestado_en": "TIMESTAMP"}


@dataclass(frozen=True)
class Table:
    """Tabla destino: nombre, columnas con su tipo SQL y columna temporal para el merge."""

    name: str
    columns: dict[str, str]
    sort_key: str

    def ddl(self, warehouse_type: WarehouseType) -> str:
        """``CREATE TABLE IF NOT EXISTS`` compatible con Redshift y Postgres."""
        columns = ",\n  ".join(f"{name} {sql_type}" for name, sql_type in self.columns.items())
        ddl = f"CREATE TABLE IF NOT EXISTS {self.name} (\n  {columns}\n)"
        if warehouse_type == "redshift":
            ddl += f" DISTSTYLE AUTO SORTKEY ({self.sort_key})"
        return ddl


RAW_WEATHER = Table(
    name="raw_clima_horario",
    columns={
        "ciudad_id": "VARCHAR(64) NOT NULL",
        "medido_en": "TIMESTAMP NOT NULL",
        "temperatura_c": "DOUBLE PRECISION",
        "humedad_relativa_pct": "DOUBLE PRECISION",
        "precipitacion_mm": "DOUBLE PRECISION",
        "viento_kmh": "DOUBLE PRECISION",
        **_AUDIT_COLUMNS,
    },
    sort_key="medido_en",
)
RAW_AIR_QUALITY = Table(
    name="raw_aire_horario",
    columns={
        "ciudad_id": "VARCHAR(64) NOT NULL",
        "medido_en": "TIMESTAMP NOT NULL",
        "pm2_5": "DOUBLE PRECISION",
        "pm10": "DOUBLE PRECISION",
        "ozono": "DOUBLE PRECISION",
        "dioxido_nitrogeno": "DOUBLE PRECISION",
        "aqi_us": "DOUBLE PRECISION",
        "aqi_europeo": "DOUBLE PRECISION",
        **_AUDIT_COLUMNS,
    },
    sort_key="medido_en",
)
RAW_CITIES = Table(
    name="raw_ciudades",
    columns={
        "ciudad_id": "VARCHAR(64) NOT NULL",
        "nombre": "VARCHAR(128) NOT NULL",
        "provincia": "VARCHAR(128)",
        "region": "VARCHAR(64)",
        "latitud": "DOUBLE PRECISION",
        "longitud": "DOUBLE PRECISION",
        "poblacion": "BIGINT",
        "activa": "BOOLEAN",
        "actualizado_en": "TIMESTAMP",
        "ingestado_en": "TIMESTAMP",
    },
    sort_key="ciudad_id",
)
RAW_TABLES = {"clima": RAW_WEATHER, "aire": RAW_AIR_QUALITY}


def to_db_value(value: Any) -> Any:
    """Convierte un valor de pandas a un tipo nativo de Python que entienden los drivers.

    Los nulos pasan a ``None`` y los timestamps a UTC sin zona (columnas ``TIMESTAMP``).
    """
    if pd.isna(value):
        return None
    if isinstance(value, pd.Timestamp):
        value = value.to_pydatetime()
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.astimezone(UTC).replace(tzinfo=None)
    if isinstance(value, np.generic):
        return value.item()
    return value


def to_rows(df: pd.DataFrame, columns: list[str]) -> list[tuple[Any, ...]]:
    """Filas listas para insertar, en el orden de ``columns``."""
    return [tuple(to_db_value(v) for v in row) for row in df[columns].itertuples(index=False)]


def _batches(rows: list[tuple[Any, ...]], size: int) -> Iterator[list[tuple[Any, ...]]]:
    for start in range(0, len(rows), size):
        yield rows[start : start + size]


def _insert(cursor: Any, table: Table, df: pd.DataFrame) -> None:
    columns = list(table.columns)
    placeholders = "(" + ", ".join(["%s"] * len(columns)) + ")"
    # INSERT multi-fila por lote: en Redshift insertar fila a fila es muy lento.
    for batch in _batches(to_rows(df, columns), INSERT_BATCH_ROWS):
        values = ", ".join([placeholders] * len(batch))
        params = [value for row in batch for value in row]
        cursor.execute(f"INSERT INTO {table.name} ({', '.join(columns)}) VALUES {values}", params)


@log_duration
def merge_window(
    settings: WarehouseSettings, table: Table, df: pd.DataFrame, window: Window
) -> int:
    """Reemplaza la ventana de las ciudades del lote en una transacción: DELETE + INSERT.

    Re-ejecutar la misma ventana deja exactamente las mismas filas (idempotencia).
    """
    if df.empty:
        raise ValueError(f"No se carga una ventana vacía en {table.name}")
    times = df[table.sort_key]
    outside = times.isna() | (times < window.start) | (times >= window.end)
    if outside.any():
        raise ValueError(f"{int(outside.sum())} filas quedan fuera de la ventana {window}")

    # Solo se reemplazan las ciudades del lote: desactivar una ciudad no borra su historia.
    city_ids = sorted(df["ciudad_id"].unique())
    city_placeholders = ", ".join(["%s"] * len(city_ids))

    with transaction(settings) as cursor:
        cursor.execute(table.ddl(settings.type))
        # Serializa cargas concurrentes de la misma tabla (p. ej. backfill + corrida diaria).
        cursor.execute(f"LOCK TABLE {table.name}")
        cursor.execute(
            f"DELETE FROM {table.name} WHERE {table.sort_key} >= %s AND {table.sort_key} < %s "
            f"AND ciudad_id IN ({city_placeholders})",
            (to_db_value(window.start), to_db_value(window.end), *city_ids),
        )
        _insert(cursor, table, df)
    return len(df)


@log_duration
def replace_table(settings: WarehouseSettings, table: Table, df: pd.DataFrame) -> int:
    """Reemplaza todo el contenido de una tabla chica (catálogos) en una transacción."""
    if df.empty:
        raise ValueError(f"No se reemplaza {table.name} con un DataFrame vacío")
    with transaction(settings) as cursor:
        cursor.execute(table.ddl(settings.type))
        cursor.execute(f"LOCK TABLE {table.name}")
        cursor.execute(f"DELETE FROM {table.name}")
        _insert(cursor, table, df)
    return len(df)
