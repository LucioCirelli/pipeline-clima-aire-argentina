"""Conexión al warehouse: Redshift o Postgres detrás de la misma interfaz DB-API."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import closing, contextmanager
from typing import Any

from clima_aire.config import WarehouseSettings

CONNECT_TIMEOUT_SECONDS = 15


def quote_ident(name: str) -> str:
    """Entrecomilla un identificador SQL (necesario si empieza con un dígito)."""
    return '"' + name.replace('"', '""') + '"'


def connect(settings: WarehouseSettings) -> Any:
    """Abre una conexión con ``search_path`` apuntando al schema del proyecto.

    Ambos drivers usan el paramstyle ``%s``, así el SQL de carga es el mismo.
    """
    conn: Any
    if settings.type == "redshift":
        import redshift_connector

        conn = redshift_connector.connect(
            host=settings.host,
            port=settings.port,
            database=settings.database,
            user=settings.user,
            password=settings.password,
            timeout=CONNECT_TIMEOUT_SECONDS,
        )
    else:
        import psycopg

        conn = psycopg.connect(
            host=settings.host,
            port=settings.port,
            dbname=settings.database,
            user=settings.user,
            password=settings.password,
            connect_timeout=CONNECT_TIMEOUT_SECONDS,
        )

    with closing(conn.cursor()) as cursor:
        cursor.execute(f"SET search_path TO {quote_ident(settings.schema)}")
    conn.commit()
    return conn


@contextmanager
def transaction(settings: WarehouseSettings) -> Iterator[Any]:
    """Abre una transacción y devuelve un cursor: commit si todo sale bien, rollback si no."""
    conn = connect(settings)
    try:
        with closing(conn.cursor()) as cursor:
            yield cursor
        conn.commit()
    except BaseException:
        conn.rollback()
        raise
    finally:
        conn.close()
