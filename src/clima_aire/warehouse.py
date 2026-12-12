"""Conexión al warehouse: Redshift o Postgres detrás de la misma interfaz DB-API."""

from __future__ import annotations

import logging
from collections.abc import Iterator
from contextlib import closing, contextmanager
from typing import Any

from clima_aire.config import WarehouseSettings

CONNECT_TIMEOUT_SECONDS = 15
# En redshift_connector el timeout aplica a cada lectura del socket, no solo al conectar,
# así que tiene que alcanzar para la consulta más larga del pipeline.
REDSHIFT_SOCKET_TIMEOUT_SECONDS = 600

logger = logging.getLogger(__name__)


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
            timeout=REDSHIFT_SOCKET_TIMEOUT_SECONDS,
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

    try:
        with closing(conn.cursor()) as cursor:
            cursor.execute(f"SET search_path TO {quote_ident(settings.schema)}")
        conn.commit()
    except Exception:
        conn.close()
        raise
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
        try:
            conn.rollback()
        except Exception:
            logger.exception("Falló el rollback; se propaga el error original")
        raise
    finally:
        conn.close()
