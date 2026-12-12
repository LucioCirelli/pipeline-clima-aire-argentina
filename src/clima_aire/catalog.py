"""Lectura del catálogo de ciudades desde la base auxiliar Postgres."""

from __future__ import annotations

import pandas as pd
import psycopg

from clima_aire.open_meteo import City

CATALOG_COLUMNS = [
    "ciudad_id",
    "nombre",
    "provincia",
    "region",
    "latitud",
    "longitud",
    "poblacion",
    "activa",
    "actualizado_en",
]


def read_catalog(conninfo: str) -> pd.DataFrame:
    """Devuelve el catálogo completo (activas e inactivas) ordenado por ``ciudad_id``."""
    query = f"SELECT {', '.join(CATALOG_COLUMNS)} FROM ciudades ORDER BY ciudad_id"
    with psycopg.connect(conninfo) as conn, conn.cursor() as cur:
        cur.execute(query)
        rows = cur.fetchall()
    return pd.DataFrame(rows, columns=CATALOG_COLUMNS)


def active_cities(catalog: pd.DataFrame) -> list[City]:
    """Ciudades marcadas como activas: son las que se extraen de la API."""
    active = catalog[catalog["activa"].astype(bool)]
    return [
        City(id=str(city_id), latitude=float(lat), longitude=float(lon))
        for city_id, lat, lon in zip(
            active["ciudad_id"], active["latitud"], active["longitud"], strict=True
        )
    ]
