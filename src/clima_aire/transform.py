"""Transformaciones Bronze -> Silver con pandas: aplanar, renombrar, tipar, filtrar y deduplicar.

Son funciones puras (DataFrame in -> DataFrame out) para poder testearlas sin red ni disco.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime
from typing import Any

import pandas as pd

from clima_aire.window import Window

COLUMN_NAMES: dict[str, dict[str, str]] = {
    "clima": {
        "temperature_2m": "temperatura_c",
        "relative_humidity_2m": "humedad_relativa_pct",
        "precipitation": "precipitacion_mm",
        "wind_speed_10m": "viento_kmh",
    },
    "aire": {
        "pm2_5": "pm2_5",
        "pm10": "pm10",
        "ozone": "ozono",
        "nitrogen_dioxide": "dioxido_nitrogeno",
        "us_aqi": "aqi_us",
        "european_aqi": "aqi_europeo",
    },
}
KEY = ["ciudad_id", "medido_en"]


def measure_columns(source_name: str) -> list[str]:
    """Columnas de medidas (ya renombradas) de una fuente."""
    return list(COLUMN_NAMES[source_name].values())


def flatten_responses(responses: Sequence[dict[str, Any]], city_ids: Sequence[str]) -> pd.DataFrame:
    """Convierte las series horarias de cada ciudad en una tabla larga (ciudad x hora)."""
    frames = [
        pd.DataFrame(response["hourly"]).assign(ciudad_id=city_id)
        for city_id, response in zip(city_ids, responses, strict=True)
    ]
    return pd.concat(frames, ignore_index=True)


def clean(raw: pd.DataFrame, source_name: str, window: Window) -> pd.DataFrame:
    """Renombra, tipa, recorta a la ventana, descarta filas vacías y deduplica por clave."""
    measures = measure_columns(source_name)
    # reindex: si la API omite una variable, queda como nula en vez de romper la corrida.
    df = raw.rename(columns={"time": "medido_en", **COLUMN_NAMES[source_name]}).reindex(
        columns=[*KEY, *measures]
    )
    df = df.assign(
        ciudad_id=df["ciudad_id"].astype("string").str.strip().str.lower(),
        medido_en=pd.to_datetime(df["medido_en"], utc=True),
        **{col: pd.to_numeric(df[col], errors="coerce").astype("float64") for col in measures},
    )
    in_window = df["medido_en"].ge(window.start) & df["medido_en"].lt(window.end)

    return (
        df.loc[in_window]
        .dropna(subset=measures, how="all")
        .drop_duplicates(subset=KEY, keep="last")
        .sort_values(KEY)
        .reset_index(drop=True)
    )


def add_audit_columns(df: pd.DataFrame, *, run_id: str, ingested_at: datetime) -> pd.DataFrame:
    """Agrega la fecha de partición y la trazabilidad de la corrida que cargó cada fila."""
    return df.assign(
        fecha=df["medido_en"].dt.date,
        run_id=run_id,
        ingestado_en=pd.Timestamp(ingested_at).tz_convert("UTC"),
    )


def document_window(document: dict[str, Any]) -> Window:
    """Ventana que pidió la corrida que generó un documento Bronze."""
    return Window(
        datetime.fromisoformat(document["window_start"]),
        datetime.fromisoformat(document["window_end"]),
    )


def bronze_to_silver(document: dict[str, Any]) -> pd.DataFrame:
    """Aplica todas las transformaciones a un documento Bronze."""
    window = document_window(document)
    city_ids = [city["id"] for city in document["cities"]]
    raw = flatten_responses(document["responses"], city_ids)
    return add_audit_columns(
        clean(raw, document["source"], window),
        run_id=document["run_id"],
        ingested_at=datetime.fromisoformat(document["ingested_at"]),
    )
