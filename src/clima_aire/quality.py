"""Checks de calidad sobre Silver. Si alguno falla, la corrida se frena antes de escribir."""

from __future__ import annotations

from collections.abc import Sequence

import pandas as pd

from clima_aire.transform import KEY, measure_columns
from clima_aire.window import Window

# Rangos físicamente plausibles; fuera de esto el dato es un error, no un extremo climático.
VALID_RANGES: dict[str, tuple[float, float]] = {
    "temperatura_c": (-60, 60),
    "humedad_relativa_pct": (0, 100),
    "precipitacion_mm": (0, 500),
    "viento_kmh": (0, 400),
    "pm2_5": (0, 2000),
    "pm10": (0, 5000),
    "ozono": (0, 1000),
    "dioxido_nitrogeno": (0, 1000),
    "aqi_us": (0, 500),
    "aqi_europeo": (0, 500),
}


class DataQualityError(Exception):
    """Uno o más checks bloqueantes fallaron."""


def find_issues(
    df: pd.DataFrame,
    source_name: str,
    window: Window,
    city_ids: Sequence[str],
    min_completeness: float,
) -> list[str]:
    """Evalúa completitud, unicidad y validez. Devuelve la lista de problemas encontrados."""
    issues = []

    null_keys = int(df[KEY].isna().any(axis=1).sum())
    if null_keys:
        issues.append(f"completitud: {null_keys} filas con clave nula")

    rows_per_city = df["ciudad_id"].value_counts()
    min_rows = window.hours * min_completeness
    incomplete = sorted(city for city in city_ids if rows_per_city.get(city, 0) < min_rows)
    if incomplete:
        issues.append(
            f"completitud: menos del {min_completeness:.0%} de las {window.hours} horas "
            f"en {incomplete}"
        )

    missing_days = sorted(set(window.days()) - set(df["medido_en"].dt.date))
    if missing_days:
        issues.append(f"completitud: días sin datos {[str(day) for day in missing_days]}")

    duplicated = int(df.duplicated(KEY).sum())
    if duplicated:
        issues.append(f"unicidad: {duplicated} filas duplicadas por {KEY}")

    for column in measure_columns(source_name):
        low, high = VALID_RANGES[column]
        out_of_range = int((~df[column].between(low, high) & df[column].notna()).sum())
        if out_of_range:
            issues.append(f"validez: {out_of_range} valores de {column} fuera de [{low}, {high}]")
        if len(df) and df[column].isna().all():
            issues.append(f"completitud: {column} vino vacía en todas las filas")

    return issues


def check_quality(
    df: pd.DataFrame,
    source_name: str,
    window: Window,
    city_ids: Sequence[str],
    min_completeness: float = 0.95,
) -> None:
    """Lanza ``DataQualityError`` si hay algún problema (severidad error: frena el pipeline)."""
    issues = find_issues(df, source_name, window, city_ids, min_completeness)
    if issues:
        raise DataQualityError(f"{source_name}: " + "; ".join(issues))
