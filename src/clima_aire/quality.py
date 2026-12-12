"""Checks de calidad sobre Silver. Si alguno falla, la corrida se frena antes de cargar."""

from __future__ import annotations

import pandas as pd

from clima_aire.transform import KEY, measure_columns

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
    df: pd.DataFrame, source_name: str, expected_rows: int, min_completeness: float
) -> list[str]:
    """Evalúa completitud, unicidad y validez. Devuelve la lista de problemas encontrados."""
    issues = []

    received = len(df)
    if received < expected_rows * min_completeness:
        issues.append(
            f"completitud: {received} filas de {expected_rows} esperadas "
            f"(mínimo {min_completeness:.0%})"
        )

    null_keys = int(df[KEY].isna().any(axis=1).sum())
    if null_keys:
        issues.append(f"completitud: {null_keys} filas con clave nula")

    duplicated = int(df.duplicated(KEY).sum())
    if duplicated:
        issues.append(f"unicidad: {duplicated} filas duplicadas por {KEY}")

    for column in measure_columns(source_name):
        low, high = VALID_RANGES[column]
        out_of_range = int((~df[column].between(low, high) & df[column].notna()).sum())
        if out_of_range:
            issues.append(f"validez: {out_of_range} valores de {column} fuera de [{low}, {high}]")
        if received and df[column].isna().all():
            issues.append(f"completitud: {column} vino vacía en todas las filas")

    return issues


def check_quality(
    df: pd.DataFrame, source_name: str, expected_rows: int, min_completeness: float = 0.95
) -> None:
    """Lanza ``DataQualityError`` si hay algún problema (severidad error: frena el pipeline)."""
    issues = find_issues(df, source_name, expected_rows, min_completeness)
    if issues:
        raise DataQualityError(f"{source_name}: " + "; ".join(issues))
