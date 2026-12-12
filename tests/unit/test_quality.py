from datetime import date

import pandas as pd
import pytest

from clima_aire.quality import DataQualityError, check_quality, find_issues
from clima_aire.window import Window

DAY = Window.for_days(date(2026, 12, 10), date(2026, 12, 10))
CITIES = ["cordoba", "salta"]


def weather(**overrides: object) -> pd.DataFrame:
    """24 horas completas para dos ciudades, con valores válidos."""
    hours = pd.date_range("2026-12-10", periods=24, freq="h", tz="UTC")
    df = pd.DataFrame(
        {
            "ciudad_id": [city for city in CITIES for _ in hours],
            "medido_en": list(hours) * len(CITIES),
            "temperatura_c": 20.0,
            "humedad_relativa_pct": 50.0,
            "precipitacion_mm": 0.0,
            "viento_kmh": 12.0,
        }
    )
    return df.assign(**overrides)


def issues_of(df: pd.DataFrame, min_completeness: float = 1.0) -> list[str]:
    return find_issues(df, "clima", DAY, CITIES, min_completeness)


def test_valid_data_has_no_issues() -> None:
    assert issues_of(weather()) == []


def test_detects_city_with_missing_hours() -> None:
    df = weather().drop(index=range(24, 30))

    assert issues_of(df, min_completeness=0.95) == [
        "completitud: menos del 95% de las 24 horas en ['salta']"
    ]


def test_detects_city_missing_entirely() -> None:
    df = weather().query("ciudad_id == 'cordoba'")

    assert "['salta']" in issues_of(df)[0]


def test_detects_missing_day_in_multi_day_window() -> None:
    two_days = Window.for_days(date(2026, 12, 9), date(2026, 12, 10))

    issues = find_issues(weather(), "clima", two_days, CITIES, min_completeness=0.5)

    assert issues == ["completitud: días sin datos ['2026-12-09']"]


def test_detects_null_keys() -> None:
    df = weather()
    df.loc[0, "ciudad_id"] = None

    assert "completitud: 1 filas con clave nula" in issues_of(df, min_completeness=0.9)


def test_detects_duplicates() -> None:
    df = pd.concat([weather(), weather().head(1)])

    assert "unicidad: 1 filas duplicadas por ['ciudad_id', 'medido_en']" in issues_of(df)


def test_detects_out_of_range_values_but_ignores_nulls() -> None:
    df = weather()
    df.loc[0, "humedad_relativa_pct"] = 140.0
    df.loc[1, "humedad_relativa_pct"] = None

    assert issues_of(df) == ["validez: 1 valores de humedad_relativa_pct fuera de [0, 100]"]


def test_detects_fully_empty_measure() -> None:
    assert issues_of(weather(viento_kmh=float("nan"))) == [
        "completitud: viento_kmh vino vacía en todas las filas"
    ]


def test_check_quality_stops_the_pipeline() -> None:
    with pytest.raises(DataQualityError, match="clima: validez"):
        check_quality(weather(temperatura_c=95.0), "clima", DAY, CITIES)
