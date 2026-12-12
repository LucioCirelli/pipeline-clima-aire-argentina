import pandas as pd
import pytest

from clima_aire.quality import DataQualityError, check_quality, find_issues


def weather(rows: int = 3, **overrides: list[object]) -> pd.DataFrame:
    data: dict[str, list[object]] = {
        "ciudad_id": ["cordoba"] * rows,
        "medido_en": pd.date_range("2026-12-10", periods=rows, freq="h", tz="UTC").tolist(),
        "temperatura_c": [20.0] * rows,
        "humedad_relativa_pct": [50.0] * rows,
        "precipitacion_mm": [0.0] * rows,
        "viento_kmh": [12.0] * rows,
    }
    return pd.DataFrame(data | overrides)


def test_valid_data_has_no_issues() -> None:
    assert find_issues(weather(), "clima", expected_rows=3, min_completeness=1) == []


def test_detects_missing_rows() -> None:
    issues = find_issues(weather(rows=2), "clima", expected_rows=3, min_completeness=0.95)

    assert issues == ["completitud: 2 filas de 3 esperadas (mínimo 95%)"]


def test_detects_null_keys() -> None:
    df = weather(ciudad_id=["cordoba", None, "cordoba"])

    assert any("clave nula" in issue for issue in find_issues(df, "clima", 3, 1))


def test_detects_duplicates() -> None:
    df = weather()
    df.loc[2, "medido_en"] = df.loc[1, "medido_en"]

    assert any(issue.startswith("unicidad: 1") for issue in find_issues(df, "clima", 3, 1))


def test_detects_out_of_range_values_but_ignores_nulls() -> None:
    df = weather(humedad_relativa_pct=[50.0, 140.0, None])

    issues = find_issues(df, "clima", 3, 1)

    assert issues == ["validez: 1 valores de humedad_relativa_pct fuera de [0, 100]"]


def test_detects_fully_empty_measure() -> None:
    df = weather(viento_kmh=[None, None, None])

    assert find_issues(df, "clima", 3, 1) == [
        "completitud: viento_kmh vino vacía en todas las filas"
    ]


def test_check_quality_stops_the_pipeline() -> None:
    with pytest.raises(DataQualityError, match="clima: validez"):
        check_quality(weather(temperatura_c=[20.0, 95.0, 21.0]), "clima", expected_rows=3)
