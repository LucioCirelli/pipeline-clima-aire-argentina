from datetime import UTC, date, datetime
from typing import Any

import pandas as pd
import pytest

from clima_aire.transform import (
    add_audit_columns,
    bronze_to_silver,
    clean,
    flatten_responses,
    measure_columns,
)
from clima_aire.window import Window

DAY = Window.for_days(date(2026, 12, 10), date(2026, 12, 10))
CITY_IDS = ["buenos_aires", "cordoba"]


def raw_rows(rows: list[dict[str, Any]]) -> pd.DataFrame:
    base = {"ciudad_id": "cordoba", "temperature_2m": 20.0, "relative_humidity_2m": 50}
    base |= {"precipitation": 0.0, "wind_speed_10m": 10.0}
    return pd.DataFrame([{**base, **row} for row in rows])


def test_flatten_creates_one_row_per_city_and_hour(
    weather_responses: list[dict[str, Any]],
) -> None:
    df = flatten_responses(weather_responses, CITY_IDS)

    assert len(df) == 2 * 24
    assert df["ciudad_id"].value_counts().to_dict() == {"buenos_aires": 24, "cordoba": 24}


def test_flatten_requires_one_city_per_response(
    weather_responses: list[dict[str, Any]],
) -> None:
    with pytest.raises(ValueError):
        flatten_responses(weather_responses, ["buenos_aires"])


def test_clean_renames_and_types_columns(weather_responses: list[dict[str, Any]]) -> None:
    df = clean(flatten_responses(weather_responses, CITY_IDS), "clima", DAY)

    assert list(df.columns) == ["ciudad_id", "medido_en", *measure_columns("clima")]
    assert str(df["medido_en"].dt.tz) == "UTC"
    assert (df[measure_columns("clima")].dtypes == "float64").all()


def test_clean_keeps_only_hours_inside_window() -> None:
    raw = raw_rows(
        [
            {"time": "2026-12-09T23:00"},
            {"time": "2026-12-10T00:00"},
            {"time": "2026-12-10T23:00"},
            {"time": "2026-12-11T00:00"},
        ]
    )

    df = clean(raw, "clima", DAY)

    assert df["medido_en"].tolist() == [
        pd.Timestamp("2026-12-10T00:00", tz="UTC"),
        pd.Timestamp("2026-12-10T23:00", tz="UTC"),
    ]


def test_clean_deduplicates_by_city_and_hour_keeping_last() -> None:
    raw = raw_rows(
        [
            {"time": "2026-12-10T05:00", "temperature_2m": 18.0},
            {"time": "2026-12-10T05:00", "temperature_2m": 19.5},
        ]
    )

    df = clean(raw, "clima", DAY)

    assert len(df) == 1
    assert df.loc[0, "temperatura_c"] == 19.5


def test_clean_drops_rows_without_any_measure_but_keeps_partial_ones() -> None:
    empty = dict.fromkeys(
        ["temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m"]
    )
    raw = raw_rows(
        [
            {"time": "2026-12-10T01:00", **empty},
            {"time": "2026-12-10T02:00", "precipitation": None},
        ]
    )

    df = clean(raw, "clima", DAY)

    assert df["medido_en"].dt.hour.tolist() == [2]
    assert pd.isna(df.loc[0, "precipitacion_mm"])


def test_clean_normalizes_city_ids_and_coerces_bad_numbers() -> None:
    raw = raw_rows(
        [{"time": "2026-12-10T03:00", "ciudad_id": " Cordoba ", "temperature_2m": "n/a"}]
    )

    df = clean(raw, "clima", DAY)

    assert df.loc[0, "ciudad_id"] == "cordoba"
    assert pd.isna(df.loc[0, "temperatura_c"])


def test_audit_columns_trace_the_run(air_responses: list[dict[str, Any]]) -> None:
    ingested_at = datetime(2026, 12, 11, 3, 5, tzinfo=UTC)
    df = clean(flatten_responses(air_responses, CITY_IDS), "aire", DAY)

    audited = add_audit_columns(df, run_id="scheduled__2026-12-11", ingested_at=ingested_at)

    assert set(audited["fecha"]) == {date(2026, 12, 10)}
    assert set(audited["run_id"]) == {"scheduled__2026-12-11"}
    assert audited["ingestado_en"].iloc[0] == pd.Timestamp(ingested_at)


def test_bronze_to_silver_applies_the_whole_chain(air_responses: list[dict[str, Any]]) -> None:
    document = {
        "source": "aire",
        "run_id": "manual__1",
        "ingested_at": "2026-12-11T03:00:00+00:00",
        "window_start": DAY.start.isoformat(),
        "window_end": DAY.end.isoformat(),
        "cities": [{"id": city_id} for city_id in CITY_IDS],
        "responses": air_responses,
    }

    df = bronze_to_silver(document)

    assert len(df) == 48
    assert not df.duplicated(["ciudad_id", "medido_en"]).any()
    assert {"pm2_5", "aqi_us", "fecha", "run_id", "ingestado_en"} <= set(df.columns)


def test_clean_fills_missing_variables_with_nulls() -> None:
    raw = raw_rows([{"time": "2026-12-10T04:00"}]).drop(columns="wind_speed_10m")

    df = clean(raw, "clima", DAY)

    assert pd.isna(df.loc[0, "viento_kmh"])
