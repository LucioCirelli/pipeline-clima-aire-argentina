"""Carga contra un Postgres real (en CI corre como service container)."""

import os
from collections.abc import Iterator
from datetime import UTC, date, datetime

import pandas as pd
import pytest

from clima_aire.config import WarehouseSettings
from clima_aire.load import RAW_CITIES, RAW_WEATHER, merge_window, replace_table
from clima_aire.warehouse import connect, quote_ident, transaction
from clima_aire.window import Window

pytestmark = pytest.mark.integration

SETTINGS = WarehouseSettings(
    type="postgres",
    host=os.environ.get("TEST_PG_HOST", "localhost"),
    port=int(os.environ.get("TEST_PG_PORT", "5433")),
    database="postgres",
    user="postgres",
    password=os.environ.get("TEST_PG_PASSWORD", "postgres"),
    schema="2026_test_schema",
)


@pytest.fixture(autouse=True)
def clean_schema() -> Iterator[None]:
    try:
        conn = connect(SETTINGS)
    except Exception as error:
        if os.environ.get("REQUIRE_TEST_PG"):
            raise
        pytest.skip(f"Postgres de test no disponible: {error}")
    schema = quote_ident(SETTINGS.schema)
    with conn.cursor() as cur:
        cur.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        cur.execute(f"CREATE SCHEMA {schema}")
    conn.commit()
    conn.close()
    yield


def weather(day: date, temperature: float) -> pd.DataFrame:
    times = pd.date_range(day, periods=24, freq="h", tz="UTC")
    return pd.DataFrame(
        {
            "ciudad_id": "cordoba",
            "medido_en": times,
            "temperatura_c": temperature,
            "humedad_relativa_pct": 50.0,
            "precipitacion_mm": 0.0,
            "viento_kmh": 10.0,
            "fecha": times.date,
            "run_id": "test",
            "ingestado_en": pd.Timestamp(datetime(2026, 12, 11, tzinfo=UTC)),
        }
    )


def query(sql: str) -> list[tuple[object, ...]]:
    with transaction(SETTINGS) as cur:
        cur.execute(sql)
        rows: list[tuple[object, ...]] = cur.fetchall()
    return rows


def test_merging_same_window_twice_does_not_duplicate() -> None:
    day = Window.for_days(date(2026, 12, 10), date(2026, 12, 10))
    df = weather(date(2026, 12, 10), 20.0)

    merge_window(SETTINGS, RAW_WEATHER, df, day)
    merge_window(SETTINGS, RAW_WEATHER, df, day)

    assert query("SELECT COUNT(*) FROM raw_clima_horario") == [(24,)]


def test_merge_replaces_only_the_window() -> None:
    first, second = date(2026, 12, 9), date(2026, 12, 10)
    both = Window.for_days(first, second)
    merge_window(
        SETTINGS, RAW_WEATHER, pd.concat([weather(first, 10.0), weather(second, 10.0)]), both
    )

    corrected = weather(second, 30.0)
    merge_window(SETTINGS, RAW_WEATHER, corrected, Window.for_days(second, second))

    rows = query(
        "SELECT fecha, MIN(temperatura_c), COUNT(*) FROM raw_clima_horario "
        "GROUP BY fecha ORDER BY fecha"
    )
    assert rows == [(first, 10.0, 24), (second, 30.0, 24)]


def test_merge_rejects_rows_outside_window() -> None:
    with pytest.raises(ValueError, match="fuera de la ventana"):
        merge_window(
            SETTINGS,
            RAW_WEATHER,
            weather(date(2026, 12, 9), 10.0),
            Window.for_days(date(2026, 12, 10), date(2026, 12, 10)),
        )


def test_failed_load_leaves_previous_data_untouched() -> None:
    day = Window.for_days(date(2026, 12, 10), date(2026, 12, 10))
    merge_window(SETTINGS, RAW_WEATHER, weather(date(2026, 12, 10), 20.0), day)

    broken = weather(date(2026, 12, 10), 25.0).assign(ciudad_id=None)
    with pytest.raises(Exception, match="null"):
        merge_window(SETTINGS, RAW_WEATHER, broken, day)

    assert query("SELECT COUNT(*), MIN(temperatura_c) FROM raw_clima_horario") == [(24, 20.0)]


def test_replace_table_keeps_only_latest_catalog() -> None:
    def catalog(population: int) -> pd.DataFrame:
        return pd.DataFrame(
            {
                "ciudad_id": ["cordoba"],
                "nombre": ["Córdoba"],
                "provincia": ["Córdoba"],
                "region": ["Centro"],
                "latitud": [-31.42],
                "longitud": [-64.19],
                "poblacion": [population],
                "activa": [True],
                "actualizado_en": [pd.Timestamp("2026-12-01", tz="UTC")],
                "ingestado_en": [pd.Timestamp("2026-12-11", tz="UTC")],
            }
        )

    replace_table(SETTINGS, RAW_CITIES, catalog(1_000))
    replace_table(SETTINGS, RAW_CITIES, catalog(2_000))

    assert query("SELECT ciudad_id, poblacion FROM raw_ciudades") == [("cordoba", 2_000)]


def test_merge_rejects_rows_without_timestamp() -> None:
    day = Window.for_days(date(2026, 12, 10), date(2026, 12, 10))
    df = weather(date(2026, 12, 10), 20.0)
    df.loc[0, "medido_en"] = pd.NaT

    with pytest.raises(ValueError, match="fuera de la ventana"):
        merge_window(SETTINGS, RAW_WEATHER, df, day)


def test_replace_table_refuses_empty_catalog() -> None:
    with pytest.raises(ValueError, match="vacío"):
        replace_table(SETTINGS, RAW_CITIES, pd.DataFrame())


def test_merge_keeps_history_of_cities_not_in_batch() -> None:
    day = Window.for_days(date(2026, 12, 10), date(2026, 12, 10))
    both = pd.concat(
        [
            weather(date(2026, 12, 10), 20.0),
            weather(date(2026, 12, 10), 15.0).assign(ciudad_id="salta"),
        ]
    )
    merge_window(SETTINGS, RAW_WEATHER, both, day)

    merge_window(SETTINGS, RAW_WEATHER, weather(date(2026, 12, 10), 21.0), day)

    rows = query(
        "SELECT ciudad_id, MAX(temperatura_c), COUNT(*) FROM raw_clima_horario "
        "GROUP BY 1 ORDER BY 1"
    )
    assert rows == [("cordoba", 21.0, 24), ("salta", 15.0, 24)]
