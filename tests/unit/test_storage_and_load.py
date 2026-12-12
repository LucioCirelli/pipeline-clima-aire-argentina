from datetime import UTC, date, datetime
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from clima_aire.load import RAW_WEATHER, to_db_value, to_rows
from clima_aire.storage import read_silver, silver_partition, write_silver
from clima_aire.window import Window


def silver(days: list[str], temperature: float = 20.0) -> pd.DataFrame:
    times = pd.to_datetime([f"{day}T{hour:02d}:00" for day in days for hour in (0, 12)], utc=True)
    return pd.DataFrame(
        {
            "ciudad_id": "cordoba",
            "medido_en": times,
            "temperatura_c": temperature,
            "fecha": times.date,
        }
    )


def window(first: str, last: str) -> Window:
    return Window.for_days(date.fromisoformat(first), date.fromisoformat(last))


def test_write_silver_creates_one_partition_per_day(tmp_path: Path) -> None:
    df = silver(["2026-12-09", "2026-12-10"])

    paths = write_silver(df, tmp_path, "clima", window("2026-12-09", "2026-12-10"))

    assert paths == [
        silver_partition(tmp_path, "clima", date(2026, 12, 9)),
        silver_partition(tmp_path, "clima", date(2026, 12, 10)),
    ]
    assert paths[0].as_posix().endswith("clima/fecha=2026-12-09/data.parquet")


def test_rewriting_a_day_replaces_the_partition(tmp_path: Path) -> None:
    day = window("2026-12-10", "2026-12-10")
    write_silver(silver(["2026-12-10"], temperature=20.0), tmp_path, "clima", day)
    write_silver(silver(["2026-12-10"], temperature=25.0), tmp_path, "clima", day)

    df = read_silver(tmp_path, "clima", day)

    assert len(df) == 2
    assert set(df["temperatura_c"]) == {25.0}


def test_read_silver_only_returns_days_in_window(tmp_path: Path) -> None:
    days = ["2026-12-08", "2026-12-09", "2026-12-10"]
    write_silver(silver(days), tmp_path, "clima", window(days[0], days[-1]))

    df = read_silver(tmp_path, "clima", window("2026-12-09", "2026-12-10"))

    assert sorted(set(df["fecha"])) == [date(2026, 12, 9), date(2026, 12, 10)]


def test_read_silver_fails_if_any_day_is_missing(tmp_path: Path) -> None:
    write_silver(silver(["2026-12-10"]), tmp_path, "clima", window("2026-12-10", "2026-12-10"))

    with pytest.raises(FileNotFoundError, match="fecha=2026-12-09"):
        read_silver(tmp_path, "clima", window("2026-12-09", "2026-12-10"))


def test_write_silver_rejects_window_with_empty_day(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="días sin filas"):
        write_silver(silver(["2026-12-10"]), tmp_path, "clima", window("2026-12-09", "2026-12-10"))


def test_write_silver_rejects_rows_outside_window(tmp_path: Path) -> None:
    df = silver(["2026-12-09", "2026-12-10"])

    with pytest.raises(ValueError, match="fuera de la ventana"):
        write_silver(df, tmp_path, "clima", window("2026-12-10", "2026-12-10"))
    assert not list(tmp_path.rglob("*.parquet"))


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (np.float64("nan"), None),
        (pd.NaT, None),
        (None, None),
        (np.int64(7), 7),
        (np.bool_(True), True),
        (pd.Timestamp("2026-12-10T03:00", tz="UTC"), datetime(2026, 12, 10, 3)),
        (
            pd.Timestamp("2026-12-10T00:00", tz="America/Argentina/Buenos_Aires"),
            datetime(2026, 12, 10, 3),
        ),
        (date(2026, 12, 10), date(2026, 12, 10)),
        ("cordoba", "cordoba"),
    ],
)
def test_to_db_value_returns_native_python_types(value: object, expected: object) -> None:
    assert to_db_value(value) == expected


def test_to_rows_follows_table_column_order() -> None:
    df = silver(["2026-12-10"]).assign(
        humedad_relativa_pct=np.nan,
        precipitacion_mm=0.0,
        viento_kmh=5.0,
        run_id="r1",
        ingestado_en=pd.Timestamp(datetime(2026, 12, 11, tzinfo=UTC)),
    )

    rows = to_rows(df, list(RAW_WEATHER.columns))

    assert rows[0] == (
        "cordoba",
        datetime(2026, 12, 10, 0),
        20.0,
        None,
        0.0,
        5.0,
        date(2026, 12, 10),
        "r1",
        datetime(2026, 12, 11),
    )


def test_redshift_ddl_adds_sort_key_and_postgres_does_not() -> None:
    assert RAW_WEATHER.ddl("redshift").endswith("SORTKEY (medido_en)")
    assert "SORTKEY" not in RAW_WEATHER.ddl("postgres")
