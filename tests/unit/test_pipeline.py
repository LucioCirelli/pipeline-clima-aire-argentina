import json
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from clima_aire.pipeline import transform_to_silver
from clima_aire.quality import DataQualityError
from clima_aire.storage import read_silver
from clima_aire.window import Window

DAY = Window.for_days(date(2026, 12, 10), date(2026, 12, 10))


def write_bronze(path: Path, responses: list[dict[str, Any]]) -> Path:
    document = {
        "source": "clima",
        "run_id": "manual__1",
        "ingested_at": "2026-12-11T03:00:00+00:00",
        "window_start": DAY.start.isoformat(),
        "window_end": DAY.end.isoformat(),
        "expected_records": 48,
        "cities": [{"id": "buenos_aires"}, {"id": "cordoba"}],
        "responses": responses,
    }
    path.write_text(json.dumps(document), encoding="utf-8")
    return path


def test_transform_writes_validated_silver(
    tmp_path: Path, weather_responses: list[dict[str, Any]]
) -> None:
    bronze = write_bronze(tmp_path / "bronze.json", weather_responses)

    rows = transform_to_silver(bronze, tmp_path / "silver", min_completeness=1.0)

    assert rows == 48
    assert len(read_silver(tmp_path / "silver", "clima", DAY)) == 48


def test_invalid_data_never_overwrites_good_silver(
    tmp_path: Path, weather_responses: list[dict[str, Any]]
) -> None:
    silver_dir = tmp_path / "silver"
    transform_to_silver(write_bronze(tmp_path / "ok.json", weather_responses), silver_dir, 1.0)

    weather_responses[0]["hourly"]["temperature_2m"][0] = 99.0
    with pytest.raises(DataQualityError):
        transform_to_silver(write_bronze(tmp_path / "bad.json", weather_responses), silver_dir, 1.0)

    assert read_silver(silver_dir, "clima", DAY)["temperatura_c"].max() < 60
