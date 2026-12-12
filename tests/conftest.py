import json
from pathlib import Path
from typing import Any

import pytest

from clima_aire.open_meteo import City

FIXTURES = Path(__file__).parent / "fixtures"

# Las fixtures son respuestas reales de Open-Meteo para el 2026-12-10, en este orden.
CITIES = [
    City(id="buenos_aires", latitude=-34.6037, longitude=-58.3816),
    City(id="cordoba", latitude=-31.4201, longitude=-64.1888),
]


def load_fixture(name: str) -> list[dict[str, Any]]:
    data: list[dict[str, Any]] = json.loads((FIXTURES / name).read_text(encoding="utf-8"))
    return data


@pytest.fixture
def weather_responses() -> list[dict[str, Any]]:
    return load_fixture("weather_response.json")


@pytest.fixture
def air_responses() -> list[dict[str, Any]]:
    return load_fixture("air_quality_response.json")
