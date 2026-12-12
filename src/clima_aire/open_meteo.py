"""Cliente HTTP de las APIs de Open-Meteo (clima y calidad del aire)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from typing import Any

import requests

from clima_aire.decorators import retry

REQUEST_TIMEOUT_SECONDS = 60
_TRANSIENT_STATUS = {429, 500, 502, 503, 504}


class TransientAPIError(Exception):
    """Error recuperable de la API (rate limit o falla del servidor)."""


@dataclass(frozen=True)
class City:
    """Ciudad a consultar, identificada por su id del catálogo."""

    id: str
    latitude: float
    longitude: float


@dataclass(frozen=True)
class Source:
    """Endpoint de Open-Meteo y variables horarias que se piden."""

    name: str
    url: str
    variables: tuple[str, ...]


WEATHER = Source(
    name="clima",
    url="https://historical-forecast-api.open-meteo.com/v1/forecast",
    variables=("temperature_2m", "relative_humidity_2m", "precipitation", "wind_speed_10m"),
)
AIR_QUALITY = Source(
    name="aire",
    url="https://air-quality-api.open-meteo.com/v1/air-quality",
    variables=("pm2_5", "pm10", "ozone", "nitrogen_dioxide", "us_aqi", "european_aqi"),
)
SOURCES = {source.name: source for source in (WEATHER, AIR_QUALITY)}


@retry(
    attempts=4,
    backoff_seconds=5,
    retry_on=(TransientAPIError, requests.ConnectionError, requests.Timeout),
)
def fetch_hourly(
    source: Source, cities: Sequence[City], start: date, end: date
) -> list[dict[str, Any]]:
    """Pide datos horarios en UTC de varias ciudades entre ``start`` y ``end`` (inclusive).

    Returns:
        Una respuesta por ciudad, en el mismo orden que ``cities``.
    """
    if not cities:
        raise ValueError("Se necesita al menos una ciudad")

    params = {
        "latitude": ",".join(f"{city.latitude:.4f}" for city in cities),
        "longitude": ",".join(f"{city.longitude:.4f}" for city in cities),
        "hourly": ",".join(source.variables),
        "start_date": start.isoformat(),
        "end_date": end.isoformat(),
        "timezone": "GMT",
    }
    response = requests.get(source.url, params=params, timeout=REQUEST_TIMEOUT_SECONDS)
    if response.status_code in _TRANSIENT_STATUS:
        raise TransientAPIError(f"{source.name}: HTTP {response.status_code}")
    response.raise_for_status()

    payload = response.json()
    # Con una sola coordenada la API devuelve un objeto; con varias, una lista.
    return payload if isinstance(payload, list) else [payload]
