import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import pytest
import requests

from clima_aire import decorators, extract, open_meteo
from clima_aire.open_meteo import AIR_QUALITY, WEATHER, TransientAPIError, fetch_hourly
from clima_aire.window import Window
from tests.conftest import CITIES

DAY = Window.for_days(date(2026, 12, 10), date(2026, 12, 10))


class FakeResponse:
    def __init__(self, payload: Any, status_code: int = 200) -> None:
        self._payload = payload
        self.status_code = status_code

    def json(self) -> Any:
        return self._payload

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(f"HTTP {self.status_code}")


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(decorators.time, "sleep", lambda _: None)


def test_fetch_sends_window_and_coordinates(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, Any] = {}

    def fake_get(url: str, params: dict[str, str], timeout: int) -> FakeResponse:
        captured.update(url=url, params=params)
        return FakeResponse([{}, {}])

    monkeypatch.setattr(open_meteo.requests, "get", fake_get)

    fetch_hourly(WEATHER, CITIES, date(2026, 12, 8), date(2026, 12, 10))

    assert captured["url"] == WEATHER.url
    assert captured["params"]["latitude"] == "-34.6037,-31.4201"
    assert captured["params"]["start_date"] == "2026-12-08"
    assert captured["params"]["end_date"] == "2026-12-10"
    assert captured["params"]["timezone"] == "GMT"


def test_fetch_wraps_single_location_in_list(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(open_meteo.requests, "get", lambda *a, **k: FakeResponse({"hourly": {}}))

    assert fetch_hourly(AIR_QUALITY, CITIES[:1], DAY.first_day, DAY.last_day) == [{"hourly": {}}]


def test_fetch_retries_rate_limit_then_succeeds(monkeypatch: pytest.MonkeyPatch) -> None:
    responses = iter([FakeResponse({}, 429), FakeResponse({}, 503), FakeResponse([{}])])
    monkeypatch.setattr(open_meteo.requests, "get", lambda *a, **k: next(responses))

    assert fetch_hourly(WEATHER, CITIES[:1], DAY.first_day, DAY.last_day) == [{}]


def test_fetch_gives_up_on_persistent_server_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(open_meteo.requests, "get", lambda *a, **k: FakeResponse({}, 500))

    with pytest.raises(TransientAPIError):
        fetch_hourly(WEATHER, CITIES, DAY.first_day, DAY.last_day)


def test_fetch_does_not_retry_client_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = []

    def fake_get(*args: Any, **kwargs: Any) -> FakeResponse:
        calls.append(1)
        return FakeResponse({"reason": "bad param"}, 400)

    monkeypatch.setattr(open_meteo.requests, "get", fake_get)

    with pytest.raises(requests.HTTPError):
        fetch_hourly(WEATHER, CITIES, DAY.first_day, DAY.last_day)
    assert len(calls) == 1


def test_extract_writes_bronze_document_with_audit_metadata(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, weather_responses: list[dict[str, Any]]
) -> None:
    monkeypatch.setattr(extract, "fetch_hourly", lambda *a: weather_responses)
    ingested_at = datetime(2026, 12, 11, 3, tzinfo=UTC)

    path = extract.extract_to_bronze(
        WEATHER, CITIES, DAY, bronze_dir=tmp_path, run_id="manual__1", ingested_at=ingested_at
    )
    document = json.loads(path.read_text(encoding="utf-8"))

    assert path == tmp_path / "clima" / "20261210_20261210.json"
    assert document["run_id"] == "manual__1"
    assert document["expected_records"] == 2 * 24
    assert [city["id"] for city in document["cities"]] == ["buenos_aires", "cordoba"]
    assert document["responses"] == weather_responses


def test_extract_rejects_incomplete_responses(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(extract, "fetch_hourly", lambda *a: [{}])

    with pytest.raises(ValueError, match="se esperaban 2"):
        extract.extract_to_bronze(
            WEATHER, CITIES, DAY, bronze_dir=tmp_path, run_id="r", ingested_at=datetime.now(UTC)
        )


def test_extract_rejects_naive_ingestion_time(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="zona horaria"):
        extract.extract_to_bronze(
            WEATHER, CITIES, DAY, bronze_dir=tmp_path, run_id="r", ingested_at=datetime(2026, 1, 1)
        )
