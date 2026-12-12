import logging

import pytest

from clima_aire import decorators
from clima_aire.decorators import log_duration, retry


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    waits: list[float] = []
    monkeypatch.setattr(decorators.time, "sleep", waits.append)
    return waits


def test_retry_recovers_from_transient_errors(no_sleep: list[float]) -> None:
    calls = []

    @retry(attempts=3, backoff_seconds=1, retry_on=(ConnectionError,))
    def flaky() -> str:
        calls.append(1)
        if len(calls) < 3:
            raise ConnectionError("down")
        return "ok"

    assert flaky() == "ok"
    assert no_sleep == [1, 2]


def test_retry_gives_up_after_last_attempt() -> None:
    @retry(attempts=2, retry_on=(ConnectionError,))
    def always_fails() -> None:
        raise ConnectionError("down")

    with pytest.raises(ConnectionError):
        always_fails()


def test_retry_does_not_catch_unexpected_errors(no_sleep: list[float]) -> None:
    @retry(attempts=3, retry_on=(ConnectionError,))
    def broken() -> None:
        raise KeyError("bug")

    with pytest.raises(KeyError):
        broken()
    assert no_sleep == []


def test_log_duration_logs_function_name(caplog: pytest.LogCaptureFixture) -> None:
    @log_duration
    def work() -> int:
        return 42

    with caplog.at_level(logging.INFO):
        assert work() == 42
    assert "work tardó" in caplog.text
