from unittest.mock import MagicMock, patch

import pytest
import requests

from clima_aire.alerts import (
    MAX_ERROR_CHARS,
    failure_message,
    send_slack,
    success_message,
    weekly_report_message,
)

WEBHOOK = "https://hooks.example.com/services/test"


def test_send_slack_posts_text_as_json() -> None:
    with patch("clima_aire.alerts.requests.post") as post:
        send_slack(WEBHOOK, "hola")
    post.assert_called_once()
    assert post.call_args.args == (WEBHOOK,)
    assert post.call_args.kwargs["json"] == {"text": "hola"}


def test_send_slack_raises_on_http_error() -> None:
    response = MagicMock()
    response.raise_for_status.side_effect = requests.HTTPError("403")
    with (
        patch("clima_aire.alerts.requests.post", return_value=response),
        pytest.raises(requests.HTTPError),
    ):
        send_slack(WEBHOOK, "hola")


def test_failure_message_truncates_long_errors() -> None:
    message = failure_message("dag", "tarea", "run_1", "x" * 2000, "http://log")
    assert "x" * MAX_ERROR_CHARS + "…" in message
    assert "x" * (MAX_ERROR_CHARS + 1) not in message
    assert "`tarea`" in message
    assert "<http://log|Ver log>" in message


def test_success_message_shows_duration_in_minutes() -> None:
    assert "en 2.5 min" in success_message("dag", "run_1", 150)
    assert " min" not in success_message("dag", "run_1", None)


def test_weekly_report_lists_cities_in_order_and_handles_missing_values() -> None:
    rows = [
        {"ranking": 1, "ciudad": "Salta", "pm2_5_promedio": 21.456, "dias_sobre_guia": 5},
        {"ranking": 2, "ciudad": "Ushuaia", "pm2_5_promedio": None, "dias_sobre_guia": 0},
    ]
    lines = weekly_report_message(rows, 15).splitlines()
    assert "15 µg/m³" in lines[0]
    assert lines[1] == "1. Salta: 21.5 µg/m³, 5 días sobre la guía"
    assert lines[2] == "2. Ushuaia: sin datos, 0 días sobre la guía"


def test_weekly_report_without_rows() -> None:
    assert "no hay datos" in weekly_report_message([], 15)


def test_failure_message_escapes_slack_markup() -> None:
    message = failure_message("dag", "t", "r", "<Response [500]> & ```x```", "http://log")
    assert "&lt;Response [500]&gt; &amp; '''x'''" in message


def test_failure_message_without_exception() -> None:
    assert "sin detalle" in failure_message("dag", "t", "r", None, "http://log")
