"""Mensajes a Slack por Incoming Webhook: fallos, corridas exitosas y reporte semanal."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

import requests

from clima_aire.decorators import retry

SLACK_TIMEOUT_SECONDS = 10
MAX_ERROR_CHARS = 500


@retry(attempts=3, backoff_seconds=2, retry_on=(requests.ConnectionError, requests.Timeout))
def send_slack(webhook_url: str, text: str) -> None:
    """Publica ``text`` en el canal del webhook."""
    response = requests.post(webhook_url, json={"text": text}, timeout=SLACK_TIMEOUT_SECONDS)
    response.raise_for_status()


def failure_message(dag_id: str, task_id: str, run_id: str, error: object, log_url: str) -> str:
    """Mensaje de una tarea que falló tras agotar sus reintentos."""
    detail = "sin detalle, ver el log" if error is None else _escape(str(error))
    if len(detail) > MAX_ERROR_CHARS:
        detail = detail[:MAX_ERROR_CHARS] + "…"
    return (
        f":red_circle: *{dag_id}* falló en `{task_id}`\n"
        f"Corrida: `{run_id}`\n"
        f"Error: ```{detail}```\n"
        f"<{log_url}|Ver log>"
    )


def success_message(dag_id: str, run_id: str, duration_seconds: float | None) -> str:
    """Mensaje de una corrida que terminó bien."""
    duration = "" if duration_seconds is None else f" en {duration_seconds / 60:.1f} min"
    return f":large_green_circle: *{dag_id}* terminó OK{duration}\nCorrida: `{run_id}`"


def weekly_report_message(rows: Sequence[Mapping[str, Any]], pm25_threshold: float) -> str:
    """Ranking semanal de ciudades por PM2.5 promedio, de peor a mejor."""
    if not rows:
        return ":bar_chart: *Calidad del aire semanal*: no hay datos de la última semana."
    lines = [f":bar_chart: *Calidad del aire, últimos 7 días* (guía OMS: {pm25_threshold:g} µg/m³)"]
    for row in rows:
        pm25 = row["pm2_5_promedio"]
        pm25_text = "sin datos" if pm25 is None else f"{float(pm25):.1f} µg/m³"
        lines.append(
            f"{row['ranking']}. {row['ciudad']}: {pm25_text}, "
            f"{row['dias_sobre_guia']} días sobre la guía"
        )
    return "\n".join(lines)


def _escape(text: str) -> str:
    """Escapa los caracteres de control de Slack y evita cerrar antes el bloque de código."""
    text = text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    return text.replace("```", "'''")
