"""Extracción: API de Open-Meteo -> capa Bronze (JSON crudo con metadatos de auditoría)."""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import asdict
from datetime import datetime
from pathlib import Path
from typing import Any

from clima_aire.decorators import log_duration
from clima_aire.open_meteo import City, Source, fetch_hourly
from clima_aire.window import Window


def bronze_path(bronze_dir: Path, source: Source, window: Window) -> Path:
    """Ruta determinística por fuente y ventana: re-ejecutar sobrescribe el mismo archivo."""
    name = f"{window.first_day:%Y%m%d}_{window.last_day:%Y%m%d}.json"
    return bronze_dir / source.name / name


@log_duration
def extract_to_bronze(
    source: Source,
    cities: Sequence[City],
    window: Window,
    *,
    bronze_dir: Path,
    run_id: str,
    ingested_at: datetime,
) -> Path:
    """Descarga la ventana para todas las ciudades y guarda la respuesta tal cual llegó."""
    responses = fetch_hourly(source, cities, window.first_day, window.last_day)
    if len(responses) != len(cities):
        raise ValueError(
            f"{source.name}: se esperaban {len(cities)} respuestas y llegaron {len(responses)}"
        )

    document: dict[str, Any] = {
        "source": source.name,
        "run_id": run_id,
        "ingested_at": ingested_at.isoformat(),
        "window_start": window.start.isoformat(),
        "window_end": window.end.isoformat(),
        "expected_records": len(cities) * window.hours,
        "cities": [asdict(city) for city in cities],
        "responses": responses,
    }
    path = bronze_path(bronze_dir, source, window)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(document, ensure_ascii=False), encoding="utf-8")
    return path
