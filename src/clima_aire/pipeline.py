"""Pasos del pipeline que orquestan Airflow y la carga histórica: transformar, validar, cargar."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from clima_aire.config import WarehouseSettings
from clima_aire.load import RAW_TABLES, merge_window
from clima_aire.quality import check_quality
from clima_aire.storage import read_silver, write_silver
from clima_aire.transform import bronze_to_silver
from clima_aire.window import Window


def transform_to_silver(bronze_file: Path, silver_dir: Path) -> dict[str, Any]:
    """Bronze -> Silver. Devuelve lo que necesita el paso de validación."""
    document = json.loads(bronze_file.read_text(encoding="utf-8"))
    df = bronze_to_silver(document)
    write_silver(df, silver_dir, document["source"])
    return {"rows": len(df), "expected_rows": document["expected_records"]}


def validate_silver(
    source_name: str,
    window: Window,
    silver_dir: Path,
    expected_rows: int,
    min_completeness: float,
) -> int:
    """Corre los checks bloqueantes sobre la ventana en Silver. Devuelve las filas validadas."""
    df = read_silver(silver_dir, source_name, window)
    check_quality(df, source_name, expected_rows, min_completeness)
    return len(df)


def load_silver(
    source_name: str, window: Window, silver_dir: Path, settings: WarehouseSettings
) -> int:
    """Carga la ventana de Silver a su tabla ``raw_*`` reemplazando ese rango."""
    df = read_silver(silver_dir, source_name, window)
    return merge_window(settings, RAW_TABLES[source_name], df, window)
