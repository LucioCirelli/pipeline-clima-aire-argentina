"""Pasos del pipeline que orquestan Airflow y la carga histórica."""

from __future__ import annotations

import json
from pathlib import Path

from clima_aire.config import WarehouseSettings
from clima_aire.load import RAW_TABLES, merge_window
from clima_aire.quality import check_quality
from clima_aire.storage import read_silver, write_silver
from clima_aire.transform import bronze_to_silver, document_window
from clima_aire.window import Window


def transform_to_silver(bronze_file: Path, silver_dir: Path, min_completeness: float) -> int:
    """Bronze -> checks de calidad -> Silver. Devuelve las filas escritas.

    Los checks corren antes de escribir: si fallan, Silver conserva la última versión válida.
    """
    document = json.loads(bronze_file.read_text(encoding="utf-8"))
    source_name = document["source"]
    window = document_window(document)
    city_ids = [city["id"] for city in document["cities"]]

    df = bronze_to_silver(document)
    check_quality(df, source_name, window, city_ids, min_completeness)
    write_silver(df, silver_dir, source_name, window)
    return len(df)


def load_silver(
    source_name: str, window: Window, silver_dir: Path, settings: WarehouseSettings
) -> int:
    """Carga la ventana de Silver a su tabla ``raw_*`` reemplazando ese rango."""
    df = read_silver(silver_dir, source_name, window)
    return merge_window(settings, RAW_TABLES[source_name], df, window)
