"""Lectura y escritura del data lake local: Bronze (JSON) y Silver (Parquet por día)."""

from __future__ import annotations

import os
from pathlib import Path

import pandas as pd

from clima_aire.window import Window


def atomic_write_text(path: Path, text: str) -> None:
    """Escribe en un temporal y lo renombra: nunca queda un archivo a medio escribir."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(tmp, path)


def silver_partition(silver_dir: Path, source_name: str, day: object) -> Path:
    """Ruta del Parquet de una fuente para un día (particionado estilo Hive)."""
    return silver_dir / source_name / f"fecha={day}" / "data.parquet"


def write_silver(df: pd.DataFrame, silver_dir: Path, source_name: str) -> list[Path]:
    """Escribe un Parquet por día, reemplazando la partición completa (idempotente).

    Asume que ``df`` trae días completos, como garantiza ``Window``.
    """
    paths = []
    for day, partition in df.groupby("fecha", sort=True):
        path = silver_partition(silver_dir, source_name, day)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f".{path.name}.tmp")
        partition.to_parquet(tmp, index=False)
        os.replace(tmp, path)
        paths.append(path)
    return paths


def read_silver(silver_dir: Path, source_name: str, window: Window) -> pd.DataFrame:
    """Lee las particiones de la ventana; los días sin archivo simplemente no aportan filas."""
    paths = [silver_partition(silver_dir, source_name, day) for day in window.days()]
    frames = [pd.read_parquet(path) for path in paths if path.exists()]
    if not frames:
        raise FileNotFoundError(f"No hay datos Silver de {source_name} para {window}")
    return pd.concat(frames, ignore_index=True)
