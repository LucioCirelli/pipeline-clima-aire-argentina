"""Lectura y escritura del data lake local: Bronze (JSON) y Silver (Parquet por día)."""

from __future__ import annotations

import os
import tempfile
from collections.abc import Callable
from datetime import date
from functools import partial
from pathlib import Path

import pandas as pd

from clima_aire.window import Window


def _atomic_write(path: Path, write: Callable[[Path], object]) -> None:
    """Escribe en un temporal único del mismo directorio y lo renombra al destino.

    Así nunca queda un archivo a medio escribir y dos escrituras no se pisan el temporal.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.", suffix=".tmp")
    os.close(fd)
    tmp = Path(tmp_name)
    try:
        write(tmp)
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def atomic_write_text(path: Path, text: str) -> None:
    """Escribe texto UTF-8 de forma atómica."""
    _atomic_write(path, lambda tmp: tmp.write_text(text, encoding="utf-8"))


def silver_partition(silver_dir: Path, source_name: str, day: date) -> Path:
    """Ruta del Parquet de una fuente para un día (particionado estilo Hive)."""
    return silver_dir / source_name / f"fecha={day.isoformat()}" / "data.parquet"


def write_silver(
    df: pd.DataFrame, silver_dir: Path, source_name: str, window: Window
) -> list[Path]:
    """Reemplaza la partición de cada día de la ventana (idempotente).

    Raises:
        ValueError: si algún día de la ventana no tiene filas; nunca se deja una
            partición vieja mezclada con datos nuevos.
    """
    partitions = dict(tuple(df.groupby(df["medido_en"].dt.date)))
    days = set(window.days())
    if missing := sorted(str(day) for day in days - partitions.keys()):
        raise ValueError(f"{source_name}: días sin filas para escribir {missing}")
    if outside := sorted(str(day) for day in partitions.keys() - days):
        raise ValueError(f"{source_name}: filas fuera de la ventana en {outside}")

    paths = []
    for day in window.days():
        path = silver_partition(silver_dir, source_name, day)
        _atomic_write(path, partial(partitions[day].to_parquet, index=False))
        paths.append(path)
    return paths


def read_silver(silver_dir: Path, source_name: str, window: Window) -> pd.DataFrame:
    """Lee todas las particiones de la ventana.

    Raises:
        FileNotFoundError: si falta algún día, para no cargar una ventana incompleta.
    """
    paths = [silver_partition(silver_dir, source_name, day) for day in window.days()]
    missing = [path.parent.name for path in paths if not path.exists()]
    if missing:
        raise FileNotFoundError(f"Faltan particiones Silver de {source_name}: {missing}")
    return pd.concat([pd.read_parquet(path) for path in paths], ignore_index=True)
