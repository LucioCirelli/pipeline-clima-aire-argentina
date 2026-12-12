"""Configuración del pipeline, leída siempre desde variables de entorno."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Literal

WarehouseType = Literal["redshift", "postgres"]
_DEFAULT_PORTS: dict[WarehouseType, int] = {"redshift": 5439, "postgres": 5432}


@dataclass(frozen=True)
class WarehouseSettings:
    """Datos de conexión al warehouse de destino (Redshift en producción, Postgres en tests)."""

    type: WarehouseType
    host: str
    port: int
    database: str
    user: str
    password: str = field(repr=False)
    schema: str

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> WarehouseSettings:
        """Construye la configuración a partir de las variables ``WAREHOUSE_*``.

        Raises:
            ValueError: si falta una variable obligatoria o el tipo no es soportado.
        """
        env = os.environ if env is None else env
        warehouse_type = env.get("WAREHOUSE_TYPE", "redshift")
        if warehouse_type not in _DEFAULT_PORTS:
            raise ValueError(f"WAREHOUSE_TYPE inválido: {warehouse_type!r}")

        try:
            return cls(
                type=warehouse_type,
                host=env["WAREHOUSE_HOST"],
                port=int(env.get("WAREHOUSE_PORT") or _DEFAULT_PORTS[warehouse_type]),
                database=env["WAREHOUSE_DB"],
                user=env["WAREHOUSE_USER"],
                password=env["WAREHOUSE_PASSWORD"],
                schema=env["WAREHOUSE_SCHEMA"],
            )
        except KeyError as missing:
            raise ValueError(f"Falta la variable de entorno {missing.args[0]}") from None
