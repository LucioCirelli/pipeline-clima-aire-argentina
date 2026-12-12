"""Configuración del pipeline, leída siempre desde variables de entorno."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Literal

WarehouseType = Literal["redshift", "postgres"]
_DEFAULT_PORTS: dict[WarehouseType, int] = {"redshift": 5439, "postgres": 5432}


def _required(env: Mapping[str, str], name: str) -> str:
    value = env.get(name, "")
    if not value.strip():
        raise ValueError(f"Falta la variable de entorno {name}")
    return value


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

    def __post_init__(self) -> None:
        """Valida también cuando se construye desde una Connection de Airflow."""
        if self.type not in _DEFAULT_PORTS:
            raise ValueError(f"Tipo de warehouse inválido: {self.type!r}")
        for name in ("host", "database", "user", "password", "schema"):
            if not str(getattr(self, name) or "").strip():
                raise ValueError(f"Falta el dato de conexión al warehouse: {name}")
        if not 0 < self.port < 65536:
            raise ValueError(f"Puerto inválido: {self.port!r}")

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> WarehouseSettings:
        """Construye la configuración a partir de las variables ``WAREHOUSE_*``.

        Raises:
            ValueError: si falta una variable obligatoria o tiene un valor inválido.
        """
        env = os.environ if env is None else env
        warehouse_type = env.get("WAREHOUSE_TYPE") or "redshift"
        if warehouse_type not in _DEFAULT_PORTS:
            raise ValueError(f"WAREHOUSE_TYPE inválido: {warehouse_type!r}")

        port = env.get("WAREHOUSE_PORT") or str(_DEFAULT_PORTS[warehouse_type])
        if not port.strip().isdigit():
            raise ValueError(f"WAREHOUSE_PORT inválido: {port!r}")

        return cls(
            type=warehouse_type,
            host=_required(env, "WAREHOUSE_HOST"),
            port=int(port),
            database=_required(env, "WAREHOUSE_DB"),
            user=_required(env, "WAREHOUSE_USER"),
            password=_required(env, "WAREHOUSE_PASSWORD"),
            schema=_required(env, "WAREHOUSE_SCHEMA"),
        )
