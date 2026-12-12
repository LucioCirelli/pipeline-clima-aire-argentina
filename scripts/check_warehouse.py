"""Verifica la conexión y los permisos en el warehouse configurado en ``.env``.

Uso: ``uv run python scripts/check_warehouse.py``
"""

from __future__ import annotations

from dotenv import load_dotenv

from clima_aire.config import WarehouseSettings
from clima_aire.warehouse import quote_ident, transaction

PROBE_TABLE = "tmp_connection_probe"


def main() -> None:
    """Muestra identidad y permisos, y crea y borra una tabla de prueba en el schema."""
    load_dotenv()
    settings = WarehouseSettings.from_env()
    schema = quote_ident(settings.schema)

    with transaction(settings) as cur:
        cur.execute("SELECT current_user, current_database(), current_schema(), version()")
        user, database, current_schema, version = cur.fetchone()
        print(f"usuario={user} base={database} schema={current_schema}")
        print(f"motor={version[:60]}")

        cur.execute("SELECT has_database_privilege(current_user, current_database(), 'CREATE')")
        print(f"puede crear schemas: {cur.fetchone()[0]}")

        cur.execute(f"DROP TABLE IF EXISTS {schema}.{PROBE_TABLE}")
        cur.execute(f"CREATE TABLE {schema}.{PROBE_TABLE} (id INT)")
        cur.execute(f"INSERT INTO {schema}.{PROBE_TABLE} VALUES (1), (2)")
        cur.execute(f"SELECT COUNT(*) FROM {schema}.{PROBE_TABLE}")
        print(f"tabla de prueba: {cur.fetchone()[0]} filas")
        cur.execute(f"DROP TABLE {schema}.{PROBE_TABLE}")

    print("OK: conexión y permisos de escritura verificados")


if __name__ == "__main__":
    main()
