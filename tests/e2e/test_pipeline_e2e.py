"""Pipeline completo contra Postgres: catálogo -> API (mockeada) -> Bronze -> Silver -> raw -> dbt.

Recorre los mismos pasos que los DAGs, dos veces para probar la idempotencia, y después
cambia una ciudad en el catálogo para verificar el historial SCD2 de punta a punta.
"""

import os
import shutil
import subprocess
from collections.abc import Iterator
from contextlib import closing
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from psycopg.conninfo import make_conninfo

from clima_aire.catalog import active_cities, read_catalog
from clima_aire.config import WarehouseSettings
from clima_aire.extract import extract_to_bronze
from clima_aire.load import RAW_CITIES, replace_table
from clima_aire.open_meteo import AIR_QUALITY, WEATHER
from clima_aire.pipeline import load_silver, transform_to_silver
from clima_aire.warehouse import connect, quote_ident, transaction
from clima_aire.window import Window
from tests.conftest import load_fixture

pytestmark = pytest.mark.e2e

REPO = Path(__file__).resolve().parents[2]
DBT_PROJECT = REPO / "dbt" / "clima_aire"
DBT_BIN = os.environ.get("DBT_BIN", "dbt")

DAY = date(2026, 12, 10)  # Día de las respuestas guardadas en tests/fixtures.
CITIES_IN_FIXTURES = ("buenos_aires", "cordoba")
HOURS = 24 * len(CITIES_IN_FIXTURES)

SETTINGS = WarehouseSettings(
    type="postgres",
    host=os.environ.get("TEST_PG_HOST", "localhost"),
    port=int(os.environ.get("TEST_PG_PORT", "5433")),
    database="postgres",
    user="postgres",
    password=os.environ.get("TEST_PG_PASSWORD", "postgres"),
    schema="2026_e2e_schema",
)
AUX_SCHEMA = "e2e_aux"
AUX_CONNINFO = make_conninfo(
    host=SETTINGS.host,
    port=SETTINGS.port,
    dbname=SETTINGS.database,
    user=SETTINGS.user,
    password=SETTINGS.password,
    options=f"-c search_path={AUX_SCHEMA}",
)


class FakeResponse:
    """Respuesta HTTP mínima con el JSON de una fixture."""

    status_code = 200

    def __init__(self, payload: list[dict[str, Any]]) -> None:
        self._payload = payload

    def raise_for_status(self) -> None:
        """Siempre exitosa."""

    def json(self) -> list[dict[str, Any]]:
        """Payload de la fixture."""
        return self._payload


FIXTURE_BY_URL = {
    WEATHER.url: "weather_response.json",
    AIR_QUALITY.url: "air_quality_response.json",
}


def fake_get(url: str, **_: Any) -> FakeResponse:
    return FakeResponse(load_fixture(FIXTURE_BY_URL[url]))


@pytest.fixture(scope="module")
def environment() -> Iterator[None]:
    """Schemas limpios: el del warehouse y el catálogo cargado con sql/aux_db/init.sql."""
    if shutil.which(DBT_BIN) is None:
        message = f"dbt no disponible: definir DBT_BIN (actual: {DBT_BIN})"
        if os.environ.get("REQUIRE_TEST_PG"):
            pytest.fail(message)
        pytest.skip(message)
    try:
        conn = connect(SETTINGS)
    except Exception as error:
        if os.environ.get("REQUIRE_TEST_PG"):
            raise
        pytest.skip(f"Postgres de test no disponible: {error}")
    init_sql = (REPO / "sql" / "aux_db" / "init.sql").read_text(encoding="utf-8")
    with closing(conn), conn.cursor() as cur:
        for schema in (SETTINGS.schema, AUX_SCHEMA):
            cur.execute(f"DROP SCHEMA IF EXISTS {quote_ident(schema)} CASCADE")
            cur.execute(f"CREATE SCHEMA {quote_ident(schema)}")
        cur.execute(f"SET search_path TO {AUX_SCHEMA}")
        cur.execute(init_sql)
        # Solo hay respuestas grabadas para estas dos ciudades.
        cur.execute(
            "UPDATE ciudades SET activa = false WHERE ciudad_id <> ALL(%s)",
            (list(CITIES_IN_FIXTURES),),
        )
        conn.commit()
    yield


def run_ingestion(data_dir: Path) -> None:
    """Lo que hace el DAG de ingesta para un día, con la API mockeada."""
    window = Window.for_days(DAY, DAY)
    catalog = read_catalog(AUX_CONNINFO)
    cities = active_cities(catalog)
    replace_table(SETTINGS, RAW_CITIES, catalog.assign(ingestado_en=datetime.now(UTC)))
    with patch("clima_aire.open_meteo.requests.get", side_effect=fake_get):
        for source in (WEATHER, AIR_QUALITY):
            bronze = extract_to_bronze(
                source,
                cities,
                window,
                bronze_dir=data_dir / "bronze",
                run_id="e2e",
                ingested_at=datetime.now(UTC),
            )
            transform_to_silver(bronze, data_dir / "silver", min_completeness=0.95)
            load_silver(source.name, window, data_dir / "silver", SETTINGS)


def run_dbt(tmp_path: Path) -> None:
    """``dbt build`` completo (modelos, snapshot y tests) contra el Postgres de test."""
    env = {
        **os.environ,
        "WAREHOUSE_TYPE": "postgres",
        "WAREHOUSE_HOST": SETTINGS.host,
        "WAREHOUSE_PORT": str(SETTINGS.port),
        "WAREHOUSE_DB": SETTINGS.database,
        "WAREHOUSE_USER": SETTINGS.user,
        "WAREHOUSE_PASSWORD": SETTINGS.password,
        "WAREHOUSE_SCHEMA": SETTINGS.schema,
        "DBT_TARGET_PATH": str(tmp_path / "target"),
        "DBT_LOG_PATH": str(tmp_path / "logs"),
    }
    result = subprocess.run(
        [DBT_BIN, "build", "--project-dir", str(DBT_PROJECT), "--profiles-dir", str(DBT_PROJECT)],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout[-4000:] + result.stderr[-2000:]


def query(sql: str) -> list[tuple[Any, ...]]:
    with transaction(SETTINGS) as cursor:
        cursor.execute(sql)
        rows: list[tuple[Any, ...]] = cursor.fetchall()
    return rows


def test_pipeline_end_to_end(environment: None, tmp_path: Path) -> None:
    run_ingestion(tmp_path)
    run_ingestion(tmp_path)  # Re-ejecutar el mismo día no duplica nada.
    assert query("SELECT COUNT(*) FROM raw_clima_horario") == [(HOURS,)]
    assert query("SELECT COUNT(*) FROM raw_aire_horario") == [(HOURS,)]

    run_dbt(tmp_path)
    assert query(
        "SELECT COUNT(*), COUNT(DISTINCT medicion_key), COUNT(ciudad_key) "
        "FROM fact_mediciones_horarias"
    ) == [(HOURS, HOURS, HOURS)]
    # El día local (UTC-3) parte el día UTC en dos: 3 horas del 9 y 21 del 10.
    assert query(
        "SELECT fecha, MIN(horas_con_datos), MAX(horas_con_datos) "
        "FROM mart_clima_diario_ciudad GROUP BY fecha ORDER BY fecha"
    ) == [(date(2026, 12, 9), 3, 3), (DAY, 21, 21)]

    with transaction(SETTINGS) as cursor:
        cursor.execute(
            f"UPDATE {AUX_SCHEMA}.ciudades SET poblacion = poblacion + 1 "
            "WHERE ciudad_id = 'cordoba'"
        )
    run_ingestion(tmp_path)
    run_dbt(tmp_path)

    assert query(
        "SELECT ciudad_id, COUNT(*), SUM(CASE WHEN es_actual THEN 1 ELSE 0 END) "
        "FROM dim_ciudad WHERE ciudad_id IN ('buenos_aires', 'cordoba') "
        "GROUP BY ciudad_id ORDER BY ciudad_id"
    ) == [("buenos_aires", 1, 1), ("cordoba", 2, 1)]
    assert query("SELECT COUNT(*), COUNT(ciudad_key) FROM fact_mediciones_horarias") == [
        (HOURS, HOURS)
    ]
    # Las mediciones previas al cambio quedan asociadas a la versión vigente en ese momento.
    assert query(
        "SELECT ciudad.numero_version, COUNT(*) FROM fact_mediciones_horarias AS hecho "
        "JOIN dim_ciudad AS ciudad ON hecho.ciudad_key = ciudad.ciudad_key "
        "WHERE hecho.ciudad_id = 'cordoba' GROUP BY ciudad.numero_version"
    ) == [(1, 24)]
