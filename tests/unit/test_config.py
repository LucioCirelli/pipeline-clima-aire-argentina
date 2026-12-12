import pytest

from clima_aire.config import WarehouseSettings
from clima_aire.warehouse import quote_ident

BASE_ENV = {
    "WAREHOUSE_HOST": "localhost",
    "WAREHOUSE_DB": "dw",
    "WAREHOUSE_USER": "user",
    "WAREHOUSE_PASSWORD": "s3cr&t!",
    "WAREHOUSE_SCHEMA": "2026_schema",
}


def test_from_env_defaults_to_redshift_port() -> None:
    settings = WarehouseSettings.from_env(BASE_ENV)

    assert settings.type == "redshift"
    assert settings.port == 5439


def test_from_env_uses_postgres_default_port() -> None:
    settings = WarehouseSettings.from_env({**BASE_ENV, "WAREHOUSE_TYPE": "postgres"})

    assert settings.port == 5432


def test_password_is_hidden_from_repr() -> None:
    assert "s3cr&t!" not in repr(WarehouseSettings.from_env(BASE_ENV))


def test_missing_variable_is_reported_by_name() -> None:
    env = {k: v for k, v in BASE_ENV.items() if k != "WAREHOUSE_HOST"}

    with pytest.raises(ValueError, match="WAREHOUSE_HOST"):
        WarehouseSettings.from_env(env)


def test_empty_variable_counts_as_missing() -> None:
    with pytest.raises(ValueError, match="WAREHOUSE_SCHEMA"):
        WarehouseSettings.from_env({**BASE_ENV, "WAREHOUSE_SCHEMA": "  "})


def test_empty_type_falls_back_to_redshift() -> None:
    assert WarehouseSettings.from_env({**BASE_ENV, "WAREHOUSE_TYPE": ""}).type == "redshift"


def test_invalid_port_is_reported_by_name() -> None:
    with pytest.raises(ValueError, match="WAREHOUSE_PORT"):
        WarehouseSettings.from_env({**BASE_ENV, "WAREHOUSE_PORT": "abc"})


def test_unknown_warehouse_type_is_rejected() -> None:
    with pytest.raises(ValueError, match="WAREHOUSE_TYPE"):
        WarehouseSettings.from_env({**BASE_ENV, "WAREHOUSE_TYPE": "mysql"})


def test_quote_ident_handles_leading_digit_and_quotes() -> None:
    assert quote_ident("2026_schema") == '"2026_schema"'
    assert quote_ident('we"ird') == '"we""ird"'


def test_direct_construction_validates_type() -> None:
    with pytest.raises(ValueError, match="inválido"):
        WarehouseSettings(
            type="mysql",  # type: ignore[arg-type]
            host="h",
            port=1,
            database="d",
            user="u",
            password="p",
            schema="s",
        )


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [("host", "", "host"), ("schema", None, "schema"), ("port", 0, "Puerto")],
)
def test_direct_construction_rejects_incomplete_connections(
    field: str, value: object, message: str
) -> None:
    fields: dict[str, object] = {
        "type": "redshift",
        "host": "h",
        "port": 5439,
        "database": "d",
        "user": "u",
        "password": "p",
        "schema": "s",
    }
    fields[field] = value

    with pytest.raises(ValueError, match=message):
        WarehouseSettings(**fields)  # type: ignore[arg-type]
