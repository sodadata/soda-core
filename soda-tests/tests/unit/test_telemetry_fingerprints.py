"""The data source fingerprint on verify spans: a hash of the fields that say where the data source is, and of nothing
else."""

from __future__ import annotations

import hashlib
import importlib
import json
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest
from pydantic import SecretStr
from soda_core.contracts.api import verify_contract_locally
from soda_core.model.data_source.data_source_connection_properties import DataSourceConnectionProperties
from soda_core.telemetry.soda_telemetry import SodaTelemetry

CONNECTION_MODULES = (
    "soda_athena.common.data_sources.athena_data_source_connection",
    "soda_bigquery.common.data_sources.bigquery_data_source_connection",
    "soda_databricks.model.data_source.databricks_connection_properties",
    "soda_duckdb.common.data_sources.duckdb_data_source_connection",
    "soda_fabric.common.data_sources.fabric_data_source_connection",
    "soda_postgres.common.data_sources.postgres_data_source_connection",
    "soda_redshift.common.data_sources.redshift_data_source_connection",
    "soda_snowflake.common.data_sources.snowflake_data_source_connection",
    "soda_sparkdf.common.data_sources.sparkdf_data_source_connection",
    "soda_sqlserver.common.data_sources.sqlserver_data_source_connection",
    "soda_synapse.common.data_sources.synapse_data_source_connection",
    "soda_trino.common.data_sources.trino_data_source_connection",
)

# What leaves the machine, hashed, per connector. A change here changes the fingerprint of every user's data source.
EXPECTED_FINGERPRINT_FIELDS = {
    "AthenaConnectionProperties": ("region_name", "staging_dir"),
    "BigQueryConnectionProperties": ("project_id",),
    "DatabricksSharedConnectionProperties": ("host", "catalog"),
    "DuckDBConnectionProperties": (),
    "PostgresConnectionString": (),
    "PostgresConnectionPropertiesBase": ("host", "port", "database"),
    "RedshiftConnectionProperties": ("host", "port", "database"),
    "SnowflakeSharedConnectionProperties": ("account",),
    "SparkDataFrameConnectionProperties": (),
    "SparkDataFrameExistingSessionProperties": (),
    "SparkDataFrameRemoteSessionProperties": ("host",),
    "SqlServerConnectionProperties": ("host", "port", "database"),
    "TrinoConnectionProperties": ("host", "port", "catalog"),
}

CANARY = "CANARY-6f1d"


def _connection_classes() -> list[type[DataSourceConnectionProperties]]:
    for module in CONNECTION_MODULES:
        importlib.import_module(module)
    found, todo = [], list(DataSourceConnectionProperties.__subclasses__())
    while todo:
        cls = todo.pop()
        todo.extend(cls.__subclasses__())
        if cls.__module__.split(".")[0] in {module.split(".")[0] for module in CONNECTION_MODULES}:
            found.append(cls)
    return sorted(set(found), key=lambda cls: f"{cls.__module__}.{cls.__name__}")


def _fingerprint(connection: DataSourceConnectionProperties, type_name: str = "postgres", legacy: bool = False):
    data_source = SimpleNamespace(
        data_source_model=SimpleNamespace(connection_properties=connection), type_name=type_name
    )
    return SodaTelemetry.data_source_fingerprint(data_source, legacy=legacy)


def test_each_core_connector_declares_the_expected_fields():
    classes = {cls.__name__: cls for cls in _connection_classes()}
    for name, fields in EXPECTED_FINGERPRINT_FIELDS.items():
        assert classes[name].fingerprint_fields == fields, name


@pytest.mark.parametrize("cls", _connection_classes(), ids=lambda cls: cls.__name__)
def test_a_canary_in_every_undeclared_field_never_changes_the_fingerprint(cls):
    declared = cls.fingerprint_fields
    for field in declared:
        assert field in cls.model_fields, f"{cls.__name__}.{field} is not a field"
        assert cls.model_fields[field].annotation is not SecretStr, f"{cls.__name__}.{field} is a secret"
        assert "user" not in field
        assert "password" not in field
        assert "token" not in field

    located = {field: f"value-of-{field}" for field in declared}
    others = {field: CANARY for field in cls.model_fields if field not in declared}
    plain = cls.model_construct(**located)
    canaried = cls.model_construct(**located, **others, an_extra_key=CANARY)

    assert _fingerprint(plain) == _fingerprint(canaried)
    if declared:
        assert _fingerprint(plain) is not None
        assert _fingerprint(plain) == _fingerprint(cls.model_construct(**located, **{k: "other" for k in others}))
    else:
        assert _fingerprint(canaried) is None


def test_one_location_written_two_ways_gives_one_fingerprint():
    from soda_postgres.common.data_sources.postgres_data_source_connection import PostgresConnectionPassword
    from soda_snowflake.common.data_sources.snowflake_data_source_connection import SnowflakeSharedConnectionProperties

    def postgres(host, port, database):
        return _fingerprint(PostgresConnectionPassword.model_construct(host=host, port=port, database=database))

    assert postgres(" HTTPS://DB.Example.com/ ", "5432", "sales") == postgres("db.example.com", 5432, "sales")
    # Some engines tell database names apart by case.
    assert postgres("db.example.com", 5432, "Sales") != postgres("db.example.com", 5432, "sales")
    assert _fingerprint(SnowflakeSharedConnectionProperties.model_construct(account="MyOrg-Acct"), "snowflake") == (
        _fingerprint(SnowflakeSharedConnectionProperties.model_construct(account="myorg-acct"), "snowflake")
    )


def test_the_legacy_fingerprint_hashes_the_values_as_written_like_v3():
    from soda_postgres.common.data_sources.postgres_data_source_connection import PostgresConnectionPassword

    connection = PostgresConnectionPassword.model_construct(host="DB.Example.com", port=5432, database="sales")

    v3_hash = hashlib.sha256(json.dumps(["postgres", "DB.Example.com", 5432, "sales"]).encode()).hexdigest()
    normalized = hashlib.sha256(json.dumps(["postgres", "db.example.com", 5432, "sales"]).encode()).hexdigest()
    assert _fingerprint(connection, legacy=True) == v3_hash
    assert _fingerprint(connection) == normalized


def test_no_fingerprint_when_every_declared_field_is_none():
    from soda_bigquery.common.data_sources.bigquery_data_source_connection import BigQueryContextAuth

    assert _fingerprint(BigQueryContextAuth.model_construct(project_id=None), "bigquery") is None


def test_a_value_json_cannot_encode_skips_the_fingerprint_and_raises_nothing():
    from ipaddress import IPv4Address

    from soda_postgres.common.data_sources.postgres_data_source_connection import PostgresConnectionPassword

    # A Python caller can pass an address object, which json.dumps can't encode.
    connection = PostgresConnectionPassword.model_construct(host=IPv4Address("10.0.0.1"), port=5432, database="sales")

    assert _fingerprint(connection) is None


def test_the_postgres_fingerprint_equals_v3s_hash_of_the_same_values():
    from soda_postgres.common.data_sources.postgres_data_source import PostgresDataSourceImpl
    from soda_postgres.common.data_sources.postgres_data_source_connection import PostgresDataSource

    model = PostgresDataSource.model_validate(
        {
            "type": "postgres",
            "name": "my_postgres",
            "connection": {"host": "db.example.com", "port": 5432, "database": "sales", "user": "u", "password": "p"},
        }
    )
    data_source = PostgresDataSourceImpl(data_source_model=model)

    # soda-library: DataSource.hash_data(PostgresDataSource.safe_connection_data())
    v3_data = ["postgres", "db.example.com", 5432, "sales"]
    v3_hash = hashlib.sha256(json.dumps(v3_data, sort_keys=True).encode()).hexdigest()
    assert SodaTelemetry.data_source_fingerprint(data_source) == v3_hash


@pytest.fixture
def paths(tmp_path: Path) -> dict[str, str]:
    database_path = tmp_path / "telemetry.duckdb"
    connection = duckdb.connect(str(database_path))
    connection.execute("CREATE TABLE main.orders (id INTEGER)")
    connection.close()
    (tmp_path / "contract.yml").write_text(
        "dataset: my_ds/telemetry/main/orders\ncolumns:\n  - name: id\nchecks:\n  - row_count:\n"
    )
    (tmp_path / "data_source.yml").write_text(
        f"type: duckdb\nname: my_ds\nconnection:\n  database: {json.dumps(str(database_path))}\n"
    )
    return {
        "contract": str(tmp_path / "contract.yml"),
        "data_source": str(tmp_path / "data_source.yml"),
        "db": str(database_path),
    }


def _verify(paths: dict[str, str]):
    return verify_contract_locally(data_source_file_path=paths["data_source"], contract_file_path=paths["contract"])


def test_a_verify_span_has_no_fingerprint_when_the_connector_declares_no_fields(telemetry_spans, paths):
    _verify(paths)

    [span] = telemetry_spans.get_finished_spans()
    assert "soda.data_source_fingerprints" not in span.attributes
    assert "soda.data_source_legacy_fingerprints" not in span.attributes


def test_a_verify_span_carries_one_fingerprint_per_data_source(telemetry_spans, paths, monkeypatch):
    from soda_duckdb.common.data_sources.duckdb_data_source_connection import DuckDBConnectionProperties

    monkeypatch.setattr(DuckDBConnectionProperties, "fingerprint_fields", ("database",))

    _verify(paths)

    [span] = telemetry_spans.get_finished_spans()
    expected = hashlib.sha256(json.dumps(["duckdb", paths["db"]], sort_keys=True).encode()).hexdigest()
    assert list(span.attributes["soda.data_source_fingerprints"]) == [expected]
    # duckdb's database isn't a host-like field, so the legacy fingerprint is the same here.
    assert list(span.attributes["soda.data_source_legacy_fingerprints"]) == [expected]
    assert paths["db"] not in span.to_json()
