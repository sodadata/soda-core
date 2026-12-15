"""A name can never close the quotes ``SqlDialect.quote_default`` puts it in."""

from __future__ import annotations

import pytest
from soda_core.common.sql_dialect import SqlDialect


@pytest.fixture
def postgres_dialect() -> SqlDialect:
    module = pytest.importorskip("soda_postgres.common.data_sources.postgres_data_source")
    return module.PostgresSqlDialect()


def test_quote_default_plain_identifier(postgres_dialect):
    assert postgres_dialect.quote_default("orders") == '"orders"'


def test_quote_default_doubles_the_quote_character(postgres_dialect):
    assert postgres_dialect.quote_default('a"; DROP TABLE t; --') == '"a""; DROP TABLE t; --"'


@pytest.mark.parametrize("identifier", [None, ""])
def test_quote_default_without_an_identifier(postgres_dialect, identifier):
    assert postgres_dialect.quote_default(identifier) is None


def test_create_schema_if_not_exists_escapes_the_schema_name(postgres_dialect):
    sql = postgres_dialect.create_schema_if_not_exists_sql(["db", 's"; DROP TABLE t; --'])
    assert sql == 'CREATE SCHEMA IF NOT EXISTS "s""; DROP TABLE t; --" AUTHORIZATION CURRENT_USER;'


def test_backtick_dialect_doubles_the_backtick():
    module = pytest.importorskip("soda_databricks.common.data_sources.databricks_data_source")
    assert module.DatabricksSqlDialect().quote_default("a`b") == "`a``b`"


def test_a_qualified_name_survives_the_round_trip_through_from(postgres_dialect):
    # FROM quotes whatever it gets, so a qualified name is handed to it without its outer quotes.
    from soda_core.common.sql_dialect import FROM, SELECT, STAR

    qualified_name = postgres_dialect.qualify_dataset_name(["db", 'sch"ema'], "table")
    assert qualified_name == '"db"."sch""ema"."table"'

    from_name = postgres_dialect.get_from_name_from_qualified_name(qualified_name)
    assert postgres_dialect.quote_default(from_name) == qualified_name
    assert postgres_dialect.build_select_sql([SELECT(STAR()), FROM(from_name)]) == f"SELECT *\nFROM {qualified_name};"


def test_an_unquoted_from_name_is_one_identifier(postgres_dialect):
    from_name = postgres_dialect.get_from_name_from_qualified_name('a"."b')
    assert postgres_dialect.quote_default(from_name) == '"a"".""b"'
