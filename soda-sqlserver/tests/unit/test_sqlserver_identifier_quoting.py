"""A name can never close the quotes it is put in.

Schema, table and column names reach the dialect from a contract, a data source configuration or the
data source's own metadata. Whatever they contain, they have to stay a name in the SQL that is built.
"""

from __future__ import annotations

import pytest
from soda_sqlserver.common.data_sources.sqlserver_data_source import SqlServerSqlDialect


@pytest.fixture
def dialect() -> SqlServerSqlDialect:
    return SqlServerSqlDialect()


def test_quote_default_plain_identifier(dialect):
    assert dialect.quote_default("orders") == "[orders]"


def test_quote_default_doubles_a_closing_bracket(dialect):
    assert dialect.quote_default("a]; DROP TABLE t; --") == "[a]]; DROP TABLE t; --]"


def test_quote_default_leaves_an_opening_bracket_alone(dialect):
    assert dialect.quote_default("a[b") == "[a[b]"


@pytest.mark.parametrize("identifier", [None, ""])
def test_quote_default_without_an_identifier(dialect, identifier):
    assert dialect.quote_default(identifier) is None


def test_create_schema_if_not_exists(dialect):
    sql = dialect.create_schema_if_not_exists_sql(["db", "soda"], add_semicolon=False)
    assert " ".join(sql.split()) == (
        "IF NOT EXISTS ( SELECT * FROM sys.schemas WHERE name = N'soda' ) EXEC('CREATE SCHEMA [soda]')"
    )


def test_create_schema_if_not_exists_escapes_a_single_quote(dialect):
    sql = dialect.create_schema_if_not_exists_sql(["db", "x') EXEC('DROP TABLE t"], add_semicolon=False)
    assert " ".join(sql.split()) == (
        "IF NOT EXISTS ( SELECT * FROM sys.schemas WHERE name = N'x'') EXEC(''DROP TABLE t' ) "
        "EXEC('CREATE SCHEMA [x'') EXEC(''DROP TABLE t]')"
    )


def test_create_schema_if_not_exists_escapes_a_closing_bracket(dialect):
    sql = dialect.create_schema_if_not_exists_sql(["db", "x]; DROP TABLE t; --"], add_semicolon=False)
    assert " ".join(sql.split()) == (
        "IF NOT EXISTS ( SELECT * FROM sys.schemas WHERE name = N'x]; DROP TABLE t; --' ) "
        "EXEC('CREATE SCHEMA [x]]; DROP TABLE t; --]')"
    )


def test_a_qualified_name_survives_the_round_trip_through_from(dialect):
    qualified_name = dialect.qualify_dataset_name(["db", "sch]ema"], "table")
    assert qualified_name == "[db].[sch]]ema].[table]"
    from_name = dialect.get_from_name_from_qualified_name(qualified_name)
    assert dialect.quote_default(from_name) == qualified_name
