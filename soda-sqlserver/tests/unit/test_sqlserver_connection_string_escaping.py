from __future__ import annotations

import pytest
from pydantic import SecretStr
from soda_sqlserver.common.data_sources.sqlserver_data_source_connection import (
    SqlServerActiveDirectoryInteractiveAuthentication,
    SqlServerActiveDirectoryPasswordAuthentication,
    SqlServerActiveDirectoryServicePrincipalAuthentication,
    SqlServerDataSourceConnection,
    SqlServerPasswordAuth,
)

COMMON = dict(host="localhost", port=1433, database="master")


@pytest.mark.parametrize(
    "config",
    [
        SqlServerPasswordAuth(**COMMON, user="us}er", password=SecretStr("pa}ss;word}")),
        SqlServerActiveDirectoryPasswordAuthentication(**COMMON, user="us}er", password=SecretStr("pa}ss;word}")),
    ],
    ids=["sql", "activedirectorypassword"],
)
def test_closing_braces_in_user_and_password_are_doubled(config) -> None:
    # ODBC reads a braced value up to the first lone '}', so a '}' inside it must be written as '}}'.
    connection_string = SqlServerDataSourceConnection.build_connection_string(config)

    assert "UID={us}}er}" in connection_string
    assert "PWD={pa}}ss;word}}}" in connection_string


def test_closing_braces_in_interactive_user_are_doubled() -> None:
    config = SqlServerActiveDirectoryInteractiveAuthentication(**COMMON, user="us}er")

    assert "UID={us}}er}" in SqlServerDataSourceConnection.build_connection_string(config)


def test_database_name_is_braced() -> None:
    # Unbraced, a ';' in the name would end the value and the rest would be read as more keywords.
    config = SqlServerPasswordAuth(**{**COMMON, "database": "se;mi}db"}, user="user", password=SecretStr("pwd"))

    assert "DATABASE={se;mi}}db}" in SqlServerDataSourceConnection.build_connection_string(config)


def test_closing_braces_in_service_principal_credentials_are_doubled() -> None:
    config = SqlServerActiveDirectoryServicePrincipalAuthentication(
        **COMMON,
        authentication="activedirectoryserviceprincipal",
        client_id="client}id",
        client_secret=SecretStr("sec}ret"),
    )

    connection_string = SqlServerDataSourceConnection.build_connection_string(config)

    assert "UID={client}}id}" in connection_string
    assert "PWD={sec}}ret}" in connection_string
