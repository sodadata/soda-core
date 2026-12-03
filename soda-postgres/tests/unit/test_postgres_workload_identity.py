"""Unit tests for Postgres ``authentication: workloadidentity`` (Azure Database for PostgreSQL).

No live database and no Entra: WorkloadIdentityCredential and psycopg.connect are mocked.
"""

import logging
import sys
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import psycopg
import pytest
from azure.core.exceptions import ClientAuthenticationError, ServiceRequestError
from psycopg.conninfo import make_conninfo
from pydantic import ValidationError
from soda_core.common.data_source_impl import DataSourceImpl
from soda_core.common.exceptions import DataSourceConnectionException
from soda_core.common.yaml import DataSourceYamlSource
from soda_postgres.common.data_sources import postgres_data_source_connection as conn_mod
from soda_postgres.common.data_sources.postgres_data_source_connection import (
    PostgresConnectionPassword,
    PostgresConnectionPasswordFile,
    PostgresDataSource,
    PostgresDataSourceConnection,
    PostgresWorkloadIdentityAuthentication,
)

AZURE_POSTGRES_SCOPE = "https://ossrdbms-aad.database.windows.net/.default"
US_GOV_SCOPE = "https://ossrdbms-aad.database.usgovcloudapi.net/.default"
CHINA_SCOPE = "https://ossrdbms-aad.database.chinacloudapi.cn/.default"
POD_ENV = {
    "AZURE_TENANT_ID": "pod-tenant",
    "AZURE_CLIENT_ID": "pod-client",
    "AZURE_FEDERATED_TOKEN_FILE": "/var/run/secrets/azure/tokens/azure-identity-token",
}
TOKEN = "eyJ0eXAiOiJKV1QiLCJhbGciOiJSUzI1NiJ9.secret-access-token"
LOGIN_FAILED = psycopg.OperationalError(
    'connection failed: connection to server at "10.0.0.4", port 5432 failed: '
    'FATAL:  password authentication failed for user "soda-scanner-mi"'
)


def infer(connection: dict):
    return PostgresDataSource(name="test", type="postgres", connection=connection).connection_properties


def wif_connection(**extra) -> dict:
    return {
        "authentication": "workloadidentity",
        "host": "myserver.postgres.database.azure.com",
        "database": "analytics",
        "user": "soda-scanner-mi",
        **extra,
    }


def password_connection(**extra) -> dict:
    return {"host": "localhost", "database": "db", "user": "u", "password": "pw", **extra}


@pytest.fixture
def pod_env(monkeypatch):
    for name, value in POD_ENV.items():
        monkeypatch.setenv(name, value)
    return monkeypatch


@pytest.fixture
def credential_cls():
    """WorkloadIdentityCredential mocked; DefaultAzureCredential made to fail if anything constructs it."""
    with (
        patch("azure.identity.WorkloadIdentityCredential") as cls,
        patch(
            "azure.identity.DefaultAzureCredential",
            side_effect=AssertionError("DefaultAzureCredential must not be used"),
        ),
    ):
        cls.return_value.get_token.return_value = SimpleNamespace(token=TOKEN, expires_on=0)
        yield cls


@pytest.fixture
def psycopg_connect():
    with patch.object(conn_mod.psycopg, "connect") as mock_connect:
        yield mock_connect


def create_connection(props):
    connection = PostgresDataSourceConnection.__new__(PostgresDataSourceConnection)
    return connection._create_connection(props)


# --- variant selection ---------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    "extra",
    [{}, {"client_id": "mi-client"}, {"tenant_id": "contoso.onmicrosoft.com"}, {"scope": US_GOV_SCOPE}],
)
def test_workload_identity_variant_is_selected(extra):
    props = infer(wif_connection(**extra))
    assert isinstance(props, PostgresWorkloadIdentityAuthentication)
    for key, value in extra.items():
        assert getattr(props, key) == value


@pytest.mark.parametrize("sslmode", [None, "disable", "allow", "prefer", "require", "verify-full"])
def test_password_and_password_file_still_parse_with_any_sslmode(sslmode):
    extra = {} if sslmode is None else {"sslmode": sslmode}
    assert isinstance(infer(password_connection(**extra)), PostgresConnectionPassword)
    file_connection = {**password_connection(**extra), "password_file": "/secrets/pw"}
    del file_connection["password"]
    assert isinstance(infer(file_connection), PostgresConnectionPasswordFile)


def test_password_sslmode_default_is_unchanged():
    assert infer(password_connection()).sslmode == "prefer"


def test_unknown_authentication_is_rejected_with_the_supported_value():
    with pytest.raises(ValidationError, match="The supported value is 'workloadidentity'"):
        infer(wif_connection(authentication="activedirectorypassword", password="pw"))


def test_workload_identity_variant_requires_authentication():
    with pytest.raises(ValidationError):
        PostgresWorkloadIdentityAuthentication(host="h", database="d", user="u")


@pytest.mark.parametrize(
    "leftover",
    [{"password": "s3cr3t-leftover"}, {"password_file": "/s3cr3t-leftover"}, {"client_secret": "s3cr3t-leftover"}],
)
def test_leftover_credentials_are_rejected_and_kept_out_of_the_error(leftover):
    with pytest.raises(ValidationError) as exc_info:
        infer(wif_connection(**leftover))
    assert "extra" in str(exc_info.value).lower()
    assert "s3cr3t-leftover" not in str(exc_info.value)


# --- field validation ----------------------------------------------------------------------------------------------


@pytest.mark.parametrize("scope", [AZURE_POSTGRES_SCOPE, US_GOV_SCOPE, CHINA_SCOPE])
def test_azure_postgres_scopes_are_accepted(scope):
    assert infer(wif_connection(scope=scope)).scope == scope


@pytest.mark.parametrize("scope", ["https://vault.azure.net/.default", "https://database.windows.net/.default", ""])
def test_other_scopes_are_rejected(scope):
    with pytest.raises(ValidationError, match="not supported with workload identity authentication"):
        infer(wif_connection(scope=scope))


@pytest.mark.parametrize("client_id", [None, "", "  "])
def test_null_or_empty_client_id_is_rejected(client_id):
    with pytest.raises(ValidationError, match="client_id on the connection is empty"):
        infer(wif_connection(client_id=client_id))


@pytest.mark.parametrize("tenant_id", [None, "", "  "])
def test_null_or_empty_tenant_id_is_rejected(tenant_id):
    with pytest.raises(ValidationError, match="tenant_id on the connection is empty"):
        infer(wif_connection(tenant_id=tenant_id))


def test_tenant_id_with_invalid_characters_is_rejected_without_echoing_it():
    secret = "client~secret~pasted~into~tenant_id"
    with pytest.raises(ValidationError, match="not a valid Entra tenant ID") as exc_info:
        infer(wif_connection(tenant_id=secret))
    assert secret not in str(exc_info.value)


@pytest.mark.parametrize("field", ["tenant_id", "client_id"])
def test_unset_env_variable_in_tenant_or_client_id_is_rejected(monkeypatch, field):
    # soda-core resolves an unset ${env.X} to None, not "".
    monkeypatch.delenv("SODA_TEST_UNSET_POSTGRES_ID", raising=False)
    data_source_yaml = DataSourceYamlSource.from_str(
        "type: postgres\n"
        "name: ds\n"
        "connection:\n"
        "  authentication: workloadidentity\n"
        "  host: myserver.postgres.database.azure.com\n"
        "  database: analytics\n"
        "  user: soda-scanner-mi\n"
        f"  {field}: ${{env.SODA_TEST_UNSET_POSTGRES_ID}}\n"
    )
    with pytest.raises(ValidationError, match=f"{field} on the connection is empty"):
        DataSourceImpl.from_yaml_source(data_source_yaml)


def test_sslmode_defaults_to_require():
    assert infer(wif_connection()).sslmode == "require"


@pytest.mark.parametrize("sslmode", ["require", "verify-ca", "verify-full"])
def test_tls_sslmodes_are_accepted(sslmode):
    assert infer(wif_connection(sslmode=sslmode)).sslmode == sslmode


@pytest.mark.parametrize("sslmode", ["disable", "allow", "prefer"])
def test_weaker_sslmodes_are_rejected_with_the_tls_message(sslmode):
    with pytest.raises(ValidationError, match="access token is sent at login and needs TLS"):
        infer(wif_connection(sslmode=sslmode))


# --- environment resolution ----------------------------------------------------------------------------------------


def test_credential_uses_pod_environment_by_default(pod_env, credential_cls, psycopg_connect):
    create_connection(infer(wif_connection()))
    credential_cls.assert_called_once_with(
        tenant_id="pod-tenant", client_id="pod-client", token_file_path=POD_ENV["AZURE_FEDERATED_TOKEN_FILE"]
    )
    credential_cls.return_value.get_token.assert_called_once_with(AZURE_POSTGRES_SCOPE)


def test_yaml_client_and_tenant_id_override_pod_environment(pod_env, credential_cls, psycopg_connect):
    create_connection(infer(wif_connection(client_id="yaml-client", tenant_id="yaml-tenant", scope=US_GOV_SCOPE)))
    credential_cls.assert_called_once_with(
        tenant_id="yaml-tenant", client_id="yaml-client", token_file_path=POD_ENV["AZURE_FEDERATED_TOKEN_FILE"]
    )
    credential_cls.return_value.get_token.assert_called_once_with(US_GOV_SCOPE)


@pytest.mark.parametrize(
    "missing, expected",
    [
        (["AZURE_TENANT_ID"], "AZURE_TENANT_ID (or tenant_id in the connection) is not set"),
        (["AZURE_CLIENT_ID"], "AZURE_CLIENT_ID (or client_id in the connection) is not set"),
        (["AZURE_FEDERATED_TOKEN_FILE"], "AZURE_FEDERATED_TOKEN_FILE is not set"),
        (list(POD_ENV), "are not set"),
    ],
)
def test_missing_environment_is_named_with_pod_label_hint(pod_env, credential_cls, missing, expected):
    for name in missing:
        pod_env.delenv(name)
    with pytest.raises(DataSourceConnectionException) as exc_info:
        create_connection(infer(wif_connection()))
    message = str(exc_info.value)
    assert expected in message
    assert "azure.workload.identity/use" in message
    credential_cls.assert_not_called()


def test_yaml_ids_make_pod_ids_unnecessary(pod_env, credential_cls, psycopg_connect):
    pod_env.delenv("AZURE_TENANT_ID")
    pod_env.delenv("AZURE_CLIENT_ID")
    create_connection(infer(wif_connection(client_id="yaml-client", tenant_id="yaml-tenant")))
    psycopg_connect.assert_called_once()


# --- connect -------------------------------------------------------------------------------------------------------


def test_token_goes_in_as_the_password_and_soda_keys_stay_out(pod_env, credential_cls, psycopg_connect):
    create_connection(infer(wif_connection(client_id="c", tenant_id="t", scope=US_GOV_SCOPE)))
    kwargs = psycopg_connect.call_args.kwargs
    assert kwargs["password"] == TOKEN
    assert kwargs["user"] == "soda-scanner-mi"
    assert kwargs["dbname"] == "analytics"
    for key in ("authentication", "client_id", "tenant_id", "scope"):
        assert key not in kwargs


@pytest.mark.parametrize("sslmode", [None, "require", "verify-ca", "verify-full"])
def test_psycopg_never_gets_an_sslmode_weaker_than_require(pod_env, credential_cls, psycopg_connect, sslmode):
    extra = {} if sslmode is None else {"sslmode": sslmode}
    create_connection(infer(wif_connection(**extra)))
    assert psycopg_connect.call_args.kwargs["sslmode"] in ("require", "verify-ca", "verify-full")
    assert psycopg_connect.call_args.kwargs["sslmode"] == (sslmode or "require")


def test_connection_timeout_reaches_psycopg_as_connect_timeout(pod_env, credential_cls, psycopg_connect):
    create_connection(infer(wif_connection(connection_timeout=10)))
    kwargs = psycopg_connect.call_args.kwargs
    assert kwargs["connect_timeout"] == 10
    assert "connection_timeout" not in kwargs


@pytest.mark.parametrize("prepare_threshold", [0, 5, 2147483647])
def test_prepare_threshold_reaches_psycopg(pod_env, credential_cls, psycopg_connect, prepare_threshold):
    # A psycopg.connect keyword, not a libpq conninfo key: 2147483647 (never prepare) is what a pooler in
    # transaction mode needs, such as the PgBouncer built into Azure Database for PostgreSQL.
    create_connection(infer(wif_connection(prepare_threshold=prepare_threshold)))
    assert psycopg_connect.call_args.kwargs["prepare_threshold"] == prepare_threshold


def test_prepare_threshold_left_out_is_not_passed_to_psycopg(pod_env, credential_cls, psycopg_connect):
    # psycopg then uses its own default (5); passing None instead would disable prepared statements.
    create_connection(infer(wif_connection()))
    assert "prepare_threshold" not in psycopg_connect.call_args.kwargs


def test_prepare_threshold_as_a_numeric_string_is_converted(pod_env, credential_cls, psycopg_connect):
    # What a resolved ${env.X} gives. psycopg would keep the string and fail on the first query with a TypeError.
    create_connection(infer(wif_connection(prepare_threshold="2147483647")))
    prepare_threshold = psycopg_connect.call_args.kwargs["prepare_threshold"]
    assert prepare_threshold == 2147483647
    assert isinstance(prepare_threshold, int)


@pytest.mark.parametrize("prepare_threshold", ["never", "", 2.5, -1])
def test_prepare_threshold_that_is_not_a_non_negative_integer_is_rejected(prepare_threshold):
    with pytest.raises(ValidationError, match="prepare_threshold"):
        infer(wif_connection(prepare_threshold=prepare_threshold))


def test_password_prepare_threshold_extra_still_passes_through(psycopg_connect):
    create_connection(infer(password_connection(prepare_threshold=2147483647)))
    assert psycopg_connect.call_args.kwargs["prepare_threshold"] == 2147483647


@pytest.mark.parametrize("sslmode", ["require", "verify-full"])
def test_generated_kwargs_are_accepted_by_the_libpq_conninfo_parser(pod_env, credential_cls, psycopg_connect, sslmode):
    # psycopg.connect is mocked, so the real parser is the only check that every key is one libpq knows.
    create_connection(
        infer(
            wif_connection(
                connection_timeout=10, port=6432, sslmode=sslmode, sslrootcert="/certs/root.crt", client_id="mi-client"
            )
        )
    )
    conninfo = make_conninfo(**psycopg_connect.call_args.kwargs)
    assert "connect_timeout=10" in conninfo
    assert "dbname=analytics" in conninfo


def test_password_connection_timeout_is_accepted_by_the_libpq_conninfo_parser(psycopg_connect):
    create_connection(infer(password_connection(connection_timeout=10)))
    assert "connect_timeout=10" in make_conninfo(**psycopg_connect.call_args.kwargs)


def test_password_connect_timeout_extra_still_passes_through(psycopg_connect):
    create_connection(infer(password_connection(connect_timeout=7)))
    assert psycopg_connect.call_args.kwargs["connect_timeout"] == 7


@pytest.mark.parametrize(
    "passthrough",
    [{"connect_timeout": 10}, {"options": "-c search_path=soda"}, {"application_name": "soda"}],
)
def test_libpq_passthrough_keys_are_rejected_with_workload_identity(passthrough):
    # Deliberate: extra="forbid" keeps leftover credentials out, at the cost of the undeclared libpq keys that
    # password connections accept as extras. The timeout is set with connection_timeout.
    with pytest.raises(ValidationError, match="Extra inputs are not permitted"):
        infer(wif_connection(**passthrough))


def test_credential_is_closed_after_the_token_is_acquired(pod_env, credential_cls, psycopg_connect):
    create_connection(infer(wif_connection()))
    credential_cls.return_value.close.assert_called_once_with()
    assert psycopg_connect.call_args.kwargs["password"] == TOKEN


@pytest.mark.parametrize(
    "failure",
    [ClientAuthenticationError(message="AADSTS70021: no matching federated identity record"), OSError("no file")],
)
def test_credential_is_closed_when_the_token_request_fails(pod_env, credential_cls, psycopg_connect, failure):
    credential_cls.return_value.get_token.side_effect = failure
    with pytest.raises(DataSourceConnectionException):
        create_connection(infer(wif_connection()))
    credential_cls.return_value.close.assert_called_once_with()


def test_missing_azure_identity_names_the_extra_to_install(pod_env, psycopg_connect):
    # azure-identity is the optional azure extra; None in sys.modules makes the import fail as if it were absent.
    with patch.dict(sys.modules, {"azure.identity": None}):
        with pytest.raises(DataSourceConnectionException, match=r"pip install \"soda-postgres\[azure\]\""):
            create_connection(infer(wif_connection()))
    psycopg_connect.assert_not_called()


def test_installed_azure_identity_that_fails_to_import_is_not_reported_as_missing(pod_env, psycopg_connect):
    # azure-identity is installed, but one of its own dependencies is not importable.
    broken = ModuleNotFoundError("No module named 'msal'", name="msal")
    with patch("builtins.__import__", side_effect=_import_failing_for("azure.identity", broken)):
        with pytest.raises(DataSourceConnectionException) as exc_info:
            create_connection(infer(wif_connection()))
    message = str(exc_info.value)
    assert "could not be imported: ModuleNotFoundError: No module named 'msal'" in message
    assert "which is not installed" not in message
    psycopg_connect.assert_not_called()


def _import_failing_for(module_name, error):
    real_import = __import__

    def fake_import(name, *args, **kwargs):
        if name == module_name:
            raise error
        return real_import(name, *args, **kwargs)

    return fake_import


def test_each_connect_fetches_a_fresh_token(pod_env, credential_cls, psycopg_connect):
    credential_cls.return_value.get_token.side_effect = [
        SimpleNamespace(token="token-1", expires_on=0),
        SimpleNamespace(token="token-2", expires_on=0),
    ]
    props = infer(wif_connection())
    create_connection(props)
    create_connection(props)
    assert [call.kwargs["password"] for call in psycopg_connect.call_args_list] == ["token-1", "token-2"]


def test_password_connections_do_not_load_a_credential(credential_cls, psycopg_connect):
    create_connection(infer(password_connection()))
    credential_cls.assert_not_called()
    assert psycopg_connect.call_args.kwargs["password"] == "pw"


# --- error mapping -------------------------------------------------------------------------------------------------


def test_entra_rejection_is_surfaced_with_the_client_id(pod_env, credential_cls, psycopg_connect):
    credential_cls.return_value.get_token.side_effect = ClientAuthenticationError(
        message="AADSTS700213: No matching federated identity record found for presented assertion subject."
    )
    with pytest.raises(DataSourceConnectionException) as exc_info:
        create_connection(infer(wif_connection()))
    message = str(exc_info.value)
    assert "Entra ID rejected the workload identity token exchange for client ID 'pod-client'" in message
    assert "AADSTS700213" in message
    psycopg_connect.assert_not_called()


def test_aadsts700016_hints_at_tenant_id(pod_env, credential_cls, psycopg_connect):
    credential_cls.return_value.get_token.side_effect = ClientAuthenticationError(
        message="AADSTS700016: Application with identifier 'pod-client' was not found in the directory."
    )
    with pytest.raises(DataSourceConnectionException, match="If it lives in another Entra tenant, set tenant_id"):
        create_connection(infer(wif_connection()))


def test_aadsts700016_with_configured_tenant_points_at_the_connection(pod_env, credential_cls, psycopg_connect):
    credential_cls.return_value.get_token.side_effect = ClientAuthenticationError(
        message="AADSTS700016: Application with identifier 'c' was not found in the directory."
    )
    with pytest.raises(DataSourceConnectionException, match="which is set as tenant_id on the connection"):
        create_connection(infer(wif_connection(tenant_id="yaml-tenant")))


@pytest.mark.parametrize(
    "failure, expected",
    [
        (FileNotFoundError("No such file or directory"), "FileNotFoundError"),
        (ServiceRequestError("Failed to resolve 'login.microsoftonline.com'"), "ServiceRequestError"),
    ],
)
def test_token_request_failures_are_surfaced(pod_env, credential_cls, psycopg_connect, failure, expected):
    credential_cls.return_value.get_token.side_effect = failure
    with pytest.raises(DataSourceConnectionException) as exc_info:
        create_connection(infer(wif_connection()))
    message = str(exc_info.value)
    assert "Could not get an Entra access token" in message
    assert expected in message
    psycopg_connect.assert_not_called()


def test_rejected_login_points_at_pgaadauth_create_principal(pod_env, credential_cls, psycopg_connect):
    psycopg_connect.side_effect = LOGIN_FAILED
    with pytest.raises(DataSourceConnectionException) as exc_info:
        create_connection(infer(wif_connection()))
    message = str(exc_info.value)
    assert "client ID 'pod-client'" in message
    assert "pgaadauth_create_principal('soda-scanner-mi'" in message
    assert exc_info.value.__cause__ is None


def test_other_connect_errors_do_not_get_the_role_hint(pod_env, credential_cls, psycopg_connect):
    psycopg_connect.side_effect = psycopg.OperationalError("connection timeout expired")
    with pytest.raises(DataSourceConnectionException) as exc_info:
        create_connection(infer(wif_connection()))
    assert "connection timeout expired" in str(exc_info.value)
    assert "pgaadauth_create_principal" not in str(exc_info.value)


def test_token_echoed_in_a_connect_error_is_redacted(pod_env, credential_cls, psycopg_connect):
    psycopg_connect.side_effect = psycopg.OperationalError(f"connection failed: bad password {TOKEN}")
    with pytest.raises(DataSourceConnectionException) as exc_info:
        create_connection(infer(wif_connection()))
    assert TOKEN not in str(exc_info.value)
    assert "<redacted>" in str(exc_info.value)
    assert exc_info.value.__cause__ is None
    assert exc_info.value.__suppress_context__


@pytest.mark.parametrize("failure", [None, "entra", "login", "echo"])
def test_logs_never_contain_the_token(caplog, pod_env, credential_cls, psycopg_connect, failure):
    if failure == "entra":
        credential_cls.return_value.get_token.side_effect = ClientAuthenticationError(message="AADSTS700213: nope")
    elif failure == "login":
        psycopg_connect.side_effect = LOGIN_FAILED
    elif failure == "echo":
        psycopg_connect.side_effect = psycopg.OperationalError(f"bad password {TOKEN}")
    else:
        psycopg_connect.return_value = MagicMock()

    with caplog.at_level(logging.DEBUG):
        # The constructor runs open_connection, which logs the connection properties at debug level and logs any
        # connect error with its traceback.
        PostgresDataSourceConnection(name="ds", connection_properties=infer(wif_connection()))

    assert "connection properties" in caplog.text
    if failure:
        assert "Could not connect to 'ds'" in caplog.text
    assert TOKEN not in caplog.text
