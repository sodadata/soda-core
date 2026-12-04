"""The Entra workload identity code shared by the SQL Server, Synapse, Fabric, Databricks and Postgres data
sources. What each of them does with the token is tested in its own package."""

from __future__ import annotations

import time
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from soda_core.common import azure_workload_identity
from soda_core.common.azure_workload_identity import (
    WorkloadIdentity,
    acquire_token,
    entra_rejection,
    resolve_workload_identity,
    token_request_failure,
)
from soda_core.common.exceptions import DataSourceConnectionException

TOKEN_FILE = "/var/run/secrets/azure/tokens/azure-identity-token"
POD_ENV = {
    "AZURE_TENANT_ID": "pod-tenant",
    "AZURE_CLIENT_ID": "pod-client",
    "AZURE_FEDERATED_TOKEN_FILE": TOKEN_FILE,
}
SCOPE = "https://database.windows.net/.default"
TOKEN = "eyJ0eXAiOiJKV1QiLCJhbGciOiJSUzI1NiJ9.secret-access-token"
IDENTITY = WorkloadIdentity(tenant_id="pod-tenant", client_id="pod-client", token_file_path=TOKEN_FILE)
AADSTS_NOT_FOUND_MESSAGE = (
    "AADSTS700016: Application with identifier 'pod-client' was not found in the directory 'Contoso'."
)


@pytest.fixture
def pod_env(monkeypatch):
    for name, value in POD_ENV.items():
        monkeypatch.setenv(name, value)
    return monkeypatch


@pytest.fixture(autouse=True)
def empty_token_cache():
    azure_workload_identity._token_cache.clear()
    yield
    azure_workload_identity._token_cache.clear()


@pytest.fixture
def credential_cls():
    """WorkloadIdentityCredential mocked; DefaultAzureCredential made to fail if anything constructs it."""
    pytest.importorskip("azure.identity")
    with (
        patch("azure.identity.WorkloadIdentityCredential") as cls,
        patch(
            "azure.identity.DefaultAzureCredential",
            side_effect=AssertionError("DefaultAzureCredential must not be used"),
        ),
    ):
        cls.return_value.get_token.return_value = SimpleNamespace(token=TOKEN, expires_on=0)
        yield cls


def test_identity_comes_from_the_pod_environment(pod_env):
    assert resolve_workload_identity(None, None) == WorkloadIdentity(
        tenant_id="pod-tenant", client_id="pod-client", token_file_path=TOKEN_FILE, tenant_id_configured=False
    )


def test_connection_tenant_and_client_id_win_over_the_environment(pod_env):
    assert resolve_workload_identity("yaml-tenant", "yaml-client") == WorkloadIdentity(
        tenant_id="yaml-tenant", client_id="yaml-client", token_file_path=TOKEN_FILE, tenant_id_configured=True
    )


def test_connection_tenant_and_client_id_satisfy_a_missing_environment(pod_env):
    pod_env.delenv("AZURE_TENANT_ID")
    pod_env.delenv("AZURE_CLIENT_ID")
    identity = resolve_workload_identity("yaml-tenant", "yaml-client")
    assert (identity.tenant_id, identity.client_id) == ("yaml-tenant", "yaml-client")


@pytest.mark.parametrize(
    "variable, named",
    [
        ("AZURE_TENANT_ID", "AZURE_TENANT_ID (or tenant_id in the connection)"),
        ("AZURE_CLIENT_ID", "AZURE_CLIENT_ID (or client_id in the connection)"),
        ("AZURE_FEDERATED_TOKEN_FILE", "AZURE_FEDERATED_TOKEN_FILE"),
    ],
)
def test_missing_environment_variable_is_named_with_the_setup_hint(pod_env, variable, named):
    pod_env.delenv(variable)
    with pytest.raises(DataSourceConnectionException) as e:
        resolve_workload_identity(None, None)
    message = str(e.value)
    assert message.startswith(f"Workload identity federation is not set up for this pod: {named} is not set. ")
    assert "azure.workload.identity/use" in message
    assert "Helm values" in message


def test_several_missing_environment_variables_are_all_named():
    with patch.dict("os.environ", {}, clear=True):
        with pytest.raises(DataSourceConnectionException) as e:
            resolve_workload_identity(None, None)
    assert (
        "AZURE_TENANT_ID (or tenant_id in the connection), AZURE_FEDERATED_TOKEN_FILE, "
        "AZURE_CLIENT_ID (or client_id in the connection) are not set." in str(e.value)
    )


@pytest.mark.parametrize("variable", ["AZURE_TENANT_ID", "AZURE_CLIENT_ID"])
def test_missing_tenant_or_client_id_suggests_the_connection_settings(pod_env, variable):
    pod_env.delenv(variable)
    with pytest.raises(DataSourceConnectionException, match="A single connection can instead set tenant_id"):
        resolve_workload_identity(None, None)


def test_missing_token_file_does_not_suggest_the_connection_settings(pod_env):
    pod_env.delenv("AZURE_FEDERATED_TOKEN_FILE")
    with pytest.raises(DataSourceConnectionException) as e:
        resolve_workload_identity(None, None)
    assert "A single connection can instead" not in str(e.value)


def test_entra_rejection_carries_the_entra_message_and_the_identity():
    error = entra_rejection(SimpleNamespace(message="AADSTS700213: No matching federated identity record"), IDENTITY)
    assert str(error) == (
        "Entra ID rejected the workload identity token exchange for client ID 'pod-client' in tenant "
        "'pod-tenant': AADSTS700213: No matching federated identity record"
    )


def test_entra_rejection_without_a_message_attribute_uses_the_error_text():
    assert str(entra_rejection(ValueError("AADSTS50000: boom"), IDENTITY)).endswith(": AADSTS50000: boom")


def test_application_not_found_in_the_environment_tenant_gets_the_cross_tenant_hint():
    message = str(entra_rejection(SimpleNamespace(message=AADSTS_NOT_FOUND_MESSAGE), IDENTITY))
    assert message.endswith(
        "The managed identity was not found in tenant 'pod-tenant'. If it lives in another Entra tenant, set "
        "tenant_id on the connection to that tenant's ID."
    )


def test_application_not_found_in_the_configured_tenant_points_at_the_connection_settings():
    identity = WorkloadIdentity("yaml-tenant", "yaml-client", TOKEN_FILE, tenant_id_configured=True)
    message = str(entra_rejection(SimpleNamespace(message=AADSTS_NOT_FOUND_MESSAGE), identity))
    assert message.endswith(
        "The managed identity was not found in tenant 'yaml-tenant', which is set as tenant_id on the connection. "
        "Check that tenant_id and client_id on the connection are correct and belong to the same Entra tenant."
    )


def test_token_request_failure_names_the_error_the_token_file_and_the_endpoint():
    message = str(token_request_failure(OSError("No such file"), IDENTITY))
    assert message.startswith(
        "Could not get an Entra access token through workload identity federation for client ID 'pod-client' in "
        "tenant 'pod-tenant': OSError: No such file. "
    )
    assert f"'{TOKEN_FILE}' (AZURE_FEDERATED_TOKEN_FILE)" in message
    assert "AZURE_AUTHORITY_HOST" in message


def test_credential_is_an_explicit_workload_identity_credential(credential_cls):
    acquire_token(IDENTITY, SCOPE)
    credential_cls.assert_called_once_with(tenant_id="pod-tenant", client_id="pod-client", token_file_path=TOKEN_FILE)


def test_acquire_token_requests_the_scope_and_closes_the_credential(credential_cls):
    assert acquire_token(IDENTITY, SCOPE) == TOKEN
    credential_cls.return_value.get_token.assert_called_once_with(SCOPE)
    credential_cls.return_value.close.assert_called_once_with()


def test_acquire_token_maps_an_entra_rejection_and_closes_the_credential(credential_cls):
    from azure.core.exceptions import ClientAuthenticationError

    credential_cls.return_value.get_token.side_effect = ClientAuthenticationError(message=AADSTS_NOT_FOUND_MESSAGE)
    with pytest.raises(DataSourceConnectionException, match="Entra ID rejected the workload identity token exchange"):
        acquire_token(IDENTITY, SCOPE)
    credential_cls.return_value.close.assert_called_once_with()


def _token_file_or_network_failures():
    from azure.core.exceptions import HttpResponseError, ServiceRequestError, ServiceResponseError

    return [
        OSError("No such file"),
        ServiceRequestError("Failed to resolve 'login.microsoftonline.com'"),
        ServiceResponseError("Connection aborted"),
        HttpResponseError(message="Bad gateway"),
    ]


@pytest.mark.parametrize("index", range(4))
def test_acquire_token_maps_a_token_file_or_network_failure_and_closes_the_credential(credential_cls, index):
    failure = _token_file_or_network_failures()[index]
    credential_cls.return_value.get_token.side_effect = failure
    with pytest.raises(DataSourceConnectionException, match="Could not get an Entra access token") as e:
        acquire_token(IDENTITY, SCOPE)
    assert e.value.__cause__ is failure
    credential_cls.return_value.close.assert_called_once_with()


@pytest.mark.parametrize("failure", [TypeError("bad argument"), ValueError("bad authority host")])
def test_acquire_token_does_not_report_an_unexpected_error_as_a_pod_or_network_problem(credential_cls, failure):
    credential_cls.return_value.get_token.side_effect = failure
    with pytest.raises(type(failure)) as e:
        acquire_token(IDENTITY, SCOPE)
    assert e.value is failure
    credential_cls.return_value.close.assert_called_once_with()


def test_a_failing_close_does_not_discard_the_token(credential_cls):
    credential_cls.return_value.close.side_effect = RuntimeError("transport already closed")
    assert acquire_token(IDENTITY, SCOPE) == TOKEN


def test_a_failing_close_does_not_hide_the_entra_rejection(credential_cls):
    from azure.core.exceptions import ClientAuthenticationError

    credential_cls.return_value.get_token.side_effect = ClientAuthenticationError(message=AADSTS_NOT_FOUND_MESSAGE)
    credential_cls.return_value.close.side_effect = RuntimeError("transport already closed")
    with pytest.raises(DataSourceConnectionException, match="Entra ID rejected the workload identity token exchange"):
        acquire_token(IDENTITY, SCOPE)


def _expiring_in(seconds: int, token: str = TOKEN) -> SimpleNamespace:
    return SimpleNamespace(token=token, expires_on=int(time.time()) + seconds)


def test_a_token_that_is_not_about_to_expire_is_handed_out_again_without_asking_entra(credential_cls):
    credential_cls.return_value.get_token.side_effect = [_expiring_in(3600, "first"), _expiring_in(3600, "second")]
    assert [acquire_token(IDENTITY, SCOPE) for _ in range(3)] == ["first", "first", "first"]
    credential_cls.assert_called_once()
    credential_cls.return_value.get_token.assert_called_once_with(SCOPE)


def test_a_token_within_five_minutes_of_expiry_is_replaced(credential_cls):
    credential_cls.return_value.get_token.side_effect = [_expiring_in(299, "expiring"), _expiring_in(3600, "renewed")]
    assert [acquire_token(IDENTITY, SCOPE) for _ in range(3)] == ["expiring", "renewed", "renewed"]
    assert credential_cls.return_value.get_token.call_count == 2


def test_a_kept_token_is_only_for_its_own_identity_and_scope(credential_cls):
    other_identity = WorkloadIdentity(tenant_id="pod-tenant", client_id="other-client", token_file_path=TOKEN_FILE)
    other_scope = "https://ossrdbms-aad.database.windows.net/.default"
    credential_cls.return_value.get_token.side_effect = [
        _expiring_in(3600, "sql"),
        _expiring_in(3600, "other-client"),
        _expiring_in(3600, "postgres"),
    ]
    assert acquire_token(IDENTITY, SCOPE) == "sql"
    assert acquire_token(other_identity, SCOPE) == "other-client"
    assert acquire_token(IDENTITY, other_scope) == "postgres"
    assert acquire_token(IDENTITY, SCOPE) == "sql"


def test_a_failed_request_is_not_kept(credential_cls):
    from azure.core.exceptions import ServiceRequestError

    credential_cls.return_value.get_token.side_effect = [ServiceRequestError("no route"), _expiring_in(3600)]
    with pytest.raises(DataSourceConnectionException):
        acquire_token(IDENTITY, SCOPE)
    assert acquire_token(IDENTITY, SCOPE) == TOKEN
