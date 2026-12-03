"""Entra workload identity federation for Azure Databricks (``auth_type: azure-workload-identity``).

The runner pod's projected Kubernetes service-account token is exchanged at Entra ID for an access
token of a user-assigned managed identity, with ``azure.identity.WorkloadIdentityCredential``. The
access token is handed to ``databricks-sql-connector`` through its ``credentials_provider``.

The environment resolution, credential construction and Entra error mapping are shared with the other
Azure data sources in ``soda_core.common.azure_workload_identity``. This module keeps what is specific to
Databricks: the scope, the header factory and the diagnosis of a refused request.
"""

from __future__ import annotations

from typing import Dict, Optional

from soda_core.common.azure_workload_identity import (
    WorkloadIdentity,
    build_credential,
    request_token,
    resolve_workload_identity,
)
from soda_core.common.exceptions import DataSourceConnectionException
from soda_databricks.model.data_source.databricks_connection_properties import DatabricksAzureWorkloadIdentity

# The Azure Databricks first-party application ID: the only resource a workload identity token is
# requested for. It is not configurable, so no setting can mint a token for Key Vault, ARM, Storage or
# any other resource the managed identity may also have access to.
AZURE_DATABRICKS_TOKEN_SCOPE = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default"


class WorkloadIdentityHeaderFactory:
    """The header factory handed to databricks-sql-connector.

    The connector does not call it for every request: databricks-sql-connector 4.x wraps it in a
    ``TokenFederationProvider``, which caches the ``Authorization`` header until one minute before the
    token's ``exp`` and only then calls the factory again. Each call asks the credential for a token rather
    than reusing one fetched at connect time; azure-identity caches the access token and renews it within
    five minutes of expiry, so a long scan keeps working after the first token expires. On each refresh the
    connector also tries a token exchange at ``https://<host>/oidc/v1/token``; when that fails it logs
    ``Token exchange failed, using external token`` and sends the Entra token as is.

    The connector wraps any exception raised from here in its own generic ``RequestError``, without chaining
    the original. Every failure is therefore kept on ``last_error`` as a ``DataSourceConnectionException``,
    so the connection layer can surface it as is.
    """

    def __init__(self, credential, identity: WorkloadIdentity):
        self._credential = credential
        self.identity = identity
        self.last_error: Optional[DataSourceConnectionException] = None

    def __call__(self) -> Dict[str, str]:
        try:
            token = request_token(self._credential, self.identity, AZURE_DATABRICKS_TOKEN_SCOPE)
        except DataSourceConnectionException as e:
            self.last_error = e
            raise
        self.last_error = None
        return {"Authorization": f"Bearer {token}"}


def build_workload_identity_header_factory(config: DatabricksAzureWorkloadIdentity) -> WorkloadIdentityHeaderFactory:
    identity = resolve_workload_identity(config.tenant_id, config.client_id)
    return WorkloadIdentityHeaderFactory(build_credential(identity), identity)


def databricks_rejection(
    error: BaseException, config: DatabricksAzureWorkloadIdentity, identity: WorkloadIdentity
) -> Optional[DataSourceConnectionException]:
    """Returns a diagnostic error when Databricks answered 401/403 to a request that carried a workload
    identity token, else None."""
    http_code = _http_code(error)
    if http_code not in (401, 403):
        return None
    return DataSourceConnectionException(
        f"An Entra access token was acquired through workload identity federation, but Databricks workspace "
        f"'{config.host}' rejected it with HTTP {http_code}: {error}. Check that the managed identity "
        f"(client ID '{identity.client_id}') is added to the workspace as a service principal, and that it has "
        f"the Unity Catalog privileges and CAN USE on the SQL warehouse that Soda needs."
    )


def _http_code(error: BaseException) -> Optional[int]:
    # databricks-sql-connector puts the HTTP status in RequestError.context["http-code"].
    seen = set()
    current: Optional[BaseException] = error
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        context = getattr(current, "context", None)
        if isinstance(context, dict):
            code = context.get("http-code")
            if isinstance(code, int):
                return code
        current = current.__cause__ or current.__context__
    return None
