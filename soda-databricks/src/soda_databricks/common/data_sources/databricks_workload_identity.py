"""Entra workload identity federation for Azure Databricks (``auth_type: azure-workload-identity``).

The runner pod's projected Kubernetes service-account token is exchanged at Entra ID for an access
token of a user-assigned managed identity, with ``azure.identity.WorkloadIdentityCredential``. The
access token is handed to ``databricks-sql-connector`` through its ``credentials_provider``.

The environment resolution, token request and Entra error mapping are shared with the other
Azure data sources in ``soda_core.common.azure_workload_identity``. This module keeps what is specific to
Databricks: the scope, the header factory and the diagnosis of a refused request.
"""

from __future__ import annotations

from typing import Dict, Optional

from soda_core.common.azure_workload_identity import WorkloadIdentity, acquire_token, resolve_workload_identity
from soda_core.common.exceptions import DataSourceConnectionException
from soda_databricks.model.data_source.databricks_connection_properties import DatabricksAzureWorkloadIdentity

# The Azure Databricks first-party application ID: the only resource a workload identity token is
# requested for. It is not configurable, so no setting can mint a token for Key Vault, ARM, Storage or
# any other resource the managed identity may also have access to.
AZURE_DATABRICKS_TOKEN_SCOPE = "2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default"


class WorkloadIdentityHeaderFactory:
    """The header factory handed to databricks-sql-connector.

    Each call asks the shared module for a token rather than reusing one fetched at connect time, so a long
    scan keeps working after the first token expires. How often the connector calls it depends on its
    version, which the customer chooses: 4.x wraps the factory in a ``TokenFederationProvider`` that caches
    the ``Authorization`` header until one minute before the token's ``exp``, other versions may call it for
    every request. Either is fine, because ``acquire_token`` keeps the token and only goes back to Entra
    when it is within five minutes of expiring. On each refresh a 4.x connector also tries a token exchange
    at ``https://<host>/oidc/v1/token``; when that fails it logs ``Token exchange failed, using external
    token`` and sends the Entra token as is.

    The connector wraps any exception raised from here in its own generic ``RequestError``, without chaining
    the original. Whatever ``acquire_token`` raises is therefore kept on ``last_error``, so the connection
    layer can surface it as is: a ``DataSourceConnectionException`` for the failures the shared module
    diagnoses, and any other exception unchanged rather than lost behind the connector's message.
    """

    def __init__(self, identity: WorkloadIdentity):
        self.identity = identity
        self.last_error: Optional[Exception] = None

    def __call__(self) -> Dict[str, str]:
        try:
            token = acquire_token(self.identity, AZURE_DATABRICKS_TOKEN_SCOPE)
        except Exception as e:
            self.last_error = e
            raise
        self.last_error = None
        return {"Authorization": f"Bearer {token}"}


def build_workload_identity_header_factory(config: DatabricksAzureWorkloadIdentity) -> WorkloadIdentityHeaderFactory:
    return WorkloadIdentityHeaderFactory(resolve_workload_identity(config.tenant_id, config.client_id))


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
