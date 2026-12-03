"""Entra workload identity federation for Azure Database for PostgreSQL (``authentication: workloadidentity``).

The runner pod's projected Kubernetes service-account token is exchanged at Entra ID for an access token of a
user-assigned managed identity, with ``azure.identity.WorkloadIdentityCredential``. Azure Database for PostgreSQL
accepts that access token as the password of a normal libpq login, for a role created with
``pgaadauth_create_principal``.

The environment resolution, credential construction and Entra error mapping are shared with the other Azure data
sources in ``soda_core.common.azure_workload_identity``. This module keeps what is specific to Postgres: the scopes,
the sslmode rule, the missing-extra error and the diagnosis of a refused login.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Optional

from soda_core.common import azure_workload_identity
from soda_core.common.azure_workload_identity import WorkloadIdentity
from soda_core.common.exceptions import DataSourceConnectionException

if TYPE_CHECKING:
    from soda_postgres.common.data_sources.postgres_data_source_connection import PostgresWorkloadIdentityAuthentication

AUTHENTICATION_WORKLOAD_IDENTITY = "workloadidentity"

# Token scope for Azure Database for PostgreSQL in the public cloud; sovereign clouds set theirs with the scope
# property.
AZURE_POSTGRES_TOKEN_SCOPE = "https://ossrdbms-aad.database.windows.net/.default"
# The only scopes a workload identity token is requested for: the Azure Database for PostgreSQL audience of each
# cloud. No setting can mint a token for Key Vault, ARM, Storage or any other resource the managed identity may also
# have access to.
AZURE_POSTGRES_TOKEN_SCOPES = (
    AZURE_POSTGRES_TOKEN_SCOPE,
    "https://ossrdbms-aad.database.usgovcloudapi.net/.default",  # Azure Government
    "https://ossrdbms-aad.database.chinacloudapi.cn/.default",  # Azure operated by 21Vianet
)
# The sslmode values that never send the access token over an unencrypted connection.
TLS_SSLMODES = ("require", "verify-ca", "verify-full")

# What Azure Database for PostgreSQL answers when the token is valid but no role of that name accepts it.
PASSWORD_AUTHENTICATION_FAILED = "password authentication failed for user"
REDACTED = "<redacted>"
AZURE_IDENTITY_MISSING = (
    "authentication: workloadidentity needs the azure-identity package, which is not installed. Install it with "
    'the azure extra: pip install "soda-postgres[azure]"'
)
AZURE_IDENTITY_BROKEN = (
    "authentication: workloadidentity needs the azure-identity package, which could not be imported: {error}. "
    'Reinstall it with the azure extra: pip install --force-reinstall "soda-postgres[azure]"'
)


def acquire_token(config: PostgresWorkloadIdentityAuthentication) -> tuple[str, WorkloadIdentity]:
    """Returns a fresh Entra access token for the configured scope, and the identity it was requested for."""
    # azure-identity is an optional dependency (the azure extra), so its absence is reported first, with the fix.
    try:
        import azure.identity  # noqa: F401
    except ImportError as e:
        # Only a missing azure or azure.identity module means the extra is not installed. An installed
        # azure-identity whose own dependency (msal, cryptography, ...) fails to import is a different fix.
        if e.name in ("azure", "azure.identity"):
            raise DataSourceConnectionException(AZURE_IDENTITY_MISSING) from e
        raise DataSourceConnectionException(AZURE_IDENTITY_BROKEN.format(error=f"{type(e).__name__}: {e}")) from e

    identity = azure_workload_identity.resolve_workload_identity(config.tenant_id, config.client_id)
    token = azure_workload_identity.acquire_token(identity, config.scope or AZURE_POSTGRES_TOKEN_SCOPE)
    return token, identity


def postgres_rejection(
    error_message: str, config: PostgresWorkloadIdentityAuthentication, identity: WorkloadIdentity
) -> Optional[DataSourceConnectionException]:
    """Returns a diagnostic error when Azure Database for PostgreSQL refused the login made with a workload
    identity token, else None. Only a rejected login: an unreachable host, a TLS failure or a timeout also fail
    at connect, and the role hint would send those down the wrong path."""
    if PASSWORD_AUTHENTICATION_FAILED not in error_message:
        return None
    return DataSourceConnectionException(
        f"An Entra access token was acquired through workload identity federation for client ID "
        f"'{identity.client_id}', but logging in to database '{config.database}' on '{config.host}' as "
        f"'{config.user}' with it failed: {error_message}. Check that user is the name of a role created for the "
        f"managed identity with pgaadauth_create_principal('{config.user}', false, false), run by an Entra "
        f"administrator of the server, and that the role has the grants Soda needs."
    )


def redact(text: str, token: str) -> str:
    return text.replace(token, REDACTED) if token else text
