"""Entra workload identity federation for Azure Database for PostgreSQL (``authentication: workloadidentity``).

The runner pod's projected Kubernetes service-account token is exchanged at Entra ID for an access token of a
user-assigned managed identity, with ``azure.identity.WorkloadIdentityCredential``. Azure Database for PostgreSQL
accepts that access token as the password of a normal libpq login, for a role created with
``pgaadauth_create_principal``.

The environment resolution, credential construction and Entra error mapping mirror
``soda_databricks.common.data_sources.databricks_workload_identity`` and the SQL Server connection. They are
duplicated rather than shared because soda-postgres depends on neither; moving all three onto one module in
soda-core is a follow-up (PLATL-1678).
"""

from __future__ import annotations

import os
import string
from dataclasses import dataclass
from typing import TYPE_CHECKING, Optional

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

WORKLOAD_IDENTITY_SETUP_HINT = (
    "Label the runner's pod with 'azure.workload.identity/use: \"true\"' so that the Azure workload identity "
    "webhook injects it, or mount the projected service account token and set AZURE_TENANT_ID, AZURE_CLIENT_ID "
    "and AZURE_FEDERATED_TOKEN_FILE in the runner's Helm values."
)
CONNECTION_IDENTITY_HINT = (
    "A single connection can instead set tenant_id and client_id itself, for a managed identity of its own or one "
    "in another Entra tenant."
)
# Entra's error for a client ID that has no service principal in the tenant the token was requested from.
AADSTS_APPLICATION_NOT_FOUND = "AADSTS700016"
CROSS_TENANT_HINT = (
    "The managed identity was not found in tenant '{tenant_id}'. If it lives in another Entra tenant, set "
    "tenant_id on the connection to that tenant's ID."
)
CONFIGURED_TENANT_HINT = (
    "The managed identity was not found in tenant '{tenant_id}', which is set as tenant_id on the connection. "
    "Check that tenant_id and client_id on the connection are correct and belong to the same Entra tenant."
)
# The characters azure.identity accepts in a tenant ID: a GUID or a domain name such as contoso.onmicrosoft.com.
VALID_TENANT_ID_CHARACTERS = frozenset(string.ascii_letters + string.digits + "-.")
# What Azure Database for PostgreSQL answers when the token is valid but no role of that name accepts it.
PASSWORD_AUTHENTICATION_FAILED = "password authentication failed for user"
REDACTED = "<redacted>"
AZURE_IDENTITY_MISSING = (
    "authentication: workloadidentity needs the azure-identity package, which is not installed. Install it with "
    'the azure extra: pip install "soda-postgres[azure]"'
)


@dataclass(frozen=True)
class WorkloadIdentity:
    tenant_id: str
    client_id: str
    token_file_path: str


def resolve_workload_identity(config: PostgresWorkloadIdentityAuthentication) -> WorkloadIdentity:
    """Checks the pod environment before any credential is built, so that a pod that is not set up for
    workload identity fails with the missing variable and the Kubernetes fix, not a bare ValueError.
    The YAML tenant_id and client_id win over AZURE_TENANT_ID and AZURE_CLIENT_ID. The token file is the pod's own
    service account token, the same for every tenant, so it always comes from the environment."""
    tenant_id = config.tenant_id or os.environ.get("AZURE_TENANT_ID")
    token_file_path = os.environ.get("AZURE_FEDERATED_TOKEN_FILE")
    client_id = config.client_id or os.environ.get("AZURE_CLIENT_ID")
    missing = [
        name
        for name, value in [
            ("AZURE_TENANT_ID (or tenant_id in the connection)", tenant_id),
            ("AZURE_FEDERATED_TOKEN_FILE", token_file_path),
            ("AZURE_CLIENT_ID (or client_id in the connection)", client_id),
        ]
        if not value
    ]
    if missing:
        verb = "is" if len(missing) == 1 else "are"
        # The token file can only come from the pod; the tenant and client ID can also come from the connection.
        connection_hint = f" {CONNECTION_IDENTITY_HINT}" if not tenant_id or not client_id else ""
        raise DataSourceConnectionException(
            f"Workload identity federation is not set up for this pod: {', '.join(missing)} "
            f"{verb} not set. {WORKLOAD_IDENTITY_SETUP_HINT}{connection_hint}"
        )
    return WorkloadIdentity(tenant_id=tenant_id, client_id=client_id, token_file_path=token_file_path)


def acquire_token(config: PostgresWorkloadIdentityAuthentication) -> tuple[str, WorkloadIdentity]:
    """Returns a fresh Entra access token for the configured scope, and the identity it was requested for."""
    # Imported here because azure-identity is an optional dependency (the azure extra): only this variant needs it.
    try:
        from azure.core.exceptions import ClientAuthenticationError
        from azure.identity import WorkloadIdentityCredential
    except ImportError as e:
        raise DataSourceConnectionException(AZURE_IDENTITY_MISSING) from e

    identity = resolve_workload_identity(config)
    # Construct WorkloadIdentityCredential explicitly, never DefaultAzureCredential, so a scan pod has no
    # credential chain to fall through. AZURE_AUTHORITY_HOST still comes from the environment.
    credential = WorkloadIdentityCredential(
        tenant_id=identity.tenant_id,
        client_id=identity.client_id,
        token_file_path=identity.token_file_path,
    )
    try:
        token = credential.get_token(config.scope or AZURE_POSTGRES_TOKEN_SCOPE).token
    except ClientAuthenticationError as e:
        raise entra_rejection(e, identity, tenant_id_configured=config.tenant_id is not None) from e
    except Exception as e:
        # Not an answer from Entra: an unreadable token file (OSError), an unreachable Entra endpoint
        # (azure-core's ServiceRequestError), ...
        raise token_request_failure(e, identity) from e
    finally:
        # A credential is built for every connection, so its HTTP transport is released here rather than left
        # to the garbage collector. The token is a plain string and stays usable.
        credential.close()
    return token, identity


def entra_rejection(error, identity: WorkloadIdentity, tenant_id_configured: bool) -> DataSourceConnectionException:
    # Entra's message carries the AADSTS code and description (wrong issuer, subject or audience on the
    # federated credential, unknown client ID, ...); it never contains the assertion itself.
    entra_message = getattr(error, "message", None) or str(error)
    message = (
        f"Entra ID rejected the workload identity token exchange for client ID '{identity.client_id}' "
        f"in tenant '{identity.tenant_id}': {entra_message}"
    )
    if AADSTS_APPLICATION_NOT_FOUND in entra_message:
        hint = CONFIGURED_TENANT_HINT if tenant_id_configured else CROSS_TENANT_HINT
        message = f"{message} {hint.format(tenant_id=identity.tenant_id)}"
    return DataSourceConnectionException(message)


def token_request_failure(error: BaseException, identity: WorkloadIdentity) -> DataSourceConnectionException:
    return DataSourceConnectionException(
        f"Could not get an Entra access token through workload identity federation for client ID "
        f"'{identity.client_id}' in tenant '{identity.tenant_id}': {type(error).__name__}: {error}. Check that "
        f"the service account token file '{identity.token_file_path}' (AZURE_FEDERATED_TOKEN_FILE) is mounted and "
        f"readable, and that the runner can reach the Entra endpoint (login.microsoftonline.com, or "
        f"AZURE_AUTHORITY_HOST if set) through its network policy or proxy."
    )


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
