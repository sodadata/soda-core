"""Entra workload identity federation, shared by the data sources that log in to an Azure service with it
(SQL Server, Synapse, Fabric, Databricks, Postgres).

The runner pod's projected Kubernetes service-account token is exchanged at Entra ID for an access token of a
user-assigned managed identity, with ``azure.identity.WorkloadIdentityCredential``. This module resolves the
identity from the connection and the pod environment (``resolve_workload_identity``) and returns a token for it
(``acquire_token``), turning each failure into a ``DataSourceConnectionException`` that names the fix.

Each data source keeps what is its own: the scopes it allows, how the token reaches its driver, and the diagnosis
of a login that the service refuses.

``azure-identity`` is installed by those data source packages, not by soda-core: SQL Server and Databricks depend
on it, Postgres has it in its optional ``azure`` extra. It is therefore imported inside the functions that need it,
and a missing package surfaces as the ``ImportError`` of that import.
"""

from __future__ import annotations

import logging
import os
import string
import threading
import time
from dataclasses import dataclass
from typing import Any, Optional

from soda_core.common.exceptions import DataSourceConnectionException
from soda_core.common.logging_constants import soda_logger

logger: logging.Logger = soda_logger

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
# A token this close to its expiry is replaced rather than handed out again, the margin azure-identity uses too.
TOKEN_REFRESH_MARGIN_SECONDS = 300


@dataclass(frozen=True)
class WorkloadIdentity:
    tenant_id: str
    client_id: str
    token_file_path: str
    # True when the tenant ID was set on the connection rather than taken from AZURE_TENANT_ID. It decides which
    # hint an "application not found" answer from Entra gets.
    tenant_id_configured: bool = False


# The access tokens acquire_token has handed out, by identity and scope.
_token_cache: dict[tuple[WorkloadIdentity, str], Any] = {}
_token_cache_lock = threading.Lock()


def resolve_workload_identity(tenant_id: Optional[str], client_id: Optional[str]) -> WorkloadIdentity:
    """Checks the pod environment before any credential is built, so that a pod that is not set up for
    workload identity fails with the missing variable and the Kubernetes fix, not a bare ValueError.
    The connection's tenant_id and client_id (the arguments) win over AZURE_TENANT_ID and AZURE_CLIENT_ID. The
    token file is the pod's own service account token, the same for every tenant, so it always comes from the
    environment."""
    tenant_id_configured = bool(tenant_id)
    tenant_id = tenant_id or os.environ.get("AZURE_TENANT_ID")
    token_file_path = os.environ.get("AZURE_FEDERATED_TOKEN_FILE")
    client_id = client_id or os.environ.get("AZURE_CLIENT_ID")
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
    return WorkloadIdentity(
        tenant_id=tenant_id,
        client_id=client_id,
        token_file_path=token_file_path,
        tenant_id_configured=tenant_id_configured,
    )


def acquire_token(identity: WorkloadIdentity, scope: str) -> str:
    """Returns an Entra access token of the identity for the scope, valid for at least five more minutes.

    Safe to call as often as a driver wants a token, for every request if need be: a token is kept for the
    process and only requested again when it is within five minutes of expiring. A failed request is not kept."""
    key = (identity, scope)
    with _token_cache_lock:
        cached = _token_cache.get(key)
    if cached is not None and cached.expires_on - time.time() > TOKEN_REFRESH_MARGIN_SECONDS:
        return cached.token
    access_token = _request_token(identity, scope)
    with _token_cache_lock:
        _token_cache[key] = access_token
    return access_token.token


def _request_token(identity: WorkloadIdentity, scope: str):
    """Exchanges the pod's service account token at Entra for an ``azure.core.credentials.AccessToken``."""
    # Imported here so that azure.identity is only loaded by the authentication that needs it.
    from azure.core.exceptions import (
        ClientAuthenticationError,
        HttpResponseError,
        ServiceRequestError,
        ServiceResponseError,
    )
    from azure.identity import WorkloadIdentityCredential

    # Construct WorkloadIdentityCredential explicitly, never DefaultAzureCredential, so a scan pod has no
    # credential chain to fall through. AZURE_AUTHORITY_HOST still comes from the environment.
    credential = WorkloadIdentityCredential(
        tenant_id=identity.tenant_id,
        client_id=identity.client_id,
        token_file_path=identity.token_file_path,
    )
    try:
        return credential.get_token(scope)
    except ClientAuthenticationError as e:
        raise entra_rejection(e, identity) from e
    except (OSError, ServiceRequestError, ServiceResponseError, HttpResponseError) as e:
        # Not an answer from Entra: an unreadable token file (OSError), an Entra endpoint that cannot be reached
        # or does not answer properly (azure-core's ServiceRequestError, ServiceResponseError and, for an HTTP
        # error that is not an authentication answer, HttpResponseError). Anything else, such as a TypeError or
        # ValueError from a bad setting or a bug, is not a pod or network problem and is raised as it is.
        raise token_request_failure(e, identity) from e
    finally:
        # A credential is built for every request, so its HTTP transport is released here rather than left to
        # the garbage collector. The token stays usable.
        try:
            credential.close()
        except Exception as e:
            # A failing close must not replace the token or the error of the request itself.
            logger.debug(f"Could not close the workload identity credential: {type(e).__name__}: {e}")


def entra_rejection(error, identity: WorkloadIdentity) -> DataSourceConnectionException:
    # Entra's message carries the AADSTS code and description (wrong issuer, subject or audience on the
    # federated credential, unknown client ID, ...); it never contains the assertion itself.
    entra_message = getattr(error, "message", None) or str(error)
    message = (
        f"Entra ID rejected the workload identity token exchange for client ID '{identity.client_id}' "
        f"in tenant '{identity.tenant_id}': {entra_message}"
    )
    if AADSTS_APPLICATION_NOT_FOUND in entra_message:
        hint = CONFIGURED_TENANT_HINT if identity.tenant_id_configured else CROSS_TENANT_HINT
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
