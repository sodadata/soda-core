from __future__ import annotations

import logging
from datetime import timezone, tzinfo

from databricks import sql
from soda_core.common.data_source_connection import DataSourceConnection, parse_session_timezone, query_timeout_seconds
from soda_core.common.logging_constants import soda_logger
from soda_core.model.data_source.data_source_connection_properties import DataSourceConnectionProperties
from soda_databricks.model.data_source.databricks_connection_properties import (
    DatabricksAzureServicePrincipal,
    DatabricksAzureWorkloadIdentity,
    DatabricksConnectionProperties,
    DatabricksOAuthM2M,
)

logger: logging.Logger = soda_logger

USER_AGENT_ENTRY = "Soda Core"


class DatabricksDataSourceConnection(DataSourceConnection):
    def __init__(self, name: str, connection_properties: DataSourceConnectionProperties):
        super().__init__(name, connection_properties)

    def _create_connection(
        self,
        config: DatabricksConnectionProperties,
    ):
        connection_kwargs = config.to_connection_kwargs()

        if isinstance(config, DatabricksAzureWorkloadIdentity):
            return self._connect_with_workload_identity(config, connection_kwargs)

        # OAuth modes: the SDK builds a credentials_provider callable (handling token
        # acquisition + refresh). The credential fields are stripped from connection_kwargs
        # by the properties class, so they never reach sql.connect as plain kwargs.
        credentials_provider = self._build_credentials_provider(config, connection_kwargs)
        if credentials_provider is not None:
            return sql.connect(
                user_agent_entry=USER_AGENT_ENTRY,
                credentials_provider=credentials_provider,
                **connection_kwargs,
            )

        # Token (PAT) auth: access_token flows through connection_kwargs unchanged. Never hand
        # the connector a credential-less connect(): with no credentials_provider and a falsy
        # access_token it falls back to its interactive browser OAuth (U2M) flow, which opens a
        # browser URL and blocks on localhost:8020 — an infinite hang in a headless run.
        if not connection_kwargs.get("access_token"):
            raise ValueError(
                "Databricks connection has no credentials: 'access_token' is missing or empty and no OAuth "
                "auth_type is configured. Refusing to connect, because the Databricks SQL connector would "
                "otherwise start an interactive browser login that cannot complete in a non-interactive run."
            )
        return sql.connect(
            user_agent_entry=USER_AGENT_ENTRY,
            **connection_kwargs,
        )

    @staticmethod
    def _connect_with_workload_identity(config: DatabricksAzureWorkloadIdentity, connection_kwargs: dict):
        """Connects with an Entra token of the pod's managed identity. The pod environment is checked and the
        credential is built here, before sql.connect, so a pod that is not set up fails with that diagnosis.
        The token itself is only requested by the header factory, which the connector calls when it opens the
        session and again shortly before each token expires."""
        from soda_databricks.common.data_sources.databricks_workload_identity import (
            build_workload_identity_header_factory,
            databricks_rejection,
        )

        header_factory = build_workload_identity_header_factory(config)
        try:
            return sql.connect(
                user_agent_entry=USER_AGENT_ENTRY,
                # The connector calls credentials_provider() once to obtain the header factory.
                credentials_provider=lambda: header_factory,
                **connection_kwargs,
            )
        except Exception as e:
            # The connector wraps an exception from the header factory in its own generic RequestError, without
            # chaining it, so the token diagnosis is taken from the factory rather than from e.
            if header_factory.last_error is not None:
                raise header_factory.last_error from e
            rejection = databricks_rejection(e, config, header_factory.identity)
            if rejection is not None:
                raise rejection from e
            raise

    @staticmethod
    def _build_credentials_provider(config: DatabricksConnectionProperties, connection_kwargs: dict):
        """Return an SDK credentials_provider callable for OAuth modes, else None.

        The Databricks SDK derives the token endpoint from the workspace host and handles
        refresh. ``connection_kwargs['server_hostname']`` has had any scheme stripped by the
        properties layer, so re-add ``https://`` for the SDK ``Config``.
        """
        if not isinstance(config, (DatabricksOAuthM2M, DatabricksAzureServicePrincipal)):
            return None

        from databricks.sdk.core import Config
        from databricks.sdk.credentials_provider import azure_service_principal, oauth_service_principal

        host = f"https://{connection_kwargs['server_hostname']}"

        if isinstance(config, DatabricksOAuthM2M):
            sdk_config = Config(
                host=host,
                client_id=config.client_id,
                client_secret=config.client_secret.get_secret_value(),
            )
            header_factory = oauth_service_principal(sdk_config)
            auth_desc = "OAuth (M2M)"
        else:
            # DatabricksAzureServicePrincipal — Entra ID (Azure AD) service principal.
            sdk_config = Config(
                host=host,
                azure_client_id=config.azure_client_id,
                azure_client_secret=config.azure_client_secret.get_secret_value(),
                azure_tenant_id=config.azure_tenant_id,
            )
            header_factory = azure_service_principal(sdk_config)
            auth_desc = "Azure service principal"

        # The SDK returns None when OIDC discovery yields no token endpoint. Fail loudly here
        # instead of returning None — otherwise the caller would silently degrade to a
        # credential-less PAT connect for a config the user explicitly marked OAuth.
        if header_factory is None:
            raise ValueError(
                f"Databricks {auth_desc} authentication setup failed: the SDK could not resolve "
                f"an OIDC token endpoint for host '{host}'. Verify the workspace host and credentials."
            )

        # databricks-sql-connector's ExternalAuthProvider calls credentials_provider() once to
        # obtain the header factory, then invokes that per request. So credentials_provider must
        # be a zero-arg callable that RETURNS the SDK header factory, not the factory itself.
        return lambda: header_factory

    def set_query_timeout(self, seconds: float) -> bool:
        # https://docs.databricks.com/aws/en/sql/language-manual/parameters/statement_timeout: seconds. Honoured by
        # SQL warehouses; on a cluster it is set but not enforced, and cancel_running_query still applies.
        self.execute_update(f"SET STATEMENT_TIMEOUT = {query_timeout_seconds(seconds)}")
        return True

    def _fetch_session_timezone(self) -> tzinfo:
        with self.connection.cursor() as cursor:
            cursor.execute("SELECT current_timezone()")
            row = cursor.fetchone()
        if not row:
            return timezone.utc
        return parse_session_timezone(row[0])

    def rollback(self) -> None:
        # We do not start any transactions, Databricks default is autocommit.
        pass

    def commit(self) -> None:
        # We do not start any transactions, Databricks default is autocommit.
        pass

    def _execute_query_get_result_row_column_name(self, column) -> str:
        return column[0]
