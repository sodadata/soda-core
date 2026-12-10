from __future__ import annotations

import logging
import os
import random
import string
import struct
import time
from abc import ABC
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone, tzinfo
from typing import Any, Callable, ClassVar, Literal, Optional, Tuple, TypeVar, Union

import pyodbc
from pydantic import ConfigDict, Field, SecretStr, field_validator
from soda_core.__version__ import SODA_CORE_VERSION
from soda_core.common.data_source_connection import DataSourceConnection, query_timeout_seconds
from soda_core.common.data_source_results import QueryResult
from soda_core.common.exceptions import DataSourceConnectionException
from soda_core.common.logging_constants import soda_logger
from soda_core.model.data_source.data_source import DataSourceBase
from soda_core.model.data_source.data_source_connection_properties import DataSourceConnectionProperties

logger: logging.Logger = soda_logger


T = TypeVar("T")


CONTEXT_AUTHENTICATION_DESCRIPTION = "Use context authentication"
USER_DESCRIPTION = "Username for authentication"
DEFAULT_PORT = 1433

# Token scope for Azure SQL in the public cloud; sovereign clouds set theirs with the scope property.
AZURE_SQL_TOKEN_SCOPE = "https://database.windows.net/.default"
# The only scopes a workload identity token is requested for: the Azure SQL audience of each cloud. No setting can
# mint a token for Key Vault, ARM, Storage or any other resource the managed identity may also have access to.
AZURE_SQL_TOKEN_SCOPES = (
    AZURE_SQL_TOKEN_SCOPE,
    "https://database.usgovcloudapi.net/.default",  # Azure Government
    "https://database.chinacloudapi.cn/.default",  # Azure operated by 21Vianet
)
# msodbcsql pre-connect attribute that carries an Entra access token (17 and 18 alike).
SQL_COPT_SS_ACCESS_TOKEN = 1256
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


class SqlServerConnectionProperties(DataSourceConnectionProperties, ABC):
    # v3 hashed the schema between port and database. v4 has no schema here, so these hashes don't join v3's.
    fingerprint_fields: ClassVar[Tuple[str, ...]] = ("host", "port", "database")

    host: str = Field(..., description="Host name of the SQL Server instance")
    port: int = Field(DEFAULT_PORT, description="Port number of the SQL Server instance")
    database: str = Field(..., description="Name of the database to use")

    # Optional fields
    driver: Optional[str] = Field(
        "ODBC Driver 18 for SQL Server", description="Driver name for the SQL Server instance"
    )
    trust_server_certificate: Optional[bool] = Field(False, description="Whether to trust the server certificate")
    trusted_connection: Optional[bool] = Field(False, description="Whether to use trusted connection")
    encrypt: Optional[bool] = Field(False, description="Whether to encrypt the connection")
    connection_max_retries: Optional[int] = Field(0, description="Maximum number of connection retries")
    enable_tracing: Optional[bool] = Field(False, description="Whether to enable tracing")
    login_timeout: Optional[int] = Field(0, description="Login timeout")
    scope: Optional[str] = Field(None, description="Scope for the connection")
    connection_parameters: Optional[dict[str, str]] = Field(None, description="Connection parameters")


class SqlServerPasswordAuth(SqlServerConnectionProperties):
    """SQL Server authentication using password"""

    user: str = Field(..., description=USER_DESCRIPTION)
    password: SecretStr = Field(..., description="Password for authentication")
    authentication: Literal["sql"] = "sql"


class SqlServerActiveDirectoryAuthentication(SqlServerConnectionProperties):
    authentication: Literal[
        "activedirectoryinteractive", "activedirectorypassword", "activedirectoryserviceprincipal"
    ] = Field(..., description="Authentication type")


class SqlServerActiveDirectoryInteractiveAuthentication(SqlServerActiveDirectoryAuthentication):
    user: str = Field(..., description=USER_DESCRIPTION)
    authentication: Literal["activedirectoryinteractive"] = "activedirectoryinteractive"


class SqlServerActiveDirectoryPasswordAuthentication(SqlServerActiveDirectoryAuthentication):
    authentication: Literal["activedirectorypassword"] = "activedirectorypassword"
    user: str = Field(..., description=USER_DESCRIPTION)
    password: SecretStr = Field(..., description="Password for authentication")


class SqlServerActiveDirectoryServicePrincipalAuthentication(SqlServerActiveDirectoryAuthentication):
    authentication: Literal["activedirectoryserviceprincipal"] = "activedirectoryserviceprincipal"
    client_id: str = Field(..., description="Client ID for authentication")
    client_secret: SecretStr = Field(..., description="Client secret for authentication")


class SqlServerWorkloadIdentityAuthentication(SqlServerConnectionProperties):
    """Entra workload identity federation: the pod's projected service-account token is exchanged
    for an access token of a user-assigned managed identity. No credential is stored."""

    # Rejects leftover credential keys (client_secret, password, ...) instead of keeping them as plain-text extras.
    model_config = ConfigDict(extra="forbid")

    # Required (no default) so that YAML without an authentication key never resolves to this variant.
    authentication: Literal["workloadidentity"] = Field(..., description="Authentication type")
    client_id: Optional[str] = Field(
        None, description="Client ID of the managed identity; defaults to AZURE_CLIENT_ID from the pod environment"
    )
    tenant_id: Optional[str] = Field(
        None,
        description="Entra tenant ID of the managed identity; defaults to AZURE_TENANT_ID from the pod environment",
    )

    @field_validator("client_id")
    @classmethod
    def _client_id_is_not_empty(cls, client_id: Optional[str]) -> Optional[str]:
        # Pydantic runs this only when client_id is present, so leaving it out still falls back to AZURE_CLIENT_ID.
        # A null or blank value is rejected rather than quietly falling back to it, which may be another identity.
        if client_id is None or not client_id.strip():
            raise ValueError(
                "client_id on the connection is empty. Set it to the client ID of the managed identity, or leave "
                "client_id out to use AZURE_CLIENT_ID from the pod environment."
            )
        return client_id.strip()

    @field_validator("tenant_id")
    @classmethod
    def _tenant_id_is_valid(cls, tenant_id: Optional[str]) -> Optional[str]:
        # Pydantic runs this only when tenant_id is present in the YAML, so a left-out tenant_id still defaults to
        # None and falls back to AZURE_TENANT_ID. A present but null or empty value is rejected rather than read as
        # "left out", which would quietly send the token exchange to the pod's own AZURE_TENANT_ID. That covers an
        # unset ${env.X}, which soda-core resolves to None.
        if tenant_id is None or not tenant_id.strip():
            raise ValueError(
                "tenant_id on the connection is empty. Set it to the Entra tenant ID of the managed identity, or "
                "leave tenant_id out to use AZURE_TENANT_ID from the pod environment."
            )
        tenant_id = tenant_id.strip()
        # azure.identity does not check the tenant ID on this path (WorkloadIdentityCredential never calls its
        # validate_tenant_id) and puts it into the token URL as is, so this is the only check on the value.
        # The value is left out of the message: something else, such as a secret, may have landed in tenant_id.
        if any(c not in VALID_TENANT_ID_CHARACTERS for c in tenant_id):
            raise ValueError(
                "tenant_id on the connection is not a valid Entra tenant ID: use the tenant's GUID or its domain "
                "name (such as contoso.onmicrosoft.com), which contain only letters, digits, '-' and '.'."
            )
        return tenant_id

    @field_validator("scope")
    @classmethod
    def _scope_is_azure_sql(cls, scope: Optional[str]) -> Optional[str]:
        # Left out means the Azure public cloud.
        if scope and scope not in AZURE_SQL_TOKEN_SCOPES:
            raise ValueError(
                f"Scope '{scope}' is not supported with workload identity authentication: the token is only "
                f"requested for Azure SQL. Leave scope out for the Azure public cloud, or use one of "
                f"{', '.join(AZURE_SQL_TOKEN_SCOPES)}."
            )
        return scope


class SqlServerDataSource(DataSourceBase, ABC):
    # Keeps resolved secrets out of validation errors: a leftover client_secret or password on the
    # workloadidentity variant fails with extra_forbidden, whose message would otherwise carry the value.
    model_config = ConfigDict(hide_input_in_errors=True)

    type: Literal["sqlserver"] = Field("sqlserver")

    connection_properties: Union[
        SqlServerPasswordAuth,
        SqlServerActiveDirectoryInteractiveAuthentication,
        SqlServerActiveDirectoryPasswordAuthentication,
        SqlServerActiveDirectoryServicePrincipalAuthentication,
        SqlServerWorkloadIdentityAuthentication,
    ] = Field(..., alias="connection", description="SQL Server connection configuration")


def handle_datetime(dto_value):
    tup = struct.unpack("<6hI2h", dto_value)  # e.g., (2017, 3, 16, 10, 35, 18, 500000000, -6, 0)
    return datetime(tup[0], tup[1], tup[2], tup[3], tup[4], tup[5], tup[6] // 1000)


def handle_datetimeoffset(dto_value):
    tup = struct.unpack("<6hI2h", dto_value)  # e.g., (2017, 3, 16, 10, 35, 18, 500000000, -6, 0)
    return datetime(
        tup[0],
        tup[1],
        tup[2],
        tup[3],
        tup[4],
        tup[5],
        tup[6] // 1000,
        timezone(timedelta(hours=tup[7], minutes=tup[8])),
    )


def pack_access_token(token: str) -> bytes:
    """Encodes an access token the way msodbcsql expects it in SQL_COPT_SS_ACCESS_TOKEN:
    UTF-16-LE, prefixed with its byte length as a 4-byte little-endian integer."""
    encoded = token.encode("utf-16-le")
    return struct.pack(f"<I{len(encoded)}s", len(encoded), encoded)


def odbc_braced(value: str) -> str:
    """Wraps a connection string value in braces. ODBC ends a braced value at the first lone '}',
    so a literal '}' is written as '}}'."""
    return "{" + value.replace("}", "}}") + "}"


@dataclass(frozen=True)
class WorkloadIdentity:
    tenant_id: str
    client_id: str
    token_file_path: str


def resolve_workload_identity(config: SqlServerWorkloadIdentityAuthentication) -> WorkloadIdentity:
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


def acquire_workload_identity_token(config: SqlServerWorkloadIdentityAuthentication) -> str:
    # Imported here so that azure.identity is only loaded by the variant that needs it.
    from azure.core.exceptions import ClientAuthenticationError
    from azure.identity import WorkloadIdentityCredential

    # Construct WorkloadIdentityCredential explicitly, never DefaultAzureCredential, so a scan pod
    # has no credential chain to fall through. AZURE_AUTHORITY_HOST still comes from the environment.
    identity = resolve_workload_identity(config)
    credential = WorkloadIdentityCredential(
        tenant_id=identity.tenant_id,
        client_id=identity.client_id,
        token_file_path=identity.token_file_path,
    )
    try:
        return credential.get_token(config.scope or AZURE_SQL_TOKEN_SCOPE).token
    except ClientAuthenticationError as e:
        # Entra's message carries the AADSTS code and description (wrong issuer, subject or audience on
        # the federated credential, unknown client ID, ...); it never contains the assertion itself.
        message = (
            f"Entra ID rejected the workload identity token exchange for client ID '{identity.client_id}' "
            f"in tenant '{identity.tenant_id}': {e.message}"
        )
        if AADSTS_APPLICATION_NOT_FOUND in (e.message or ""):
            hint = CONFIGURED_TENANT_HINT if config.tenant_id else CROSS_TENANT_HINT
            message = f"{message} {hint.format(tenant_id=identity.tenant_id)}"
        raise DataSourceConnectionException(message) from e


class SqlServerDataSourceConnection(DataSourceConnection):
    # SQL Server resolves lock conflicts by killing one participant with error 1205
    # (SQLSTATE 40001) and rolling its transaction back; Microsoft's guidance is to
    # rerun the killed transaction. Concurrent DDL and catalog scans in the same
    # database can deadlock on the system base tables, so statements are retried a
    # few times before the error is propagated. The pause is drawn uniformly from
    # an exponentially growing window (full jitter) so that the parties of a killed
    # deadlock don't retry in lockstep and immediately deadlock again.
    # Under snapshot isolation, which Fabric always uses, a statement that reads
    # an object that another session changed with DDL since the transaction
    # started fails with error 3961. A catalog scan such as INFORMATION_SCHEMA.TABLES
    # reads every object in the database, so DDL anywhere in it can trigger this.
    # Rerunning the statement starts a fresh snapshot, so it is retried the same way.
    CONFLICT_MAX_ATTEMPTS: int = 3
    CONFLICT_RETRY_BACKOFF_SECONDS: float = 0.1

    def __init__(self, name: str, connection_properties: DataSourceConnectionProperties):
        # Set before super().__init__(), which auto-opens the connection and
        # populates these from the live server in _create_connection.
        self.server_major_version: Optional[int] = None
        self.engine_edition: Optional[int] = None
        super().__init__(name, connection_properties)

    def execute_query(self, sql: str, log_query: bool = True) -> QueryResult:
        execute = super().execute_query
        return self._execute_with_conflict_retry(lambda: execute(sql, log_query))

    def execute_update(self, sql: str, log_query: bool = True) -> int:
        execute = super().execute_update
        return self._execute_with_conflict_retry(lambda: execute(sql, log_query))

    @staticmethod
    def _is_retryable_conflict_error(e: pyodbc.Error) -> bool:
        # pyodbc error args are (sqlstate, message); 40001 is the serialization
        # failure SQLSTATE that SQL Server raises for deadlock victims (1205).
        # The snapshot isolation DDL conflict (3961) comes with the generic SQLSTATE
        # 42000, so it is recognised by the native error number in the message.
        if not e.args:
            return False
        if e.args[0] == "40001":
            return True
        return e.args[0] == "42000" and len(e.args) > 1 and "(3961)" in str(e.args[1])

    @staticmethod
    def _is_login_failed_error(e: pyodbc.Error) -> bool:
        # 28000 is the invalid authorization SQLSTATE that SQL Server raises for a rejected login (18456).
        return bool(e.args) and e.args[0] == "28000"

    def _execute_with_conflict_retry(self, operation: Callable[[], T]) -> T:
        """Assumes ``operation`` is a single-statement unit of work: recovery
        issues a connection-wide rollback, discarding any earlier uncommitted
        statements on this connection (SQL Server runs autocommit=False).
        Only the buffered paths (execute_query/execute_update) are wrapped;
        the callback/iterator paths (execute_query_one_by_one*,
        execute_query_iterate) may have already delivered rows when a conflict
        strikes mid-fetch, so re-executing them would double-process rows."""
        for attempt in range(1, max(self.CONFLICT_MAX_ATTEMPTS, 1) + 1):
            try:
                return operation()
            except pyodbc.Error as e:
                if not self._is_retryable_conflict_error(e) or attempt == self.CONFLICT_MAX_ATTEMPTS:
                    raise
                logger.warning(
                    f"Concurrency conflict on '{self.name}' "
                    f"(attempt {attempt}/{self.CONFLICT_MAX_ATTEMPTS}), retrying: {e}"
                )
                try:
                    self.rollback()
                except Exception as rollback_error:
                    logger.warning(f"Rollback after conflict on '{self.name}' failed: {rollback_error}")
                backoff_cap = self.CONFLICT_RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1))
                time.sleep(random.uniform(0, backoff_cap))

    # Normalize pyodbc.Row objects so downstream consumers see plain tuples.
    def _format_rows(self, rows: list[tuple]) -> list[tuple]:
        return [self._format_row(row) for row in rows]

    def _format_row(self, row: Any) -> tuple:
        return tuple(row)

    @staticmethod
    def build_connection_string(config: SqlServerConnectionProperties):
        conn_params = []

        conn_params.append(f"DRIVER={{{config.driver}}}")
        conn_params.append(f"DATABASE={odbc_braced(config.database)}")

        if "\\" in config.host:
            # If there is a backslash in the host name, the host is a
            # SQL Server named instance. In this case then port number has to be omitted.
            conn_params.append(f"SERVER={config.host}")
        else:
            conn_params.append(f"SERVER={config.host},{int(config.port)}")

        if config.trusted_connection:
            conn_params.append("Trusted_Connection=YES")

        if config.trust_server_certificate:
            conn_params.append("TrustServerCertificate=YES")

        if config.encrypt:
            conn_params.append("Encrypt=YES")

        if config.connection_max_retries is not None:
            conn_params.append(f"ConnectRetryCount={config.connection_max_retries}")

        if config.enable_tracing:
            conn_params.append("SQL_ATTR_TRACE=SQL_OPT_TRACE_ON")

        if config.authentication.lower() == "sql":
            conn_params.append(f"UID={odbc_braced(config.user)}")
            conn_params.append(f"PWD={odbc_braced(config.password.get_secret_value())}")
        elif config.authentication.lower() == "activedirectoryinteractive":
            conn_params.append("Authentication=ActiveDirectoryInteractive")
            conn_params.append(f"UID={odbc_braced(config.user)}")
        elif config.authentication.lower() == "activedirectorypassword":
            conn_params.append("Authentication=ActiveDirectoryPassword")
            conn_params.append(f"UID={odbc_braced(config.user)}")
            conn_params.append(f"PWD={odbc_braced(config.password.get_secret_value())}")
        elif config.authentication.lower() == "activedirectoryserviceprincipal":
            conn_params.append("Authentication=ActiveDirectoryServicePrincipal")
            conn_params.append(f"UID={odbc_braced(config.client_id)}")
            conn_params.append(f"PWD={odbc_braced(config.client_secret.get_secret_value())}")
        elif config.authentication.lower() == "workloadidentity":
            # The access token goes in as a pre-connect attribute, see _get_pyodbc_attrs.
            pass
        elif "activedirectory" in config.authentication.lower():
            conn_params.append(f"Authentication={config.authentication}")

        if config.connection_parameters:
            for key, value in config.connection_parameters.items():
                logger.info("Adding connection parameter: %s=<redacted>", key)
                conn_params.append(f"{key}={value}")

        conn_params.append(f"APP=soda-core-fabric/{SODA_CORE_VERSION}")

        conn_str = ";".join(conn_params)

        return conn_str

    def _get_pyodbc_attrs(self) -> dict[int, bytes] | None:
        # Called once per _create_connection, so every connection opens with a fresh token.
        if isinstance(self.connection_properties, SqlServerWorkloadIdentityAuthentication):
            token = acquire_workload_identity_token(self.connection_properties)
            return {SQL_COPT_SS_ACCESS_TOKEN: pack_access_token(token)}
        return None

    def _create_connection(
        self,
        config: SqlServerConnectionProperties,
    ):
        try:
            attrs_before = self._get_pyodbc_attrs()
            try:
                self.connection = pyodbc.connect(
                    self.build_connection_string(config),
                    attrs_before=attrs_before,
                    timeout=int(config.login_timeout),
                    autocommit=self._get_autocommit_setting(),
                )
            except pyodbc.Error as e:
                # Only a rejected login: an unreachable host, a login timeout or a missing driver also fail
                # here, and the database user hint would send those down the wrong path.
                if isinstance(config, SqlServerWorkloadIdentityAuthentication) and self._is_login_failed_error(e):
                    raise DataSourceConnectionException(
                        f"An Entra access token was acquired through workload identity federation, but logging in "
                        f"to database '{config.database}' on '{config.host}' with it failed: {e}. Check that the "
                        f"managed identity has a user in that database (CREATE USER [<managed identity display "
                        f"name>] FROM EXTERNAL PROVIDER) and the role grants Soda needs."
                    ) from e
                raise

            self.connection.add_output_converter(-155, handle_datetimeoffset)
            self.connection.add_output_converter(-150, handle_datetime)
            self._detect_server_info(self.connection)
            return self.connection
        except DataSourceConnectionException:
            raise
        except Exception as e:
            raise DataSourceConnectionException(e) from e

    @staticmethod
    def _parse_server_major_version(dbms_version: Optional[str]) -> Optional[int]:
        """Parse the leading integer of an ODBC SQL_DBMS_VER string, e.g. '15.00.4123' -> 15."""
        if not dbms_version:
            return None
        try:
            return int(str(dbms_version).split(".")[0])
        except (ValueError, IndexError):
            return None

    def _detect_server_info(self, connection) -> None:
        """Detect raw engine facts once per connect; the data source syncs them onto
        the dialect, which derives version-dependent capabilities from them (e.g.
        APPROX_PERCENTILE_DISC needs SQL Server 2022+ or Azure SQL DB/MI).

        The product version comes from the driver's login handshake — no extra
        round-trip; EngineEdition costs one query. Detection is never fatal for an
        otherwise healthy connect: on failure a warning is logged and the fact stays
        None, which capability checks treat as "assume the newest engine".
        """
        try:
            self.server_major_version = self._parse_server_major_version(connection.getinfo(pyodbc.SQL_DBMS_VER))
        except Exception as e:
            logger.warning(f"Could not determine SQL Server product version: {e}")
        try:
            with connection.cursor() as cursor:
                cursor.execute("SELECT CAST(SERVERPROPERTY('EngineEdition') AS INT)")
                row = cursor.fetchone()
            self.engine_edition = row[0] if row is not None else None
        except Exception as e:
            logger.warning(f"Could not determine SQL Server engine edition: {e}")

    def _execute_query_get_result_row_column_name(self, column) -> str:
        return column[0]

    def set_query_timeout(self, seconds: float) -> bool:
        # pyodbc's Connection.timeout (https://github.com/mkleehammer/pyodbc/wiki/Connection#timeout) is the ODBC
        # query timeout, in seconds, for every cursor the connection creates after it is set: the driver cancels a
        # statement that runs longer. SQL Server has no server-side statement timeout to set instead.
        self.connection.timeout = query_timeout_seconds(seconds)
        return True

    def _fetch_session_timezone(self) -> tzinfo:
        # Use SYSDATETIMEOFFSET() instead of CURRENT_TIMEZONE_ID() so the same query works
        # across the whole SQL Server family: SQL Server proper, Microsoft Fabric DW, Azure
        # Synapse Dedicated/Serverless. CURRENT_TIMEZONE_ID is unsupported in Fabric and
        # Synapse Dedicated; SYSDATETIMEOFFSET is universally supported.
        # The connection registers ``handle_datetimeoffset`` as a pyodbc output converter for
        # SQL_TYPE -155, so the returned value is a tz-aware ``datetime`` whose tzinfo is the
        # exact offset reported by the server.
        with self.connection.cursor() as cursor:
            cursor.execute("SELECT SYSDATETIMEOFFSET()")
            row = cursor.fetchone()
        if not row or not isinstance(row[0], datetime) or row[0].tzinfo is None:
            return timezone.utc
        offset = row[0].tzinfo.utcoffset(row[0])
        # Normalize zero offset to ``timezone.utc`` (the singleton) so that adapters
        # routed through ``parse_session_timezone`` and SQL Server agree on the UTC
        # representation — adapters that report ``UTC`` / ``Etc/UTC`` resolve to the
        # same ``timezone.utc`` instance, while a raw ``timezone(timedelta(0))`` would
        # be ``==`` but not ``is`` equivalent.
        if offset == timedelta(0):
            return timezone.utc
        return timezone(offset)

    def _get_autocommit_setting(self) -> bool:
        return False  # No need to set autocommit, as it is set to False by default.
