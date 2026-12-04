from __future__ import annotations

import contextlib
import logging
import uuid
from abc import ABC
from datetime import timezone, tzinfo
from pathlib import Path
from typing import Callable, ClassVar, Dict, Literal, Optional, Union

import psycopg
from pydantic import ConfigDict, Field, IPvAnyAddress, SecretStr, field_validator
from soda_core.common.azure_workload_identity import VALID_TENANT_ID_CHARACTERS
from soda_core.common.data_source_connection import (
    DataSourceConnection,
    memory_optimized_driver_settings,
    parse_session_timezone,
    query_timeout_milliseconds,
)
from soda_core.common.data_source_results import QueryResult
from soda_core.common.exceptions import DataSourceConnectionException
from soda_core.common.logging_constants import soda_logger
from soda_core.common.value_size import estimate_value_size
from soda_core.model.data_source.data_source import DataSourceBase
from soda_core.model.data_source.data_source_connection_properties import DataSourceConnectionProperties
from soda_postgres.common.data_sources.postgres_workload_identity import (
    AUTHENTICATION_WORKLOAD_IDENTITY,
    AZURE_POSTGRES_TOKEN_SCOPES,
    TLS_SSLMODES,
    acquire_token,
    postgres_rejection,
    redact,
)

logger: logging.Logger = soda_logger

# Client-side buffer budget for the streaming (named-cursor) fetch path.
# Batch size adapts to the widest row seen so far: rows at or above the
# budget fetch one at a time; thin rows amortise FETCH round-trips up to
# the row cap instead of paying one round-trip per row.
STREAM_FETCH_BUDGET_BYTES: int = 8 * 1024 * 1024
STREAM_FETCH_MAX_BATCH_ROWS: int = 1000
# Batches may grow at most 4x per fetch. Without the ramp, one thin probe
# row (NULL-heavy, no ORDER BY correlation) jumps the batch straight to the
# row cap before any fat row has been seen — 1000 x 0.5 MB rows is a 500 MB
# fetchmany. With it, overshoot is bounded by ~4x the previous batch.
STREAM_FETCH_GROWTH_FACTOR: int = 4


def _estimate_row_bytes(row: tuple) -> int:
    # estimate_value_size recurses into container values (psycopg3 returns
    # jsonb as parsed dicts/lists) — shallow getsizeof counted a 10 MB json
    # document as ~hundreds of bytes, pinning the batch at the row cap.
    return sum(estimate_value_size(value) for value in row)


class PostgresConnectionProperties(DataSourceConnectionProperties, ABC):
    field_mapping: ClassVar[Dict[str, str]] = {
        "database": "dbname",
        # libpq calls it connect_timeout and refuses any other spelling.
        "connection_timeout": "connect_timeout",
    }


class PostgresConnectionString(PostgresConnectionProperties):
    connection_string: str = Field(..., description="Complete connection string (alternative to individual parameters)")


class PostgresConnectionPropertiesBase(PostgresConnectionProperties, ABC):
    host: Union[str, IPvAnyAddress] = Field(..., description="Database host (hostname or IP address)")
    port: int = Field(5432, description="Database port (1-65535)", ge=1, le=65535)
    database: str = Field(..., description="Database name", min_length=1, max_length=63)
    user: str = Field(..., description="Database user (1-63 characters)", min_length=1, max_length=63)

    # SSL configuration
    sslmode: Literal["disable", "allow", "prefer", "require", "verify-ca", "verify-full"] = Field(
        "prefer", description="SSL mode for the connection"
    )
    sslcert: Optional[str] = Field(None, description="Path to SSL client certificate")
    sslkey: Optional[str] = Field(None, description="Path to SSL client key")
    sslrootcert: Optional[str] = Field(None, description="Path to SSL root certificate")

    # Connection options
    connection_timeout: Optional[int] = Field(None, description="Connection timeout in seconds")


class PostgresConnectionPassword(PostgresConnectionPropertiesBase):
    password: SecretStr = Field(..., description="Database password")


class PostgresConnectionPasswordFile(PostgresConnectionPropertiesBase):
    password_file: Path = Field(..., description="Path to file containing database password")


class PostgresWorkloadIdentityAuthentication(PostgresConnectionPropertiesBase):
    """Entra workload identity federation for Azure Database for PostgreSQL: the pod's projected service-account
    token is exchanged for an access token of a user-assigned managed identity, which is sent as the password of
    the login. No credential is stored."""

    # Rejects leftover credential keys (password, password_file, client_secret, ...) instead of keeping them as
    # extras that would be passed to libpq. This also rejects the libpq pass-through keys that the password
    # variants accept as extras (connect_timeout, options, application_name, ...): only declared properties are
    # supported here, so the connect timeout is set with connection_timeout. prepare_threshold, a psycopg.connect
    # keyword that the password variants also take as an extra, is declared below.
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
    scope: Optional[str] = Field(
        None,
        description="Token scope; leave out for the Azure public cloud, set only for a sovereign cloud",
    )
    # The access token is sent at login, so it must never travel over an unencrypted connection.
    sslmode: Literal["require", "verify-ca", "verify-full"] = Field(
        "require", description="SSL mode for the connection; at least require with workload identity"
    )
    # A psycopg.connect keyword, not a libpq one. psycopg keeps the value as it is given and compares it with a
    # count on the first query, so a number written as a string (a resolved ${env.X}) is converted here and
    # anything else is rejected, rather than failing with a TypeError in the middle of a scan.
    prepare_threshold: Optional[int] = Field(
        None,
        description=(
            "Number of times a query is executed before psycopg prepares it on the server; leave out for the "
            "psycopg default (5). Set it to a number no query reaches, such as 2147483647, to never prepare, "
            "which a pooler in transaction mode (PgBouncer, also the one built into Azure Database for "
            "PostgreSQL) needs"
        ),
        ge=0,
    )

    # Consumed to request the token, never passed to psycopg.
    _soda_only_fields: ClassVar[tuple] = ("authentication", "client_id", "tenant_id", "scope")

    @field_validator("sslmode", mode="before")
    @classmethod
    def _sslmode_uses_tls(cls, sslmode):
        if sslmode not in TLS_SSLMODES:
            raise ValueError(
                f"sslmode '{sslmode}' is not allowed with workload identity authentication: the Entra access token "
                f"is sent at login and needs TLS. Use one of {', '.join(TLS_SSLMODES)}, or leave sslmode out for "
                f"require."
            )
        return sslmode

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
        # Runs only when tenant_id is present, so leaving it out still falls back to AZURE_TENANT_ID. A null (an
        # unset ${env.X}) or blank value is rejected rather than quietly falling back to it.
        if tenant_id is None or not tenant_id.strip():
            raise ValueError(
                "tenant_id on the connection is empty. Set it to the Entra tenant ID of the managed identity, or "
                "leave tenant_id out to use AZURE_TENANT_ID from the pod environment."
            )
        tenant_id = tenant_id.strip()
        # azure.identity puts the tenant ID into the token URL unchecked, so this is the only check on the value.
        # Not echoed, as a secret may have been pasted here.
        if any(c not in VALID_TENANT_ID_CHARACTERS for c in tenant_id):
            raise ValueError(
                "tenant_id on the connection is not a valid Entra tenant ID: use the tenant's GUID or its domain "
                "name (such as contoso.onmicrosoft.com), which contain only letters, digits, '-' and '.'."
            )
        return tenant_id

    @field_validator("scope")
    @classmethod
    def _scope_is_azure_postgres(cls, scope: Optional[str]) -> Optional[str]:
        # Left out means the Azure public cloud.
        if scope is not None and scope not in AZURE_POSTGRES_TOKEN_SCOPES:
            raise ValueError(
                f"Scope '{scope}' is not supported with workload identity authentication: the token is only "
                f"requested for Azure Database for PostgreSQL. Leave scope out for the Azure public cloud, or use "
                f"one of {', '.join(AZURE_POSTGRES_TOKEN_SCOPES)}."
            )
        return scope

    def to_connection_kwargs(self) -> dict:
        connection_kwargs = super().to_connection_kwargs()
        for field_name in self._soda_only_fields:
            connection_kwargs.pop(field_name, None)
        return connection_kwargs


class PostgresDataSource(DataSourceBase, ABC):
    # Keeps resolved secrets out of validation errors: a leftover password on the workloadidentity variant fails
    # with extra_forbidden, whose message would otherwise carry the value.
    model_config = ConfigDict(hide_input_in_errors=True)

    type: Literal["postgres"] = Field("postgres")
    connection_properties: PostgresConnectionProperties = Field(
        ..., alias="connection", description="Data source connection details"
    )

    @field_validator("connection_properties", mode="before")
    def infer_connection_type(cls, value):
        if "authentication" in value:
            if value["authentication"] == AUTHENTICATION_WORKLOAD_IDENTITY:
                return PostgresWorkloadIdentityAuthentication(**value)
            raise ValueError(
                f"Unsupported authentication on a postgres connection. The supported value is "
                f"'{AUTHENTICATION_WORKLOAD_IDENTITY}'; leave authentication out to log in with password or "
                f"password_file."
            )
        if "password" in value:
            return PostgresConnectionPassword(**value)
        elif "password_file" in value:
            return PostgresConnectionPasswordFile(**value)
        raise ValueError("Unknown connection structure")


class PostgresDataSourceConnection(DataSourceConnection):
    def __init__(self, name: str, connection_properties: DataSourceConnectionProperties):
        super().__init__(name, connection_properties)

    def _create_connection(
        self,
        config: PostgresConnectionProperties,
    ):
        if isinstance(config, PostgresConnectionPasswordFile):
            with open(config.password_file, "r") as f:
                config_dict = config.model_dump(exclude="password_file")
                config_dict["password"] = f.read().strip()
                config = PostgresConnectionPassword(**config_dict)
        if isinstance(config, PostgresWorkloadIdentityAuthentication):
            return self._create_workload_identity_connection(config)
        connection_kwargs = config.to_connection_kwargs()
        connection = psycopg.connect(**connection_kwargs)
        return connection

    @staticmethod
    def _create_workload_identity_connection(config: PostgresWorkloadIdentityAuthentication):
        # Called for every new connection, so each one logs in with a token that is valid for at least five more
        # minutes; the same token is reused until then. Postgres checks the token only at login, so an open
        # session keeps working after the token expires.
        token, identity = acquire_token(config)
        connection_kwargs = config.to_connection_kwargs()
        connection_kwargs["password"] = token
        try:
            return psycopg.connect(**connection_kwargs)
        except psycopg.Error as e:
            # libpq does not echo the password, but the token is kept out of the message and the traceback
            # (from None) in case a driver or proxy ever does.
            error_message = redact(str(e), token)
            rejection = postgres_rejection(error_message, config, identity)
            if rejection is not None:
                raise rejection from None
            raise DataSourceConnectionException(f"Could not connect with workload identity: {error_message}") from None

    def set_query_timeout(self, seconds: float) -> bool:
        # https://www.postgresql.org/docs/current/runtime-config-client.html#GUC-STATEMENT-TIMEOUT; an integer
        # without a unit is milliseconds. execute_update commits, so a later rollback does not undo the SET.
        # The SET stays on the server session until it ends. Behind a pooler in transaction mode (PgBouncer
        # pool_mode=transaction) that session is shared: the timeout leaks to other clients handed the same server
        # connection, and our own later transactions may run on another one without it. There, use session pooling
        # or a role-level statement_timeout (ALTER ROLE ... SET statement_timeout) instead.
        self.execute_update(f"SET statement_timeout = {query_timeout_milliseconds(seconds)}")
        return True

    def _fetch_session_timezone(self) -> tzinfo:
        with self.connection.cursor() as cursor:
            cursor.execute("SHOW timezone")
            row = cursor.fetchone()
        if not row:
            return timezone.utc
        return parse_session_timezone(row[0])

    def execute_query(self, sql: str, log_query: bool = True) -> QueryResult:
        try:
            return super().execute_query(sql, log_query=log_query)
        except psycopg.errors.Error as e:  # Catch the error and roll back the transaction
            logger.warning(f"SQL query failed: \n{sql}\n{e}")
            logger.debug("Rolling back transaction")
            self.rollback()
            raise e

    def execute_update(self, sql: str, log_query: bool = True) -> int:
        try:
            return super().execute_update(sql, log_query=log_query)
        except psycopg.errors.Error as e:  # Catch the error and roll back the transaction
            logger.warning(f"SQL update failed: \n{sql}\n{e}")
            logger.debug("Rolling back transaction")
            self.rollback()
            raise e

    def execute_query_one_by_one(
        self,
        sql: str,
        row_callback: Callable[[tuple, tuple[tuple]], None],
        log_query: bool = True,
        row_limit: Optional[int] = None,
    ) -> tuple[tuple]:
        # Pre-memory-work behavior, restored: the buffered base
        # implementation with postgres's rollback-on-error wrapper. Callers
        # that stream large result sets use
        # execute_query_one_by_one_prefer_streaming instead.
        try:
            return super().execute_query_one_by_one(sql, row_callback, log_query=log_query, row_limit=row_limit)
        except psycopg.errors.Error as e:  # Catch the error and roll back the transaction
            logger.warning(f"SQL query one-by-one failed: \n{sql}\n{e}")
            logger.debug("Rolling back transaction")
            self.rollback()
            raise e

    def supports_streaming_fetch(self) -> bool:
        # Postgres has a real bounded-memory streaming fetch (server-side cursor),
        # so it advertises the capability and implements _execute_query_one_by_one_streaming.
        return True

    def _execute_query_one_by_one_streaming(
        self,
        sql: str,
        row_callback: Callable[[tuple, tuple[tuple]], None],
        log_query: bool = True,
        row_limit: Optional[int] = None,
    ) -> tuple[tuple]:
        """Postgres override: server-side (named) cursor that streams rows
        in byte-budgeted batches instead of buffering the whole result.

        Invoked only when the general MEMORY_OPTIMIZED_DRIVER_ENABLED toggle is
        on (the base ``execute_query_one_by_one_prefer_streaming`` gates and
        dispatches here). Disabled by default.

        The base ``DataSourceConnection.execute_query_one_by_one`` uses
        ``self.connection.cursor()`` without a name. For psycopg3 that's a
        client-side cursor: ``execute(sql)`` materialises the ENTIRE result
        set in libpq's C-side buffer before the first ``fetchone()`` returns.
        On large result sets this drove peak RSS to ~5× the source bytes
        and OOM-killed K8s pods (see memory_management/MEMORY_ANALYSIS.md).

        Strategy: open a named (server-side) cursor and fetch in adaptive
        batches. The first fetch is a single probe row; after that the
        batch size is ``STREAM_FETCH_BUDGET_BYTES`` divided by the widest
        row observed so far, clamped to [1, STREAM_FETCH_MAX_BATCH_ROWS].
        Fat rows (>= budget) therefore stream one at a time, while thin
        rows amortise FETCH round-trips. Memory footprint is bounded by
        roughly one batch (~the budget) plus the single largest row,
        regardless of result-set size.

        Caveats:
          * Server-side cursors require an open transaction. If the
            connection is in autocommit mode, fall back to the base impl
            (the buffered behaviour). Default psycopg3 connections aren't
            autocommit, so this is normally fine.
          * Server-side cursors hold a snapshot on the backend — long
            transactions can interact with vacuum / replication slots.
            For Soda's typical scan duration (seconds) this is irrelevant.
          * ``withhold=True`` keeps the cursor alive past intermediate
            ``connection.commit()`` calls — needed because the
            failed-rows DWH pump path commits at the end of every
            ``_optimized_insert`` batch on the SAME connection. Without
            this, a flush triggered mid-iteration kills the source cursor
            and the next ``fetchone()`` raises ``cursor "soda_stream_…"
            does not exist``. Postgres materialises the cursor's
            remaining unfetched rows server-side at commit time; the
            client-side memory footprint stays bounded.
          * KNOWN LIMITATION: this cursor is only safe from a writer
            ROLLBACK once it has been "held" — postgres materialises a
            ``withhold=True`` cursor at the first ``commit()`` on its
            connection. Before that first commit, a rollback on the same
            connection destroys the not-yet-held cursor (``InvalidCursorName``
            on the next fetch). The between-source DWH pump shares this
            connection with its bulk-insert writer (postgres uses the base
            ``get_connection_for_dwh``, which returns the same connection —
            only SqlServer overrides it to a separate one). In practice the
            window is narrow: the FIRST ``_optimized_insert`` flush commits
            (line ``connection.commit()``) and holds the cursor, so every
            later flush's failure/rollback is safe. The only exposed case is
            a COPY that fails at *setup* on the very first flush — before any
            commit — after which ``do_bulk_insert`` rolls back to retry via
            AST and trips this cursor. That surfaces as a FAILED diagnostics
            stage (the pump caller records the error), never silent row loss
            or a dangling stage. reuse_data_source forces in-source SQL
            transfer (no Python stream at all), so it is unaffected.
        """
        if getattr(self.connection, "autocommit", False):
            # Server-side cursors can't be created in autocommit mode — fall
            # back to the buffered base implementation rather than fail.
            # self.execute_query_one_by_one is the restored postgres wrapper,
            # so the rollback-on-error semantics are preserved.
            logger.debug(
                "_execute_query_one_by_one_streaming: connection is in autocommit mode, "
                "falling back to buffered client-side cursor"
            )
            return self.execute_query_one_by_one(sql, row_callback, log_query=log_query, row_limit=row_limit)

        # Streaming actually engages from here on — log it once per process. Logged
        # here (not in the router) so the "driver active" line reflects the path
        # really taken: the autocommit fallback above keeps the line from firing
        # when we silently downgrade to the buffered fetch.
        memory_optimized_driver_settings.log_active_once(type(self).__name__)

        cursor_name = f"soda_stream_{uuid.uuid4().hex[:12]}"
        if log_query:
            logger.debug(
                f"SQL query one-by-one (server-side cursor {cursor_name}, "
                f"byte-budgeted fetchmany — minimise memory):\n{sql}"
            )

        try:
            with self.connection.cursor(name=cursor_name, withhold=True) as cursor, contextlib.ExitStack() as stack:
                # tracked until the stream ends, so cancel_running_query reaches it
                stack.callback(self._end_running_query, cursor)
                self._start_running_query(cursor, sql)
                description: tuple[tuple] = cursor.description
                rows_processed: int = 0
                batch_size: int = 1  # single probe row first, to size subsequent batches
                max_row_bytes: int = 1
                while True:
                    if row_limit is not None and rows_processed >= row_limit:
                        break
                    fetch_count: int = batch_size
                    if row_limit is not None:
                        fetch_count = min(fetch_count, row_limit - rows_processed)
                    rows = cursor.fetchmany(fetch_count)
                    if not rows:
                        break
                    for row in rows:
                        row_callback(row, description)
                        rows_processed += 1
                    # Size against the widest row seen so far (monotonic), so a
                    # late fat row permanently shrinks the batch back down.
                    # Growth is ramped: shrinking applies immediately, but the
                    # batch may only grow STREAM_FETCH_GROWTH_FACTOR x per
                    # fetch (thin-probe overshoot bound).
                    max_row_bytes = max(max_row_bytes, max(_estimate_row_bytes(row) for row in rows))
                    batch_size = max(
                        1,
                        min(
                            STREAM_FETCH_MAX_BATCH_ROWS,
                            STREAM_FETCH_BUDGET_BYTES // max_row_bytes,
                            batch_size * STREAM_FETCH_GROWTH_FACTOR,
                        ),
                    )
            return description
        except psycopg.errors.Error as e:
            # The error may come from the stream itself OR from a row_callback
            # that hit the database (the DWH pump writes from inside the
            # callback) — don't blame the SELECT. And honor log_query=False:
            # callers suppress it because the query can embed MB-scale VALUES.
            sql_blurb = f"\n{sql}" if log_query else " (query suppressed, log_query=False)"
            logger.warning(f"Streaming query (or its row callback) failed:{sql_blurb}\n{e}")
            logger.debug("Rolling back transaction")
            self.rollback()
            # Best-effort CLOSE of the named cursor. When the failure left
            # the transaction in error state, psycopg's ServerCursor.close()
            # (in the `with` exit above) skips issuing CLOSE — and a held
            # (post-commit) portal survives the rollback, materialized
            # server-side until the connection closes, which for DWH
            # connections is the whole scan. After the rollback the
            # transaction is clean, so an explicit CLOSE works; if the
            # portal is already gone (never held), it errors harmlessly.
            try:
                with self.connection.cursor() as close_cursor:
                    close_cursor.execute(f'CLOSE "{cursor_name}"')
                self.connection.commit()
            except psycopg.errors.Error as close_error:
                logger.debug(f"Best-effort CLOSE of held cursor {cursor_name} failed (harmless): {close_error}")
                try:
                    self.rollback()
                except psycopg.errors.Error:
                    pass
            raise e
