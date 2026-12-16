from __future__ import annotations

import logging
from datetime import timezone, tzinfo
from decimal import Decimal
from typing import ClassVar, Literal, Optional, Tuple, Union

import requests
import trino
from pydantic import BaseModel, Field, IPvAnyAddress, SecretStr
from soda_core.common.data_source_connection import DataSourceConnection, parse_session_timezone, query_timeout_seconds
from soda_core.common.logging_constants import soda_logger
from soda_core.model.data_source.data_source import DataSourceBase
from soda_core.model.data_source.data_source_connection_properties import DataSourceConnectionProperties

logger: logging.Logger = soda_logger


class TrinoConnectionProperties(DataSourceConnectionProperties):
    # v3 hashed the schema after the catalog. v4 has no schema here, so these hashes don't join v3's.
    fingerprint_fields: ClassVar[Tuple[str, ...]] = ("host", "port", "catalog")

    host: Union[str, IPvAnyAddress] = Field(..., description="Database host (hostname or IP address)")
    catalog: str = Field(..., description="Database catalog")
    port: int = Field(443, description="Database port (1-65535)", ge=1, le=65535)
    http_scheme: Literal["https", "http"] = Field("https", description="HTTP scheme")
    http_headers: Optional[dict[str, str]] = Field(None, description="HTTP headers")
    # v3 default source was 'trino-python-client', in v4 we changed to 'soda-core'
    # this is a label that goes in Trino logs
    source: str = Field("soda-core", description="Trino-internal label for this connection")
    client_tags: Optional[list[str]] = Field(None, description="Trino-internal tags as list of strings.")
    verify: Optional[bool] = Field(True, description="Verify SSL certificate")


class TrinoUserPasswordConnectionProperties(TrinoConnectionProperties):
    # Default if auth_type not specified
    auth_type: Optional[Literal["BasicAuthentication"]] = Field(
        "BasicAuthentication", description="Authentication type"
    )
    user: str = Field(..., description="Database username")
    password: SecretStr = Field(..., description="Database password")


class TrinoJWTConnectionProperties(TrinoConnectionProperties):
    auth_type: Literal["JWTAuthentication"] = Field(description="Authentication type")
    access_token: SecretStr = Field(..., description="JWT access token")
    user: Optional[str] = Field(None, description="Database username")


class TrinoOauthPayload(BaseModel):
    token_url: str = Field(..., description="Token URL")
    client_id: str = Field(..., description="Client ID")
    client_secret: SecretStr = Field(..., description="Client secret")
    scope: Optional[str] = Field(None, description="Scope")
    grant_type: Optional[str] = Field("client_credentials", description="Grant type")


class TrinoOauthConnectionProperties(TrinoConnectionProperties):
    auth_type: Literal["OAuth2ClientCredentialsAuthentication"] = Field(description="Authentication type")
    oauth: TrinoOauthPayload = Field(..., description="OAuth configuration")
    user: Optional[str] = Field(None, description="Database username")


class TrinoNoAuthenticationConnectionProperties(TrinoConnectionProperties):
    auth_type: Literal["NoAuthentication"] = Field(description="Authentication type")


class TrinoDataSource(DataSourceBase):
    type: Literal["trino"] = Field("trino")

    connection_properties: Union[
        TrinoUserPasswordConnectionProperties,
        TrinoJWTConnectionProperties,
        TrinoOauthConnectionProperties,
        TrinoNoAuthenticationConnectionProperties,
    ] = Field(..., alias="connection", description="Trino connection configuration")


class TrinoDataSourceConnection(DataSourceConnection):
    def __init__(self, name: str, connection_properties: DataSourceConnectionProperties):
        super().__init__(name, connection_properties)

    def _cursor_execute_update_and_commit(self, cursor, sql) -> int:
        cursor.execute(sql)
        # Drain all remaining results so the Trino query fully transitions to FINISHED.
        # The trino-python-client's cursor.close() calls cancel(), which sends a DELETE
        # to next_uri if the query hasn't been fully consumed. For DDL like CTAS, this
        # cancel during the FINISHING state can prevent metadata updates, causing
        # subsequent queries to fail with TABLE_NOT_FOUND.
        cursor.fetchall()
        # Read rowcount after fetchall — Trino populates it lazily after the query finishes.
        try:
            rowcount = cursor.rowcount
            rowcount = rowcount if isinstance(rowcount, int) and rowcount >= 0 else 0
        except Exception:
            rowcount = 0
        self.commit()
        return rowcount

    def _format_rows(self, rows: list[tuple]) -> list[tuple]:
        return [self._format_row(row) for row in rows]

    def _format_row(self, row: tuple) -> tuple:
        return tuple(float(v) if isinstance(v, Decimal) else v for v in row)

    def set_query_timeout(self, seconds: float) -> bool:
        # https://trino.io/docs/current/admin/properties-query-management.html#query-max-execution-time; the
        # client keeps the session property from the response and sends it with every later query
        self.execute_update(f"SET SESSION query_max_execution_time = '{query_timeout_seconds(seconds)}s'")
        return True

    def _fetch_session_timezone(self) -> tzinfo:
        with self.connection.cursor() as cursor:
            cursor.execute("SELECT current_timezone()")
            row = cursor.fetchone()
        if not row:
            return timezone.utc
        return parse_session_timezone(row[0])

    def _create_connection(
        self,
        config: TrinoConnectionProperties,
    ):
        if isinstance(config, TrinoUserPasswordConnectionProperties):
            self.auth = trino.auth.BasicAuthentication(config.user, config.password.get_secret_value())
        elif isinstance(config, TrinoJWTConnectionProperties):
            self.auth = trino.auth.JWTAuthentication(token=config.access_token.get_secret_value())
        elif isinstance(config, TrinoOauthConnectionProperties):
            # Use OAuth to get a JWT access token
            # Note, this is a JWTAuthentication flow, not to be confused with OAuth2Authentication which launches a web browser
            token = self._exchange_oauth_for_access_token(config.oauth)
            self.auth = trino.auth.JWTAuthentication(token=token)
        elif isinstance(config, TrinoNoAuthenticationConnectionProperties):
            self.auth = None
        else:
            raise ValueError(f"Unrecognized Trino authentication type: {config.auth_type}")

        connect_kwargs = {
            "host": str(config.host),
            "port": config.port,
            "catalog": config.catalog,
            "http_scheme": config.http_scheme,
            "auth": self.auth,
            "http_headers": config.http_headers,
            "source": config.source,
            "client_tags": config.client_tags,
            "verify": config.verify,
        }

        if getattr(config, "user", None):
            connect_kwargs["user"] = config.user
        return trino.dbapi.connect(**connect_kwargs)

    def _exchange_oauth_for_access_token(self, oauth: TrinoOauthPayload) -> str:
        if not oauth:
            raise ValueError("OAuth configuration is required for OAuth2ClientCredentialsAuthentication")

        token_url = oauth.token_url
        client_id = oauth.client_id
        client_secret = oauth.client_secret.get_secret_value()
        scope = oauth.scope
        grant_type = oauth.grant_type

        payload = {"client_id": client_id, "client_secret": client_secret, "grant_type": grant_type}
        if scope:
            payload["scope"] = scope
        response = requests.post(token_url, data=payload)
        if response.status_code != 200:
            raise ValueError(f"OAuth request failed: {response.status_code} {response.text}")

        response_json = response.json()
        expires_in = response_json.get("expires_in", 0)
        scope = response_json.get("scope", "")
        access_token = response_json.get("access_token")
        if access_token:
            logger.info(f"Obtained OAuth access token, expires in '{expires_in}' seconds, granted scopes: '{scope}'")
            return access_token
        else:
            raise ValueError(f"OAuth request did not return an access token: {response.status_code} {response.text}")
