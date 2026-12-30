from __future__ import annotations

import json
import logging
import uuid
from abc import ABC
from datetime import timezone, tzinfo
from typing import Literal, Optional, Union

from google.api_core.client_info import ClientInfo
from google.auth import default, impersonated_credentials
from google.cloud import bigquery
from google.cloud.bigquery import dbapi
from google.cloud.bigquery.table import Row
from google.oauth2.service_account import Credentials
from pydantic import Field, SecretStr
from soda_core.common.data_source_connection import DataSourceConnection, query_timeout_milliseconds
from soda_core.common.logging_constants import soda_logger
from soda_core.model.data_source.data_source import DataSourceBase
from soda_core.model.data_source.data_source_connection_properties import DataSourceConnectionProperties

logger: logging.Logger = soda_logger


CONTEXT_AUTHENTICATION_DESCRIPTION = "Use context authentication"


class BigQueryConnectionProperties(DataSourceConnectionProperties, ABC):
    project_id: Optional[str] = Field(None, description="BigQuery project ID")
    execution_project: Optional[str] = Field(
        None, description="BigQuery execution/billing project ID. If not set, uses project_id"
    )
    storage_project_id: Optional[str] = Field(None, description="BigQuery storage project ID")
    location: Optional[str] = Field(None, description="BigQuery location")
    client_options: Optional[dict] = Field(None, description="Client options")
    labels: Optional[dict] = Field({}, description="Labels")
    auth_scopes: Optional[list[str]] = Field(
        [
            "https://www.googleapis.com/auth/bigquery",
            "https://www.googleapis.com/auth/cloud-platform",
            "https://www.googleapis.com/auth/drive",
        ],
        description="Authentication scopes",
    )
    impersonation_account: Optional[str] = Field(None, description="Impersonation account")
    delegates: Optional[list[str]] = Field(None, description="Delegates")


class BigQueryJSONStringAuth(BigQueryConnectionProperties):
    """BigQuery authentication using JSON string"""

    use_context_auth: Optional[Literal[False]] = Field(False, description=CONTEXT_AUTHENTICATION_DESCRIPTION)
    account_info_json: SecretStr = Field(..., description="Service account JSON as string", min_length=1)


class BigQueryJSONFileAuth(BigQueryConnectionProperties):
    """BigQuery authentication using JSON file path"""

    use_context_auth: Optional[Literal[False]] = Field(False, description=CONTEXT_AUTHENTICATION_DESCRIPTION)
    account_info_json_path: str = Field(..., description="Path to service account JSON file", min_length=1)


class BigQueryContextAuth(BigQueryConnectionProperties):
    """BigQuery authentication using context.

    If use_context_auth is True, then application default credentials will be used.
    account_info_json is accepted but ignored at credential resolution time; an info log
    is emitted when both are present.
    """

    use_context_auth: Literal[True] = Field(description=CONTEXT_AUTHENTICATION_DESCRIPTION)
    account_info_json: Optional[SecretStr] = Field(
        None,
        description="Ignored when use_context_auth is True; declared so we can detect it being passed and log an info message.",
    )


class BigQueryDataSource(DataSourceBase, ABC):
    type: Literal["bigquery"] = Field("bigquery")

    connection_properties: Union[
        BigQueryJSONStringAuth,
        BigQueryJSONFileAuth,
        BigQueryContextAuth,
    ] = Field(..., alias="connection", description="BigQuery connection configuration")


class BigQueryDataSourceConnection(DataSourceConnection):
    # Set by set_query_timeout. Only then are queries given a job id that _cancel_query can cancel them by: with a
    # job id, the DB-API cursor runs client.query(...).result() instead of the faster client.query_and_wait, so a
    # connection that never asked for a timeout or a cancel keeps the fast path.
    _name_query_jobs: bool = False

    def __init__(self, name: str, connection_properties: DataSourceConnectionProperties):
        super().__init__(name, connection_properties)

    def _load_project_id_and_credentials(self, config: BigQueryConnectionProperties):
        if isinstance(config, BigQueryContextAuth):
            if config.account_info_json and config.account_info_json.get_secret_value():
                logger.info("account_info_json was provided but is ignored because use_context_auth is enabled.")
            logger.info("Using application default credentials.")
            self.credentials, self.project_id = default()
            return

        if isinstance(config, BigQueryJSONFileAuth):
            account_info_dict = json.load(open(config.account_info_json_path))
        elif isinstance(config, BigQueryJSONStringAuth):
            account_info_dict = json.loads(config.account_info_json.get_secret_value())
        self.credentials = Credentials.from_service_account_info(
            account_info_dict,
            scopes=config.auth_scopes,
        )
        self.project_id = account_info_dict.get("project_id")

    def _load_optional_impersonated_credentials(self, config: BigQueryConnectionProperties):
        if config.impersonation_account:
            logger.info("Using impersonation of Service Account.")
            if config.delegates:
                logger.info("Using Service Account delegates.")
                delegates = config.delegates
            else:
                delegates = None
            self.credentials = impersonated_credentials.Credentials(
                source_credentials=self.credentials,
                target_principal=str(config.impersonation_account),
                target_scopes=config.auth_scopes,
                delegates=delegates,
            )

    def _apply_optional_params(self, config: BigQueryConnectionProperties):
        # Users can optionally overwrite in the connection properties
        self.project_id = config.project_id if config.project_id else self.project_id
        # execution_project is the project that will be billed for queries (aka billing project)
        # If not set, defaults to project_id
        if config.execution_project:
            self.execution_project = config.execution_project
        else:
            # Ensure project_id is set before using it as fallback
            if not self.project_id:
                raise ValueError(
                    "Either execution_project or project_id must be set. "
                    "When using context authentication, ensure your default credentials include a project ID."
                )
            self.execution_project = self.project_id
        self.location = config.location
        self.client_options = config.client_options

        # Diagnostics-warehouse writes are qualified with the storage project (see
        # BigQueryDataSourceExtension.build_dwh_prefixes); it defaults to the compute project
        # when not configured. Reads target the project carried by the contract's DQN. Table
        # metadata lookups read the project in scope, or the storage project when the scope
        # names none, as in unscoped discovery (see BigQueryMetadataTablesQuery.execute).
        self.storage_project_id = config.storage_project_id if config.storage_project_id else self.project_id

        self.labels = config.labels

    def _create_connection(
        self,
        config: BigQueryConnectionProperties,
    ):
        self._load_project_id_and_credentials(config)
        self._load_optional_impersonated_credentials(config)
        self._apply_optional_params(config)

        client_info = ClientInfo(
            user_agent="soda-core",
        )
        default_query_job_config = bigquery.QueryJobConfig(labels=self.labels)
        self.client = bigquery.Client(
            project=self.execution_project,
            credentials=self.credentials,
            default_query_job_config=default_query_job_config,
            client_info=client_info,
            location=config.location,
            client_options=self.client_options,
        )

        return dbapi.Connection(self.client)

    def _format_rows(self, rows: list[Row]) -> list[tuple]:
        return [self._format_row(row) for row in rows]

    def _format_row(self, row: Row) -> tuple:
        return tuple(row.values())

    def set_query_timeout(self, seconds: float) -> bool:
        # https://cloud.google.com/python/docs/reference/bigquery/latest/google.cloud.bigquery.job.QueryJobConfig#google_cloud_bigquery_job_QueryJobConfig_job_timeout_ms:
        # BigQuery cancels a job that runs longer. Set on the client's default job config, which every query of the
        # DB-API connection is merged with.
        job_config = self.client.default_query_job_config
        if not hasattr(job_config, "job_timeout_ms"):
            # no default job config, or a google-cloud-bigquery from before it had job_timeout_ms
            return False
        job_config.job_timeout_ms = query_timeout_milliseconds(seconds)
        self._name_query_jobs = True
        return True

    def _cursor_execute(self, cursor, sql: str) -> None:
        # The DB-API cursor neither cancels nor exposes its job while it runs; naming the job lets
        # _cancel_query cancel it by id. Kept on the cursor, so a cancel never reaches another cursor's job.
        # Only on a connection that called set_query_timeout: see _name_query_jobs. Without a job id,
        # _cancel_query cannot cancel and returns False.
        if not self._name_query_jobs:
            cursor.execute(sql)
            return
        job_id = f"soda_{uuid.uuid4().hex}"
        cursor._soda_job_id = job_id
        cursor.execute(sql, job_id=job_id)

    def _cancel_query(self, cursor, sql: str) -> bool:
        job_id = getattr(cursor, "_soda_job_id", None)
        if job_id is None:
            return False
        self.client.cancel_job(job_id, location=self.location)
        return True

    def _fetch_session_timezone(self) -> tzinfo:
        # BigQuery always operates in UTC; there is no per-session TZ knob.
        return timezone.utc
