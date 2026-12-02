from __future__ import annotations

import base64
import copy
import json
import logging
import math
import os
import random
import re
import ssl
import traceback
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Decimal
from enum import Enum
from functools import lru_cache
from logging import LogRecord
from time import monotonic, sleep
from typing import Any, Dict, Optional, TypeVar, Union

import requests
import urllib3
from pydantic import BaseModel, ValidationError
from requests import Response
from soda_core.common.dataset_identifier import DatasetIdentifier
from soda_core.common.datetime_conversions import convert_datetime_to_str, convert_str_to_datetime
from soda_core.common.env_config_helper import EnvConfigHelper
from soda_core.common.exceptions import (
    ContractNotFoundException,
    DatasetNotFoundException,
    DatasetQueryException,
    DataSourceNotFoundException,
    FailedContractSkeletonGenerationException,
    InvalidSodaCloudConfigurationException,
    SodaCloudAuthenticationFailedException,
    SodaCloudException,
    SodaCloudRequestException,
)
from soda_core.common.logging_constants import Emoticons, ExtraKeys, soda_logger
from soda_core.common.logs import Location, Logs
from soda_core.common.metadata_types import SqlDataType
from soda_core.common.soda_cloud_dto import (
    CheckAttribute,
    CheckAttributes,
    DatasetConfigurationDTO,
    DatasetConfigurationsDTO,
    RequestDatasetsConfigurationDatasetDTO,
    RequestDatasetsConfigurationDTO,
    SodaCoreInsertScanResultsDTO,
)
from soda_core.common.user_agent import user_agent
from soda_core.common.utils import to_camel_case
from soda_core.common.yaml import SodaCloudYamlSource, YamlObject
from soda_core.contracts.contract_publication import ContractPublicationResult
from soda_core.contracts.contract_verification import (
    CheckCollectionStatus,
    CheckOutcome,
    CheckResult,
    Contract,
    ContractVerificationResult,
    PostProcessingStageState,
    SodaException,
    Threshold,
    YamlFileContentInfo,
)
from soda_core.contracts.impl.check_selector import CheckSelector
from soda_core.contracts.impl.contract_yaml import ContractYaml

logger: logging.Logger = soda_logger

# The ``version`` field on every scan start and results upload. Soda Cloud routes uploads by it, and
# everything this codebase sends is v4.
PAYLOAD_VERSION = "4"


class RemoteScanStatus(Enum):
    QUEUING = ("queuing", False)
    EXECUTING = ("executing", False)
    CANCELATION_REQUESTED = ("cancelationRequested", False)
    TIME_OUT_REQUESTED = ("timeOutRequested", False)
    CANCELED = ("canceled", True)
    TIMED_OUT = ("timedOut", True)
    FAILED = ("failed", True)
    COMPLETED_WITH_ERRORS = ("completedWithErrors", True)
    COMPLETED_WITH_FAILURES = ("completedWithFailures", True)
    COMPLETED_WITH_WARNINGS = ("completedWithWarnings", True)
    COMPLETED = ("completed", True)

    def __init__(self, value: str, is_final_state: bool):
        self.value_ = value
        self.is_final_state = is_final_state

    @classmethod
    def from_value(cls, value: str) -> RemoteScanStatus:
        for status in cls:
            if status.value_ == value:
                return status
        raise ValueError(f"Unknown RemoteScanStatus value: {value}")


# Seconds between two status polls when Soda Cloud does not suggest a next poll time.
_DEFAULT_POLL_INTERVAL_SECONDS: float = 5


class MigrationStatus(Enum):
    CREATED = "created"
    GENERATING_CONTRACTS = "generatingContracts"
    COMPLETED_CONTRACT_GENERATION = "completedContractGeneration"
    SUBMITTED_MIGRATION = "submittedMigration"
    MIGRATING = "migrating"
    COMPLETED_MIGRATION = "completedMigration"
    GENERATION_FAILED = "generationFailed"
    MIGRATION_FAILED = "migrationFailed"
    CANCELED = "canceled"

    @classmethod
    def from_value(cls, value: str) -> MigrationStatus:
        for status in cls:
            if status.value == value:
                return status
        raise ValueError(f"Unknown MigrationStatus value: {value}")

    @property
    def is_generate_final_state(self) -> bool:
        return self in {
            MigrationStatus.COMPLETED_CONTRACT_GENERATION,
            MigrationStatus.CANCELED,
            MigrationStatus.GENERATION_FAILED,
        }

    @property
    def is_generate_successful_state(self) -> bool:
        return self in {MigrationStatus.COMPLETED_CONTRACT_GENERATION}

    @property
    def is_publish_final_state(self) -> bool:
        return self in {MigrationStatus.COMPLETED_MIGRATION, MigrationStatus.CANCELED, MigrationStatus.MIGRATION_FAILED}

    @property
    def is_publish_successful_state(self) -> bool:
        return self in {MigrationStatus.COMPLETED_MIGRATION}


class DatasetMigrationStatus(Enum):
    CREATED = "created"
    GENERATING_CONTRACT = "generatingContract"
    COMPLETED_CONTRACT_GENERATION = "completedContractGeneration"
    SUBMITTED_MIGRATION = "submittedMigration"
    MIGRATING = "migrating"
    GENERATION_FAILED = "generationFailed"
    MIGRATION_FAILED = "migrationFailed"
    COMPLETED_MIGRATION = "completedMigration"
    CANCELED = "canceled"
    ALREADY_MIGRATING = "alreadyMigrating"
    ALREADY_MIGRATED = "alreadyMigrated"

    @property
    def is_generate_final_state(self) -> bool:
        return self in {
            DatasetMigrationStatus.COMPLETED_CONTRACT_GENERATION,
            DatasetMigrationStatus.CANCELED,
            DatasetMigrationStatus.GENERATION_FAILED,
        }

    @property
    def is_generate_successful_state(self) -> bool:
        return self in {DatasetMigrationStatus.COMPLETED_CONTRACT_GENERATION}

    @property
    def is_publish_final_state(self) -> bool:
        return self in {
            DatasetMigrationStatus.COMPLETED_MIGRATION,
            MigrationStatus.CANCELED,
            MigrationStatus.MIGRATION_FAILED,
        }

    @property
    def is_publish_successful_state(self) -> bool:
        return self in {
            DatasetMigrationStatus.COMPLETED_MIGRATION,
        }

    @property
    def is_publish_warning_state(self) -> bool:
        return self in {
            DatasetMigrationStatus.ALREADY_MIGRATED,
            DatasetMigrationStatus.ALREADY_MIGRATING,
        }


class ContractSkeletonGenerationState(Enum):
    PENDING = "pending"
    FAILED = "failed"
    COMPLETED = "completed"

    @classmethod
    def from_value(cls, value: str) -> ContractSkeletonGenerationState:
        for status in cls:
            if status.value == value:
                return status
        raise ValueError(f"Unknown ContractSkeletonGenerationState value: {value}")


class ContractType(Enum):
    DEFAULT = "default"
    TEST = "test"
    DRAFT = "draft"


class VerificationIngestionMode(Enum):
    FULL = "full"
    PARTIAL = "partial"


# Soda Cloud rejects historic-data queries with more than 500 identities per
# request; get_historic_measurements/get_historic_check_results batch and merge.
HISTORIC_IDENTITIES_MAX_BATCH_SIZE: int = 500


# Backpressure: Soda Cloud only defers clients that announce they can wait, and every 429 it
# produces comes before the request did any work, so the same body is safe to send again.
BACKPRESSURE_OPT_IN_HEADER: str = "X-Soda-Backpressure"
DEFERRAL_BUDGET_ENV_VAR: str = "SODA_CLOUD_DEFERRAL_BUDGET_SECONDS"
DEFAULT_DEFERRAL_BUDGET_SECONDS: int = 5 * 60
DEFAULT_RETRY_AFTER_SECONDS: int = 15
MIN_RETRY_AFTER_SECONDS: int = 1


def deferral_budget_seconds() -> float:
    """How long one request keeps waiting for Soda Cloud before it gives up and reports the failure.
    Overridable per runner, e.g. for scans close to their Kubernetes deadline."""
    return _parse_deferral_budget(os.environ.get(DEFERRAL_BUDGET_ENV_VAR))


@lru_cache(maxsize=None)
def _parse_deferral_budget(raw_budget_seconds: Optional[str]) -> float:
    """Reads the budget setting. The answer is cached per value, so a bad value is warned about once
    and not on every request."""
    if raw_budget_seconds is None or raw_budget_seconds.strip() == "":
        # Helm renders a setting that was not given as an empty string, so blank means "not set".
        return float(DEFAULT_DEFERRAL_BUDGET_SECONDS)
    try:
        budget_seconds: Optional[float] = float(raw_budget_seconds)
    except ValueError:
        budget_seconds = None
    # 0 is fine: it means "do not wait". Negative, infinite and "nan" values are mistakes.
    if budget_seconds is not None and math.isfinite(budget_seconds) and budget_seconds >= 0:
        return budget_seconds
    logger.warning(f"Ignoring {DEFERRAL_BUDGET_ENV_VAR}={raw_budget_seconds!r}: not a valid number of seconds")
    return float(DEFAULT_DEFERRAL_BUDGET_SECONDS)


# Every Soda Cloud request gets a connect and a read timeout, so a dead connection ends in an error
# instead of hanging the run. The read timeout is how long Soda Cloud may stay silent while it handles
# the request; it is generous because a large results upload can take minutes on the server.
SODA_CLOUD_CONNECT_TIMEOUT_SECONDS: float = 10.0
SODA_CLOUD_READ_TIMEOUT_SECONDS: float = 5 * 60.0

# Transport errors: the connection dropped, timed out, or broke mid-answer. Soda Cloud may be perfectly
# healthy, so the same request is sent again, a few times, with a short backoff (plus jitter).
TRANSIENT_TRANSPORT_ERRORS: tuple[type[Exception], ...] = (
    requests.exceptions.ConnectionError,  # includes SSLError and ConnectTimeout
    requests.exceptions.Timeout,
    requests.exceptions.ChunkedEncodingError,
)
TRANSPORT_RETRY_DELAYS_SECONDS: tuple[float, ...] = (2.0, 5.0, 10.0)

# Commands that Soda Cloud handles idempotently: when the same body arrives twice, the second one leaves
# the same end state (checked against the Soda Cloud command handlers). These are sent again on every
# transient transport error. Any other command may already have been processed when the connection
# dropped, and a second copy would double-process it (a results batch ingested twice, a second scan), so
# it is only sent again when it provably never reached Soda Cloud (see failed_before_sending). Queries
# change nothing and are always sent again.
IDEMPOTENT_COMMAND_TYPES: frozenset[str] = frozenset(
    {
        "login",  # an API-key login creates nothing
        "sodaCoreMarkScanFailed",  # no-op on a scan that is already final
        "sodaCorePostProcessingUpdate",  # no-op when the stage is already in the requested state
        "sodaCoreGenerateContractSkeleton",  # schedules only when no generation is running
        "sodaCoreUpsertDraftContract",  # upsert by dataset identifier
        "sodaCoreUploadContractFile",  # a second copy only leaves an unused file
        "sodaCoreV3MigrationFailContractGeneration",  # acts only while generating contracts
    }
)


def is_idempotent_command(command: dict) -> bool:
    command_type: Optional[str] = command.get("type")
    if command_type == "sodaCoreScanStart":
        # With a scanId it updates that pre-created scan; without one every copy creates a new scan.
        return bool(command.get("scanId"))
    return command_type in IDEMPOTENT_COMMAND_TYPES


def failed_before_sending(error: Exception) -> bool:
    """True when the request never left this machine: the connection could not be opened (refused,
    DNS failure, connect timeout), or the TLS handshake was cut off, got no answer in time or was
    reset. A rejected certificate is left out, because sending again cannot help. Any other TLS
    error, timeout or dropped connection gives no such guarantee, because it can also happen after
    the body was sent."""
    if isinstance(error, requests.exceptions.ConnectTimeout):
        return True
    if isinstance(error, requests.exceptions.SSLError):
        return failed_during_tls_handshake(error)
    if isinstance(error, requests.exceptions.ReadTimeout):
        return timed_out_while_opening_tls_connection(error)
    if isinstance(error, requests.exceptions.ConnectionError):
        reason = getattr(error.args[0], "reason", None) if error.args else None
        # NewConnectionError and NameResolutionError are both ConnectTimeoutError subclasses.
        if isinstance(reason, urllib3.exceptions.ConnectTimeoutError):
            return True
        return was_reset_while_opening_tls_connection(error)
    return False


def failed_during_tls_handshake(error: requests.exceptions.SSLError) -> bool:
    """True when the TLS handshake itself failed. urllib3 finishes the handshake before it writes the
    request, so Soda Cloud received nothing. requests raises the same SSLError when the connection
    breaks after the request was sent. The only difference is where the ssl error inside it was
    raised: after a failed handshake its traceback passes through ssl's do_handshake. An error that
    does not have exactly this shape gives False. So does a rejected certificate: it also fails in the
    handshake, but sending again cannot help."""
    max_retry_error = error.args[0] if error.args else None
    urllib3_ssl_error = getattr(max_retry_error, "reason", None)
    if not isinstance(urllib3_ssl_error, urllib3.exceptions.SSLError) or not urllib3_ssl_error.args:
        return False
    ssl_error = urllib3_ssl_error.args[0]
    if not isinstance(ssl_error, ssl.SSLError):
        return False
    if isinstance(ssl_error, ssl.SSLCertVerificationError):
        # The certificate will be rejected again on the next try.
        return False
    return traceback_passes_through(ssl_error, "do_handshake")


def timed_out_while_opening_tls_connection(error: requests.exceptions.ReadTimeout) -> bool:
    """True when the TLS handshake got no answer in time. urllib3 reports that as a read timeout, the
    same error as for a request that was sent and never answered. The only difference is where the
    socket timeout under it was raised: see raised_while_opening_tls_connection. An error that does
    not have exactly this shape gives False."""
    urllib3_read_timeout = error.args[0] if error.args else None
    if not isinstance(urllib3_read_timeout, urllib3.exceptions.ReadTimeoutError):
        return False
    # urllib3 2 names the socket timeout as the cause. urllib3 1.26 does not, but it raises its read
    # timeout while it handles the socket timeout, so Python keeps it as the context.
    socket_timeout = urllib3_read_timeout.__cause__ or urllib3_read_timeout.__context__
    return isinstance(socket_timeout, OSError) and raised_while_opening_tls_connection(socket_timeout)


def was_reset_while_opening_tls_connection(error: requests.exceptions.ConnectionError) -> bool:
    """True when the other side reset or dropped the connection during the TLS handshake. requests
    raises the same ConnectionError when that happens after the request was sent. The only
    difference is where the OSError inside it was raised: see raised_while_opening_tls_connection.
    An error that does not have exactly this shape gives False."""
    protocol_error = error.args[0] if error.args else None
    if not isinstance(protocol_error, urllib3.exceptions.ProtocolError) or len(protocol_error.args) < 2:
        return False
    os_error = protocol_error.args[1]
    return isinstance(os_error, OSError) and raised_while_opening_tls_connection(os_error)


def raised_while_opening_tls_connection(os_error: OSError) -> bool:
    """True when the traceback of the error passes through ssl's wrap_socket. urllib3 calls
    wrap_socket only while it opens the connection, and it writes the request after that, so Soda
    Cloud received nothing. Do not narrow this to do_handshake: a reset that arrives before the
    client hello is raised by an earlier step inside wrap_socket."""
    return traceback_passes_through(os_error, "wrap_socket")


def traceback_passes_through(error: BaseException, function_name: str) -> bool:
    return any(frame.f_code.co_name == function_name for frame, _ in traceback.walk_tb(error.__traceback__))


def retry_after_seconds(response: Response) -> float:
    """Retry-After as a number of seconds, at least 1. There is no upper bound here: every wait is already
    capped by the deferral budget. Soda Cloud never sends a date here, so anything that is not a number gets
    the default."""
    try:
        header_seconds: float = float(response.headers.get("Retry-After", DEFAULT_RETRY_AFTER_SECONDS))
    except (TypeError, ValueError):
        return float(DEFAULT_RETRY_AFTER_SECONDS)
    if not math.isfinite(header_seconds):
        return float(DEFAULT_RETRY_AFTER_SECONDS)
    return max(float(MIN_RETRY_AFTER_SECONDS), header_seconds)


@dataclass(frozen=True)
class HistoricDateTimeRange:
    """Scan-time window for historic-data queries."""

    from_date_time: datetime
    to_date_time: datetime


def _convert_scan_time_to_str(dt: datetime) -> str:
    """Serialize a scan-time boundary for the historic-data endpoints: naive
    datetimes are interpreted as UTC; output is the UTC isoformat with
    milliseconds, e.g. ``2026-07-05T12:00:00.000+00:00``.

    Deliberately NOT ``convert_datetime_to_str`` (seconds precision) — the
    historic-data endpoints expect millisecond precision.
    """
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds")


class TimestampToCreatedLoggingFilter(logging.Filter):
    # The log record created timestamp cannot be passed into the constructor.
    # It has to be updated after it's creation.
    # This is used when logging log records that come from Soda Cloud
    TIMESTAMP: str = "timestamp"

    def filter(self, record):
        if hasattr(record, self.TIMESTAMP):
            record.created = record.timestamp
        return True


def _command_accepted(response: Optional[Response]) -> bool:
    """Whether Soda Cloud accepted a command. The shared contract of every ``bool``-returning
    command method: no response (the client swallowed the error) counts as a rejection."""
    return response is not None and response.ok


# Soda Cloud response codes that reject a results upload for a reason only the customer can
# cause: the contract or the organization's configuration is wrong, so the same upload fails on
# every run until someone fixes it. A session whose failed uploads were all rejected with one of
# these raises ``ResultsRejectedBySodaCloudException``, so the CLI reports it like any other error
# the customer has to fix (exit 3) instead of exiting ``RESULTS_NOT_SENT_TO_CLOUD`` (4), which is
# kept for failures on Soda's side. Keep this list to
# codes no platform fault produces: shared codes such as ``access_denied`` or ``invalid_request``
# stay out.
CUSTOMER_CAUSED_RESULTS_REJECTION_CODES: frozenset[str] = frozenset(
    {
        # A check attribute the organization does not have.
        "resource_attribute_not_found",
        # A check attribute value of the wrong type.
        "invalid_resource_attribute_value_type",
        # A service user publishing a contract for a dataset or data source that doesn't exist yet.
        "service_user_may_not_create_contract_datasets",
        # A draft or test contract.
        "invalid_contract_type",
        "could_not_publish_contract",
        # The resource is being deleted.
        "resource_in_deletion",
    }
)


def _customer_caused_rejection_code(response: Optional[Response]) -> Optional[str]:
    """The response code when Soda Cloud rejected a request with a 400 whose code is in
    ``CUSTOMER_CAUSED_RESULTS_REJECTION_CODES``; None for any other response."""
    if response is None or response.status_code != 400:
        return None
    try:
        body = response.json()
    except ValueError:
        return None
    code = body.get("code") if isinstance(body, dict) else None
    return code if code in CUSTOMER_CAUSED_RESULTS_REJECTION_CODES else None


ResponseModel = TypeVar("ResponseModel", bound=BaseModel)


class SodaCloud:
    # Constants
    ORG_CONFIG_KEY_DISABLE_COLLECTING_WH_DATA = "disableCollectingWarehouseData"
    CSV_TEXT_MAX_LENGTH = 1500

    @classmethod
    def from_config(
        cls, config_file_path: Optional[str], provided_variable_values: Optional[dict[str, str]] = None
    ) -> Optional[SodaCloud]:
        if not config_file_path:
            return None

        soda_cloud_yaml_source: SodaCloudYamlSource = SodaCloudYamlSource.from_file_path(file_path=config_file_path)
        soda_cloud_yaml_root_object: YamlObject = soda_cloud_yaml_source.parse_and_resolve(
            variables=provided_variable_values,
        )

        if not soda_cloud_yaml_root_object:
            logger.error("Invalid Soda Cloud config file: No valid YAML object as file content")
            return None

        soda_cloud_yaml_object: Optional[YamlObject] = soda_cloud_yaml_root_object.read_object("soda_cloud")

        if soda_cloud_token := os.environ.get("SODA_CLOUD_TOKEN"):
            logger.debug("Found an authentication token in environment variables, ignoring API key authentication.")

        if not soda_cloud_token and not soda_cloud_yaml_object.has_key("api_key_id"):
            raise InvalidSodaCloudConfigurationException(
                f"Missing required 'api_key_id' property in your Soda Cloud configuration."
            )

        if not soda_cloud_token and not soda_cloud_yaml_object.has_key("api_key_secret"):
            raise InvalidSodaCloudConfigurationException(
                f"Missing required 'api_key_secret' property in your Soda Cloud configuration."
            )

        return SodaCloud(
            host=soda_cloud_yaml_object.read_string_opt(key="host", default_value="cloud.soda.io"),
            api_key_id=soda_cloud_yaml_object.read_string(key="api_key_id", required=False),
            api_key_secret=soda_cloud_yaml_object.read_string(key="api_key_secret", required=False),
            token=soda_cloud_token,
            port=soda_cloud_yaml_object.read_string_opt(key="port"),
            scheme=soda_cloud_yaml_object.read_string_opt(key="scheme", default_value="https"),
        )

    @classmethod
    def from_yaml_source(
        cls, soda_cloud_yaml_source: SodaCloudYamlSource, provided_variable_values: Optional[dict[str, str]]
    ) -> Optional[SodaCloud]:
        soda_cloud_yaml_root_object: YamlObject = soda_cloud_yaml_source.parse_and_resolve(
            variables=provided_variable_values,
        )

        if not soda_cloud_yaml_root_object:
            logger.error("Invalid Soda Cloud config file: No valid YAML object as file content")
            return None

        soda_cloud_yaml_object: Optional[YamlObject] = soda_cloud_yaml_root_object.read_object_opt("soda_cloud")
        if not soda_cloud_yaml_object:
            # Same contract as the api_key checks below: an unusable configuration raises.
            raise InvalidSodaCloudConfigurationException(
                "Missing required 'soda_cloud' top-level key in your Soda Cloud configuration file."
            )

        if soda_cloud_token := os.environ.get("SODA_CLOUD_TOKEN"):
            logger.debug("Found an authentication token in environment variables, ignoring API key authentication.")

        if not soda_cloud_token and not soda_cloud_yaml_object.has_key("api_key_id"):
            raise InvalidSodaCloudConfigurationException(
                f"Missing required 'api_key_id' property in your Soda Cloud configuration."
            )

        if not soda_cloud_token and not soda_cloud_yaml_object.has_key("api_key_secret"):
            raise InvalidSodaCloudConfigurationException(
                f"Missing required 'api_key_secret' property in your Soda Cloud configuration."
            )

        return SodaCloud(
            host=soda_cloud_yaml_object.read_string_opt(key="host", default_value="cloud.soda.io"),
            api_key_id=soda_cloud_yaml_object.read_string(key="api_key_id", required=False),
            api_key_secret=soda_cloud_yaml_object.read_string(key="api_key_secret", required=False),
            token=soda_cloud_token,
            port=soda_cloud_yaml_object.read_string_opt(key="port"),
            scheme=soda_cloud_yaml_object.read_string_opt(key="scheme", default_value="https"),
        )

    def __init__(
        self,
        host: str,
        api_key_id: str,
        api_key_secret: str,
        token: Optional[str],
        port: Optional[str],
        scheme: Optional[str],
    ):
        self.host = host
        self.port = f":{port}" if port else ""
        self.scheme = scheme if scheme else "https"
        self.api_url = f"{self.scheme}://{self.host}{self.port}/api"
        self.api_key_id = api_key_id
        self.api_key_secret = api_key_secret
        self.token: Optional[str] = token
        self.soda_cloud_trace_ids = {}
        self._organization_configuration = None

    @property
    def headers(self) -> dict[str, str]:
        """The headers every Soda Cloud request starts from. A fresh dict each time, so mutating
        it changes nothing: pass request-specific headers through request_headers() instead.
        X-Soda-Backpressure tells Soda Cloud this client waits and resends when asked to (429)."""
        return {"User-Agent": user_agent(), BACKPRESSURE_OPT_IN_HEADER: "1"}

    def request_headers(self, headers: dict[str, str]) -> dict[str, str]:
        """The default headers plus the request-specific ones, so every request identifies
        the client even when it sets its own Authorization or Content-Type."""
        return {**self.headers, **headers}

    def mark_scan_as_failed(
        self, scan_id: Optional[str] = None, logs: Optional[list[LogRecord]] = None, exc: Optional[Exception] = None
    ) -> bool:
        """
        Marks a scan as failed in Soda Cloud. This is used when the scan fails before we have any results to send.
        Returns True when Soda Cloud accepted the command, so callers can fall back to
        another failure-visibility path (e.g. exit code) when it did not.
        """
        if not scan_id:
            if "SODA_SCAN_ID" not in os.environ:
                logger.debug("No scan ID provided, not marking scan as failed")
                return False
            scan_id = os.environ["SODA_SCAN_ID"]

        cloud_log_dicts = (
            [build_log_cloud_json_dict(log_record, index) for index, log_record in enumerate(logs)] if logs else []
        )

        if exc:
            cloud_log_dicts = _append_exception_to_cloud_log_dicts(cloud_log_dicts, exc)

        response: Optional[Response] = self._execute_command(
            command_json_dict={"type": "sodaCoreMarkScanFailed", "scanId": scan_id, "logs": cloud_log_dicts},
            request_log_name="mark_scan_as_failed",
        )
        return _command_accepted(response)

    def insert_scan_results(self, payload: SodaCoreInsertScanResultsDTO) -> bool:
        """Send one ``sodaCoreInsertScanResults`` payload; returns True when
        Soda Cloud accepted it (same contract as ``mark_scan_as_failed``).

        Transport for flows that build the DTO themselves — discovery today,
        profiling (soda-extensions) next. The contract flow keeps its own
        ``send_check_collection_results``, which also post-processes the
        response (scan id, dataset ids).
        """
        response: Optional[Response] = self._execute_command(
            command_json_dict=payload,
            request_log_name="insert_scan_results",
        )
        return _command_accepted(response)

    def scan_start(
        self,
        scan_id: str,
        definition_name: str,
        default_data_source: str,
        data_timestamp: Optional[datetime] = None,
    ) -> Optional[str]:
        """Send ``sodaCoreScanStart`` for a pre-created Cloud scan; returns the ``scanReference``
        that keys the async ingestion pipeline, or None when the command was rejected or the
        response carried no reference.

        The name, data source and timestamp fields are backend-mandatory; ``data_timestamp``
        defaults to now.
        A successful start also moves the scan into its log-accepting state: the scan-id-keyed
        ``batchV4`` log stream only accepts uploads after this command.
        """
        command: dict = {
            "type": "sodaCoreScanStart",
            "scanId": scan_id,
            "version": PAYLOAD_VERSION,
            "definitionName": definition_name,
            "defaultDataSource": default_data_source,
            "dataTimestamp": convert_datetime_to_str(
                data_timestamp if data_timestamp is not None else datetime.now(timezone.utc)
            ),
        }
        response: Optional[Response] = self._execute_command(
            command_json_dict=command,
            request_log_name="scan_start",
        )
        if response is None or not response.ok:
            return None
        try:
            scan_reference: Optional[str] = response.json().get("scanReference")
        except Exception:
            scan_reference = None
        if not scan_reference:
            logger.warning(f"sodaCoreScanStart response for scan '{scan_id}' carried no scanReference")
            return None
        return scan_reference

    def insert_scan_data_batch(self, payload: SodaCoreInsertScanResultsDTO, scan_reference: str) -> bool:
        """Send one results payload as a ``sodaCoreInsertScanDataBatch``, keyed by the
        ``scan_start`` scanReference. Takes the same payload dict the sync flows build; the batch
        type and scanReference are stamped on a copy. Returns True when Soda Cloud accepted it.
        """
        command: dict = {**payload, "type": "sodaCoreInsertScanDataBatch", "scanReference": scan_reference}
        response: Optional[Response] = self._execute_command(
            command_json_dict=command,
            request_log_name="insert_scan_data_batch",
        )
        return _command_accepted(response)

    def scan_end_async(self, scan_reference: str) -> bool:
        """Send ``sodaCoreScanEndAsync``, closing the async ingestion opened by ``scan_start``.
        Returns True when Soda Cloud accepted it."""
        response: Optional[Response] = self._execute_command(
            command_json_dict={"type": "sodaCoreScanEndAsync", "scanReference": scan_reference},
            request_log_name="scan_end_async",
        )
        return _command_accepted(response)

    def send_check_collection_results(
        self,
        results: list[ContractVerificationResult],
        wire_source: str = "soda-contract",
        scan_definition_suffix: Optional[str] = None,
        session_log_records: Optional[list[LogRecord]] = None,
    ) -> Optional[dict]:
        """Send N check-collection results in one ``sodaCoreInsertScanResults`` request.

        Single-file path: pass a 1-element list — used by the non-combine
        ``CheckCollectionImpl.verify()``. Multi-file path: pass N results
        sharing the same ``wire_source`` — used by the executor for
        ``combine_uploads = True`` subtypes.

        On 200, the shared ``scanId`` is stamped on every result and each
        result's ``dataset_id`` is resolved from the response by its
        qualified dataset name. On non-200 (or missing ``scanId``), every
        result is marked ``sending_results_to_soda_cloud_failed = True``.

        Empty ``results`` is a no-op.

        @param wire_source: The ``"source"`` literal stamped on each emitted
            check. Defaults to ``"soda-contract"`` for callers that don't
            pass it (autopilot ``publish.py``). The engine passes
            ``CheckCollectionImpl.wire_source``.
        @param scan_definition_suffix: Optional suffix appended to the
            head result's qualified name to derive the Soda Cloud
            scan-definition name. ``None`` uses the bare qualified name.
        @param session_log_records: What the caller logged before a multi-file session,
            which belongs to no one file. It goes into the upload once, ahead of the
            results' own records.
        """
        if not results:
            return None
        payload = _build_check_collection_results_json_dict(
            results=results,
            wire_source=wire_source,
            scan_definition_suffix=scan_definition_suffix,
            session_log_records=session_log_records,
        )
        payload["type"] = "sodaCoreInsertScanResults"
        response: Response = self._execute_command(
            command_json_dict=payload, request_log_name="send_check_collection_results"
        )
        if response is not None and response.status_code == 200:
            file_count_label = "1 file" if len(results) == 1 else f"{len(results)} files"
            logger.info(f"{Emoticons.OK_HAND} Results sent to Soda Cloud ({file_count_label})")
            response_json: dict = response.json()
            if isinstance(response_json, dict):
                cloud_url: Optional[str] = response_json.get("cloudUrl")
                if isinstance(cloud_url, str):
                    logger.info(f"To view the dataset on Soda Cloud, see {cloud_url}")
                scan_id = response_json.get("scanId")
                # The shared scanId correlates per-file results to the
                # one Cloud-side scan row. Missing scanId → mark every
                # result failed-to-send rather than guessing.
                if scan_id:
                    for r in results:
                        r.scan_id = scan_id
                        # Each per-file result resolves its own dataset_id
                        # from the shared response (matched by qualified
                        # dataset name).
                        r.check_collection.dataset_id = extract_dataset_id_from_response(
                            response_json, r.check_collection.soda_qualified_dataset_name
                        )
                else:
                    for r in results:
                        r.sending_results_to_soda_cloud_failed = True
                return response_json
        # Only recorded here: the session executor raises it once every file is done (see
        # ``ResultsRejectedBySodaCloudException``).
        rejection_code: Optional[str] = _customer_caused_rejection_code(response)
        for r in results:
            r.sending_results_to_soda_cloud_failed = True
            r.soda_cloud_rejection_code = rejection_code
        return None

    def trigger_contract_skeleton_generation(self, dataset_identifier: DatasetIdentifier) -> None:
        command_json_dict: dict = {
            "type": "sodaCoreGenerateContractSkeleton",
            "datasetIdentifier": dataset_identifier.to_string(),
        }
        response: Response = self._require_response(
            self._execute_command(command_json_dict=command_json_dict, request_log_name="generate_contract_skeleton")
        )
        response_json = response.json()

        if response.status_code != 200:
            error_details = response_json.get("message", response.text)
            raise SodaCloudException(error_details)

        logger.info(f"{Emoticons.OK_HAND} Contract skeleton generation triggered on Soda Cloud")

    def send_contract_skeleton(self, contract_yaml_str: str, soda_cloud_file_path: str) -> None:
        file_id: Optional[str] = self._upload_contract_yaml_file(contract_yaml_str)
        if file_id:
            command_json_dict: dict = {
                "type": "sodaCoreUpsertDraftContract",
                "contract": {
                    "fileId": file_id,
                    "metadata": {"source": {"filePath": soda_cloud_file_path, "type": "cloud"}},
                },
            }
            response: Response = self._require_response(
                self._execute_command(command_json_dict=command_json_dict, request_log_name="create_draft_contract")
            )

            logger.debug(f"Response from Soda Cloud: {response.json()}")

    def _upload_contract_yaml_file(self, contract_yaml: str, file_label: str = "contract") -> Optional[str]:
        """
        Returns a Soda Cloud fileId or None if something is wrong.

        ``file_label`` is the user-facing word for the uploaded file in error
        logs — the upload serves every check-collection subtype (contracts,
        data standards, ...), so callers pass their ``display_name``.
        """
        try:
            upload_contract_command: dict = {
                "type": "sodaCoreUploadContractFile",
                "contents": contract_yaml,
            }
            response: Response = self._require_response(
                self._execute_command(
                    command_json_dict=upload_contract_command, request_log_name="upload_contract_file"
                )
            )
            response_json = response.json()
            if isinstance(response_json, dict) and "fileId" in response_json:
                return response_json.get("fileId")
            else:
                logger.error(f"No fileId received in response: {response_json}")
                return None
        except Exception as e:
            logger.error(
                msg=f"Soda cloud error: Could not upload {file_label} file to Soda Cloud: {e}",
                exc_info=True,
            )
            return None

    def test_connection(self) -> None:
        """
        Returns an error message or None if the connection test is successful
        """
        query: dict = {"type": "whoAmI"}
        self._execute_query(query_json_dict=query, request_log_name="who_am_i")

    def publish_contract(self, contract_yaml: Optional[ContractYaml]) -> ContractPublicationResult:
        if not contract_yaml:
            return ContractPublicationResult(contract=None)

        logger.info(
            f"Publishing {Emoticons.SCROLL} contract {contract_yaml.yaml_source.file_path} "
            f"{Emoticons.FINGERS_CROSSED}"
        )
        contract_yaml_str_original = contract_yaml.yaml_source.yaml_str_original
        contract_local_file_path = contract_yaml.yaml_source.file_path

        dataset_identifier = DatasetIdentifier.parse(contract_yaml.dataset)

        can_publish_and_verify, reason = self.can_publish_and_verify_contract(
            dataset_identifier.data_source_name, dataset_identifier.prefixes, dataset_identifier.dataset_name
        )
        if not can_publish_and_verify or not contract_yaml_str_original:
            if reason is None:
                logger.error(f"Skipping contract publication because of an error (see logs)")
            else:
                logger.error(f"Skipping contract publication because of insufficient permissions: {reason}")
            return ContractPublicationResult(contract=None)

        file_id: Optional[str] = self._upload_contract_yaml_file(contract_yaml_str_original)
        if not file_id:
            logger.error("Uploading the contract file failed")
            return ContractPublicationResult(contract=None)

        publish_contract_command: dict = {
            "type": "sodaCorePublishContract",
            "contract": {
                "fileId": file_id,
                "metadata": {
                    "source": {
                        "type": "local",
                        "filePath": contract_local_file_path,
                    },
                },
            },
        }
        response: Response = self._require_response(
            self._execute_command(command_json_dict=publish_contract_command, request_log_name="publish_contract")
        )
        response_json = response.json()

        if response.status_code != 200:
            error_details = response_json.get("message", response.text)
            raise SodaCloudException(error_details)

        logger.info(f"{Emoticons.OK_HAND} Contract published on Soda Cloud")

        source_metadata = (
            response_json["metadata"]["source"]
            if "metadata" in response_json and "source" in response_json["metadata"]
            else {}
        )
        yaml_file_path = source_metadata["filePath"] if "filePath" in source_metadata else None

        return ContractPublicationResult(
            contract=Contract(
                data_source_name=dataset_identifier.data_source_name,
                dataset_prefix=dataset_identifier.prefixes,
                dataset_name=dataset_identifier.dataset_name,
                source=YamlFileContentInfo(
                    local_file_path=yaml_file_path,
                    source_content_str=None,
                    soda_cloud_file_id=response_json.get("fileId", None),
                ),
                soda_qualified_dataset_name=contract_yaml.dataset,
                dataset_id=response_json.get("publishedContract", {}).get("datasetId", None),
            ),
        )

    CONTRACT_PERMISSION_REASON_TEXTS = {
        "missingCanCreateDatasourceAndDataset": "The contract doesn't exist and the user can't create new contract "
        "since it would demand creation of dataset and datasource, but that permission is not available",
        "missingManageContracts": "The user can't release a new version of the contract or run a scan - "
        "they are not allowed to manage contracts",
    }

    def can_publish_and_verify_contract(
        self,
        data_source_name: str,
        dataset_prefix: list[str],
        dataset_name: str,
    ) -> tuple[bool, Optional[str]]:
        allowed, reason = self._get_contract_permissions(data_source_name, dataset_prefix, dataset_name)
        if reason and not reason in self.CONTRACT_PERMISSION_REASON_TEXTS.keys():
            logger.error(f"Received unknown contract permission reason: {reason}")
        return allowed, self.CONTRACT_PERMISSION_REASON_TEXTS.get(reason, None)

    def _get_contract_permissions(
        self,
        data_source_name: str,
        dataset_prefix: list[str],
        dataset_name: str,
    ) -> tuple[bool, Optional[str]]:
        dataset_responsibilities_query: dict = {
            "type": "sodaCoreCanManageContracts",
            "dataset": {
                "datasource": data_source_name,
                "prefixes": dataset_prefix,
                "name": dataset_name,
            },
        }
        response: Response = self._execute_query(
            query_json_dict=dataset_responsibilities_query, request_log_name="can_manage_contracts"
        )
        if response is None or response.status_code != 200:
            return False, None
        response_json: dict = response.json()
        if not isinstance(response_json, dict):
            return False, None
        allowed: bool = response_json.get("allowed", False)
        reason: Optional[str] = response_json.get("reason", None)

        return allowed, reason

    def verify_contract_on_agent(
        self,
        *args,
        **kwargs,
    ) -> ContractVerificationResult:
        from soda_core.common._deprecation import warn_deprecated

        warn_deprecated("SodaCloud.verify_contract_on_agent", "SodaCloud.verify_contract_on_runner")
        return self.verify_contract_on_runner(*args, **kwargs)

    def verify_contract_on_runner(
        self,
        contract_yaml: ContractYaml,
        variables: dict[str, str],
        blocking_timeout_in_minutes: int,
        publish_results: bool,
        verbose: bool,
        check_paths: Optional[list[str]] = None,
        check_selectors: Optional[list[CheckSelector]] = None,
    ) -> ContractVerificationResult:
        contract_yaml_str_original: str = contract_yaml.yaml_source.yaml_str_original
        contract_local_file_path: Optional[str] = contract_yaml.yaml_source.file_path or "REMOTE"  # TODO

        dataset_identifier = DatasetIdentifier.parse(contract_yaml.dataset)

        verification_result = ContractVerificationResult(
            check_collection=Contract(
                data_source_name=dataset_identifier.data_source_name,
                dataset_prefix=dataset_identifier.prefixes,
                dataset_name=dataset_identifier.dataset_name,
                soda_qualified_dataset_name=None,
                source=YamlFileContentInfo(
                    local_file_path=contract_local_file_path,
                    source_content_str=contract_yaml_str_original,
                    soda_cloud_file_id=None,
                ),
            ),
            data_source=None,
            data_timestamp=None,
            started_timestamp=None,
            ended_timestamp=None,
            measurements=[],
            check_results=[],
            sending_results_to_soda_cloud_failed=False,
            log_records=None,
            status=CheckCollectionStatus.UNKNOWN,
        )

        # Capture from the first Cloud call, not from the poll onwards: the errors logged on
        # the failure paths (permissions, upload, command, poll) have to land in
        # ``log_records`` for ``get_errors()`` to report them.
        logs: Logs = Logs()
        try:
            verification_result.status = self._verify_contract_on_runner(
                verification_result=verification_result,
                contract_yaml_str_original=contract_yaml_str_original,
                contract_local_file_path=contract_local_file_path,
                dataset_identifier=dataset_identifier,
                variables=variables,
                blocking_timeout_in_minutes=blocking_timeout_in_minutes,
                publish_results=publish_results,
                verbose=verbose,
                check_paths=check_paths,
                check_selectors=check_selectors,
            )
        except Exception as e:
            # Caught inside the capture window: the traceback joins the records logged
            # before it, and the result keeps its dataset identity instead of being
            # replaced by a bare placeholder further up.
            logger.error(f"Remote contract verification failed: {e}", exc_info=True)
            verification_result.status = CheckCollectionStatus.ERROR
        finally:
            logs.close()
            verification_result.log_records = logs.get_log_records()

        return verification_result

    def _verify_contract_on_runner(
        self,
        verification_result: ContractVerificationResult,
        contract_yaml_str_original: str,
        contract_local_file_path: Optional[str],
        dataset_identifier: DatasetIdentifier,
        variables: dict[str, str],
        blocking_timeout_in_minutes: int,
        publish_results: bool,
        verbose: bool,
        check_paths: Optional[list[str]] = None,
        check_selectors: Optional[list[CheckSelector]] = None,
    ) -> CheckCollectionStatus:
        """Drive one remote verification and return its status.

        Every path that ends without an outcome from Cloud returns ERROR: the result starts
        out UNKNOWN, and UNKNOWN reads as a pass to ``has_errors``, ``is_failed`` and the CLI
        exit code. ``sending_results_to_soda_cloud_failed`` is set on top of that only where
        Cloud could not be reached or refused the request, which turns exit code 3 into 4.
        """
        can_publish_and_verify, reason = self.can_publish_and_verify_contract(
            dataset_identifier.data_source_name, dataset_identifier.prefixes, dataset_identifier.dataset_name
        )
        if not can_publish_and_verify:
            if reason is None:
                logger.error("Skipping contract verification because of an error (see logs)")
                verification_result.sending_results_to_soda_cloud_failed = True
            else:
                logger.error(f"Skipping contract verification because of insufficient permissions: {reason}")
            return CheckCollectionStatus.ERROR

        file_id: Optional[str] = self._upload_contract_yaml_file(contract_yaml_str_original)
        if not file_id:
            logger.error("Contract wasn't uploaded, skipping remote contract verification")
            verification_result.sending_results_to_soda_cloud_failed = True
            return CheckCollectionStatus.ERROR

        verify_contract_command: dict = {
            "type": "sodaCoreVerifyContract" if publish_results else "sodaCoreTestContract",
            "contract": {
                "fileId": file_id,
                "metadata": {
                    "source": {
                        "type": "local",
                        "filePath": contract_local_file_path,
                    },
                },
            },
            "verbose": verbose,
            "variables": variables,
        }
        execution_options: Optional[dict] = _build_runner_execution_options(check_paths, check_selectors)
        if execution_options:
            verify_contract_command["executionOptions"] = execution_options
        response: Optional[Response] = self._execute_command(
            command_json_dict=verify_contract_command, request_log_name="verify_contract"
        )
        if response is None or response.status_code != 200:
            logger.error("Remote contract verification failed.")
            verification_result.sending_results_to_soda_cloud_failed = True
            return CheckCollectionStatus.ERROR

        response_json: Optional[dict] = _parse_json_dict(response)
        scan_id: Optional[str] = response_json.get("scanId") if response_json else None
        if not scan_id:
            logger.error("Did not receive a Scan ID from Soda Cloud")
            return CheckCollectionStatus.ERROR
        verification_result.scan_id = scan_id

        scan_is_finished, contract_dataset_cloud_url, scan_status = self._poll_remote_scan_finished(
            scan_id=scan_id, blocking_timeout_in_minutes=blocking_timeout_in_minutes
        )

        try:
            self._replay_remote_scan_logs(scan_id)
        except Exception as e:
            # The replay is informational. A hiccup fetching the logs must not turn the
            # outcome Cloud already reported into an error.
            logger.warning(f"Could not fetch the logs of scan {scan_id} from Soda Cloud: {e}")

        if contract_dataset_cloud_url:
            logger.info(f"See contract dataset on Soda Cloud: {contract_dataset_cloud_url}")

        if not scan_is_finished:
            logger.error("Max retries exceeded. Contract verification did not finish yet.")
            verification_result.sending_results_to_soda_cloud_failed = True
            return CheckCollectionStatus.ERROR

        status: CheckCollectionStatus = _map_remote_scan_status_to_contract_verification_status(scan_status)
        if status is CheckCollectionStatus.ERROR:
            # Say what happened here as well: for canceled, timedOut and failed the scan logs
            # Cloud has are usually empty, and get_errors() must never be empty on ERROR.
            logger.error(f"Remote contract verification ended in state '{scan_status.value_}'")
        return status

    def _replay_remote_scan_logs(self, scan_id: str) -> None:
        """Fetch the scan's logs from Soda Cloud and re-emit them locally, so they reach the
        console and the active ``Logs`` capture (the verification result's ``log_records``)."""
        logger.debug(f"Asking Soda Cloud the logs of scan {scan_id}")
        logs_response: Response = self._get_scan_logs(scan_id=scan_id)
        logger.debug(f"Soda Cloud responded with {json.dumps(dict(logs_response.headers))}\n{logs_response.text}")

        response_json: Optional[dict] = _parse_json_dict(logs_response)
        soda_cloud_log_dicts: Optional[list[dict]] = response_json.get("content") if response_json else None
        # TODO implement extra page loading if there are more pages of scan logs....
        # response body: {
        #   "content": [...],
        #   "totalElements": 0,
        #   "totalPages": 0,
        #   "number": 0,
        #   "size": 0,
        #   "last": true,
        #   "first": true
        # }
        if isinstance(soda_cloud_log_dicts, list):
            # For explanation, see TimestampToCreatedLoggingFilter
            logging_filter: TimestampToCreatedLoggingFilter = TimestampToCreatedLoggingFilter()
            logger.addFilter(logging_filter)
            try:
                for soda_cloud_log_dict in soda_cloud_log_dicts:
                    if isinstance(soda_cloud_log_dict, dict):
                        extra: dict = {}

                        level_cloud: str = soda_cloud_log_dict.get("level")
                        level_logrecord: int = logging.getLevelName(level_cloud.upper())

                        timestamp_cloud: str = soda_cloud_log_dict.get("timestamp")
                        timestamp_datetime: datetime = convert_str_to_datetime(timestamp_cloud)
                        if isinstance(timestamp_datetime, datetime):
                            timestamp_logrecord: float = timestamp_datetime.timestamp() + (
                                timestamp_datetime.microsecond / 1000000
                            )
                            # For explanation, see TimestampToCreatedLoggingFilter
                            extra[TimestampToCreatedLoggingFilter.TIMESTAMP] = timestamp_logrecord

                        location_dict: Optional[dict] = soda_cloud_log_dict.get(ExtraKeys.LOCATION)
                        if isinstance(location_dict, dict):
                            extra[ExtraKeys.LOCATION] = Location(
                                file_path=location_dict.get("filePath"),
                                line=location_dict.get("line"),
                                column=location_dict.get("col"),
                            )

                        doc: Optional[str] = soda_cloud_log_dict.get(ExtraKeys.DOC)
                        if doc:
                            extra[ExtraKeys.DOC] = doc

                        exception: Optional[str] = soda_cloud_log_dict.get(ExtraKeys.EXCEPTION)
                        if exception:
                            extra[ExtraKeys.EXCEPTION] = exception

                        logger.log(level=level_logrecord, msg=soda_cloud_log_dict.get("message"), extra=extra)
                    else:
                        logger.debug(
                            f"Expected dict for logs list element, but was {type(soda_cloud_log_dict).__name__}"
                        )
            finally:
                logger.removeFilter(logging_filter)

        elif soda_cloud_log_dicts is None:
            logger.debug(f"No logs in Soda Cloud response")
        else:
            logger.debug(f"Expected dict for logs, but was {type(soda_cloud_log_dicts).__name__}")

    def fetch_contract_for_dataset(self, dataset_identifier: str) -> Optional[str]:
        """Fetch the contract contents for the given dataset identifier.

        Returns:
            The contract content as a string, or None if the 200 response carries no ``contents``.

        Raises:
            DataSourceNotFoundException / DatasetNotFoundException / ContractNotFoundException:
                when the data source, dataset, or linked contract does not exist.
            SodaCloudException: for any other non-200 response or a missing/non-JSON body.
        """

        logger.info(f"{Emoticons.SCROLL} Fetching contract from Soda Cloud for dataset '{dataset_identifier}'")
        response_dict = self.execute_dataset_query(
            query_type="sodaCoreGetContract",
            dataset_identifier=dataset_identifier,
            request_log_name="get_contract",
            error_codes={"contract_not_found": ContractNotFoundException},
        )
        return response_dict.get("contents")

    def fetch_checks_for_dataset_id(self, dataset_id: str) -> list[dict]:
        response = self._execute_query(
            query_json_dict={
                "type": "sodaCoreV3MigrationCheckInformation",
                "datasetId": dataset_id,
            },
            request_log_name="get_migration_checks_for_dataset_id",
        )

        if response and response.ok and response.content:
            json_content = json.loads(response.content)
            return json_content.get("checks", [])
        return []

    def fetch_data_source_configuration_for_dataset(self, dataset_identifier: str) -> Optional[str]:
        """Fetches the data source configuration for the source associated with the given dataset identifier.

        Returns:
            The data source configuration content as a string, or None if the 200 response carries
            no ``contents``.

        Raises:
            DataSourceNotFoundException / DatasetNotFoundException:
                when the data source or dataset does not exist.
            SodaCloudException: for any other non-200 response or a missing/non-JSON body.
        """

        logger.info(f"Fetching data source configuration from Soda Cloud for dataset '{dataset_identifier}'")
        response_dict = self.execute_dataset_query(
            query_type="sodaCoreGetDatasourceConfigurationFile",
            dataset_identifier=dataset_identifier,
            request_log_name="get_contract_data_source_configuration",
        )
        return response_dict.get("contents")

    def fetch_dataset_configuration(self, dataset_identifier: DatasetIdentifier) -> Optional[DatasetConfigurationDTO]:
        """Fetches the dataset configuration.

        Returns:
            DatasetConfigurationDTO or None
        """
        configs: DatasetConfigurationsDTO = self.fetch_datasets_configurations([dataset_identifier])
        return self.dataset_configuration_from(configs, dataset_identifier)

    @staticmethod
    def dataset_configuration_from(
        configs: DatasetConfigurationsDTO, dataset_identifier: DatasetIdentifier
    ) -> Optional[DatasetConfigurationDTO]:
        """The configuration a single-dataset fetch returned for that dataset, or None when Cloud has none."""
        if configs and configs.dataset_configurations and len(configs.dataset_configurations) > 0:
            assumed_configuration = configs.dataset_configurations[0]
            if assumed_configuration.dataset_qualified_name != dataset_identifier.to_string():
                raise SodaCloudException(
                    f"Expected to receive configuration for dataset '{dataset_identifier}' but received configuration for dataset '{assumed_configuration.dataset_qualified_name}'"
                )
            return assumed_configuration
        return None

    def fetch_datasets_configurations(self, dataset_identifiers: list[DatasetIdentifier]) -> DatasetConfigurationsDTO:
        """Fetches the datasets configurations.

        Returns:
            DatasetConfigurationsDTO
        """
        logger.info(f"Fetching datasets configurations from Soda Cloud for datasets '{dataset_identifiers}'")
        datasets_request_list = []
        for dataset_identifier in dataset_identifiers:
            datasets_request_list.append(
                RequestDatasetsConfigurationDatasetDTO(
                    dataset_qualified_name=dataset_identifier.to_string(),
                    table=dataset_identifier.dataset_name,
                    data_source=dataset_identifier.data_source_name,
                )
            )
        request_dto: RequestDatasetsConfigurationDTO = RequestDatasetsConfigurationDTO(datasets=datasets_request_list)

        response = self._require_response(
            self._execute_query(request_dto.model_dump(by_alias=True), request_log_name="get_datasets_configurations")
        )
        response_dict = response.json()

        if not response.ok:
            raise SodaCloudException(
                f"Failed to retrieve datasets configurations for datasets '{dataset_identifiers}': {response_dict['message']}"
            )

        try:
            dataset_configs = DatasetConfigurationsDTO.model_validate(
                {
                    "datasetConfigurations": response_dict.get("results", []),
                    "blockGroupByResultsToCloud": response_dict.get("blockGroupByResultsToCloud"),
                }
            )

            return dataset_configs
        except ValidationError as e:
            raise SodaCloudException(
                f"Failed to parse datasets configurations for datasets '{dataset_identifiers}': {str(e)}"
            ) from e

    def get_historic_measurements(
        self,
        metric_identities: list[str],
        date_time_range: Optional[HistoricDateTimeRange] = None,
        group_by_identity: bool = True,
        limit: Optional[int] = None,
        drop_measurements_without_value: bool = True,
    ) -> Union[list[dict], dict[str, list[dict]]]:
        """Fetch historic measurements for the given metric identities.

        At least one of ``date_time_range`` or ``limit`` must be provided.
        Requests are batched per ``HISTORIC_IDENTITIES_MAX_BATCH_SIZE`` identities and merged.
        ``limit`` applies to each identity: the result holds up to ``limit`` entries
        per identity, newest first, taken from inside the range when both are given.

        Returns measurements grouped by metric identity (default), or the flat
        result list when ``group_by_identity`` is False. Measurements without a
        ``value`` key are dropped by default.
        """
        results: list[dict] = self._fetch_historic_results(
            query_type="sodaCoreHistoricMeasurements2",
            identities_key="metricIdentities",
            identities=metric_identities,
            date_time_range=date_time_range,
            limit=limit,
            request_log_name="get_historic_measurements",
        )
        if drop_measurements_without_value:
            results = [measurement for measurement in results if "value" in measurement]
        if group_by_identity:
            return self._group_results_by_key(results, "identity")
        return results

    def get_historic_check_results(
        self,
        check_identities: list[str],
        date_time_range: Optional[HistoricDateTimeRange] = None,
        group_by_measurement_id: bool = True,
        limit: Optional[int] = None,
    ) -> Union[list[dict], dict[str, list[dict]]]:
        """Fetch historic check results for the given check identities.

        At least one of ``date_time_range`` or ``limit`` must be provided.
        Requests are batched per ``HISTORIC_IDENTITIES_MAX_BATCH_SIZE`` identities and merged.
        ``limit`` applies to each identity: the result holds up to ``limit`` entries
        per identity, newest first, taken from inside the range when both are given.

        Returns check results grouped by ``measurementId`` (default), or the flat
        result list when ``group_by_measurement_id`` is False.
        """
        results: list[dict] = self._fetch_historic_results(
            query_type="sodaCoreHistoricCheckResults2",
            identities_key="checkIdentities",
            identities=check_identities,
            date_time_range=date_time_range,
            limit=limit,
            request_log_name="get_historic_check_results",
        )
        if group_by_measurement_id:
            return self._group_results_by_key(results, "measurementId")
        return results

    def _fetch_historic_results(
        self,
        query_type: str,
        identities_key: str,
        identities: list[str],
        date_time_range: Optional[HistoricDateTimeRange],
        limit: Optional[int],
        request_log_name: str,
    ) -> list[dict]:
        """Shared query execution for the two historic-data endpoints: builds the
        date-range and/or limit query args, batches identities, merges ``results``."""
        if date_time_range is None and limit is None:
            raise SodaCloudException(f"'{query_type}' requires a date_time_range, a limit or both")
        query_args: dict = {}
        if date_time_range is not None:
            query_args["minScanTime"] = _convert_scan_time_to_str(date_time_range.from_date_time)
            query_args["maxScanTime"] = _convert_scan_time_to_str(date_time_range.to_date_time)
        if limit is not None:
            query_args["limit"] = limit

        all_results: list[dict] = []
        for batch_start in range(0, len(identities), HISTORIC_IDENTITIES_MAX_BATCH_SIZE):
            batch: list[str] = identities[batch_start : batch_start + HISTORIC_IDENTITIES_MAX_BATCH_SIZE]
            response: Optional[Response] = self._execute_query(
                {
                    "type": query_type,
                    identities_key: batch,
                    **query_args,
                },
                request_log_name=request_log_name,
            )
            if response is None:
                raise SodaCloudException(f"No response from Soda Cloud for '{query_type}'")
            body: dict = self._parse_json_body(response)
            if response.status_code != 200:
                detail = body.get("message") or body.get("code") or response.text or response.status_code
                raise SodaCloudException(f"Failed '{query_type}': {detail}")
            all_results.extend(body.get("results") or [])
        return all_results

    @staticmethod
    def _group_results_by_key(results: list[dict], key: str) -> dict[str, list[dict]]:
        grouped: dict[str, list[dict]] = {}
        for result in results:
            grouped.setdefault(result.get(key), []).append(result)
        return grouped

    def fetch_contract(
        self,
        dataset_identifier: DatasetIdentifier,
        contract_type: Optional[ContractType] = None,
        created_after: Optional[datetime] = None,
    ) -> str:
        filter_msg_list = []
        if contract_type is not None:
            filter_msg_list.append(f"contract type '{str(contract_type)}'")
        if created_after is not None:
            filter_msg_list.append(f"created after '{str(created_after)}'")
        filter_msg = f" with filter(s) {', '.join(filter_msg_list)}" if filter_msg_list else ""
        logger.info(
            f"{Emoticons.SCROLL} Fetching contract from Soda Cloud for dataset '{dataset_identifier.to_string()}'{filter_msg}"
        )
        and_expressions = [
            {
                "type": "equals",
                "left": {"type": "columnValue", "columnName": "identifier"},
                "right": {"type": "string", "value": dataset_identifier.to_string()},
            }
        ]
        if contract_type:
            and_expressions.append(
                {
                    "type": "equals",
                    "left": {"type": "columnValue", "columnName": "contractType"},
                    "right": {"type": "string", "value": contract_type.value},
                }
            )
        if created_after:
            and_expressions.append(
                {
                    "type": "greaterThanEqual",
                    "left": {"type": "columnValue", "columnName": "created"},
                    "right": {"type": "timestamp", "value": created_after},
                }
            )

        request = {"type": "sodaCoreContracts", "filter": {"type": "and", "andExpressions": and_expressions}}
        response = self._require_response(self._execute_query(request, request_log_name="fetch_contract"))
        response_dict = response.json()

        if response.status_code != 200 or response_dict.get("results", None) is None:
            raise SodaCloudException(
                f"Failed to retrieve contract contents for dataset '{dataset_identifier.to_string()}'{filter_msg}: {response_dict['message']}"
            )

        results = response_dict.get("results")
        if len(results) == 0:
            raise SodaCloudException(f"No contract found for dataset '{dataset_identifier.to_string()}'{filter_msg}.")
        if len(results) > 1:
            raise SodaCloudException(
                f"Multiple contracts found for dataset '{dataset_identifier.to_string()}'{filter_msg} while expecting exactly one."
            )

        return results[0].get("contents")

    def poll_contract_skeleton_generation(
        self, dataset_identifier: DatasetIdentifier, blocking_timeout_in_minutes: int
    ) -> ContractSkeletonGenerationState:
        start_time = datetime.now(tz=timezone.utc)
        blocking_timeout = start_time + timedelta(minutes=blocking_timeout_in_minutes)
        attempt = 0
        time_to_wait_in_seconds: float = 5

        while datetime.now(tz=timezone.utc) < blocking_timeout:
            attempt += 1
            max_wait: timedelta = blocking_timeout - datetime.now(tz=timezone.utc)
            logger.debug(
                f"Asking Soda Cloud if a contract has been generated for dataset {dataset_identifier.to_string()} after {start_time}. Attempt {attempt}. Max wait: {max_wait}"
            )
            contract_skeleton_generation_state, next_poll_time_str = self._get_contract_skeleton_generation_state(
                dataset_identifier=dataset_identifier, created_after=start_time
            )

            if contract_skeleton_generation_state != ContractSkeletonGenerationState.PENDING:
                return contract_skeleton_generation_state

            if next_poll_time_str:
                logger.debug(
                    f"Soda Cloud suggested to ask contract skeleton generation for dataset {dataset_identifier.to_string()} status again at '{next_poll_time_str}' "
                    f"via header X-Soda-Next-Poll-Time"
                )
                next_poll_time: Optional[datetime] = convert_str_to_datetime(next_poll_time_str)
                if isinstance(next_poll_time, datetime):
                    now = datetime.now(tz=timezone.utc)
                    time_to_wait = next_poll_time - now
                    time_to_wait_in_seconds = time_to_wait.total_seconds()
                else:
                    time_to_wait_in_seconds = 60

            if time_to_wait_in_seconds > 0:
                logger.debug(
                    f"Sleeping {time_to_wait_in_seconds} seconds before asking "
                    f"Soda Cloud contract skeleton generation for dataset {dataset_identifier.to_string()} status again in ."
                )
                sleep(time_to_wait_in_seconds)

        raise FailedContractSkeletonGenerationException(
            f"Contract skeleton generation for dataset {dataset_identifier.to_string()} timed out after {blocking_timeout_in_minutes} minutes."
        )

    def _get_contract_skeleton_generation_state(
        self, dataset_identifier: DatasetIdentifier, created_after: datetime
    ) -> tuple[Optional[ContractSkeletonGenerationState], Optional[str]]:
        request = {
            "type": "sodaCoreContractSkeletonGenerationState",
            "datasetIdentifier": dataset_identifier.to_string(),
            "lastUpdatedAfter": created_after,
        }
        response = self._execute_query(request, request_log_name="get_contract_skeleton_generation_state")

        if response is None:
            logger.error("Failed to poll contract skeleton generation state.")
            return None, None

        logger.debug(f"Soda Cloud responded with {json.dumps(dict(response.headers))}\n{response.text}")
        if response.status_code != 200:
            error_details = response.json().get("message", response.text)
            raise SodaCloudException(error_details)

        response_body_dict: dict = response.json()
        if "state" not in response_body_dict:
            return None, response.headers.get("X-Soda-Next-Poll-Time", None)

        contract_skeleton_generation_state = ContractSkeletonGenerationState.from_value(response_body_dict["state"])
        logger.info(
            f"Contract skeleton generation for dataset {dataset_identifier.to_string()} has state '{contract_skeleton_generation_state}'"
        )

        return contract_skeleton_generation_state, response.headers.get("X-Soda-Next-Poll-Time", None)

    def _poll_remote_scan_finished(
        self, scan_id: str, blocking_timeout_in_minutes: int
    ) -> tuple[bool, Optional[str], Optional[RemoteScanStatus]]:
        """
        Returns a tuple of 2 values:
        * A boolean indicating if the scan finished (true means scan finished. false means there was a timeout or retry exceeded)
        * The Soda Cloud URL that navigates to the scan.  If it was obtained from Soda Cloud.
        """

        blocking_timeout = datetime.now() + timedelta(minutes=blocking_timeout_in_minutes)
        attempt = 0
        while datetime.now() < blocking_timeout:
            attempt += 1
            max_wait: timedelta = blocking_timeout - datetime.now()
            logger.debug(
                f"Asking Soda Cloud if scan {scan_id} is already completed. Attempt {attempt}. Max wait: {max_wait}"
            )
            try:
                response = self._get_scan_status(scan_id)
                logger.debug(f"Soda Cloud responded with {json.dumps(dict(response.headers))}\n{response.text}")
            except Exception as e:
                logger.warning(f"Failed to poll the status of scan {scan_id}, retrying: {e}")
                sleep(_DEFAULT_POLL_INTERVAL_SECONDS)
                continue
            if not response:
                logger.warning(f"Failed to poll the status of scan {scan_id}, retrying. Response: {response}")
                sleep(_DEFAULT_POLL_INTERVAL_SECONDS)
                continue

            response_body_dict: Optional[dict] = _parse_json_dict(response)
            contract_dataset_cloud_url: Optional[str] = (
                response_body_dict.get("contractDatasetCloudUrl") if response_body_dict else None
            )

            state_value: Optional[str] = response_body_dict.get("state") if response_body_dict else None
            scan_state: Optional[RemoteScanStatus] = None
            if state_value is None:
                logger.warning(f"Status response for scan {scan_id} carries no state, retrying")
            else:
                try:
                    scan_state = RemoteScanStatus.from_value(state_value)
                except ValueError:
                    # A state this client does not know is treated as not final: keep polling
                    # until Cloud reports one it does know, or the deadline passes.
                    logger.warning(f"Scan {scan_id} has unknown state '{state_value}', treating it as not final")

            if scan_state is not None:
                logger.info(f"Scan {scan_id} has state '{scan_state.value_}'")
                if scan_state.is_final_state:
                    return True, contract_dataset_cloud_url, scan_state

            time_to_wait_in_seconds: float = _DEFAULT_POLL_INTERVAL_SECONDS
            next_poll_time_str = response.headers.get("X-Soda-Next-Poll-Time")
            if next_poll_time_str:
                logger.debug(
                    f"Soda Cloud suggested to ask scan {scan_id} status again at '{next_poll_time_str}' "
                    f"via header X-Soda-Next-Poll-Time"
                )
                next_poll_time: datetime = convert_str_to_datetime(next_poll_time_str)
                if isinstance(next_poll_time, datetime):
                    now = datetime.now(timezone.utc)
                    time_to_wait = next_poll_time - now
                    time_to_wait_in_seconds = time_to_wait.total_seconds()
                else:
                    time_to_wait_in_seconds = 60
            if time_to_wait_in_seconds > 0:
                logger.debug(
                    f"Sleeping {time_to_wait_in_seconds} seconds before asking "
                    f"Soda Cloud scan {scan_id} status again in ."
                )
                sleep(time_to_wait_in_seconds)

        return False, None, None

    def _get_scan_status(self, scan_id: str) -> Response:
        return self._execute_rest_get(
            relative_url_path=f"scans/{scan_id}",
            request_log_name="get_scan_status",
        )

    def _get_scan_logs(self, scan_id: str) -> Response:
        return self._execute_rest_get(
            relative_url_path=f"scans/{scan_id}/logs",
            request_log_name="get_scan_logs",
        )

    def _execute_query(self, query_json_dict: dict, request_log_name: str) -> Optional[Response]:
        """Issue a CQRS query to Soda Cloud.

        Returns the ``Response``, or ``None`` if the request could not be completed
        (e.g. ``_execute_cqrs_request`` hit an unexpected error). Callers must handle ``None``.
        """
        # Copy so the auth token injected downstream doesn't mutate the caller's dict.
        return self._execute_cqrs_request(
            request_type="query", request_log_name=request_log_name, request_body=query_json_dict.copy(), is_retry=True
        )

    def execute_command(
        self, command_json_dict: dict, response_model: type[ResponseModel], *, request_log_name: str
    ) -> ResponseModel:
        """Issue a CQRS command and return the body of a successful answer validated as ``response_model``.
        The command is sent from a deep copy, so the caller's dict and the values nested in it are left as
        they were.

        Raises ``SodaCloudRequestException`` when Soda Cloud answers with an error status, with
        the status and Soda Cloud's error code, so a caller can map a feature-specific code, and
        Soda Cloud's message in its text when the answer has one. Core
        has already logged the error answer at ERROR, so inside an active ``Logs`` it counts as an
        error even when the caller recovers. Raises ``SodaCloudException`` when core got no answer
        it could read: the request raised, which includes a request that was never sent, such as a
        payload core cannot serialize, and core logged the cause at ERROR; or a successful answer
        does not validate as ``response_model``. A refused API key raises
        ``SodaCloudAuthenticationFailedException`` instead, which is a ``SodaCoreException`` and not a
        ``SodaCloudException``, so catch it separately.
        """
        return self._read_request_answer(
            self._execute_command(copy.deepcopy(command_json_dict), request_log_name), response_model
        )

    def execute_query(
        self, query_json_dict: dict, response_model: type[ResponseModel], *, request_log_name: str
    ) -> ResponseModel:
        """Issue a CQRS query and return the body of a successful answer validated as ``response_model``.

        Copies and fails as :meth:`execute_command` does.
        """
        return self._read_request_answer(
            self._execute_query(copy.deepcopy(query_json_dict), request_log_name), response_model
        )

    def _require_response(self, response: Optional[Response]) -> Response:
        # _execute_cqrs_request returns None after logging a request that raised.
        if response is None:
            raise SodaCloudException(f"The request to Soda Cloud at {self.host} did not complete")
        return response

    def _read_request_answer(self, response: Optional[Response], response_model: type[ResponseModel]) -> ResponseModel:
        response = self._require_response(response)
        try:
            body = response.json()
        except ValueError:
            body = None
        if not response.ok:
            error = body if isinstance(body, dict) else {}
            # Soda Cloud's own message only: a raw body can be a whole gateway page.
            message = error.get("message")
            raise SodaCloudRequestException(
                f"Soda Cloud at {self.host} answered with status {response.status_code}"
                + (f": {message}" if message else ""),
                status=response.status_code,
                code=error.get("code"),
            )
        try:
            return response_model.model_validate(body)
        except ValidationError as exc:
            # A body that is not JSON, such as a gateway page, goes to the console; a JSON one may carry values
            # that should stay off it.
            log = logger.warning if body is None else logger.debug
            log(
                "Soda Cloud's answer does not fit %s (status %s). First 500 chars: %s",
                response_model.__name__,
                response.status_code,
                response.text[:500],
            )
            raise SodaCloudException(
                f"Soda Cloud at {self.host} sent an answer this version of Soda cannot read"
            ) from exc

    def execute_dataset_query(
        self,
        query_type: str,
        dataset_identifier: str,
        request_log_name: str,
        error_codes: Optional[dict[str, type[SodaCloudException]]] = None,
    ) -> dict:
        """Issue a dataset-scoped CQRS query and return the parsed JSON body.

        Builds the standard ``{type, dataset: {datasource, prefixes, name}}`` envelope,
        issues it through :meth:`_execute_query`, and maps the failures every dataset
        query shares to typed exceptions: a missing data source or dataset
        (``datasource_not_found`` / ``dataset_not_found``), any non-200 status, and
        missing or non-JSON response bodies (e.g. a gateway HTML error page).

        Feature-specific 400 codes can be mapped via ``error_codes`` (e.g.
        ``{"contract_not_found": ContractNotFoundException}``); payload extraction
        stays with the caller.

        The failures mapped here raise a ``DatasetQueryException``, whose ``reason``
        leaves the dataset out for a caller that names it itself.
        """
        parsed = DatasetIdentifier.parse(dataset_identifier)
        response = self._execute_query(
            {
                "type": query_type,
                "dataset": {
                    "datasource": parsed.data_source_name,
                    "prefixes": parsed.prefixes,
                    "name": parsed.dataset_name,
                },
            },
            request_log_name=request_log_name,
        )
        if response is None:
            raise DatasetQueryException(
                f"No response from Soda Cloud for '{query_type}' on dataset '{dataset_identifier}'",
                reason="no response from Soda Cloud",
            )

        body = self._parse_json_body(response)

        if response.status_code == 400:
            exception_type = {
                "datasource_not_found": DataSourceNotFoundException,
                "dataset_not_found": DatasetNotFoundException,
                **(error_codes or {}),
            }.get(body.get("code"))
            if exception_type is not None:
                raise exception_type(parsed)

        if response.status_code != 200:
            detail = body.get("message") or body.get("code") or response.text
            raise DatasetQueryException(
                f"Failed '{query_type}' for dataset '{dataset_identifier}': {detail or response.status_code}",
                reason=f"Soda Cloud returned status {response.status_code}" + (f": {detail}" if detail else ""),
            )

        return body

    @staticmethod
    def _parse_json_body(response: Response) -> dict:
        """Best-effort parse of a Soda Cloud JSON response body.

        Returns an empty dict for missing, non-JSON, or non-object bodies so callers
        can safely use ``.get(...)`` without risking ``JSONDecodeError``/``AttributeError``
        on gateway error pages (HTML/plain text).
        """
        try:
            body = response.json()
        except (json.JSONDecodeError, ValueError):
            logger.warning(
                "Soda Cloud returned a non-JSON response body (status %s); treating it as empty. First 500 chars: %s",
                response.status_code,
                response.text[:500],
            )
            return {}
        return body if isinstance(body, dict) else {}

    def _execute_command(self, command_json_dict: dict, request_log_name: str) -> Optional[Response]:
        # Copy so the auth token injected downstream doesn't mutate the caller's dict, as _execute_query does.
        return self._execute_cqrs_request(
            request_type="command",
            request_log_name=request_log_name,
            request_body=command_json_dict.copy(),
            is_retry=True,
        )

    def _execute_cqrs_request(
        self,
        request_type: str,
        request_log_name: str,
        request_body: dict,
        is_retry: bool,
        deferral_deadline: Optional[float] = None,
    ) -> Optional[Response]:
        try:
            request_body["token"] = self._get_token()
            log_body_text: str = json.dumps(to_jsonnable(request_body), indent=2)
            logger.debug(
                f"Sending {request_type} {request_log_name} to Soda Cloud with body: {self._clean_request_from_private_info(log_body_text)}"
            )
            if deferral_deadline is None:
                # One budget per request: the retry after a re-login below is handed this same deadline.
                deferral_deadline = monotonic() + deferral_budget_seconds()
            response: Response = self._post_waiting_while_deferred(
                url=f"{self.api_url}/{request_type}",
                request_body=request_body,
                request_log_name=request_log_name,
                deferral_deadline=deferral_deadline,
                retry_any_transport_error=request_type == "query" or is_idempotent_command(request_body),
            )

            trace_id: str = response.headers.get("X-Soda-Trace-Id", "N/A")
            if response.status_code == 401 and is_retry:
                logger.debug(
                    f"Soda Cloud authentication failed for {request_type} {request_log_name}. "
                    f"Probably token expired. Re-authenticating... | X-Soda-Trace-Id:{trace_id}"
                )
                self.token = None
                response = self._execute_cqrs_request(
                    request_type=request_type,
                    request_log_name=request_log_name,
                    request_body=request_body,
                    is_retry=False,
                    deferral_deadline=deferral_deadline,
                )
            elif not response.ok:
                try:
                    response_data = response.json()
                    message = response_data.get("message", "N/A")
                    code = response_data.get("code", "N/A")
                except json.JSONDecodeError:
                    # Fallback for non-JSON responses (e.g., HTML/plain-text error pages)
                    message = response.text
                    code = None

                logger.error(
                    f"Soda Cloud error for {request_type} '{request_log_name}':\n"
                    f"Status Code: {response.status_code}\n"
                    f"Message: '{message}' | Response Code: '{code}' | Trace Id: {trace_id}"
                )
                logger.debug(f"Response_text:\n{response.text}")
            else:
                logger.debug(
                    f"{Emoticons.OK_HAND} Soda Cloud {request_type} {request_log_name} OK | X-Soda-Trace-Id:{trace_id}"
                )

            return response
        except SodaCloudAuthenticationFailedException:
            raise
        except TRANSIENT_TRANSPORT_ERRORS:
            # _post_retrying_transport_errors already logged the failure, with the number of attempts.
            return None
        except Exception as e:
            logger.error(
                msg=f"Error while executing Soda Cloud {request_type} {request_log_name}",
                exc_info=True,
            )

    def _clean_request_from_private_info(self, json_str: str) -> str:
        regex = re.compile(r'"token":\s*"[^"]+"')
        return regex.sub(r'"token": "****"', json_str)

    def _post_waiting_while_deferred(
        self,
        url: str,
        request_body: dict,
        request_log_name: str,
        deferral_deadline: float,
        retry_any_transport_error: bool = False,
    ) -> Response:
        """Posts the request; on 429 Soda Cloud has done no work yet, so wait for Retry-After (plus a
        little jitter so many clients do not all resend at the same moment) and send the same body
        again, until the deferral deadline passes. The last 429 is then returned and handled like any
        other error."""
        attempts: int = 0
        waited_seconds: float = 0.0
        while True:
            attempts += 1
            response: Response = self._post_retrying_transport_errors(
                request_log_name=request_log_name,
                retry_any_transport_error=retry_any_transport_error,
                url=url,
                headers=self.headers,
                json=request_body,
            )
            if response.status_code != 429:
                if attempts > 1 and response.ok:
                    logger.info(
                        f"Soda Cloud accepted {request_log_name} after waiting {waited_seconds:.1f}s ({attempts} tries)"
                    )
                return response
            remaining_budget_seconds: float = deferral_deadline - monotonic()
            if remaining_budget_seconds <= 0:
                budget_seconds: float = deferral_budget_seconds()
                logger.error(
                    f"Soda Cloud was still busy after {budget_seconds:.0f}s, giving up on {request_log_name}. "
                    f"Set {DEFERRAL_BUDGET_ENV_VAR} to wait longer."
                )
                return response
            wait_seconds: float = min(
                retry_after_seconds(response) * random.uniform(1.0, 1.3), remaining_budget_seconds
            )
            logger.info(f"Soda Cloud is busy, sending {request_log_name} again in {wait_seconds:.1f}s")
            sleep(wait_seconds)
            waited_seconds += wait_seconds

    def _post_retrying_transport_errors(
        self, request_log_name: str, retry_any_transport_error: bool, **kwargs
    ) -> Response:
        """Posts the request; when the connection fails (TRANSIENT_TRANSPORT_ERRORS) the same request is
        sent again after a short backoff, at most len(TRANSPORT_RETRY_DELAYS_SECONDS) more times. With
        retry_any_transport_error False the request is only sent again when it never left this machine,
        because Soda Cloud may otherwise already have processed it. The last error is logged and raised."""
        attempts: int = 0
        while True:
            attempts += 1
            try:
                response: Response = self._http_post(request_log_name=request_log_name, **kwargs)
            except TRANSIENT_TRANSPORT_ERRORS as e:
                may_resend: bool = retry_any_transport_error or failed_before_sending(e)
                if may_resend and attempts <= len(TRANSPORT_RETRY_DELAYS_SECONDS):
                    wait_seconds: float = TRANSPORT_RETRY_DELAYS_SECONDS[attempts - 1] * random.uniform(1.0, 1.3)
                    logger.info(
                        f"Connection to Soda Cloud failed for {request_log_name} ({type(e).__name__}), "
                        f"sending it again in {wait_seconds:.1f}s"
                    )
                    sleep(wait_seconds)
                    continue
                if may_resend:
                    logger.error(
                        f"Connection to Soda Cloud failed for {request_log_name}, giving up after {attempts} "
                        f"attempts: {type(e).__name__}: {e}"
                    )
                else:
                    logger.error(
                        f"Connection to Soda Cloud failed for {request_log_name} after {attempts} attempt(s): "
                        f"{type(e).__name__}: {e}. Not sending it again, because Soda Cloud may already "
                        f"have processed it."
                    )
                raise
            if attempts > 1:
                logger.info(f"Soda Cloud answered {request_log_name} after {attempts} attempts")
            return response

    def _http_post(self, request_log_name: str = None, **kwargs) -> Response:
        kwargs.setdefault("timeout", (SODA_CLOUD_CONNECT_TIMEOUT_SECONDS, SODA_CLOUD_READ_TIMEOUT_SECONDS))
        return requests.post(**kwargs)

    def _execute_rest_get(self, relative_url_path: str, request_log_name: str, is_retry: bool = False) -> Response:
        credentials_plain = f"{self.api_key_id}:{self.api_key_secret}"
        credentials_encoded = base64.b64encode(credentials_plain.encode()).decode()

        headers = self.request_headers(
            {
                "Authorization": f"Basic {credentials_encoded}",
                "Accept": "application/json",
            }
        )

        url: str = f"{self.api_url}/v1/{relative_url_path}"
        logger.debug(f"Sending GET {url} request to Soda Cloud")
        response: Response = self._http_get(url=url, headers=headers)

        trace_id: str = response.headers.get("X-Soda-Trace-Id")

        if response.status_code == 401:
            logger.error(
                f"Soda Cloud authentication failed when executing GET '{url}'. Check your API key and secret. | "
                f"X-Soda-Trace-Id:{trace_id}"
            )
        elif not response.ok:
            logger.warning(
                f"Soda Cloud error for {request_log_name} | status_code:{response.status_code} | "
                f"X-Soda-Trace-Id:{trace_id} | response_text:{response.text}"
            )
        else:
            logger.debug(f"{Emoticons.OK_HAND} Soda Cloud {request_log_name} OK | X-Soda-Trace-Id:{trace_id}")

        return response

    def _http_get(self, **kwargs) -> Response:
        kwargs.setdefault("timeout", (SODA_CLOUD_CONNECT_TIMEOUT_SECONDS, SODA_CLOUD_READ_TIMEOUT_SECONDS))
        return requests.get(**kwargs)

    def _get_token(self) -> str:
        if not self.token:
            login_command = {"type": "login"}
            if self.api_key_id and self.api_key_secret:
                login_command["apiKeyId"] = self.api_key_id
                login_command["apiKeySecret"] = self.api_key_secret
            else:
                raise RuntimeError("No API KEY and/or SECRET provided ")

            login_response = self._post_retrying_transport_errors(
                request_log_name="get_token",
                retry_any_transport_error=is_idempotent_command(login_command),
                url=f"{self.api_url}/command",
                headers=self.headers,
                json=login_command,
            )
            if login_response.status_code != 200:
                raise SodaCloudAuthenticationFailedException(
                    "Soda Cloud authentication failed. The provided API keys are unknown or invalid. "
                    "Please verify your credentials."
                )
            login_response_json = login_response.json()

            self.token = login_response_json.get("token")
            assert self.token, "No token in login response?!"
        return self.token

    def send_failed_rows_diagnostics(self, scan_id: str, failed_rows_diagnostics: list[FailedRowsDiagnostic]):
        print(f"TODO sending failed rows diagnostics for scan {scan_id} to Soda Cloud: {failed_rows_diagnostics}")

    def migration_create(self, v4_datasource_name: str, v3_dataset_ids: list[str]) -> str:
        logger.info(
            f"Creating migration to datasource '{v4_datasource_name}' for datasets with ids: {v3_dataset_ids[:10]}{'...' if len(v3_dataset_ids) > 10 else ''}"
        )

        request = {
            "type": "sodaCoreV3MigrationCreate",
            "v3DatasetIds": v3_dataset_ids,
            "v4DatasourceName": v4_datasource_name,
        }
        response = self._require_response(self._execute_command(request, request_log_name="create_migration"))
        response_dict = response.json()

        if not response.ok or response_dict.get("v3MigrationId", None) is None:
            raise SodaCloudException(f"Failed to start migration.': {response_dict['message']}")

        migration_id = response_dict.get("v3MigrationId")
        logger.info(f"Migration created with id: {migration_id}")

        return migration_id

    def migration_upload_contracts(self, migration_id: str, contracts: list["ContractMigration"]) -> None:
        logger.info(f"Uploading {len(contracts)} contracts for migration {migration_id}")

        request = {
            "type": "sodaCoreV3MigrationUploadContracts",
            "v3MigrationId": migration_id,
            "generatedContracts": [c.model_dump(by_alias=True) for c in contracts],
        }
        response = self._require_response(self._execute_command(request, request_log_name="upload_migration_contracts"))
        response.json()  # verify response is in JSON format

        if not response.ok:
            raise SodaCloudException(f"Failed to upload migration contracts: {response}")

        logger.info(f"Uploaded {len(contracts)} contracts for migration {migration_id}")

    def migration_poll_status(self, migration_id: str, blocking_timeout_in_minutes: int = 60) -> MigrationStatus:
        logger.info(f"Polling migration status for migration {migration_id}")

        blocking_timeout = datetime.now() + timedelta(minutes=blocking_timeout_in_minutes)
        attempt = 0
        while datetime.now() < blocking_timeout:
            attempt += 1
            max_wait: timedelta = blocking_timeout - datetime.now()
            logger.debug(f"Polling for migration '{migration_id}' status.  Attempt {attempt}. Max wait: {max_wait}")
            response = self._get_migration_status(migration_id)
            if not response:
                logger.error(f"Failed to poll remote migration status. " f"Response: {response}")
                continue
            logger.debug(f"Migration status response: {json.dumps(response.text)}")

            response_body_dict: Optional[dict] = response.json() if response else None

            if "migration" not in response_body_dict or "state" not in response_body_dict["migration"]:
                logger.debug("Unable to parse the Cloud response. Retry in 5 seconds.")
                sleep(5)
                continue

            migration_state = MigrationStatus.from_value(response_body_dict["migration"]["state"])

            logger.info(f"Migration {migration_id} has state '{migration_state.value}'")

            if migration_state.is_publish_final_state:
                return migration_state

            time_to_wait_in_seconds: float = 5
            next_poll_time_str = response.headers.get("X-Soda-Next-Poll-Time")
            if next_poll_time_str:
                logger.debug(f"X-Soda-Next-Poll-Time: '{next_poll_time_str}'")
                next_poll_time: datetime = convert_str_to_datetime(next_poll_time_str)
                if isinstance(next_poll_time, datetime):
                    now = datetime.now(timezone.utc)
                    time_to_wait = next_poll_time - now
                    time_to_wait_in_seconds = time_to_wait.total_seconds()
                else:
                    time_to_wait_in_seconds = 60
            if time_to_wait_in_seconds > 0:
                logger.info(f"Polling for status in {time_to_wait_in_seconds} seconds.")
                sleep(time_to_wait_in_seconds)

    def _get_migration_status(self, migration_id: str) -> Response:
        return self._execute_query(
            request_log_name="migration_poll_status",
            query_json_dict={
                "type": "sodaCoreV3Migration",
                "v3MigrationId": migration_id,
            },
        )

    def migration_get_datasets(self, migration_id: str) -> list:
        logger.info(f"Getting datasets for migration {migration_id}")

        request = {
            "type": "sodaCoreV3DatasetMigrations",
            "filter": {
                "type": "equals",
                "left": {"type": "columnValue", "columnName": "v3MigrationId"},
                "right": {"type": "string", "value": migration_id},
            },
        }
        response = self._require_response(self._execute_query(request, request_log_name="get_migration_datasets"))
        response_dict = response.json()

        if not response.ok or response_dict.get("results", None) is None:
            raise SodaCloudException(f"Failed to get migration datasets.': {response_dict['message']}")

        datasets_json = response_dict.get("results", [])

        return datasets_json

    def migration_fail_contract_generation(self, migration_id: str, error: str = "") -> None:
        logger.info(f"Failing contract generation for migration '{migration_id}'")

        request = {
            "type": "sodaCoreV3MigrationFailContractGeneration",
            "migrationId": migration_id,
            "error": {
                "message": error,
            },
        }
        response = self._require_response(self._execute_command(request, request_log_name="fail_contract_generation"))
        response_dict = response.json()

        if not response.ok:
            raise SodaCloudException(f"Failed to fail contract generation: {response_dict['message']}")

        logger.info(f"Migration {migration_id} failed")

    def post_processing_update(
        self,
        stage: str,
        scan_id: str,
        state: PostProcessingStageState,
        error: Optional[str] = None,
        records_written: Optional[int] = None,
    ):
        logger.info(f"Updating post processing stage '{stage}' to state '{state.value}' for scan {scan_id}")

        request = {
            "type": "sodaCorePostProcessingUpdate",
            "scanId": scan_id,
            "name": stage,
            "state": state.value,
        }
        if error:
            request["error"] = error
        if records_written is not None:
            request["recordsWritten"] = records_written
        response = self._require_response(self._execute_command(request, request_log_name="post_processing_update"))
        response.json()  # verify response is in JSON format

        if response.status_code != 200:
            raise SodaCloudException(f"Failed to update post processing stage: {response}")

        logger.info(f"Updated post processing stage '{stage}' to state '{state.value}' for scan {scan_id}")

    def logs_batch(self, scan_reference: str, body: str):
        return self._post_log_batch(
            url=f"{self.api_url}/logs/{scan_reference}/batchV3",
            body=body,
            request_log_name="logs_batch",
        )

    def logs_batch_v4(self, scan_id: str, body: str):
        return self._post_log_batch(
            url=f"{self.api_url}/logs/{scan_id}/batchV4",
            body=body,
            request_log_name="logs_batch_v4",
        )

    def _post_log_batch(self, url: str, body: str, request_log_name: str) -> Response:
        """POST one jsonl log batch, re-authenticating once on a 401: the token can expire
        mid-run on a long scan, and unlike the command path these REST uploads have no other
        recovery."""
        response = self._http_post(
            url=url,
            headers=self.request_headers({"Authorization": self._get_token(), "Content-Type": "application/jsonlines"}),
            data=body,
            request_log_name=request_log_name,
        )
        if response.status_code == 401:
            logger.debug(
                f"Soda Cloud authentication failed for {request_log_name}. "
                f"Probably token expired. Re-authenticating..."
            )
            self.token = None
            response = self._http_post(
                url=url,
                headers=self.request_headers(
                    {"Authorization": self._get_token(), "Content-Type": "application/jsonlines"}
                ),
                data=body,
                request_log_name=request_log_name,
            )
        return response


def to_jsonnable(o: Any, remove_null_values_in_dicts: bool = True) -> object:
    if o is None or isinstance(o, str) or isinstance(o, int) or isinstance(o, float) or isinstance(o, bool):
        return o
    if isinstance(o, dict):
        for key in list(o.keys()):
            value = o[key]
            if value is not None:
                update = False
                if not isinstance(key, str):
                    del o[key]
                    key = str(key)
                    update = True

                jsonnable_value = to_jsonnable(value)
                if value is not jsonnable_value:
                    value = jsonnable_value
                    update = True
                if update:
                    o[key] = value
            elif remove_null_values_in_dicts:
                del o[key]
        return o
    if isinstance(o, tuple):
        return to_jsonnable(list(o))
    if isinstance(o, list):
        for i in range(len(o)):
            element = o[i]
            jsonnable_element = to_jsonnable(element)
            if element is not jsonnable_element:
                o[i] = jsonnable_element
        return o
    if isinstance(o, Decimal):
        return float(o)
    if isinstance(o, datetime):
        return convert_datetime_to_str(o)
    if isinstance(o, date):
        # Not strftime("%Y-%m-%d"): C strftime does not zero-pad years < 1000 on glibc.
        return o.isoformat()
    if isinstance(o, time):
        return o.strftime("%H:%M:%S")
    if isinstance(o, timedelta):
        return str(o)
    if isinstance(o, Enum):
        return o.value
    if isinstance(o, Exception):
        return str(o)
    raise RuntimeError(f"Do not know how to jsonize {o} ({type(o)})")


def _build_check_results_cloud_json_dicts(
    contract_verification_result: ContractVerificationResult,
    wire_source: str = "soda-contract",
) -> Optional[list[dict]]:
    check_results: Optional[list[CheckResult]] = contract_verification_result.check_results
    contract: Contract = contract_verification_result.check_collection
    if not check_results:
        return None
    check_dicts: list[dict] = []
    for check_result in check_results:
        # Per-CheckResult override hook (see CheckResult.build_soda_cloud_check_dict):
        # a non-None return is used as-is; the base class returns None.
        override_dict: Optional[dict] = check_result.build_soda_cloud_check_dict(
            contract=contract, wire_source=wire_source
        )
        if override_dict is not None:
            check_dicts.append(override_dict)
        else:
            check_dicts.append(
                _build_check_result_cloud_dict(contract=contract, check_result=check_result, wire_source=wire_source)
            )
    return check_dicts


def build_scan_definition_name(
    soda_qualified_dataset_name: Optional[str],
    scan_definition_suffix: Optional[str] = None,
) -> str:
    """The scan-definition name a check-collection run registers under:
    SODA_SCAN_DEFINITION when set, otherwise derived from the dataset's
    qualified name. Public because batched-ingestion flows need the name
    before any result exists (``sodaCoreScanStart`` requires it).
    """
    scan_definition_name: str = os.environ.get("SODA_SCAN_DEFINITION")
    if scan_definition_name:
        logger.debug(f"Using SODA_SCAN_DEFINITION from environment variable: {scan_definition_name}")
        return scan_definition_name
    # Fallback derives the scan-def name from the dataset's qualified name.
    # Subtypes that need a subtype-specific scan-def naming declare a
    # non-empty ``scan_definition_suffix`` on their impl; the engine
    # threads it through here. Keeps subtype literals out of soda-core
    # common.
    if scan_definition_suffix:
        return f"{soda_qualified_dataset_name}_{scan_definition_suffix}"
    return soda_qualified_dataset_name


def _build_post_processing_stages_dicts(
    contract_verification_result: ContractVerificationResult,
) -> list[Dict[str, str]]:
    # Note: CorePostProcessingStage DTO only has `name`. The server hardcodes
    # state to ONGOING on initial ingestion. State/recordsWritten are updated
    # later via the sodaCorePostProcessingUpdate command.
    if contract_verification_result and contract_verification_result.post_processing_stages:
        return [{"name": stage.name} for stage in contract_verification_result.post_processing_stages]
    else:
        return []


def _build_token_usage_dicts(contract_verification_result: ContractVerificationResult) -> list[dict]:
    if contract_verification_result and contract_verification_result.token_usage:
        return [
            {
                "promptTokens": tu.prompt_tokens,
                "completionTokens": tu.completion_tokens,
                "totalTokens": tu.total_tokens,
                "model": tu.model,
                "operation": tu.operation,
                **({"agentSource": tu.agent_source} if tu.agent_source is not None else {}),
            }
            for tu in contract_verification_result.token_usage
        ]
    return []


def _build_dataset_metadata_json_dicts(results: list[ContractVerificationResult]) -> list[dict]:
    """The ``metadata`` bucket: the column list of each dataset in this batch.

    Soda Cloud fills a dataset's column list from here, so a dataset whose only activity
    is contract verification also gets its columns. Only results that already hold the
    dataset's columns contribute one entry each (see ``CheckCollectionResult.dataset_columns``);
    the same dataset twice in one batch is sent once.

    A column without a source data type is sent by name only and logged as an error. Every
    data source fills ``ColumnMetadata.source_data_type`` when it reads the columns, so it
    signals a broken invariant. Cloud marks any column absent from ``schema`` as deleted, whereas
    a missing ``sourceDataType`` leaves the column's stored type as it is, so the column survives.
    """
    dataset_metadata: list[dict] = []
    seen_dataset_qualified_names: set[str] = set()
    for result in results:
        if not result.dataset_columns:
            continue
        # The same qualified name the checks carry as dataSource + datasetPrefix + table:
        # Cloud resolves both through one identifier converter, so they must be identical.
        dataset_qualified_name: str = result.check_collection.soda_qualified_dataset_name
        if dataset_qualified_name in seen_dataset_qualified_names:
            continue
        schema: list[dict] = []
        for column in result.dataset_columns:
            schema_element: dict = {"columnName": column.column_name}
            if column.source_data_type:
                # The type as the data source's metadata spells it, not the normalised
                # sql_data_type name: Cloud's stored column types are in that spelling. No
                # primary-key flag on purpose: contract verification has no reason to restate it.
                schema_element["sourceDataType"] = column.source_data_type
            else:
                logger.error(
                    f"Column '{column.column_name}' of dataset '{dataset_qualified_name}' has no source data "
                    f"type. It is sent to Soda Cloud by name only, so its type there stays as it was."
                )
            schema.append(schema_element)
        seen_dataset_qualified_names.add(dataset_qualified_name)
        dataset_metadata.append({"datasetQualifiedName": dataset_qualified_name, "schema": schema})
    return dataset_metadata


def _build_check_collection_results_json_dict(
    results: list[ContractVerificationResult],
    wire_source: str = "soda-contract",
    scan_definition_suffix: Optional[str] = None,
    scan_definition_name: Optional[str] = None,
    session_log_records: Optional[list[LogRecord]] = None,
) -> dict:
    """Unified ``sodaCoreInsertScanResults`` payload for N≥1 results.

    Session-level fields (scanId, definitionName, data source, dataTimestamp)
    come from the first result; per-batch fields aggregate:

    - ``scanStartTimestamp`` = min of per-result starts
    - ``scanEndTimestamp`` = max of per-result ends
    - ``hasErrors``/``hasWarnings``/``hasFailures`` = ORs over per-result flags
    - ``checks`` / ``logs`` / ``tokenUsage`` = flattened across results; ``logs``
      starts with ``session_log_records``, once
    - ``postProcessingStages`` = de-duped by name (the backend tracks
      one ONGOING stage per scan)
    - ``resultsIngestionMode`` = PARTIAL if any check across the batch is
      EXCLUDED, else FULL

    For N=1 these all degenerate to the legacy per-file shape. The only
    non-trivial conditional is the ``contract`` field, which stays null
    for non-contract sources (the backend routes by ``firstSegmentOf(checkPath)``
    once ``contract`` is null) and carries the contract-handler-routing
    payload only when ``wire_source == "soda-contract"``.
    """
    head = results[0]
    started_timestamps = [r.started_timestamp for r in results if r.started_timestamp]
    ended_timestamps = [r.ended_timestamp for r in results if r.ended_timestamp]

    checks: list[dict] = []
    for r in results:
        per_file = _build_check_results_cloud_json_dicts(r, wire_source=wire_source)
        if per_file:
            checks.extend(per_file)

    log_records: list[LogRecord] = list(session_log_records or [])
    for r in results:
        if r.log_records:
            log_records.extend(r.log_records)
    logs = _build_log_cloud_json_dicts(log_records)

    # De-dup post-processing stages by name: the backend tracks one
    # ONGOING stage per scan, not per file. For N=1 with unique stage
    # names this is a no-op identical to the legacy per-file output.
    seen_stage_names: set[str] = set()
    post_processing_stages: list[dict] = []
    for r in results:
        if not r.post_processing_stages:
            continue
        for stage in r.post_processing_stages:
            if stage.name in seen_stage_names:
                continue
            seen_stage_names.add(stage.name)
            post_processing_stages.append({"name": stage.name})

    token_usage: list[dict] = []
    for r in results:
        token_usage.extend(_build_token_usage_dicts(r))

    ingestion_mode = VerificationIngestionMode.FULL
    for r in results:
        if any(check.outcome == CheckOutcome.EXCLUDED for check in r.check_results):
            ingestion_mode = VerificationIngestionMode.PARTIAL
            break

    all_measurement_dicts: list[dict] = []
    for r in results:
        if r.measurement_dicts:
            all_measurement_dicts.extend(r.measurement_dicts)

    payload: dict = {
        "scanId": EnvConfigHelper().soda_scan_id,
        # A caller that needs the name before any result exists (a batched run, whose
        # sodaCoreScanStart carries it) resolves it once and passes it here, so the start command
        # and this payload cannot register under different scan definitions.
        "definitionName": scan_definition_name
        or build_scan_definition_name(
            head.check_collection.soda_qualified_dataset_name, scan_definition_suffix=scan_definition_suffix
        ),
        "defaultDataSource": head.data_source.name if head.data_source else None,
        "defaultDataSourceProperties": {"type": head.data_source.type} if head.data_source else None,
        "dataTimestamp": head.data_timestamp,
        "scanStartTimestamp": min(started_timestamps) if started_timestamps else head.started_timestamp,
        "scanEndTimestamp": max(ended_timestamps) if ended_timestamps else head.ended_timestamp,
        "hasErrors": any(r.has_errors for r in results)
        or any(log_record.levelno >= logging.ERROR for log_record in session_log_records or []),
        "hasWarnings": any(r.is_warned for r in results),
        "hasFailures": any(r.is_failed for r in results),
        # Empty checks list serialises as ``None`` to match the legacy
        # combined-builder behaviour the backend already accepts.
        "checks": checks if checks else None,
        "logs": logs,
        "sourceOwner": "soda-core",
        # ``contract`` is contract-handler-routing on the backend.
        # Non-null forces the contract ingestion path; null lets the
        # routing fall through to scan-def-type dispatch for
        # non-contract subtypes.
        "contract": (
            _build_contract_cloud_json_dict(head.check_collection) if wire_source == "soda-contract" else None
        ),
        "postProcessingStages": post_processing_stages,
        "resultsIngestionMode": ingestion_mode.value,
        "tokenUsage": token_usage,
        "version": PAYLOAD_VERSION,
    }
    # Normalize Decimal/datetime/tuple values to JSON-safe forms in place
    # (to_jsonnable mutates the dict and returns it); keeps ``payload`` a dict so
    # the ``metrics`` subscript-assign below is on a known-subscriptable type.
    to_jsonnable(payload)

    # Emit ``metrics`` only when non-empty: contract-only payloads must omit
    # the key entirely (not null, not []). Run the measurement dicts through
    # ``to_jsonnable`` explicitly: they are attached after the payload's own
    # ``to_jsonnable`` wrap above and can carry Decimal/datetime/timedelta
    # values, so serialising them here (rather than relying on the debug-log
    # side effect at the send site) is what keeps the send JSON-safe.
    # ``remove_null_values_in_dicts`` stays at its default True, matching the
    # null-stripping the payload dict already gets.
    if all_measurement_dicts:
        payload["metrics"] = to_jsonnable(all_measurement_dicts)

    # Emit ``metadata`` only when a dataset's columns were actually measured: an
    # empty list or an entry without columns would tell Cloud the dataset has none.
    dataset_metadata: list[dict] = _build_dataset_metadata_json_dicts(results)
    if dataset_metadata:
        payload["metadata"] = dataset_metadata

    return payload


def _build_contract_cloud_json_dict(contract: Contract):
    return {
        "fileId": contract.source.soda_cloud_file_id,
        "metadata": {
            "source": {
                "type": "local",
                # TODO: make contract metadata verification optional on BE?
                "filePath": contract.source.local_file_path or "REMOTE",
            }
        },
    }


def _build_check_result_cloud_dict(
    contract: Contract,
    check_result: CheckResult,
    wire_source: str = "soda-contract",
) -> dict:
    return {
        "identities": {"vc1": check_result.check.identity},
        # Wire path: ``Check.check_path`` is the yaml-internal ``relative_path``
        # for subtypes that emit byte-identical historical paths (contracts),
        # and the option-3 form
        # ``"{wire_source}.{collection_id}:{relative_path}"`` for subtypes that
        # need a prefix, so the backend can parse out the subtype's identifier.
        # Selector matching still uses ``check.relative_path``.
        # Falls back to ``relative_path`` when ``check_path`` is empty (the
        # dataclass default) — protects external constructors of
        # ``Check(...)`` that don't set ``check_path`` explicitly.
        "checkPath": check_result.check.check_path or check_result.check.relative_path,
        "name": check_result.check.name,
        "type": "generic",
        "checkType": check_result.check.type,
        "definition": check_result.check.definition,
        **_build_check_attributes(check_result.check.attributes).model_dump(by_alias=True),
        "location": _build_check_location(check_result),
        "dataSource": contract.data_source_name,
        "table": contract.dataset_name,
        "datasetPrefix": contract.dataset_prefix,
        "column": check_result.check.column_name,
        "outcome": check_outcome_to_soda_cloud(check_result.outcome),
        # ``wire_source`` is the literal that the Cloud backend filters on
        # — the impl class carries the value as a plain class attribute.
        # ``check.source`` is an optional per-check override exercised by
        # extensions that emit checks with a deliberate source different
        # from the parent collection; the alignment guard in
        # ``CheckCollectionImpl.verify()`` rejects the upload before this
        # code runs when the override disagrees with ``self.wire_source``.
        "source": check_result.check.source if check_result.check.source is not None else wire_source,
        "diagnostics": _build_diagnostics_json_dict(check_result),
    }


def _build_check_location(check_result: CheckResult) -> dict:
    return {
        "filePath": _build_file_path(check_result.check.location),
        "line": check_result.check.contract_file_line,
        "col": check_result.check.contract_file_column,
    }


def _build_file_path(location: Location) -> str:
    return location.file_path if isinstance(location.file_path, str) else "yamlstr.yml"


def check_outcome_to_soda_cloud(outcome: CheckOutcome) -> str:
    if outcome == CheckOutcome.PASSED:
        return "pass"
    if outcome == CheckOutcome.WARN:
        return "warn"
    elif outcome == CheckOutcome.FAILED:
        return "fail"
    elif outcome == CheckOutcome.EXCLUDED:
        return "excluded"
    return "unevaluated"


def _build_diagnostics_json_dict(check_result: CheckResult) -> Optional[dict]:
    # if check_result.outcome == CheckOutcome.EXCLUDED:
    # return None

    raw_value = (
        #  TODO: this default 0 value is here only because check.diagnostics.value is a required non-nullable field in the api.
        int(check_result.threshold_value)
        if isinstance(check_result.threshold_value, bool)
        else (check_result.threshold_value or 0)
    )
    diagnostics: dict = {
        # ``value`` (and the threshold bounds below) are converted into the measure's
        # wire unit — identity for plain numbers, milliseconds for "time".
        "value": check_result.to_soda_cloud_measure_value(raw_value),
        "fail": _build_fail_threshold(check_result),
        "warn": _build_warn_threshold(check_result),
        "v4": _build_v4_diagnostics_check_type_json_dict(check_result),
    }
    # Unit/type marker so Soda Cloud can format the value (e.g. freshness as a
    # duration rather than a raw float). Omitted for plain-number checks.
    measure: Optional[str] = check_result.get_soda_cloud_measure()
    if measure is not None:
        diagnostics["measure"] = measure
    return diagnostics


def _build_v4_diagnostics_check_type_json_dict(check_result: CheckResult) -> Optional[dict]:
    if check_result.outcome == CheckOutcome.EXCLUDED:
        # TODO: can we come up with any diagnostics for excluded checks?
        return None

    from soda_core.contracts.contract_interfaces import SodaCloudJsonable
    from soda_core.contracts.impl.check_types.freshness_check import FreshnessCheckResult
    from soda_core.contracts.impl.check_types.schema_check import SchemaCheckResult

    if check_result.autogenerate_diagnostics_payload:
        return {
            "type": to_camel_case(check_result.check.type),
            **check_result.diagnostics_to_camel_case(),
        }
    elif check_result.check.type == "missing":
        return {
            "type": check_result.check.type,
            "failedRowsCount": check_result.diagnostic_metric_values.get("missing_count"),
            "failedRowsPercent": check_result.diagnostic_metric_values.get("missing_percent"),
            "datasetRowsTested": check_result.diagnostic_metric_values.get("dataset_rows_tested"),
            "checkRowsTested": check_result.diagnostic_metric_values.get("check_rows_tested"),
            **_scope_rows_tested_json_dict(check_result),
        }
    elif check_result.check.type == "invalid":
        return {
            "type": check_result.check.type,
            "failedRowsCount": check_result.diagnostic_metric_values.get("invalid_count"),
            "failedRowsPercent": check_result.diagnostic_metric_values.get("invalid_percent"),
            "datasetRowsTested": check_result.diagnostic_metric_values.get("dataset_rows_tested"),
            "checkRowsTested": check_result.diagnostic_metric_values.get("check_rows_tested"),
            "missingCount": check_result.diagnostic_metric_values.get("missing_count"),
            **_scope_rows_tested_json_dict(check_result),
        }
    elif check_result.check.type == "duplicate":
        return {
            "type": check_result.check.type,
            "failedRowsCount": check_result.diagnostic_metric_values.get("duplicate_count"),
            "failedRowsPercent": check_result.diagnostic_metric_values.get("duplicate_percent"),
            "datasetRowsTested": check_result.diagnostic_metric_values.get("dataset_rows_tested"),
            "checkRowsTested": check_result.diagnostic_metric_values.get("check_rows_tested"),
            "missingCount": check_result.diagnostic_metric_values.get("missing_count"),
            **_scope_rows_tested_json_dict(check_result),
        }
    elif check_result.check.type == "failed_rows":
        return {
            "type": check_result.check.type,
            "failedRowsCount": check_result.diagnostic_metric_values.get("failed_rows_count"),
            "failedRowsPercent": check_result.diagnostic_metric_values.get("failed_rows_percent"),
            "datasetRowsTested": check_result.diagnostic_metric_values.get("dataset_rows_tested"),
            "checkRowsTested": check_result.diagnostic_metric_values.get("check_rows_tested"),
            **_scope_rows_tested_json_dict(check_result),
        }
    elif check_result.check.type == "aggregate":
        return {
            "type": check_result.check.type,
            "datasetRowsTested": check_result.diagnostic_metric_values.get("dataset_rows_tested"),
            "checkRowsTested": check_result.diagnostic_metric_values.get("check_rows_tested"),
            **_scope_rows_tested_json_dict(check_result),
        }
    elif check_result.check.type == "metric":
        return {
            "type": check_result.check.type,
            "datasetRowsTested": check_result.diagnostic_metric_values.get("dataset_rows_tested"),
            **_scope_rows_tested_json_dict(check_result),
        }
    elif check_result.check.type == "row_count":
        return {
            "type": check_result.check.type,
            "checkRowsTested": check_result.diagnostic_metric_values.get("check_rows_tested"),
            "datasetRowsTested": check_result.diagnostic_metric_values.get("dataset_rows_tested"),
            **_scope_rows_tested_json_dict(check_result),
        }
    elif isinstance(check_result, SchemaCheckResult):
        return {
            "type": check_result.check.type,
            "expected": [
                _build_schema_column(name, data_type) for name, data_type in check_result.expected_columns.items()
            ],
            "actual": [
                _build_schema_column(column.column_name, column.sql_data_type) for column in check_result.actual_columns
            ],
            # To be added later if we need it
            # "actualColumnsNotExpected": [...],
            # "expectedColumnsNotActual": [...],
            # "columnDataTypeMismatches": [...],
        }
    elif isinstance(check_result, FreshnessCheckResult):
        return {
            "type": "freshness",
            # Check the console logs!
            "actualTimestamp": convert_datetime_to_str(check_result.max_timestamp),
            "actualTimestampUtc": convert_datetime_to_str(check_result.max_timestamp_utc),
            "expectedTimestamp": convert_datetime_to_str(check_result.data_timestamp),
            "expectedTimestampUtc": convert_datetime_to_str(check_result.data_timestamp_utc),
            "datasetRowsTested": check_result.diagnostic_metric_values.get("dataset_rows_tested"),
            **_scope_rows_tested_json_dict(check_result),
            # We skip the checkRowsTested because it causes extra compute.
            # To be re-evaluated when we have users asking for it.
        }
    else:
        # If we have a diagnostic metric values and it implements the ISodaCloudOutput interface, use it
        # Falsy (None or empty) means there is nothing to report — a check that was never evaluated has
        # no diagnostics whatever its type, and only the branches above can read a plain dict.
        if not check_result.diagnostic_metric_values:
            return None
        if isinstance(check_result.diagnostic_metric_values, SodaCloudJsonable):
            return check_result.diagnostic_metric_values.get_soda_cloud_output()

    raise SodaException(f"Unrecognized check result type: {type(check_result)}")


def _scope_rows_tested_json_dict(check_result: CheckResult) -> dict:
    """``scopeRowsTested`` when the check result carries ``scope_rows_tested``, else nothing.

    Only a check in a declared scope carries it, so the diagnostics of every unscoped check stay as they were.
    """
    diagnostic_metric_values = check_result.diagnostic_metric_values
    if isinstance(diagnostic_metric_values, dict) and "scope_rows_tested" in diagnostic_metric_values:
        return {"scopeRowsTested": diagnostic_metric_values["scope_rows_tested"]}
    return {}


def _build_schema_column(name: str, data_type: Optional[SqlDataType]) -> dict:
    return {
        "name": name,
        # The type includes the data type parameters in round brackets eg VARCHAR(255)
        "type": data_type.get_sql_data_type_str_with_parameters() if data_type else None,
    }


def _build_fail_threshold(check_result: CheckResult) -> Optional[dict]:
    """Bounds of the fail-severity threshold, or None when the check has none.

    A single threshold with ``level: warn`` is routed to ``diagnostics.warn``
    instead — see ``_build_warn_threshold``.
    """
    threshold: Optional[Threshold] = check_result.check.threshold
    if threshold and threshold.level == "fail":
        return _build_threshold_conditions(threshold, check_result)
    return None


def _build_warn_threshold(check_result: CheckResult) -> Optional[dict]:
    """Bounds of the warn-severity threshold, or None when the check has none.

    Two sources: the dedicated ``warn_threshold`` (a threshold and its ``additional``
    threshold) and a lone primary threshold carrying ``level: warn`` (which lives in
    ``threshold``).
    """
    if check_result.check.warn_threshold:
        return _build_threshold_conditions(check_result.check.warn_threshold, check_result)
    threshold: Optional[Threshold] = check_result.check.threshold
    if threshold and threshold.level == "warn":
        return _build_threshold_conditions(threshold, check_result)
    return None


def _build_threshold_conditions(threshold: Threshold, check_result: CheckResult) -> dict:
    # The emitted conditions describe the *violating* region, so each bound flips
    # into its complement (pass ``must_be_greater_than: 10`` → violate
    # ``lessThanOrEqual: 10``).
    # Bounds are expressed in the check's native unit; convert into the measure's
    # wire unit so the chart's threshold line matches the value (ms for "time").
    # Identity for plain-number checks, so existing payloads are unchanged.
    convert = check_result.to_soda_cloud_measure_value
    return {
        "greaterThan": convert(threshold.must_be_less_than_or_equal),
        "greaterThanOrEqual": convert(threshold.must_be_less_than),
        "lessThan": convert(threshold.must_be_greater_than_or_equal),
        "lessThanOrEqual": convert(threshold.must_be_greater_than),
    }


def _map_remote_scan_status_to_contract_verification_status(
    scan_status: Optional[RemoteScanStatus],
) -> CheckCollectionStatus:
    if scan_status == RemoteScanStatus.COMPLETED:
        return CheckCollectionStatus.PASSED
    elif scan_status == RemoteScanStatus.COMPLETED_WITH_WARNINGS:
        return CheckCollectionStatus.WARNED
    elif scan_status == RemoteScanStatus.COMPLETED_WITH_FAILURES:
        return CheckCollectionStatus.FAILED
    # completedWithErrors: the engine errored. failed: the scan itself failed, which is also
    # how a runner reports an engine that errored before producing results. canceled and
    # timedOut: Cloud ended the scan without an outcome. None of these evaluated the checks,
    # so none may read as a pass, nor ``failed`` as check failures.
    return CheckCollectionStatus.ERROR


def _build_runner_execution_options(
    check_paths: Optional[list[str]], check_selectors: Optional[list[CheckSelector]]
) -> Optional[dict]:
    """The ``executionOptions`` of a runner command, or None when there is neither a check path nor a selector.

    ``checkPaths`` holds the check paths as given. ``checkFilters`` holds one filter per field and polarity, in the
    order of each pair's first selector, with its values in the order given and a repeated value once. What the CLI
    can check is checked before this runs: each selector parsed, and each scope key, a pattern included, against the
    contract files. Which fields and values the runner takes is Soda Cloud's rule: it answers this request with 400
    before it starts a scan, so nothing reaches the runner. An empty list omits its key, since Soda Cloud rejects an
    empty one.
    """
    execution_options: dict = {}
    if check_paths:
        execution_options["checkPaths"] = list(check_paths)
    values_by_field_and_polarity: dict[tuple[str, bool], list[str]] = {}
    for check_selector in check_selectors or []:
        values = values_by_field_and_polarity.setdefault((check_selector.field, bool(check_selector.negated)), [])
        if check_selector.value not in values:
            values.append(check_selector.value)
    if values_by_field_and_polarity:
        execution_options["checkFilters"] = [
            {"field": field, "values": values, "negate": negate}
            for (field, negate), values in values_by_field_and_polarity.items()
        ]
    return execution_options or None


def _parse_json_dict(response: Response) -> Optional[dict]:
    """The response body as a dict, or None when it is not JSON or not an object."""
    try:
        body = response.json()
    except ValueError:
        logger.debug(f"Soda Cloud response is not JSON: {response.text[:200]}")
        return None
    return body if isinstance(body, dict) else None


# def _build_diagnostics_column_data_type_mismatches(
#     column_data_type_mismatches: list["ColumnDataTypeMismatch"],
# ) -> list[SodaCloudSchemaDataTypeMismatch]:
#     return [
#         SodaCloudSchemaDataTypeMismatch(
#             column=column_data_type_mismatch.column,
#             expectedDataType=column_data_type_mismatch.expected_data_type,
#             actualDataType=column_data_type_mismatch.actual_data_type,
#             expectedCharacterMaximumLength=column_data_type_mismatch.expected_character_maximum_length,
#             actualCharacterMaximumLength=column_data_type_mismatch.actual_character_maximum_length,
#         )
#         for column_data_type_mismatch in column_data_type_mismatches
#     ]


def _build_log_cloud_json_dicts(log_records: Optional[list[LogRecord]]) -> Optional[list[dict]]:
    if not log_records:
        return None
    return [build_log_cloud_json_dict(log_record, index) for index, log_record in enumerate(log_records)]


def _cloud_log_level(levelno: int) -> str:
    # Soda Cloud knows only these four levels and rejects a whole command that carries another one, such as "critical".
    if levelno >= logging.ERROR:
        return "error"
    if levelno >= logging.WARNING:
        return "warning"
    if levelno >= logging.INFO:
        return "info"
    return "debug"


def build_log_cloud_json_dict(log_record: LogRecord, index: int) -> dict:
    return {
        "level": _cloud_log_level(log_record.levelno),
        "message": log_record.getMessage(),
        "timestamp": datetime.fromtimestamp(log_record.created, tz=timezone.utc),
        "index": log_record.index if hasattr(log_record, "index") else index,
        "stage": log_record.stage if hasattr(log_record, "stage") else None,
        "doc": log_record.doc if hasattr(log_record, "doc") else None,
        "exception": log_record.exception if hasattr(log_record, "exception") else None,
        "thread": log_record.thread if hasattr(log_record, "thread") else None,
        "dataset": log_record.dataset if hasattr(log_record, "dataset") else None,
        "location": (
            log_record.location.get_dict()
            if hasattr(log_record, ExtraKeys.LOCATION) and isinstance(log_record.location, Location)
            else None
        ),
    }


def _exception_to_cloud_log_dict(exception: Exception) -> dict:
    return {
        "level": "error",
        "message": f"An exception occurred: {str(exception)}",
        "timestamp": datetime.now(timezone.utc),
        "index": 0,
        "exception": str(exception),
        "location": None,
    }


def _append_exception_to_cloud_log_dicts(cloud_log_dicts: list[dict], exception: Exception) -> list[dict]:
    exc_cloud_log_dict = _exception_to_cloud_log_dict(exception)
    exc_cloud_log_dict["index"] = len(cloud_log_dicts)
    cloud_log_dicts.append(exc_cloud_log_dict)
    return cloud_log_dicts


def _build_check_attributes(data: dict[str, Any]) -> CheckAttributes:
    return CheckAttributes(check_attributes=[CheckAttribute.from_raw(k, v) for k, v in data.items()])


def determine_verification_ingestion_mode(
    contract_verification_result: ContractVerificationResult,
) -> VerificationIngestionMode:
    ingestion_mode = VerificationIngestionMode.FULL

    if any(
        check_result.outcome == CheckOutcome.EXCLUDED for check_result in contract_verification_result.check_results
    ):
        ingestion_mode = VerificationIngestionMode.PARTIAL

    return ingestion_mode


def extract_dataset_id_from_response(soda_cloud_response_json: dict, qualified_dataset_name: str) -> Optional[str]:
    """Find the dataset_id matching ``qualified_dataset_name`` in a Cloud ingestion response.

    The Cloud response carries per-check ``datasets`` entries; we walk
    them and return the ``id`` of the first dataset whose ``dqn`` matches
    the qualified name. Used by both the per-file and combined upload
    paths to stamp ``dataset_id`` on the per-file result.
    """
    for check in soda_cloud_response_json.get("checks", []):
        for dataset in check.get("datasets", []):
            dataset_dqn: Optional[str] = dataset.get("dqn")
            if dataset_dqn and dataset_dqn == qualified_dataset_name:
                return dataset.get("id")
    return None
