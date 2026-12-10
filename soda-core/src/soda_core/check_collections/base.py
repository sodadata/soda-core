"""Base classes for check-collection verification.

A check collection is one verifiable YAML file. ``CheckCollectionImpl``
is the engine. Subclasses declare four plain class attributes:

    wire_source:  str  — Cloud upload ``"source"`` literal (e.g. ``"soda-contract"``).
    display_name: str  — User-facing word in logs and errors.
    yaml_class:   type[CheckCollectionYaml]  — YAML parser used by the executor.
    result_class: type[CheckCollectionResult] — Concrete result returned by ``verify()``.

Everything else (parse columns, parse checks, resolve metrics, build queries,
execute, upload to Soda Cloud, run post-processing handlers) is inherited.
"""

from __future__ import annotations

import logging
import reprlib
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from logging import ERROR, WARNING, LogRecord
from numbers import Number
from types import MappingProxyType
from typing import Any, Iterator, Mapping, Optional

from soda_core.common.checked_dataset import CheckedDataset, parse_execution_dataset
from soda_core.common.data_source_impl import DataSourceImpl
from soda_core.common.datetime_conversions import convert_str_to_datetime
from soda_core.common.env_config_helper import EnvConfigHelper
from soda_core.common.exceptions import InvalidArgumentException, SodaCoreException
from soda_core.common.filtered_cte import build_filtered_cte
from soda_core.common.logging_constants import Emoticons, ExtraKeys, soda_logger
from soda_core.common.logs import Location, Logs, preserve_active_logs
from soda_core.common.metadata_types import ColumnMetadata, SamplerType
from soda_core.common.number_conversions import is_finite_number
from soda_core.common.redaction import RedactionPolicy
from soda_core.common.soda_cloud_converter import map_sampler_type_from_dto
from soda_core.common.soda_cloud_dto import DatasetConfigurationDTO
from soda_core.common.sql_ast import SODA_FILTERED_CTE_NAME
from soda_core.common.sql_dialect import DatasetIdentifier
from soda_core.common.yaml import CheckCollectionYamlSource, YamlObject
from soda_core.contracts.contract_verification import (
    CheckCollectionStatus,
    CheckOutcome,
    CheckResult,
    Contract,
    DataSource,
    Measurement,
    PostProcessingStage,
    ScanTokenUsage,
    SodaException,
    YamlFileContentInfo,
)
from soda_core.contracts.impl.diagnostics_warehouse_files import DiagnosticsWarehouseFiles
from soda_core.contracts.impl.scope import (
    BASE_SCOPE_KEY,
    NoScopeSupport,
    Scope,
    ScopeHandling,
    ScopeYaml,
    count_scopes_and_scoped_checks,
    scope_key_error,
)

logger: logging.Logger = soda_logger


def _skip_non_numeric_threshold_value(check_result: CheckResult, relative_path: str) -> None:
    """Report a check whose value is not a finite number as not evaluated, without the value.

    Soda Cloud types the check value as a number, and a single value it cannot carry, text or NaN
    or infinity, loses the results of the whole scan. Logged as an error, like an unsupported
    check, so the contract lands on ERROR rather than silently under-asserting.
    """
    threshold_value = check_result.threshold_value
    if threshold_value is None or is_finite_number(threshold_value):
        return
    logger.error(
        f"Not evaluating check at path '{relative_path}': its value is "
        f"{type(threshold_value).__name__} {reprlib.repr(threshold_value)}, not a finite number"
    )
    check_result.threshold_value = None
    check_result.outcome = CheckOutcome.NOT_EVALUATED


def _find_measured_dataset_columns(check_results: list[CheckResult]) -> Optional[list[ColumnMetadata]]:
    """The dataset's actual columns, if a check in this collection already measured them.

    Only the schema check reads the dataset's column list today. Without a schema check,
    or when it errored before getting the columns, there is nothing to report here and no
    query is run to go and find them.
    """
    from soda_core.contracts.impl.check_types.schema_check import SchemaCheckResult

    for check_result in check_results:
        if isinstance(check_result, SchemaCheckResult) and check_result.actual_columns:
            return check_result.actual_columns
    return None


def add_scope_rows_tested(check_impl, check_result: CheckResult, measurement_values: MeasurementValues) -> None:
    """Adds ``scope_rows_tested`` next to ``dataset_rows_tested`` for a check in a declared scope.

    Only a check that aggregates in its own scope gets it: a query-form check reads no filtered CTE, so a
    scope count would not describe its rows. Diagnostics without ``dataset_rows_tested``, empty ones
    included, stay as they are.
    """
    from soda_core.contracts.impl.contract_verification_impl import AggregationMetricImpl

    scope: Scope = check_impl.scope
    if scope.is_base or scope.row_count_metric is None:
        return
    if not any(isinstance(metric, AggregationMetricImpl) and metric.scope is scope for metric in check_impl.metrics):
        return
    values = check_result.diagnostic_metric_values
    if not isinstance(values, dict) or "dataset_rows_tested" not in values:
        return
    values["scope_rows_tested"] = measurement_values.get_value(scope.row_count_metric)


def count_check_outcomes(check_results: list[CheckResult]) -> dict[CheckOutcome, int]:
    """Counts the check results per outcome, for the summary table of a run.

    Raises ``ValueError`` on an outcome this function does not count, so a new ``CheckOutcome`` fails loudly
    here instead of going missing from the summary.
    """
    counts: dict[CheckOutcome, int] = {
        CheckOutcome.PASSED: 0,
        CheckOutcome.FAILED: 0,
        CheckOutcome.WARN: 0,
        CheckOutcome.NOT_EVALUATED: 0,
        CheckOutcome.EXCLUDED: 0,
    }
    for check_result in check_results:
        if check_result.outcome not in counts:
            raise ValueError(f"Cannot count check outcome {check_result.outcome!r} of '{check_result.check.name}'")
        counts[check_result.outcome] += 1
    return counts


@dataclass
class CheckCollectionResult:
    """Result of verifying one check-collection file.

    Holds the immutable record of a single file's verification: status,
    measurements, check results, log records, and post-processing stages.
    ``ContractVerificationResult`` is a subclass preserving the historical name.

    ``check_collection`` carries the wire-source-neutral metadata about the
    parsed file (data source name, dataset prefix, qualified name, file
    source info). The field type is still ``Contract`` until the future
    ``Contract`` → ``CheckCollection`` class rename lands; only the field
    name is neutral in this PR.
    """

    check_collection: Contract
    data_source: Optional[DataSource]
    data_timestamp: Optional[datetime]
    started_timestamp: datetime
    ended_timestamp: datetime
    status: CheckCollectionStatus
    measurements: list[Measurement]
    check_results: list[CheckResult]
    sending_results_to_soda_cloud_failed: bool
    log_records: Optional[list[LogRecord]] = None
    post_processing_stages: Optional[list[PostProcessingStage]] = None
    token_usage: Optional[list[ScanTokenUsage]] = None
    scan_id: Optional[str] = None
    # Set on ERROR-status placeholder results when the file failed before
    # producing real output (used by ``execute_check_collections`` per-item
    # error isolation). Real verifications leave this as None.
    error: Optional[BaseException] = None
    # Raw measurement dicts emitted as ``metrics: [...]`` in the scan-results
    # payload. Populated by metric-monitoring callers; contracts leave this empty.
    # list[dict] rather than list[Measurement] so callers can attach pre-serialised
    # cloud-shape dicts without depending on the engine's internal Measurement class.
    measurement_dicts: list[dict] = field(default_factory=list)
    # The dataset's actual columns, when this verification already measured them.
    # Sent to Soda Cloud in the ``metadata`` bucket, which is where Cloud reads a
    # dataset's column list from. None when nothing measured the columns, since the engine
    # never runs an extra query just to fill this in, or when publish_schema_metadata is False.
    dataset_columns: Optional[list[ColumnMetadata]] = None
    # How many scopes the file declares, and how many of its checks sit outside the base scope and in it. A check
    # whose scope names no declared scope sits outside. Counted from the parsed checks, so a run that builds no
    # check results, such as 'soda contract test', reports them too.
    number_of_scopes: int = 0
    number_of_scoped_checks: int = 0
    number_of_unscoped_checks: int = 0
    # The response code Soda Cloud gave when it rejected this result's upload with a reason the
    # customer caused (see ``CUSTOMER_CAUSED_RESULTS_REJECTION_CODES``), for example a check
    # attribute the organization does not have. None when the upload was accepted, never
    # attempted, or rejected for any other reason.
    soda_cloud_rejection_code: Optional[str] = None
    # True when Soda Cloud refused this result's upload because the user cancelled the
    # runner-created scan while it ran. The results are discarded on purpose, so the run exits
    # with its check outcome rather than ``RESULTS_NOT_SENT_TO_CLOUD``.
    soda_cloud_scan_canceled: bool = False

    def get_logs(self) -> list[str]:
        return [r.getMessage() for r in self.log_records] if self.log_records else []

    def get_logs_str(self) -> str:
        return "\n".join(self.get_logs())

    def get_errors(self) -> list[str]:
        return [r.getMessage() for r in self.log_records if r.levelno >= ERROR] if self.log_records else []

    def get_errors_str(self) -> str:
        return "\n".join(self.get_errors())

    def get_warnings(self) -> list[str]:
        return [r.getMessage() for r in self.log_records if r.levelno == WARNING] if self.log_records else []

    def get_warnings_str(self) -> str:
        return "\n".join(self.get_warnings())

    @property
    def has_errors(self) -> bool:
        return self.status is CheckCollectionStatus.ERROR

    @property
    def results_rejected_by_soda_cloud(self) -> bool:
        """True when the upload failed only because Soda Cloud rejected it for a customer-caused
        reason, such as an unknown check attribute."""
        return self.sending_results_to_soda_cloud_failed and self.soda_cloud_rejection_code is not None

    @property
    def results_discarded_because_scan_canceled(self) -> bool:
        """True when the upload failed only because the user cancelled the scan in Soda Cloud."""
        return self.sending_results_to_soda_cloud_failed and self.soda_cloud_scan_canceled

    @property
    def errored_without_results(self) -> bool:
        """True when the run errored before producing any check results (e.g. the data
        source connection failed). Such a scan must be reported to Soda Cloud as FAILED,
        not sent as results: Cloud maps an errored result batch to COMPLETED_WITH_ERRORS,
        a transition the backend forbids while the scan is still PENDING."""
        return self.has_errors and not self.check_results

    @property
    def is_failed(self) -> bool:
        """
        Returns true if there are checks that have failed.
        False is returned if there are no check results.
        Only looks at check results.
        Ignores execution errors in the logs.
        """
        return self.status is CheckCollectionStatus.FAILED

    @property
    def is_passed(self) -> bool:
        """
        Returns true if there are no checks that have failed.
        Ignores execution errors in the logs.
        """
        return self.status is CheckCollectionStatus.PASSED

    @property
    def is_warned(self) -> bool:
        """
        Returns true if there are checks that have warnings.
        Ignores execution errors in the logs.
        """
        return self.status is CheckCollectionStatus.WARNED

    @property
    def is_ok(self) -> bool:
        return not self.is_failed and not self.has_errors

    @property
    def number_of_checks(self) -> int:
        return len(self.check_results)

    @property
    def number_of_checks_passed(self) -> int:
        return len([check_result for check_result in self.check_results if check_result.outcome == CheckOutcome.PASSED])

    @property
    def number_of_checks_failed(self) -> int:
        return len([check_result for check_result in self.check_results if check_result.outcome == CheckOutcome.FAILED])

    @property
    def number_of_checks_excluded(self) -> int:
        return len(
            [check_result for check_result in self.check_results if check_result.outcome == CheckOutcome.EXCLUDED]
        )

    @property
    def has_excluded_checks(self) -> bool:
        """
        Returns true if there are checks that have been excluded.
        """
        return any(check_result.is_excluded for check_result in self.check_results)


@dataclass
class CheckCollectionSessionResult:
    """Result of verifying multiple check-collection files in one session.

    Per-file results are positional with the input items. ``session_log_records`` holds
    what was logged before a multi-file session, which belongs to no one file: the logs,
    errors and ``has_errors`` of the session count it once, ahead of the files' own.
    """

    results: list[CheckCollectionResult] = field(default_factory=list)
    session_log_records: list[LogRecord] = field(default_factory=list)

    def get_logs(self) -> list[str]:
        logs: list[str] = [r.getMessage() for r in self.session_log_records]
        for result in self.results:
            logs.extend(result.get_logs())
        return logs

    def get_logs_str(self) -> str:
        return "\n".join(self.get_logs())

    def get_errors(self) -> list[str]:
        errors: list[str] = [r.getMessage() for r in self.session_log_records if r.levelno >= ERROR]
        for result in self.results:
            errors.extend(result.get_errors())
        return errors

    def get_errors_str(self) -> str:
        return "\n".join(self.get_errors())

    @property
    def number_of_checks(self) -> int:
        return sum(result.number_of_checks for result in self.results)

    @property
    def number_of_checks_passed(self) -> int:
        return sum(result.number_of_checks_passed for result in self.results)

    @property
    def number_of_checks_failed(self) -> int:
        return sum(result.number_of_checks_failed for result in self.results)

    @property
    def number_of_checks_excluded(self) -> int:
        return sum(result.number_of_checks_excluded for result in self.results)

    @property
    def number_of_scopes(self) -> int:
        return sum(result.number_of_scopes for result in self.results)

    @property
    def number_of_scoped_checks(self) -> int:
        return sum(result.number_of_scoped_checks for result in self.results)

    @property
    def number_of_unscoped_checks(self) -> int:
        return sum(result.number_of_unscoped_checks for result in self.results)

    @property
    def has_errors(self) -> bool:
        """True if any per-file result has an engine/parse ERROR status, or an error was logged before the session."""
        return self._session_has_errors or any(r.has_errors for r in self.results)

    @property
    def _session_has_errors(self) -> bool:
        return any(r.levelno >= ERROR for r in self.session_log_records)

    @property
    def is_failed(self) -> bool:
        """True if any per-file result has at least one FAILED check."""
        return any(r.is_failed for r in self.results)

    @property
    def is_warned(self) -> bool:
        """True if any per-file result has at least one WARN check."""
        return any(r.is_warned for r in self.results)

    @property
    def has_excluded_checks(self) -> bool:
        """True if any per-file result has at least one EXCLUDED check."""
        return any(r.has_excluded_checks for r in self.results)

    @property
    def is_passed(self) -> bool:
        """True if every per-file result passed. Ignores execution errors in the logs."""
        return all(r.is_passed for r in self.results)

    @property
    def is_ok(self) -> bool:
        """True if no per-file result failed or has errors, and nothing before the session errored."""
        return not self._session_has_errors and all(r.is_ok for r in self.results)

    def assert_ok(self) -> "CheckCollectionSessionResult":
        if not self.is_ok:
            raise SodaException(message=self.get_errors_str())
        return self

    @property
    def sending_results_to_soda_cloud_failed(self) -> bool:
        """True if any per-file result failed to send to Soda Cloud."""
        return any(r.sending_results_to_soda_cloud_failed for r in self.results)

    @property
    def results_rejected_by_soda_cloud(self) -> bool:
        """True if some per-file result failed to send and every one that did was rejected by Soda Cloud
        for a customer-caused reason. A single failure of any other kind makes this False."""
        failed = [r for r in self.results if r.sending_results_to_soda_cloud_failed]
        return bool(failed) and all(r.results_rejected_by_soda_cloud for r in failed)

    @property
    def results_discarded_because_scan_canceled(self) -> bool:
        """True if some per-file result failed to send and every one that did was refused because
        the user cancelled the scan in Soda Cloud. A single failure of any other kind makes this
        False."""
        failed = [r for r in self.results if r.sending_results_to_soda_cloud_failed]
        return bool(failed) and all(r.results_discarded_because_scan_canceled for r in failed)


class CheckCollectionYaml:
    """Parsed YAML for one check-collection file.

    First-class properties populated by the base ``__init__``:

      - ``yaml_source``: the originating ``CheckCollectionYamlSource``.
      - ``yaml_object``: the parsed ``YamlObject`` root — parsed once
        here, reused by subtypes. The executor's kind-peek pass passes
        the pre-parsed object back in via the ``yaml_object`` kwarg so
        the YAML is parsed exactly once per session.
      - ``kind``: the YAML root's ``kind:`` field (used by the executor
        for subtype dispatch). May be ``None`` for files that omit it
        (the executor defaults missing kinds to ``"contract"`` for BC).
      - ``execution_timestamp``: when this session started — captured at
        construct time so every subtype has the same one.
      - ``data_timestamp``: the user-supplied (or implicit) data
        timestamp, normalised to ``datetime``. Falls back to
        ``execution_timestamp`` when the caller didn't supply one.

    Concrete subtypes call ``super().__init__(...)`` and add their own
    fields. ``ContractYaml`` is the canonical example.
    """

    # Declared scopes by key, in file order. ``ContractYaml`` and its subtypes
    # overwrite it per instance; a yaml that never reads ``scopes`` keeps this
    # empty, read-only default.
    scopes: Mapping[Any, ScopeYaml] = MappingProxyType({})

    def __init__(
        self,
        yaml_source: CheckCollectionYamlSource,
        yaml_object: Optional[YamlObject] = None,
        provided_variable_values: Optional[dict[str, str]] = None,
        data_timestamp: Optional[str] = None,
        primary_data_source_impl: Optional[DataSourceImpl] = None,
    ):
        self.yaml_source: CheckCollectionYamlSource = yaml_source
        # The executor's kind-peek pass parses each YAML once and passes
        # the result back in. When called directly (no executor), parse
        # here. Either way the YAML is parsed exactly once.
        # ``YamlSource.parse()`` either returns a ``YamlObject`` or raises;
        # never ``None``.
        self.yaml_object: YamlObject = yaml_object if yaml_object is not None else yaml_source.parse()
        self.kind: Optional[str] = self.yaml_object.read_string_opt("kind")
        # How this kind handles scopes, from its impl class. A kind without scopes fails a file that declares them.
        self.scope_support: ScopeHandling = _scope_support_for_kind(self.kind)
        self.scope_support.prepare(self.yaml_object, self.kind)
        self.execution_timestamp: datetime = datetime.now(timezone.utc)
        self.data_timestamp: datetime = _resolve_data_timestamp_str(data_timestamp, self.execution_timestamp)

    @classmethod
    def parse(
        cls,
        yaml_source: CheckCollectionYamlSource,
        yaml_object: Optional[YamlObject] = None,
        provided_variable_values: Optional[dict[str, str]] = None,
        data_timestamp: Optional[str] = None,
        primary_data_source_impl: Optional[DataSourceImpl] = None,
    ) -> "CheckCollectionYaml":
        return cls(
            yaml_source=yaml_source,
            yaml_object=yaml_object,
            provided_variable_values=provided_variable_values,
            data_timestamp=data_timestamp,
            primary_data_source_impl=primary_data_source_impl,
        )


def describe_construct_failure(exception: BaseException, yaml_source) -> str:
    """The error line for a file that failed to become a collection: the exception's message, followed by the
    file it came from unless the message already names it, as a YAML parse error does."""
    source_description = getattr(yaml_source, "file_path", None) or getattr(yaml_source, "description", None)
    message: str = str(exception) or type(exception).__name__
    locates_itself: bool = bool(source_description) and str(source_description) in message
    location: str = f", in {source_description}" if source_description and not locates_itself else ""
    return f"{message}{location}"


def _scope_support_for_kind(kind: Optional[str]) -> ScopeHandling:
    """``scope_support`` of the impl class for ``kind``, found as the session finds it: in the kind registry,
    as ``contract`` when the file names no kind. A kind nobody registered supports no scopes."""
    try:
        return CheckCollectionImpl.for_kind(kind or "contract").scope_support
    except ValueError:
        return NoScopeSupport()


def _resolve_data_timestamp_str(
    data_timestamp: Optional[str],
    default_when_unset_or_invalid: datetime,
) -> datetime:
    """Normalise a user-supplied ISO-8601 ``data_timestamp`` string to a
    ``datetime``; fall back to ``default_when_unset_or_invalid`` when the
    caller didn't supply one or the string fails to parse."""
    if isinstance(data_timestamp, str):
        parsed = convert_str_to_datetime(data_timestamp)
        if isinstance(parsed, datetime):
            return parsed
        logger.error(
            f"Provided 'data_timestamp' value is not a correct ISO 8601 " f"timestamp format: '{data_timestamp}'"
        )
    return default_when_unset_or_invalid


class CheckCollectionImpl:
    """Engine that verifies one check-collection file against a data source.

    Subclasses provide four plain class attributes; the engine inherits.

    Example subtype declaration::

        class FooImpl(CheckCollectionImpl):
            kind = "foo"          # YAML 'kind:' dispatch key
            wire_source = "foo"   # Cloud upload 'source' literal
            display_name = "foo"  # human-readable in logs (defaults to kind)
            yaml_class = FooYaml
            result_class = FooResult

    The base auto-disambiguates per-check identity via ``identity_prefix()``;
    subtypes that need byte-identical-history per-check hashes override it
    to return an empty tuple.
    """

    # Subtype identity — declared per-subtype as a plain class attribute.
    # The base default is empty string → not registered.
    kind: str = ""

    # Subclasses MUST override ``wire_source``. It is guarded at the top of
    # ``verify()`` so a missing override raises immediately rather than silently
    # routing to no Cloud feature.
    wire_source: str = ""
    # Optional suffix appended to the dataset qualified name to derive the
    # Soda Cloud scan-definition name. ``None`` (default) uses the bare
    # qualified name. Subtypes opt in by declaring a non-empty suffix; the
    # engine just threads the value through the upload.
    scan_definition_suffix: Optional[str] = None
    # Whether the engine requires ``collection_id`` to be set on this
    # subtype before upload. Default ``True``: emitted ``checkPath`` gets
    # prefixed with ``collection_id`` so the backend's
    # ``firstSegmentOf(checkPath)`` filter can route to the subtype's
    # identifier. Subtypes whose backend ingestion doesn't need that
    # prefix override to ``False``.
    requires_collection_id: bool = True
    # When True, N files of this subtype in one session combine into one
    # ``sodaCoreInsertScanResults`` upload. Default False keeps the
    # per-file upload path (byte-identical wire output) intact.
    #
    # Contract for combine_uploads=True subtypes: all files of one session must target a
    # single dataset (they share one scanId, and a scan is assumed to map to one dataset).
    # The executor enforces this via ``_raise_if_combined_session_spans_multiple_datasets``,
    # which reads ``self.soda_qualified_dataset_name`` — so such a subtype MUST populate that
    # attribute in ``__init__`` (the base does, from ``yaml.dataset``).
    combine_uploads: bool = False
    # Whether publishing first uploads the YAML file to Soda Cloud for a fileId. Only
    # contracts set True: their results carry the fileId and Cloud versions the contract
    # from it. No other subtype's results reference the file, so they skip the upload.
    uploads_yaml_file: bool = False
    # What the caller logged before a multi-file session, set by the session executor. It
    # belongs to no one file, so it is not in this collection's Logs: it goes into this
    # collection's own upload or failure mark once, ahead of its records.
    session_log_records: tuple[LogRecord, ...] = ()
    # What this collection's org blocks from leaving the engine, set per instance in ``__init__``.
    # The class default keeps subtypes that skip the base ``__init__`` unblocked.
    redaction_policy: RedactionPolicy = RedactionPolicy()
    # How this kind handles scopes. By default ``scopes`` and a check's ``scope`` are parse errors.
    scope_support: ScopeHandling = NoScopeSupport()
    # Set in __init__ when an extension that runs scopes was called to activate them.
    scopes_extension_called: bool = False
    # Defaults for stubs that skip ``__init__``; real instances overwrite both.
    base_scope: Optional[Scope] = None
    scopes: Mapping[str, Scope] = MappingProxyType({})
    # Parametrize the type hints so subclass declarations (e.g.
    # ``yaml_class: type[ContractYaml]`` on ``ContractImpl``) are statically
    # checked: a subclass that points these at unrelated types will be
    # flagged by a type-checker rather than silently surviving until runtime.
    yaml_class: type[CheckCollectionYaml] = CheckCollectionYaml
    result_class: type[CheckCollectionResult] = CheckCollectionResult

    # Registry mapping ``kind`` → concrete impl class. Populated by
    # ``__init_subclass__`` when a subtype declares a non-empty ``kind``.
    # Test stubs that don't want to register simply leave ``kind`` empty.
    _REGISTRY: dict[str, type["CheckCollectionImpl"]] = {}

    def __init_subclass__(cls, **kwargs):
        super().__init_subclass__(**kwargs)
        # Only register subclasses that declare a non-empty kind in their
        # own class body. Inherited kinds (e.g. test stubs subclassing
        # ContractImpl) don't re-register.
        own_kind = cls.__dict__.get("kind", "")
        if own_kind:
            CheckCollectionImpl._REGISTRY[own_kind] = cls

    @classmethod
    def for_kind(cls, kind: str) -> type["CheckCollectionImpl"]:
        """Look up the impl class for a YAML ``kind:`` value.

        Raises ``ValueError`` with the list of registered kinds if the
        requested kind isn't registered. Missing/unimported subtype
        packages will fail loudly here.
        """
        if kind not in CheckCollectionImpl._REGISTRY:
            available = sorted(CheckCollectionImpl._REGISTRY.keys())
            raise ValueError(
                f"Unknown check-collection kind '{kind}'. "
                f"Registered: {available}. "
                f"Ensure the subtype's package is imported before dispatching."
            )
        return CheckCollectionImpl._REGISTRY[kind]

    # Plugin hooks. The dict on the ``CheckCollectionImpl`` base is the
    # *global* registry: extensions registered there apply to every collection
    # kind (mirroring the already-global YAML-extension layer). A concrete
    # subtype that needs a kind-specific extension registers it on that
    # subclass instead; ``register_extension`` auto-isolates the subclass's
    # own dict so a per-kind registration never mutates the base / sibling
    # dict via the MRO. ``_resolve_impl_extensions`` merges the two.
    impl_extensions: dict[str, type] = {}

    @classmethod
    def register_extension(cls, name: str, extension_cls: type) -> None:
        # Scope is the class you call this on: ``CheckCollectionImpl`` → global
        # (all kinds); a subtype → that kind only. Auto-isolate per concrete
        # subtype: without this, ``cls`` may resolve ``impl_extensions`` to a
        # parent class's dict (the MRO), and mutating that dict leaks the
        # registration to every sibling subtype.
        if "impl_extensions" not in cls.__dict__:
            cls.impl_extensions = {}
        cls.impl_extensions[name] = extension_cls

    @classmethod
    def _resolve_impl_extensions(cls) -> dict[str, type]:
        """Impl extensions that apply to this collection kind.

        Global extensions (registered on the ``CheckCollectionImpl`` base)
        apply to every kind; per-subtype extensions (registered on a subclass)
        apply only to that kind. A subtype registration overrides a global of
        the same name. Mirrors the already-global YAML-extension layer.
        """
        global_exts: dict = CheckCollectionImpl.impl_extensions
        own_exts: dict = cls.__dict__.get("impl_extensions", {})
        return {**global_exts, **own_exts}

    def _resolve_primary_data_source_impl(self) -> Optional["DataSourceImpl"]:
        """Resolve this collection's data source from ``all_data_source_impls`` by the data source name of its DQN,
        opening the connection lazily. Logs an error and returns None when the named data source is missing."""
        data_source_name: str = self.checked_dataset.dataset.data_source_name
        data_source_impl: Optional[DataSourceImpl] = self.all_data_source_impls.get(data_source_name)
        if not isinstance(data_source_impl, DataSourceImpl):
            if self.checked_dataset.reads_another_dataset:
                raise InvalidArgumentException(
                    f"Data source '{data_source_name}' not found. execution_dataset reads from the data source named "
                    f"like the contract's dataset, so pass one named '{data_source_name}'"
                )
            logger.error(f"Data source '{data_source_name}' not found")
            return None
        if not data_source_impl.has_open_connection():
            data_source_impl.open_connection()
        return data_source_impl

    @property
    def display_name(self) -> str:
        """Human-readable label for this subtype in logs and error messages.

        Default: ``self.kind`` with hyphens swapped for spaces (so a
        ``kind = "my-subtype"`` declaration shows up as ``"my subtype"``
        in user-facing output). Subclasses override by declaring a plain
        ``display_name`` class attribute — that shadows this property via
        normal MRO lookup (Python finds the subclass's string before the
        base's data descriptor).
        """
        return self.kind.replace("-", " ") if self.kind else "check collection"

    def identity_prefix(self) -> tuple:
        """Identity prefix mixed into every emitted check's identity hash.

        Default: ``(wire_source, collection_id)`` so two collections with
        identical check shapes on the same dataset produce distinct
        identities. Subtypes that need a different prefix shape override
        this method (e.g. return ``()`` to keep per-check hashes
        byte-identical to historical emissions).
        """
        return (self.wire_source, self.collection_id)

    @property
    def collection_id(self) -> Optional[str]:
        """Identifier of this check-collection instance.

        Default: ``None`` — subtypes without a per-instance identifier
        inherit this and derive their identity from dataset + check
        shape alone. Subtypes that carry a per-instance identifier
        override to compute it from their YAML (e.g.,
        ``return self.yaml.name``). The result becomes the first segment
        of the wire ``checkPath`` and is mixed into the identity prefix.
        """
        return None

    # Released extensions read these three. They name the contract's dataset, not the one an override reads.
    @property
    def dataset_identifier(self) -> DatasetIdentifier:
        return self.checked_dataset.dataset

    @property
    def dataset_prefix(self) -> list[str]:
        return self.checked_dataset.dataset.prefixes

    @property
    def dataset_name(self) -> str:
        return self.checked_dataset.dataset.dataset_name

    @property
    def thread_label(self) -> str:
        """Per-collection ``thread`` value stamped on each captured record:
        ``"{wire_source}.{collection_id}"`` (or the bare ``wire_source`` without a
        ``collection_id``). Soda Cloud surfaces it as a per-scan log filter."""
        return f"{self.wire_source}.{self.collection_id}" if self.collection_id else self.wire_source

    @property
    def source_description(self) -> str:
        """Human identifier for this collection's yaml source in console lines:
        the file path when the yaml came from a local file, else the collection
        id (e.g. a Cloud-fetched data standard's DQN, where there is no path),
        else the yaml source's generic description — never ``None``."""
        return self.yaml.yaml_source.file_path or self.collection_id or self.yaml.yaml_source.description

    def __init__(
        self,
        yaml: CheckCollectionYaml,
        data_source_impl: Optional[DataSourceImpl],
        soda_cloud_impl: Optional[SodaCloud] = None,
        publish_results: bool = False,
        only_validate_without_execute: bool = False,
        check_selectors: Optional[list] = None,
        execution_timestamp: Optional[datetime] = None,
        data_timestamp: Optional[datetime] = None,
        all_data_source_impls: Optional[dict[str, DataSourceImpl]] = None,
        dwh_files: Optional[DiagnosticsWarehouseFiles] = None,
        logs: Optional[Logs] = None,
        execution_dataset: Optional[str] = None,
        publish_schema_metadata: Optional[bool] = None,
    ):
        # Defer import: CheckImpl/ColumnImpl/MetricsResolver/RowCountMetricImpl live in
        # contract_verification_impl.py which imports this module.
        from soda_core.contracts.impl.check_types.row_count_check import RowCountMetricImpl
        from soda_core.contracts.impl.contract_verification_impl import MetricsResolver

        self.logs: Logs = logs if logs is not None else Logs()
        self.yaml: CheckCollectionYaml = yaml
        self.only_validate_without_execute: bool = only_validate_without_execute
        # Stamp this collection's ``thread`` label on every record it emits.
        self.logs.label = self.thread_label
        self.all_data_source_impls: dict[str, DataSourceImpl] = all_data_source_impls or {}
        dataset: DatasetIdentifier = DatasetIdentifier.parse(yaml.dataset)
        # The contract's dataset, which identifies the collection, and the dataset its queries read. Without
        # execution_dataset they are the same.
        self.checked_dataset: CheckedDataset = CheckedDataset(
            dataset, parse_execution_dataset(dataset, execution_dataset)
        )
        reads_another_dataset: bool = self.checked_dataset.reads_another_dataset
        if reads_another_dataset and only_validate_without_execute:
            raise InvalidArgumentException(
                "execution_dataset reads the dataset from another one, so verify, don't validate"
            )
        if reads_another_dataset and publish_results and not isinstance(publish_schema_metadata, bool):
            raise InvalidArgumentException(
                "publish_schema_metadata must be True or False when execution_dataset is set and the run publishes: "
                "decide whether this run sends the dataset's columns to Soda Cloud"
            )
        # Resolve the primary data source from the named-data-source map when the
        # caller didn't hand one in. The session executor passes data_source_impl=None
        # and lets each impl resolve its own data source from its dataset name — doing
        # it here covers every check-collection kind (contracts, data standards, and
        # future kinds), so a ``kind: data-standard`` file dispatched through the
        # universal executor resolves its data source instead of silently getting None.
        if data_source_impl is None and not only_validate_without_execute:
            data_source_impl = self._resolve_primary_data_source_impl()
        self.data_source_impl: Optional[DataSourceImpl] = data_source_impl
        self.publish_schema_metadata: bool = publish_schema_metadata is not False
        self.soda_cloud: Optional[SodaCloud] = soda_cloud_impl
        self.publish_results: bool = publish_results
        self.soda_config = EnvConfigHelper()

        self.filter: Optional[str] = yaml.filter
        self.check_selectors: list = check_selectors if check_selectors is not None else []

        self.started_timestamp: datetime = datetime.now(tz=timezone.utc)

        self.execution_timestamp: datetime = execution_timestamp
        self.data_timestamp: datetime = data_timestamp

        self.check_attributes: dict[str, Any] = yaml.check_attributes

        # The base scope shares the collection's own filter and check attributes. The declared
        # scopes start inactive; a key that is not a valid scope key logged an error and is never a scope.
        self.base_scope: Scope = Scope(key=BASE_SCOPE_KEY, filter=self.filter, check_attributes=self.check_attributes)
        self.scopes: dict[str, Scope] = {
            key: Scope.from_yaml(scope_yaml) for key, scope_yaml in yaml.scopes.items() if scope_key_error(key) is None
        }

        self.metrics_resolver: MetricsResolver = MetricsResolver()

        self.column_impls: list = []
        self.check_impls: list = []

        self.soda_qualified_dataset_name = yaml.dataset
        self.sql_qualified_dataset_name: Optional[str] = None

        self.datasource_warehouse: Optional[str] = None
        self.compute_warehouse: Optional[str] = None

        if data_source_impl:
            execution_dataset_identifier: DatasetIdentifier = self.checked_dataset.execution_dataset
            if reads_another_dataset:
                data_source_impl.validate_execution_dataset_read(execution_dataset_identifier)
            self.sql_qualified_dataset_name = data_source_impl.sql_dialect.qualify_dataset_name(
                dataset_prefix=execution_dataset_identifier.prefixes,
                dataset_name=execution_dataset_identifier.dataset_name,
            )

            if data_source_impl.data_source_connection:
                if hasattr(data_source_impl.data_source_connection.connection_properties, "warehouse"):
                    self.datasource_warehouse = data_source_impl.data_source_connection.connection_properties.warehouse

                if self.datasource_warehouse is None:
                    self.datasource_warehouse = data_source_impl.get_current_warehouse()

        self.row_count_metric_impl = self.metrics_resolver.resolve_metric(RowCountMetricImpl(contract_impl=self))
        self.dataset_rows_tested: Optional[int] = None

        # Optional sampler configuration.
        self.sampler_type: Optional[SamplerType] = None
        self.sampler_limit: Optional[Number] = None

        self.dataset_configuration: Optional[DatasetConfigurationDTO] = None
        # Applied around everything this collection runs (see activate). Without Soda Cloud nothing is blocked.
        self.redaction_policy: RedactionPolicy = RedactionPolicy()
        if self.soda_cloud:
            # One fetch carries both this dataset's configuration and the org settings.
            datasets_configurations = self.soda_cloud.fetch_datasets_configurations([self.checked_dataset.dataset])
            self.dataset_configuration = self.soda_cloud.dataset_configuration_from(
                datasets_configurations, self.checked_dataset.dataset
            )
            self.redaction_policy = RedactionPolicy.from_datasets_configurations(datasets_configurations)

        if reads_another_dataset and publish_results and self.soda_cloud is not None:
            self._raise_unless_cloud_type_takes_execution_dataset(data_source_impl)

        if self.dataset_configuration:
            if (
                self.dataset_configuration.test_row_sampler_configuration
                and self.dataset_configuration.test_row_sampler_configuration.enabled
                and self.dataset_configuration.test_row_sampler_configuration.test_row_sampler is not None
            ):
                self.sampler_type = map_sampler_type_from_dto(
                    self.dataset_configuration.test_row_sampler_configuration.test_row_sampler.type
                )
                self.sampler_limit = self.dataset_configuration.test_row_sampler_configuration.test_row_sampler.limit

            if self.dataset_configuration.compute_warehouse_override:
                self.compute_warehouse = self.dataset_configuration.compute_warehouse_override.name

        # Logged before the CTE is built, so it still shows when the sample size is refused.
        if self.filtered_cte_sampler is not None:
            logger.info(
                f"Row sampling is enabled for dataset {self.checked_dataset.dataset.to_string()} "
                f"with sampler config: type:'{self.dataset_configuration.test_row_sampler_configuration.test_row_sampler.type}', "
                f"limit:'{self.dataset_configuration.test_row_sampler_configuration.test_row_sampler.limit}'"
            )

        # Dataset defining CTE - used as basis for all queries in this collection. Built after the dataset
        # configuration fetch, which decides the sampler.
        self.cte = build_filtered_cte(
            self.checked_dataset.execution_dataset, self.filter, SODA_FILTERED_CTE_NAME, self.filtered_cte_sampler
        )
        self.base_scope.activate(cte=self.cte, row_count_metric=self.row_count_metric_impl)

        self.extensions: list = []
        for extension_cls in type(self)._resolve_impl_extensions().values():
            try:
                extension = extension_cls(self)
                self.extensions.append(extension)
            except Exception as e:
                logger.error(
                    f"Error extending {self.display_name} implementation with extension "
                    f"{extension_cls.__name__}: {e}",
                )

        # Before the columns are parsed: column checks are built there, and a check in an inactive scope is
        # skipped when it is built.
        for extension in self.extensions:
            activate_scopes = getattr(extension, "activate_scopes", None)
            if activate_scopes is None:
                continue
            if getattr(extension, "runs_scopes", False):
                self.scopes_extension_called = True
            try:
                activate_scopes(contract_impl=self)
            except Exception as e:
                logger.error(f"Error activating scopes with extension {extension.__class__.__name__}: {e}")

        self.column_impls = self._parse_columns(yaml)
        self.check_impls = self._parse_checks(yaml)

        dataset_check_impls: list = list(self.check_impls)
        column_check_impls: list = []
        for column_impl in self.column_impls:
            column_check_impls.extend(column_impl.check_impls)
        # For consistency and predictability, we want the checks eval and results in the same order as in the YAML
        self.all_check_impls: list = (
            dataset_check_impls + column_check_impls
            if self._dataset_checks_came_before_columns_in_yaml()
            else column_check_impls + dataset_check_impls
        )

        self._verify_duplicate_identities(self.all_check_impls)
        self.metrics: list = self.metrics_resolver.get_resolved_metrics()

        self.queries: list = []
        if data_source_impl:
            self.queries = self._build_queries()

        self.dwh_files: Optional[DiagnosticsWarehouseFiles] = dwh_files

    @property
    def is_test_verification_on_runner(self) -> bool:
        """Whether this is a test scan running on the Soda Cloud Runner (formerly Soda Agent).

        Default: False. Subclasses (``ContractImpl``) override.
        """
        return False

    @property
    def is_test_verification_on_agent(self) -> bool:
        """Deprecated alias for :pyattr:`is_test_verification_on_runner`."""
        from soda_core.common._deprecation import warn_deprecated

        warn_deprecated(
            f"{type(self).__name__}.is_test_verification_on_agent",
            f"{type(self).__name__}.is_test_verification_on_runner",
        )
        return self.is_test_verification_on_runner

    @property
    def is_sampling_enabled(self) -> bool:
        return self.sampler_type is not None and self.sampler_limit is not None

    @property
    def should_apply_sampling(self) -> bool:
        return self.is_test_verification_on_runner and self.is_sampling_enabled

    @property
    def data_source_supports_sampling(self) -> bool:
        """Whether this collection's data source can honor a row sampler.

        Keyed on the dialect's own capability, which defaults to supported — so a source only answers
        False by declaring it cannot sample. True when there is no data source: nothing is queried,
        so there is nothing to refuse.
        """
        return self.data_source_impl is None or self.data_source_impl.sql_dialect.supports_row_sampling()

    @property
    def filtered_cte_sampler(self) -> Optional[tuple[SamplerType, Number]]:
        """The sampler for every filtered CTE of this collection, the base and each declared scope, or None.

        A CTE is sampled only when sampling is both requested and supported. The capability term is
        load-bearing: without it .SAMPLE() attaches to the CTE and query BUILDING reaches the
        dialect's _build_sample_sql, which raises NotImplementedError during __init__, before the
        execute loop exists to catch anything, so the whole verification aborts. verify() reports the
        refusal via _log_sampling_refusal; it cannot prevent that abort on its own.
        """
        if self.should_apply_sampling and self.data_source_supports_sampling:
            return (self.sampler_type, self.sampler_limit)
        return None

    def _dataset_checks_came_before_columns_in_yaml(self) -> Optional[bool]:
        keys: list[str] = self.yaml.yaml_object.keys()
        if "checks" in keys and "columns" in keys:
            return keys.index("checks") < keys.index("columns")
        return None

    def scope_for(self, check_yaml) -> Scope:
        """The scope a check runs in, never None. See ``ScopeHandling.scope_for``."""
        return type(self).scope_support.scope_for(check_yaml, self.base_scope, self.scopes, self.kind)

    def checks_in_inactive_scopes(self) -> list:
        """The checks that were selected to run but sit in a declared scope that is not active. They report
        NOT_EVALUATED."""
        declared_scopes: list[Scope] = list(self.scopes.values())
        return [
            check_impl
            for check_impl in self.all_check_impls
            if check_impl.in_inactive_scope
            and not check_impl.skip
            and any(check_impl.scope is declared for declared in declared_scopes)
        ]

    def _log_check_filters(self) -> None:
        """One info line naming the check filters this run uses and how many checks they select."""
        if not self.check_selectors:
            return
        filters: str = ", ".join(selector.raw for selector in self.check_selectors)
        selected: int = sum(1 for check_impl in self.all_check_impls if not check_impl.skip)
        logger.info(f"Check filters: {filters}. {selected} of {len(self.all_check_impls)} checks selected.")

    def _log_checks_in_inactive_scopes(self) -> None:
        """One error for the checks ``checks_in_inactive_scopes`` returns, naming their scopes.

        An error, so a run with checks that were asked for and did not run never ends as if it passed. Logged when
        the checks are evaluated, so the other checks still run. With an extension that runs scopes, a scope that is
        still inactive failed to activate and logged an error of its own, so nothing is logged here.
        """
        if self.scopes_extension_called:
            return
        check_impls: list = self.checks_in_inactive_scopes()
        if not check_impls:
            return
        keys: list[str] = list(dict.fromkeys(check_impl.scope.key for check_impl in check_impls))
        checks: str = "1 check" if len(check_impls) == 1 else f"{len(check_impls)} checks"
        scopes: str = ", ".join(f"'{key}'" for key in keys)
        logger.error(
            f"Not evaluating {checks} in scope {scopes}: running checks in a scope needs a Soda extension "
            f"that runs scopes."
        )

    def _parse_checks(self, yaml: CheckCollectionYaml) -> list:
        from soda_core.contracts.impl.contract_verification_impl import CheckImpl

        check_impls: list = []
        if yaml.checks:
            for check_yaml in yaml.checks:
                if check_yaml:
                    check = CheckImpl.parse_check(contract_impl=self, check_yaml=check_yaml)
                    check_impls.append(check)

        for extension in self.extensions:
            try:
                check_impls.extend(extension.parse_checks(contract_impl=self))
            except Exception as e:
                # Under an override, a refusal such as a reconciliation source that is the contract's own dataset stops
                # the run before any query. A plain run logs it, as before.
                if isinstance(e, InvalidArgumentException) and self.checked_dataset.reads_another_dataset:
                    raise
                logger.error(f"Error parsing checks with extension {extension.__class__.__name__}: {e}")

        return check_impls

    def _build_queries(self) -> list:
        from soda_core.contracts.impl.check_types.schema_check import SchemaQuery
        from soda_core.contracts.impl.contract_verification_impl import AggregationMetricImpl

        queries: list = []

        for check in self.all_check_impls:
            queries.extend(check.queries)

        aggregation_metrics: list = []
        for metric in self.metrics:
            # Only build aggregation queries for metrics of known origin. Extensions might build their own queries.
            if isinstance(metric, AggregationMetricImpl):
                # A metric in a declared scope is queried by the extension that activated the scope. A metric gets
                # its check's scope when it is built, unless it measures another dataset, see MetricImpl.
                if metric.scope is not None and not metric.scope.is_base:
                    continue
                if (metric.data_source_impl is None and metric.dataset_identifier is None) or (
                    metric.data_source_impl == self.data_source_impl
                    and metric.dataset_identifier == self.checked_dataset.dataset
                ):
                    aggregation_metrics.append(metric)

        schema_queries: list = []
        other_queries: list = []
        for query in queries:
            if isinstance(query, SchemaQuery):
                schema_queries.append(query)
            else:
                other_queries.append(query)

        aggregation_queries: list = self.bundle_aggregation_metrics(aggregation_metrics, self.base_scope)

        all_queries: list = schema_queries + aggregation_queries + other_queries

        for extension in self.extensions:
            try:
                extension_queries: list = extension.build_queries(contract_impl=self)
                all_queries.extend(extension_queries)
            except Exception as e:
                logger.error(f"Error building queries with extension {extension.__class__.__name__}: {e}")

        return all_queries

    def bundle_aggregation_metrics(
        self,
        metrics: list[AggregationMetricImpl],
        scope: Scope,
    ) -> list[AggregationQuery]:
        """Aggregation queries over ``scope``'s CTE that measure ``metrics``, in input order.

        The caller passes the metrics of one active scope: the base passes its own, and an extension that
        activated a declared scope passes that scope's.
        """
        from soda_core.contracts.impl.contract_verification_impl import AggregationQuery

        if not scope.is_active:
            raise ValueError(f"Cannot bundle aggregation metrics for inactive scope '{scope.key}'")

        # Deduplicate byte-identical aggregation metrics before bundling them into
        # queries. Two metrics that render to the same SQL (e.g. MissingCheckImpl
        # and InvalidCheckImpl on the same column both resolving a MissingCount
        # metric) compute the redundant aggregate twice on the warehouse otherwise.
        # Key on (type, cte_alias, rendered_sql) so we never collapse metrics that would
        # convert their DB value differently (``int`` vs ``float`` vs identity), nor
        # metrics that read different scopes.
        canonical_metrics: list = []
        canonical_by_sql: dict = {}
        # canonical_metric.id -> [aliased_metric, ...]. We keep the full metric impls
        # (not just ids) so AggregationQuery.execute can emit each Measurement under
        # the aliased metric's own get_short_description(). Two deduped metrics may
        # belong to different check types (e.g. missing vs invalid) and have different
        # metric_name semantics for downstream consumers.
        metric_aliases: dict = {}
        if self.data_source_impl is not None:
            sql_dialect = self.data_source_impl.sql_dialect
            cte_alias: str = scope.cte_alias()
            for metric in metrics:
                key = (type(metric), cte_alias, sql_dialect.build_expression_sql(metric.sql_expression()))
                canonical = canonical_by_sql.get(key)
                if canonical is None:
                    canonical_by_sql[key] = metric
                    canonical_metrics.append(metric)
                else:
                    metric_aliases.setdefault(canonical.id, []).append(metric)
        else:
            canonical_metrics = metrics

        aggregation_queries: list = []
        for aggregation_metric in canonical_metrics:
            if len(aggregation_queries) == 0 or not aggregation_queries[-1].can_accept(aggregation_metric):
                aggregation_queries.append(
                    AggregationQuery(
                        cte=scope.cte,
                        dataset_prefix=self.checked_dataset.execution_dataset.prefixes,
                        dataset_name=self.checked_dataset.execution_dataset.dataset_name,
                        data_source_impl=self.data_source_impl,
                        logs=self.logs,
                        metric_aliases=metric_aliases,
                    )
                )
            last_aggregation_query = aggregation_queries[-1]
            last_aggregation_query.append_aggregation_metric(aggregation_metric)
        return aggregation_queries

    def _parse_columns(self, yaml: CheckCollectionYaml) -> list:
        from soda_core.contracts.impl.contract_verification_impl import ColumnImpl

        columns: list = []
        if yaml.columns:
            for column_yaml in yaml.columns:
                if column_yaml:
                    column = ColumnImpl(contract_impl=self, column_yaml=column_yaml)
                    columns.append(column)
        return columns

    def _execute_queries(self) -> list[Measurement]:
        measurements: list[Measurement] = []
        for query in self.queries:
            try:
                measurements.extend(query.execute())
            except SodaCoreException as e:
                logger.error(f"Query execution failed, continuing with remaining checks: {e}")
        return measurements

    def _log_sampling_refusal(self) -> None:
        # Leaving every metric unmeasured, so each check reports NOT_EVALUATED. Running the queries
        # anyway would silently return full-scan numbers as though they were sampled, which is a wrong
        # answer rather than a missing one.
        logger.error(
            f"Row sampling was requested for dataset {self.checked_dataset.dataset.to_string()}, but "
            f"data source '{self.data_source_impl.name}' of type "
            f"'{self.data_source_impl.type_name}' cannot sample rows. No checks were evaluated. "
            f"Remove the sampling configuration for this dataset to run them against all rows."
        )

    @property
    def redaction_categories(self) -> frozenset[str]:
        """Deprecated: ``redaction_policy.categories``. Kept for the first cut's callers (soda-extensions)."""
        return self.redaction_policy.categories

    @contextmanager
    def activate(self) -> Iterator[None]:
        """Run the block as this collection: its records go into its own ``Logs``, labelled as this
        file, and under its own ``redaction_policy``. For work done on its behalf outside ``verify()``,
        such as session post-processing after every ``verify()`` has returned."""
        with self.logs.activate(self.thread_label), self.redaction_policy.activate():
            yield

    def _raise_unless_cloud_type_takes_execution_dataset(self, data_source_impl: DataSourceImpl) -> None:
        """Results of a run with execution_dataset publish onto a dataset Soda Cloud doesn't have yet, or onto one whose
        data source in Soda Cloud is of a type the data source may stand in for. A configuration without a type, from a
        backend that doesn't send it, is refused."""
        if self.dataset_configuration is None:
            # No configuration: Soda Cloud lacks the dataset, and publishing creates it. It is also what Soda Cloud
            # returns when it has the data source but not this table, so the type can't be checked here.
            return
        cloud_type: Optional[str] = self.dataset_configuration.data_source_type
        allowed: frozenset[str] = data_source_impl.CLOUD_DATA_SOURCE_TYPES_FOR_EXECUTION_DATASET
        if cloud_type in allowed:
            return
        found: str = f"is of type {cloud_type}" if cloud_type else "has no type"
        raise InvalidArgumentException(
            f"execution_dataset can't publish results onto {self.yaml.dataset}: its data source in Soda Cloud {found}. "
            f"A {data_source_impl.type_name} data source publishes only onto a dataset of a data source of type "
            f"{' or '.join(sorted(allowed))}"
        )

    def verify(self) -> CheckCollectionResult:
        if not self.wire_source:
            raise ValueError(f"{type(self).__name__} did not declare wire_source class attribute")

        # Subtypes that need ``collection_id`` (the default) must have a
        # non-empty value: the wire ``checkPath`` is prefixed with it so
        # the backend's ``firstSegmentOf(checkPath)`` filter can route to
        # the subtype's identifier. Without one the emitted checks would
        # silently degrade to unprefixed paths the backend would drop.
        # Subtypes that opt out via ``requires_collection_id = False``
        # bypass this guard.
        if self.requires_collection_id and not self.collection_id:
            raise ValueError(
                f"{type(self).__name__} with wire_source={self.wire_source!r} requires a non-empty "
                f"collection_id (used to prefix checkPath for backend routing)."
            )

        if self.collection_id and (("." in self.collection_id) or (":" in self.collection_id)):
            raise ValueError(
                f"collection_id {self.collection_id!r} must not contain '.' or ':' (reserved check-path delimiters)"
            )

        if self.wire_source and (("." in self.wire_source) or (":" in self.wire_source)):
            raise ValueError(
                f"wire_source {self.wire_source!r} must not contain '.' or ':' (reserved check-path delimiters)"
            )

        # The policy is set once here, for every record the verification emits: the log sites
        # (and the shared data source code they wrap in redacted_scope) only say what a record
        # carries. The masking runs on the emitting thread, so this scope covers it.
        with self.redaction_policy.activate():
            return self._verify()

    def _verify(self) -> CheckCollectionResult:
        execution_dataset: str = self.checked_dataset.execution_dataset.to_string()
        if self.checked_dataset.reads_another_dataset:
            logger.info(f"Reading {self.yaml.dataset} from {execution_dataset}")
            own_sql: list[str] = [
                check.check_path
                for check in self.all_check_impls
                if not (check.skip or check.in_inactive_scope or check.unsupported_by_data_source)
                and check.runs_own_sql()
            ]
            if own_sql:
                logger.warning(
                    f"These checks run their own SQL, which reads the tables it names, not "
                    f"{execution_dataset}: {', '.join(repr(path) for path in own_sql)}"
                )
        from soda_core.contracts.impl.contract_verification_impl import (
            DerivedMetricImpl,
            MeasurementValues,
            _get_contract_verification_status,
        )

        if self.data_source_impl and self.soda_config.is_running_on_runner:
            self.data_source_impl.switch_warehouse(self.compute_warehouse, contract_impl=self)
        data_source: Optional[DataSource] = None
        check_results: list[CheckResult] = []
        measurements: list[Measurement] = []
        verification_status: CheckCollectionStatus = CheckCollectionStatus.UNKNOWN

        verb: str = "Validating" if self.only_validate_without_execute else "Verifying"
        logger.info(
            f"{verb} {self.display_name} {Emoticons.SCROLL} " f"{self.source_description} {Emoticons.FINGERS_CROSSED}"
        )
        self._log_check_filters()

        if self.data_source_impl:
            data_source = self.data_source_impl.build_data_source()

        soda_cloud_file_id: Optional[str] = None
        # Uploaded before execution: Cloud rejects a file for its content, and results without
        # a fileId cannot be sent, so the queries are not worth running.
        if self.soda_cloud and self.publish_results and self.uploads_yaml_file:
            soda_cloud_file_id = self.soda_cloud._upload_contract_yaml_file(
                self.yaml.yaml_source.yaml_str_original, file_label=self.display_name
            )
            if not soda_cloud_file_id:
                logger.error(
                    f"Not verifying {self.display_name} {Emoticons.CROSS_MARK} "
                    f"The file could not be uploaded to Soda Cloud."
                )
                verification_result = self._build_result(
                    data_source=data_source,
                    measurements=[],
                    check_results=[],
                    verification_status=CheckCollectionStatus.ERROR,
                    soda_cloud_file_id=None,
                )
                if self.soda_config.soda_scan_id:
                    self._mark_scan_failed(verification_result)
                else:
                    verification_result.sending_results_to_soda_cloud_failed = True
                self.run_post_processing_handlers(verification_result, None)
                return verification_result

        if self.logs.has_errors:
            verification_status = CheckCollectionStatus.ERROR

        elif not self.only_validate_without_execute:
            # Executing the queries will set the value of the metrics linked to queries.
            # A SodaCoreException from one query (e.g. an aggregation referencing a column
            # that has been dropped) must not abort the scan — other queries, including the
            # schema query, still need to run so the user sees the real cause.
            if self.should_apply_sampling and not self.data_source_supports_sampling:
                self._log_sampling_refusal()
            else:
                measurements.extend(self._execute_queries())

            measurement_values: MeasurementValues = MeasurementValues(measurements)

            self.dataset_rows_tested = measurement_values.get_value(self.row_count_metric_impl)

            # Triggering the derived metrics to initialize their value based on their dependencies
            derived_metric_impls: list = [
                derived_metric for derived_metric in self.metrics if isinstance(derived_metric, DerivedMetricImpl)
            ]
            for derived_metric_impl in derived_metric_impls:
                measurement_values.derive_value(derived_metric_impl)

            if self.data_source_impl:
                self._log_checks_in_inactive_scopes()
                # Evaluate the checks
                for check_impl in self.all_check_impls:
                    if check_impl.skip:
                        logger.info(f"Skipping evaluation of check at path '{check_impl.check_path}'")
                        check_result: CheckResult = CheckResult(
                            check=check_impl._build_check_info(), outcome=CheckOutcome.EXCLUDED
                        )
                    elif check_impl.in_inactive_scope:
                        # Empty diagnostics, never None, like an unsupported check below.
                        check_result = CheckResult(
                            check=check_impl._build_check_info(),
                            outcome=CheckOutcome.NOT_EVALUATED,
                            threshold_value=None,
                            diagnostic_metric_values={},
                        )
                    elif check_impl.unsupported_by_data_source:
                        # NOT_EVALUATED, not EXCLUDED: the user asked for this check and is not getting
                        # it, which is a different thing from having deselected it themselves.
                        # Error, so the contract lands on ERROR (exit 3) rather than UNKNOWN (exit 0).
                        # Unlike a NOT_EVALUATED from an unmeasured metric — transient, may succeed next
                        # run — this one is permanent: the check will never evaluate on this source until
                        # someone edits the contract. Exiting 0 would leave it under-asserting silently.
                        logger.error(
                            f"Not evaluating check at path '{check_impl.relative_path}': "
                            f"{check_impl.unsupported_by_data_source}"
                        )
                        # Empty, never None. The Cloud payload builder dispatches partly on the check
                        # TYPE and partly on the result CLASS: type-matched branches call .get() on this
                        # (fine when empty), while a check whose branch is class-matched — schema,
                        # freshness — falls through to the arm that reads a falsy value as "nothing to
                        # report". None would crash the first set; a populated dict crashes the second.
                        check_result = CheckResult(
                            check=check_impl._build_check_info(),
                            outcome=CheckOutcome.NOT_EVALUATED,
                            threshold_value=None,
                            diagnostic_metric_values={},
                        )
                    else:
                        # Framework-level NOT_EVALUATED gating: if a check declares
                        # required metrics via get_required_metric_impls() and any
                        # of them are unmeasured (upstream aggregation query failed),
                        # short-circuit to NOT_EVALUATED. The outcome itself signals
                        # "not measured", so diagnostics carry only dataset_rows_tested
                        # (plus any sentinels the check opts into via get_diagnostic_defaults).
                        required = check_impl.get_required_metric_impls()
                        if required and not measurement_values.all_measured(*required):
                            # Merge order: defaults first, dataset_rows_tested last,
                            # so a check that accidentally puts `dataset_rows_tested`
                            # in its defaults can't override the real dataset value.
                            check_result: CheckResult = CheckResult(
                                check=check_impl._build_check_info(),
                                outcome=CheckOutcome.NOT_EVALUATED,
                                threshold_value=None,
                                diagnostic_metric_values={
                                    **check_impl.get_diagnostic_defaults(),
                                    "dataset_rows_tested": self.dataset_rows_tested,
                                },
                            )
                            add_scope_rows_tested(check_impl, check_result, measurement_values)
                        else:
                            check_result: CheckResult = check_impl.evaluate(measurement_values=measurement_values)
                            add_scope_rows_tested(check_impl, check_result, measurement_values)
                            _skip_non_numeric_threshold_value(check_result, check_impl.relative_path)
                    check_results.append(check_result)

            verification_status = _get_contract_verification_status(self.logs.has_errors, check_results)

            log_lines = self.build_log_summary(
                soda_qualified_dataset_name=self.soda_qualified_dataset_name, check_results=check_results
            )
            for line in log_lines:
                logger.info(line)

        verification_result = self._build_result(
            data_source=data_source,
            measurements=measurements,
            check_results=check_results,
            verification_status=verification_status,
            soda_cloud_file_id=soda_cloud_file_id,
        )
        soda_cloud_response_json = self._publish_result(verification_result)

        # Post-processing handlers. For combine-upload subtypes, defer to
        # the session executor — handlers need the scan_id and
        # response_json from the *combined* upload, which hasn't happened
        # yet at this point in verify(). The executor dispatches
        # ``ContractVerificationHandler.handle_session`` once per wire-source
        # group after the session-level ``send_check_collection_results``
        # returns.
        if not self.combine_uploads:
            self.run_post_processing_handlers(verification_result, soda_cloud_response_json)

        return verification_result

    def _build_result(
        self,
        data_source: Optional[DataSource],
        measurements: list[Measurement],
        check_results: list[CheckResult],
        verification_status: CheckCollectionStatus,
        soda_cloud_file_id: Optional[str],
    ) -> CheckCollectionResult:
        from soda_core.contracts.impl.contract_verification_impl import collect_post_processing_stages

        # The gatherer's live list: records emitted after this point (upload,
        # post-processing handlers) still surface on the held result.
        log_records: Optional[list[LogRecord]] = self.logs.get_log_records()

        yaml_source_str_original = self.yaml.yaml_source.yaml_str_original

        post_processing_stages: list[PostProcessingStage] = collect_post_processing_stages()

        scopes_count, scoped_checks_count, unscoped_checks_count = count_scopes_and_scoped_checks(
            self.scopes,
            [None if check_impl.scope.is_base else check_impl.scope.key for check_impl in self.all_check_impls],
        )

        return self.result_class(
            check_collection=Contract(
                data_source_name=self.data_source_impl.name if self.data_source_impl else None,
                dataset_prefix=self.checked_dataset.dataset.prefixes,
                dataset_name=self.checked_dataset.dataset.dataset_name,
                soda_qualified_dataset_name=self.soda_qualified_dataset_name,
                source=YamlFileContentInfo(
                    source_content_str=yaml_source_str_original,
                    local_file_path=self.yaml.yaml_source.file_path,
                    soda_cloud_file_id=soda_cloud_file_id,
                ),
                dataset_id=None,
            ),
            data_source=data_source,
            data_timestamp=self.data_timestamp,
            started_timestamp=self.started_timestamp,
            ended_timestamp=datetime.now(tz=timezone.utc),
            measurements=measurements,
            check_results=check_results,
            sending_results_to_soda_cloud_failed=False,
            status=verification_status,
            log_records=log_records,
            post_processing_stages=post_processing_stages,
            dataset_columns=_find_measured_dataset_columns(check_results) if self.publish_schema_metadata else None,
            number_of_scopes=scopes_count,
            number_of_scoped_checks=scoped_checks_count,
            number_of_unscoped_checks=unscoped_checks_count,
        )

    def _publish_result(self, verification_result: CheckCollectionResult) -> Optional[dict]:
        """Send the result to Soda Cloud, or flag on it why it was not sent. Returns the send response."""
        soda_cloud_response_json: Optional[dict] = None
        if self.soda_cloud and self.publish_results:
            if verification_result.data_source is None:
                logger.error(
                    f"Not sending results to Soda Cloud {Emoticons.CROSS_MARK} "
                    f"Data source not found. Check that the data source name in the YAML's "
                    f"'dataset' field matches the name in your data source configuration."
                )
                verification_result.sending_results_to_soda_cloud_failed = True
            elif not self._verify_check_sources_aligned(verification_result):
                # Alignment guard tripped — logging + flag already set inside the helper.
                # We intentionally skip the upload (don't even attempt) so the backend
                # never sees a misaligned batch (a single misaligned check would 500
                # the entire batch on the server-side ingestion filter).
                pass
            elif self.combine_uploads:
                # Session-level combined upload — executor sends after the loop (and applies
                # the same errored-without-results -> mark-scan-failed handling there).
                logger.debug(f"Deferring upload to session-level combined request " f"{Emoticons.FINGERS_CROSSED}")
            elif verification_result.errored_without_results and self.soda_config.soda_scan_id:
                # A runner-created (still PENDING) Cloud scan errored before producing any
                # check results. Report it as FAILED instead of sending results: an errored,
                # result-less batch makes Cloud attempt PENDING -> COMPLETED_WITH_ERRORS, which
                # the scan-state machine rejects (invalid_scan_state), whereas PENDING ->
                # FAILED is allowed — so no false RESULTS_NOT_SENT_TO_CLOUD (exit 4) is raised.
                # Gate on the scan id (what mark_scan_as_failed needs), not is_running_on_runner:
                # without a scan id we fall through to the normal upload below, which creates
                # the scan and preserves the errored result's Cloud visibility.
                self._mark_scan_failed(verification_result)
            else:
                # send_check_collection_results stamps scan_id + dataset_id
                # on the result internally; we just hold the response_json
                # for the post-processing handlers.
                soda_cloud_response_json = self.soda_cloud.send_check_collection_results(
                    [verification_result],
                    wire_source=self.wire_source,
                    scan_definition_suffix=type(self).scan_definition_suffix,
                    session_log_records=list(self.session_log_records),
                )
        else:
            logger.debug(f"Not sending results to Soda Cloud {Emoticons.CROSS_MARK}")
        return soda_cloud_response_json

    def _mark_scan_failed(self, verification_result: CheckCollectionResult) -> None:
        # Stamp the known scan id on the result so post-processing failure reporting
        # (run_post_processing_handlers) can update Cloud, and pass it explicitly
        # rather than have mark_scan_as_failed re-read it from the environment.
        verification_result.scan_id = self.soda_config.soda_scan_id
        marked_as_failed: bool = self.soda_cloud.mark_scan_as_failed(
            scan_id=verification_result.scan_id,
            logs=[*self.session_log_records, *(verification_result.log_records or [])],
        )
        if not marked_as_failed:
            # A rejected mark leaves the failure invisible on Cloud; surface it as a
            # send failure so the exit code goes > 3 and the launcher fallback marks
            # the scan failed itself.
            verification_result.sending_results_to_soda_cloud_failed = True

    def run_post_processing_handlers(
        self,
        verification_result: CheckCollectionResult,
        soda_cloud_send_results_response_json: Optional[dict],
    ) -> None:
        """Invoke every registered ``ContractVerificationHandler`` for this file.

        Called inline from ``verify()`` for non-combine subtypes only.
        Combine-upload subtypes are post-processed by the session executor
        instead, which dispatches ``handle_session`` once per wire-source
        group after the combined ``send_check_collection_results`` returns
        so handlers see the shared ``scan_id`` and ``response_json``. Files
        that were skipped from the combined upload (alignment guard, missing
        file_id, send failure) are still post-processed there with
        ``response_json=None`` to match this path's "run handlers regardless
        of upload success" semantics.
        """
        from soda_core.contracts.impl.contract_verification_impl import post_processing_handlers_for_current_scan

        scan_id = verification_result.scan_id
        for handler in post_processing_handlers_for_current_scan():
            try:
                handler.handle(
                    contract_impl=self,
                    data_source_impl=self.data_source_impl,
                    contract_verification_result=verification_result,
                    soda_cloud=self.soda_cloud,
                    soda_cloud_send_results_response_json=soda_cloud_send_results_response_json,
                    dwh_files=self.dwh_files,
                )
            except Exception as e:
                self.redaction_policy.log_exception(logger, f"Error in {self.display_name} verification handler", e)
                self._handle_post_processing_failure(scan_id=scan_id, exc=e, contract_verification_handler=handler)

    def verify_on_runner(
        self,
        soda_cloud_impl: SodaCloud,
        variables: dict,
        blocking_timeout_in_minutes: int,
        publish_results: bool,
        verbose: bool,
        check_paths: Optional[list[str]] = None,
        check_selectors: Optional[list] = None,
    ) -> CheckCollectionResult:
        """Runner-path verification. Default: raise NotImplementedError.

        Subtypes that support remote execution (``ContractImpl``) override.
        """
        raise NotImplementedError(f"{self.display_name} does not support runner execution")

    @classmethod
    def build_error_result(
        cls,
        yaml_source: CheckCollectionYamlSource,
        exception: BaseException,
    ) -> CheckCollectionResult:
        """Build a minimal ERROR-status result for a file that failed before
        producing real output.

        Used by per-item isolation in ``execute_check_collections``.
        """
        now = datetime.now(tz=timezone.utc)
        # Surface the failure instead of only stashing it on ``result.error``.
        # This is the isolation boundary for ``abort_on_first_error=False``
        # callers — always data standards, and any multi-file contract run.
        # They never re-raise, and the only other reader of ``result.error`` is
        # the Cloud ``mark_scan_as_failed`` path (gated on a scan_id), so
        # without this a local run exits non-zero having printed nothing.
        #
        # Capture into this placeholder's OWN Logs rather than emitting bare:
        # constructing a Logs leaves it active, so after the construct phase the
        # active target is the LAST-constructed collection. A bare emit here
        # would file this file's error under an unrelated sibling — and ship it
        # inside that sibling's Cloud log payload. ``preserve_active_logs``
        # stops the throwaway target leaking past this call.
        # No emoticon here: the console formatter already prefixes ERROR records
        # with one. Yaml parse errors also already carry their own
        # ", in <file>[line,column]" suffix, so only name the source when the
        # message does not locate itself.
        with preserve_active_logs():
            error_logs = Logs()
            logger.error(describe_construct_failure(exception, yaml_source))
        # Invariant: this placeholder Contract is never uploaded to Soda Cloud.
        # ``build_error_result`` is only invoked when the YAML failed to parse
        # before a real ``Contract`` could be constructed; the result it
        # produces has ERROR status and no ``soda_cloud_file_id`` is ever
        # attached to ``source``, so the engine's "upload if file id present"
        # gate in ``verify()`` skips it. The empty-string / empty-list /
        # ``None`` values below are inert: they exist solely to satisfy the
        # ``Contract`` dataclass signature on the in-memory result returned
        # to the launcher.
        result = cls.result_class(
            check_collection=Contract(
                data_source_name=None,
                dataset_prefix=[],
                dataset_name="",
                soda_qualified_dataset_name="",
                source=YamlFileContentInfo(
                    source_content_str=getattr(yaml_source, "yaml_str_original", None),
                    local_file_path=getattr(yaml_source, "file_path", None),
                ),
            ),
            data_source=None,
            data_timestamp=None,
            started_timestamp=now,
            ended_timestamp=now,
            status=CheckCollectionStatus.ERROR,
            measurements=[],
            check_results=[],
            sending_results_to_soda_cloud_failed=False,
            # Carries the error line captured above, so the placeholder is
            # self-diagnosing (a FAILED scan in Cloud no longer ships an empty
            # log payload) instead of leaving ``result.error`` the only record.
            log_records=error_logs.get_log_records(),
            post_processing_stages=[],
        )
        result.error = exception
        return result

    def build_log_summary(self, soda_qualified_dataset_name: str, check_results: list[CheckResult]) -> list[str]:
        from tabulate import tabulate

        summary_lines: list[str] = []

        outcome_counts: dict[CheckOutcome, int] = count_check_outcomes(check_results)
        failed_count: int = outcome_counts[CheckOutcome.FAILED]
        warned_count: int = outcome_counts[CheckOutcome.WARN]
        not_evaluated_count: int = outcome_counts[CheckOutcome.NOT_EVALUATED]
        passed_count: int = outcome_counts[CheckOutcome.PASSED]
        excluded_count: int = outcome_counts[CheckOutcome.EXCLUDED]
        total_count: int = sum(outcome_counts.values())

        error_count: int = len(self.logs.get_errors())

        table_lines = [
            ["Checks", total_count],
            ["Passed", passed_count, Emoticons.WHITE_CHECK_MARK],
        ]

        if failed_count > 0:
            table_lines.append(["Failed", failed_count, Emoticons.CROSS_MARK])
        else:
            table_lines.append(["Failed", failed_count, Emoticons.WHITE_CHECK_MARK])

        if warned_count > 0:
            table_lines.append(["Warned", warned_count, Emoticons.WARNING])
        else:
            table_lines.append(["Warned", warned_count, Emoticons.WHITE_CHECK_MARK])

        if not_evaluated_count > 0:
            table_lines.append(["Not Evaluated", not_evaluated_count, Emoticons.CROSS_MARK])
        else:
            table_lines.append(["Not Evaluated", not_evaluated_count, Emoticons.WHITE_CHECK_MARK])

        if excluded_count > 0:
            table_lines.append(["Excluded", excluded_count, Emoticons.QUESTION_MARK])
        else:
            table_lines.append(["Excluded", excluded_count, Emoticons.WHITE_CHECK_MARK])

        if error_count > 0:
            table_lines.append(["Runtime Errors", error_count, Emoticons.CROSS_MARK])
        else:
            table_lines.append(["Runtime Errors", error_count, Emoticons.WHITE_CHECK_MARK])

        summary_lines.append(f"\n### {self.display_name.capitalize()} results for {soda_qualified_dataset_name}")
        summary_lines.append(self.build_summary_table(check_results))

        overview_table = tabulate(table_lines, tablefmt="github", stralign="left")
        summary_lines.append(f"# Summary:\n{overview_table}\n")

        return [line for joined_line in summary_lines for line in joined_line.split("\n")]

    def log_table_extra_columns(self, check_result: CheckResult) -> dict:
        """Optional per-row extra columns for the results table logged by
        ``build_log_summary``.

        Default ``{}``: the table is unchanged for every collection type
        that doesn't override this (contract verification, regular metric
        monitoring, ...). Subtypes whose rows are otherwise visually
        identical (e.g. metric-monitoring BACKFILL — one row per backfilled
        window) override it to return e.g. ``{"Window": "2026-07-09"}``:
        NEW keys become columns inserted right after "Check" (participating
        in the row sort at that position); keys that already exist in the
        row (e.g. "Diagnostics") replace that cell's value in place.
        """
        return {}

    def log_table_header_overrides(self) -> dict[str, str]:
        """Optional header renames for the results table logged by
        ``build_log_summary``.

        Default ``{}``: headers are unchanged for every collection type that
        doesn't override this (contract verification, ...). Subtypes for
        which the standard header is a misnomer override it, e.g. metric
        monitoring returns ``{"Check": "Monitor"}`` so its table renders the
        "Check" column as "Monitor". This is a rename applied only when the
        table is rendered: row-dict keys (and the row sort) keep the internal
        names, so ``log_table_extra_columns`` overrides keep targeting e.g.
        ``"Diagnostics"`` regardless of how the header is displayed.
        """
        return {}

    def build_summary_table(self, check_results: list[CheckResult]) -> str:
        from tabulate import tabulate

        overview_table_data: list[dict] = []
        extra_column_names: list[str] = []  # caller-supplied NEW columns, in first-seen order
        for check_result in check_results:
            row = check_result.log_table_row()
            extra_columns = self.log_table_extra_columns(check_result)
            if extra_columns:
                row = _merge_log_table_extra_columns(row, extra_columns, extra_column_names)
            overview_table_data.append(row)

        # Sort by column name, check name, caller-supplied extra columns (none
        # by default) and check outcome
        sort_columns = ["Column", "Check", *extra_column_names, "Outcome"]
        overview_table_data.sort(key=lambda row: tuple(str(row.get(column, "")) for column in sort_columns))

        # Re-iterate rows data and remove column name if it is the same as the previous row
        previous_column_name: Optional[str] = None
        for row in overview_table_data:
            if previous_column_name == row["Column"]:
                row["Column"] = ""  # Clear column name if it is the same as the previous row
            else:
                previous_column_name = row["Column"]

        # Apply header renames (default {}) only at render time so the rows
        # above keep their internal keys for sorting and cell overrides.
        header_overrides: dict[str, str] = self.log_table_header_overrides()
        if header_overrides:
            overview_table_data = [
                {header_overrides.get(key, key): value for key, value in row.items()} for row in overview_table_data
            ]

        # Every cell is text. Without disable_numparse, tabulate reformats a cell that reads as a number, so an
        # identity like '941935e8' would print as 9.41935e+13.
        return tabulate(overview_table_data, headers="keys", tablefmt="grid", disable_numparse=True)

    @classmethod
    def _verify_duplicate_identities(cls, all_check_impls: list):
        checks_by_identity: dict = {}
        for check_impl in all_check_impls:
            existing_check_impl = checks_by_identity.get(check_impl.identity)
            if existing_check_impl:
                original_location: Optional[Location] = existing_check_impl.check_yaml.check_yaml_object.location
                original_location_str: str = f" Original({original_location})" if original_location else ""
                duplicate_location: Optional[Location] = check_impl.check_yaml.check_yaml_object.location
                duplicate_location_str: str = f" Duplicate({duplicate_location})" if duplicate_location else ""
                logger.error(
                    msg=(
                        f"Duplicate identity {check_impl.build_identity_path()}."
                        f"{original_location_str}{duplicate_location_str}"
                    ),
                    extra={
                        ExtraKeys.LOCATION: duplicate_location,
                    },
                )
            checks_by_identity[check_impl.identity] = check_impl

    def _verify_check_sources_aligned(self, verification_result: "CheckCollectionResult") -> bool:
        """Iterate every emitted check result and verify its per-check
        ``source`` override (if any) matches ``self.wire_source``.

        Today every check inherits the collection's ``wire_source`` by
        default (``Check.source is None`` → the wire emitter falls back
        to ``wire_source``), so this guard is a no-op for current code
        paths. It exists to defend against future extension code that
        emits a Check with an explicit ``source`` override that disagrees
        with the parent collection — server-side ingestion filters reject
        a misaligned batch and fail the entire upload on a single
        offending check.

        On mismatch:
        - logs an error per offending check (with ``full_path``, the
          offending ``source``, and the expected ``wire_source``);
        - sets ``sending_results_to_soda_cloud_failed = True`` on the result;
        - returns ``False`` so ``verify()`` skips the Cloud upload entirely.

        Returns ``True`` when every check passes (the common path).
        """
        offending: list = []
        for check_result in verification_result.check_results:
            check_source: Optional[str] = check_result.check.source
            if check_source is not None and check_source != self.wire_source:
                offending.append(check_result)

        if not offending:
            return True

        # These records land on ``verification_result.log_records`` directly:
        # that list is the live gatherer list, so launchers see them via
        # ``result.get_errors()`` with no re-collection.
        for check_result in offending:
            logger.error(
                f"Source mismatch — check '{check_result.check.check_path}' has "
                f"source={check_result.check.source!r} but parent collection "
                f"declares wire_source={self.wire_source!r}. Skipping Cloud upload to avoid "
                f"a backend-side source-mismatch failure on the whole batch."
            )

        verification_result.sending_results_to_soda_cloud_failed = True
        return False

    def _handle_post_processing_failure(
        self,
        scan_id: Optional[str],
        exc: Exception,
        contract_verification_handler,
    ):
        from soda_core.contracts.contract_verification import PostProcessingStageState

        if scan_id is None:
            logger.warning("Not sending post-processing stage updates to Soda Cloud - no scan ID")
            return
        if self.soda_cloud is None:
            logger.warning("Not sending post-processing stage updates to Soda Cloud - no Soda Cloud client")
            return
        # The stage error is a Cloud payload, not a log record: redact it here, like the log.
        error: Optional[str] = self.redaction_policy.redact_exception(exc)
        for post_processing_stage in contract_verification_handler.provides_post_processing_stages():
            self.soda_cloud.post_processing_update(
                stage=post_processing_stage.name,
                scan_id=scan_id,
                state=PostProcessingStageState.FAILED,
                error=error,
            )


def _merge_log_table_extra_columns(row: dict, extra_columns: dict, extra_column_names: list[str]) -> dict:
    """Merge one row's ``log_table_extra_columns`` result into the row dict.

    Keys already present in the row (e.g. "Diagnostics") replace that cell's
    value in place; NEW keys become columns inserted right after "Check" and
    are recorded in ``extra_column_names`` (first-seen order) so
    ``build_summary_table`` can let them participate in the row sort.
    """
    new_columns = {key: value for key, value in extra_columns.items() if key not in row}
    for column_name in new_columns:
        if column_name not in extra_column_names:
            extra_column_names.append(column_name)
    merged: dict = {}
    for key, value in row.items():
        merged[key] = extra_columns.get(key, value)
        if key == "Check":
            merged.update(new_columns)
    # A row without a "Check" cell still gets the new columns (appended).
    for key, value in new_columns.items():
        merged.setdefault(key, value)
    return merged
