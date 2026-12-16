from __future__ import annotations

import reprlib
from abc import ABC
from dataclasses import dataclass
from enum import Enum
from io import StringIO
from typing import Protocol

from ruamel.yaml import YAML
from soda_core.check_collections.base import CheckCollectionImpl, CheckCollectionSessionResult
from soda_core.common._deprecation import deprecated_kwarg
from soda_core.common.consistent_hash_builder import ConsistentHashBuilder
from soda_core.common.data_source_impl import DataSourceImpl
from soda_core.common.exceptions import InvalidArgumentException, InvalidRegexException, SodaCoreException
from soda_core.common.logs import Logs
from soda_core.common.number_conversions import is_finite_number
from soda_core.common.soda_cloud import SodaCloud
from soda_core.common.sql_dialect import *
from soda_core.common.yaml import USE_ENV_VARS_HINT, ContractYamlSource, DataSourceYamlSource, SodaCloudYamlSource
from soda_core.contracts.contract_verification import (
    Check,
    CheckCollectionStatus,
    CheckOutcome,
    CheckResult,
    ContractVerificationResult,
    ContractVerificationSessionResult,
    Measurement,
    PostProcessingStage,
    SodaException,
    Threshold,
)
from soda_core.contracts.impl.check_selector import CheckSelector
from soda_core.contracts.impl.contract_yaml import (
    THRESHOLD_LEVEL_WARN,
    CheckYaml,
    ColumnYaml,
    ContractYaml,
    MissingAncValidityCheckYaml,
    MissingAndValidityYaml,
    RegexFormat,
    ThresholdYaml,
    ValidReferenceDataYaml,
    is_known_threshold_level,
    normalize_threshold_level,
)
from soda_core.contracts.impl.diagnostics_warehouse_files import DiagnosticsWarehouseFiles
from soda_core.contracts.impl.scope import BASE_SCOPE_KEY, Scope, ScopeHandling, ScopeSupport

logger: logging.Logger = soda_logger


@dataclass
class PostProcessingSessionItem:
    """One successfully-verified file participating in session post-processing.

    Bundles what a ``ContractVerificationHandler`` needs to post-process a
    single file of a combined (``combine_uploads = True``) session:
      - ``contract_impl`` / ``verification_result`` — the per-file objects the
        handler operates on (the data source is read from
        ``contract_impl.data_source_impl`` only when a handler actually runs);
      - ``soda_cloud_send_results_response_json`` — the per-file Cloud response:
        the shared combined-upload response when this file was part of the
        upload, else ``None`` (mirrors the ``response_json`` the non-combined
        path passes to ``handle`` for files skipped from the upload).
    """

    contract_impl: ContractImpl
    verification_result: ContractVerificationResult
    soda_cloud_send_results_response_json: Optional[dict]


class ContractVerificationHandler(ABC):
    # Set by handlers that can only run when the results insert returns the Cloud-minted ids
    # (scan, dataset, check). Such a handler declares no stage on a run that will not get them.
    requires_result_handles: bool = False

    @abstractmethod
    def handle(
        self,
        contract_impl: ContractImpl,
        data_source_impl: Optional[DataSourceImpl],
        contract_verification_result: ContractVerificationResult,
        # Optional: None in local/no-cloud runs and when publish_results is False.
        soda_cloud: Optional[SodaCloud],
        # Optional: a file skipped from the combined upload is post-processed with response None.
        soda_cloud_send_results_response_json: Optional[dict],
        dwh_files: Optional[DiagnosticsWarehouseFiles] = None,
    ):
        pass

    @abstractmethod
    def provides_post_processing_stages(self) -> list[PostProcessingStage]:
        pass

    def handle_session(
        self,
        items: list[PostProcessingSessionItem],
        soda_cloud: Optional[SodaCloud],
        soda_cloud_send_results_response_json: Optional[dict] = None,
        dwh_files: Optional[DiagnosticsWarehouseFiles] = None,
    ) -> None:
        """Post-process a whole combined session in one call (default: per file).

        The session executor calls this ONCE per wire-source group after the
        single combined upload, passing every successfully-verified file of the
        group. ``soda_cloud_send_results_response_json`` is the shared group
        response (the one ``scanId``); per-file responses live on each item.
        ``soda_cloud`` may be ``None`` (local/no-cloud or publish_results=False).

        The default preserves the historical per-file behavior: invoke ``handle``
        for each item with that item's own response_json, isolating per-file
        failures via ``_handle_post_processing_failure`` exactly as the per-file
        path did. Subtypes needing true session scope (e.g. resolve shared config
        once, reuse one connection, post one aggregated stage update for the whole
        session) override this method.

        Contract for overriders: (1) isolate each item — one file's failure must
        not abort the rest; (2) ALWAYS post a terminal post-processing stage state
        (in a ``finally``), even when every item fails, so a stage never hangs;
        (3) the session runs after every ``verify()`` has returned, so nothing
        an override emits belongs to any single file: bracket per-item work with
        ``item.contract_impl.activate()``, which re-arms the file's own Logs
        (per-file attribution) and its own redaction policy (what the file's org
        blocks stays redacted). An override that keeps its own ``Logs`` brackets
        with ``item.contract_impl.redaction_policy.activate()`` instead.
        ``activate()`` only redacts log records already marked as carrying
        blocked content; a raised error is never marked. So an override that
        catches an error sends it through the file's policy before it reaches a
        log or a Cloud payload: ``redaction_policy.log_exception(logger,
        "<context>", e)`` to log it, ``redaction_policy.redact_exception(e)``
        for its text (e.g. in a stage error) — never ``str(e)`` or ``exc_info``.
        If the override itself raises, the executor marks the handler's stages
        FAILED as a backstop.
        """
        for item in items:
            # Capture this item's handler emissions (incl. the failure path) into
            # its own collection's gatherer, thread-labelled at emit time — they
            # would otherwise land in whichever Logs happens to be active after
            # phase 2 — and run them under the file's own redaction policy, since
            # each file carries its own org settings.
            with item.contract_impl.activate():
                try:
                    self.handle(
                        contract_impl=item.contract_impl,
                        data_source_impl=item.contract_impl.data_source_impl,
                        contract_verification_result=item.verification_result,
                        soda_cloud=soda_cloud,
                        soda_cloud_send_results_response_json=item.soda_cloud_send_results_response_json,
                        dwh_files=dwh_files,
                    )
                except Exception as e:
                    # Same message shape as the per-file path (run_post_processing_handlers) so log
                    # parsing / monitoring stays consistent across the combine and non-combine paths.
                    item.contract_impl.redaction_policy.log_exception(
                        logger, f"Error in {item.contract_impl.display_name} verification handler", e
                    )
                    item.contract_impl._handle_post_processing_failure(
                        scan_id=item.verification_result.scan_id,
                        exc=e,
                        contract_verification_handler=self,
                    )


class ContractVerificationHandlerRegistry(ABC):
    contract_verification_handlers: list[ContractVerificationHandler] = []
    post_processing_stages: dict[str, ContractVerificationHandler] = {}

    @classmethod
    def register(cls, verification_handler: ContractVerificationHandler) -> None:
        cls.contract_verification_handlers.append(verification_handler)
        for stage in verification_handler.provides_post_processing_stages():
            stage_name = stage.name
            if stage_name in cls.post_processing_stages:
                logger.warning(f"Overriding existing verification handler for post-processing stage {stage_name}")
            cls.post_processing_stages[stage_name] = verification_handler


def _runs_on_current_scan(handler: ContractVerificationHandler) -> bool:
    """Whether the current run gives this handler what it needs: a handler keyed by the ids a
    synchronous insert returns takes no part in a run whose context cannot provide them."""
    from soda_core.common.scan_context import get_scan_context

    return not handler.requires_result_handles or get_scan_context().provides_result_handles


def post_processing_handlers_for_current_scan() -> list[ContractVerificationHandler]:
    """The registered handlers to dispatch on the current run. Both dispatch sites (the per-file
    loop inside ``verify()`` and the session executor's phase 3) go through here, so a handler
    that declares no stage on this run is not run against ``None`` ids either."""
    return [
        handler
        for handler in ContractVerificationHandlerRegistry.contract_verification_handlers
        if _runs_on_current_scan(handler)
    ]


def collect_post_processing_stages() -> list[PostProcessingStage]:
    """The post-processing stages a run declares in its results payload.

    A stage nobody can complete stays ONGOING on Soda Cloud and keeps the scan's logs pending
    server-side, so handlers that need result handles contribute nothing to a run without them.

    Only the synchronous insert carries the field to the backend. A batched run's stages ride
    ``sodaCoreScanEndAsync``, which ``SodaCloud.scan_end_async`` sends without any, so on that
    path the filter is a second guard: no handler that needs result handles declares a stage
    there either way.
    """
    stages: list[PostProcessingStage] = []
    for handler in ContractVerificationHandlerRegistry.post_processing_stages.values():
        if _runs_on_current_scan(handler):
            stages += handler.provides_post_processing_stages()
    return stages


def validate_data_source_impls(data_source_impls: Optional[list[DataSourceImpl]]) -> list[DataSourceImpl]:
    """Returns data_source_impls, and [] for None. Raises InvalidArgumentException for anything but a list of data
    sources."""
    if data_source_impls is None:
        return []
    not_data_sources: list = (
        [d for d in data_source_impls if not isinstance(d, DataSourceImpl)]
        if isinstance(data_source_impls, list)
        else [data_source_impls]
    )
    if not_data_sources:
        raise InvalidArgumentException(
            f"Expected a list of data sources, and got a {type(not_data_sources[0]).__name__}"
        )
    return data_source_impls


class ContractVerificationSessionImpl:
    """Implements the contract verification session.

    @param contract_yaml_sources: The list of contract YAML sources to verify.
    @param only_validate_without_execute: If True, only validate the contracts without executing them.
    @param variables: The variables to use in the contract queries.
    @param data_timestamp: The timestamp of the data to use for the verification.
    @param data_source_impls: The data source implementations to use for the verification.
    @param data_source_yaml_sources: The data source YAML sources to use for the verification.
    @param soda_cloud_impl: The Soda Cloud implementation to use for the verification.
    @param soda_cloud_publish_results: If True, publish the results to Soda Cloud.
    @param soda_cloud_use_runner: If True, use the Soda Cloud Runner (formerly Soda Agent) for the verification.
    @param soda_cloud_verbose: If True, enable verbose logging for the Soda Cloud Runner.
    @param soda_cloud_use_runner_blocking_timeout_in_minutes: The timeout for the Soda Cloud Runner.
    @param check_paths: The check paths to run. A local run adds them to the check selectors, the runner gets them
        as given.
    @param check_selectors: The check selectors, without the check paths.
    @param dwh_files: Bundled Diagnostics Warehouse YAML file paths (primary + optional metadata target).
    """

    @classmethod
    def execute(
        cls,
        contract_yaml_sources: list[ContractYamlSource],
        only_validate_without_execute: bool = False,
        variables: Optional[dict[str, str]] = None,
        data_timestamp: Optional[str] = None,
        data_source_impls: Optional[list[DataSourceImpl]] = None,
        data_source_yaml_sources: Optional[list[DataSourceYamlSource]] = None,
        soda_cloud_impl: Optional[SodaCloud] = None,
        soda_cloud_publish_results: bool = False,
        soda_cloud_use_runner: Optional[bool] = None,
        soda_cloud_verbose: bool = False,
        soda_cloud_use_runner_blocking_timeout_in_minutes: Optional[int] = None,
        check_paths: Optional[list[str]] = None,
        check_selectors: Optional[list[CheckSelector]] = None,
        dwh_files: Optional[DiagnosticsWarehouseFiles] = None,
        logs: Optional[Logs] = None,
        execution_dataset: Optional[str] = None,
        publish_schema_metadata: Optional[bool] = None,
        use_env_vars: bool = False,
        **kwargs,
    ):
        # Backwards-compat: accept the legacy "agent" kwarg names. Optional[T] = None +
        # normalize-at-bottom lets us forward the new param to deprecated_kwarg without
        # tripping its conflict check when the caller only supplied the legacy name.
        soda_cloud_use_runner = deprecated_kwarg(
            kwargs, "soda_cloud_use_agent", "soda_cloud_use_runner", soda_cloud_use_runner
        )
        soda_cloud_use_runner_blocking_timeout_in_minutes = deprecated_kwarg(
            kwargs,
            "soda_cloud_use_agent_blocking_timeout_in_minutes",
            "soda_cloud_use_runner_blocking_timeout_in_minutes",
            soda_cloud_use_runner_blocking_timeout_in_minutes,
        )
        if kwargs:
            raise TypeError(f"Unexpected keyword arguments: {sorted(kwargs)}")
        if soda_cloud_use_runner is None:
            soda_cloud_use_runner = False
        if soda_cloud_use_runner_blocking_timeout_in_minutes is None:
            soda_cloud_use_runner_blocking_timeout_in_minutes = 60

        # A caller-supplied collector (the CLI failure-reporting wrapper's) is reused so
        # every session record reaches its failure report; constructing an inner Logs
        # here would displace the caller's active collector.
        logs: Logs = logs if logs is not None else Logs()

        # Validate input contract_yaml_sources
        assert isinstance(contract_yaml_sources, list)
        assert all(
            isinstance(contract_yaml_source, ContractYamlSource) for contract_yaml_source in contract_yaml_sources
        )

        # Validate input variables
        if variables is None:
            variables = {}
        else:
            assert isinstance(variables, dict)
            assert all(isinstance(k, str) and isinstance(v, (str, Number)) for k, v in variables.items())

        data_source_impls = validate_data_source_impls(data_source_impls)

        # Validate input data_source_yaml_sources
        if data_source_yaml_sources is None:
            data_source_yaml_sources = []
        else:
            assert isinstance(data_source_yaml_sources, list)
            assert all(
                isinstance(data_source_yaml_source, DataSourceYamlSource) or soda_cloud_use_runner
                for data_source_yaml_source in data_source_yaml_sources
            )

        # Validate input soda_cloud_impl
        if soda_cloud_impl is not None:
            assert isinstance(soda_cloud_impl, SodaCloud)

        # Validate input soda_cloud_skip_publish
        assert isinstance(soda_cloud_publish_results, bool)

        # Validate input soda_cloud_use_runner
        assert isinstance(soda_cloud_use_runner, bool)

        # Validate input soda_cloud_use_runner_blocking_timeout_in_minutes
        assert isinstance(soda_cloud_use_runner_blocking_timeout_in_minutes, int)

        if check_selectors is None:
            check_selectors = []

        if soda_cloud_use_runner and (execution_dataset is not None or publish_schema_metadata is False):
            raise InvalidArgumentException(
                "execution_dataset and publish_schema_metadata=False work only for a local verification, not on a "
                "runner"
            )
        if use_env_vars and soda_cloud_use_runner:
            raise InvalidArgumentException(
                "use_env_vars works only for a local verification, not on a runner: the environment variables "
                "of this process are not those of the runner"
            )
        # ContractYaml reads these from its source when it parses the contract. Every run sets them, so a source
        # that an earlier run verified with use_env_vars does not resolve ${env.NAME} in a run without it. Only a
        # local run can turn use_env_vars on, so only its error names the switch.
        for contract_yaml_source in contract_yaml_sources:
            contract_yaml_source.use_env_vars = use_env_vars
            contract_yaml_source.use_env_vars_hint = None if soda_cloud_use_runner else USE_ENV_VARS_HINT
        if soda_cloud_use_runner:
            contract_verification_results: list[ContractVerificationResult] = cls._execute_on_runner(
                contract_yaml_sources=contract_yaml_sources,
                variables=variables,
                soda_cloud_impl=soda_cloud_impl,
                soda_cloud_use_runner_blocking_timeout_in_minutes=soda_cloud_use_runner_blocking_timeout_in_minutes,
                soda_cloud_publish_results=soda_cloud_publish_results,
                soda_cloud_verbose=soda_cloud_verbose,
                check_paths=check_paths,
                check_selectors=check_selectors,
            )

        else:
            local_session_result: CheckCollectionSessionResult = cls._execute_locally(
                logs=logs,
                execution_dataset=execution_dataset,
                publish_schema_metadata=publish_schema_metadata,
                contract_yaml_sources=contract_yaml_sources,
                only_validate_without_execute=only_validate_without_execute,
                provided_variable_values=variables,
                data_timestamp=data_timestamp,
                data_source_impls=data_source_impls,
                data_source_yaml_sources=data_source_yaml_sources,
                soda_cloud_impl=soda_cloud_impl,
                soda_cloud_publish_results=soda_cloud_publish_results,
                # A local run matches the check paths as check_path selectors, after the other selectors.
                check_selectors=[*check_selectors, *CheckSelector.from_check_paths(check_paths)],
                dwh_files=dwh_files,
            )
            return ContractVerificationSessionResult(
                contract_verification_results=list(local_session_result.results),
                session_log_records=local_session_result.session_log_records,
            )
        return ContractVerificationSessionResult(contract_verification_results=contract_verification_results)

    @classmethod
    def _execute_locally(
        cls,
        logs: Logs,
        contract_yaml_sources: list[ContractYamlSource],
        only_validate_without_execute: bool,
        provided_variable_values: dict[str, str],
        data_timestamp: Optional[str],
        data_source_impls: list[DataSourceImpl],
        data_source_yaml_sources: list[DataSourceYamlSource],
        soda_cloud_impl: Optional[SodaCloud],
        soda_cloud_publish_results: bool,
        check_selectors: list[CheckSelector],
        dwh_files: Optional[DiagnosticsWarehouseFiles] = None,
        execution_dataset: Optional[str] = None,
        publish_schema_metadata: Optional[bool] = None,
    ) -> CheckCollectionSessionResult:
        "Verifies Contracts locally by funnelling through ``execute_check_collections``."
        from soda_core.check_collections.session import execute_check_collections

        data_source_impls_by_name: dict[str, DataSourceImpl] = cls._build_data_source_impls_by_name(
            data_source_impls=data_source_impls,
            data_source_yaml_sources=data_source_yaml_sources,
            provided_variable_values=provided_variable_values,
        )

        # Track which data sources had no open connection at session start so
        # we only close those that this session itself opened (caller-supplied
        # pre-opened connections are left alone, matching historical behavior).
        names_to_close: list[str] = [
            name for name, ds in data_source_impls_by_name.items() if not ds.has_open_connection()
        ]

        # Contract convention: the parse-time "primary" data source is the
        # entry registered under the literal name ``"primary_datasource"``
        # in ``data_source_impls_by_name``. Resolve here so the universal
        # ``execute_check_collections`` executor stays free of contract-
        # specific naming conventions.
        primary_data_source_impl: Optional[DataSourceImpl] = data_source_impls_by_name.get("primary_datasource")
        try:
            # Single-input contract callers historically re-raise on parse /
            # construction failure (tests rely on ``pytest.raises(...)``);
            # multi-input callers isolate per-item errors. ``ContractImpl``
            # resolves its own per-contract data source from
            # ``all_data_source_impls`` inside ``__init__``.
            #
            # Dispatch is by-kind: each contract yaml routes via its
            # top-level ``kind:`` field (defaulting to ``"contract"`` for
            # BC with existing YAMLs that don't declare one).
            session_result = execute_check_collections(
                yaml_sources=list(contract_yaml_sources),
                data_source_impl=None,
                soda_cloud_impl=soda_cloud_impl,
                publish_results=soda_cloud_publish_results,
                only_validate_without_execute=only_validate_without_execute,
                variables=provided_variable_values,
                data_timestamp=data_timestamp,
                all_data_source_impls=data_source_impls_by_name,
                check_selectors=check_selectors,
                dwh_files=dwh_files,
                abort_on_first_error=(len(contract_yaml_sources) == 1),
                logs=logs,
                primary_data_source_impl=primary_data_source_impl,
                # The contract surface publishes ``list[ContractVerificationResult]``;
                # use ``ContractImpl`` for unknown-kind fallback so the ERROR
                # placeholder's ``result_class`` matches that declared return.
                default_impl_class=ContractImpl,
                execution_dataset=execution_dataset,
                publish_schema_metadata=publish_schema_metadata,
            )
        finally:
            for name in names_to_close:
                ds = data_source_impls_by_name.get(name)
                if ds is not None and ds.has_open_connection():
                    ds.close_connection()
        return session_result

    @classmethod
    def _build_data_source_impls_by_name(
        cls,
        data_source_impls: list[DataSourceImpl],
        data_source_yaml_sources: list[DataSourceYamlSource],
        provided_variable_values: dict[str, str],
    ) -> dict[str, DataSourceImpl]:
        all_data_source_impls: list[DataSourceImpl] = list(data_source_impls or []) + [
            DataSourceImpl.from_yaml_source(
                data_source_yaml_source=data_source_yaml_source, provided_variable_values=provided_variable_values
            )
            for data_source_yaml_source in data_source_yaml_sources
        ]
        data_source_impl_by_name: dict[str, DataSourceImpl] = {}
        for data_source_impl in all_data_source_impls:
            if data_source_impl.name in data_source_impl_by_name:
                raise InvalidArgumentException(
                    f"Two data sources are named '{data_source_impl.name}'. Pass each data source once, under a "
                    f"name of its own"
                )
            data_source_impl_by_name[data_source_impl.name] = data_source_impl
        return data_source_impl_by_name

    @classmethod
    def _build_soda_cloud_impl(
        cls,
        soda_cloud_impl: Optional[SodaCloud],
        soda_cloud_yaml_source: Optional[SodaCloudYamlSource],
        provided_variable_values: dict[str, str],
    ) -> Optional[SodaCloud]:
        if soda_cloud_impl:
            return soda_cloud_impl
        if soda_cloud_yaml_source:
            return SodaCloud.from_yaml_source(
                soda_cloud_yaml_source=soda_cloud_yaml_source, provided_variable_values=provided_variable_values
            )
        return None

    @classmethod
    def _execute_on_runner(
        cls,
        contract_yaml_sources: list[ContractYamlSource],
        variables: dict[str, str],
        soda_cloud_impl: Optional[SodaCloud],
        soda_cloud_use_runner_blocking_timeout_in_minutes: int,
        soda_cloud_publish_results: bool,
        soda_cloud_verbose: bool,
        check_paths: Optional[list[str]] = None,
        check_selectors: Optional[list[CheckSelector]] = None,
    ) -> list[ContractVerificationResult]:
        "Verifies Contracts on the Soda Cloud Runner (formerly agent)."
        from soda_core.check_collections.session import raise_if_unknown_scope_keys

        contract_verification_results: list[ContractVerificationResult] = []
        for contract_yaml_source in contract_yaml_sources:
            try:
                contract_yaml: ContractYaml = ContractYaml.parse(
                    yaml_source=contract_yaml_source, provided_variable_values=variables
                )
                # Build a ContractImpl whose only job is to dispatch through
                # ``verify_on_runner``. ``data_source_impl`` and
                # ``soda_cloud_impl`` are left None on the impl, and
                # ``only_validate_without_execute=True`` keeps the engine
                # from connecting to a data source or executing queries.
                # ``__init__`` is NOT a no-op: it parses columns/checks,
                # builds the metrics resolver, resolves the row-count
                # metric, constructs the dataset CTE, and instantiates
                # registered extensions. None of that hits the network,
                # but any errors logged during the parse are popped from
                # the impl's own ``Logs`` below and prepended onto the
                # returned result — otherwise ``soda_cloud.verify_contract
                # _on_runner``'s late-bound ``Logs()`` (which starts AFTER
                # this construction) would silently drop them.
                contract_impl: ContractImpl = ContractImpl(
                    yaml=contract_yaml,
                    only_validate_without_execute=True,
                )
                init_log_records = contract_impl.logs.get_log_records()
                contract_impl.logs.close()
            except Exception as exc:
                logger.error(msg=f"Could not verify contract {contract_yaml_source}", exc_info=True)
                # Same per-item isolation as the local path: keep an ERROR placeholder for the
                # item. Dropping it left the session without a result, and an empty session
                # reads as a pass.
                contract_verification_results.append(ContractImpl.build_error_result(contract_yaml_source, exc))
                continue

            # Soda Cloud refuses a scope key the file does not declare. Refuse it here, as a local run does.
            # Outside any try, so the error stops the session before this file is sent.
            raise_if_unknown_scope_keys([(contract_impl, ContractImpl, None, contract_yaml_source)], check_selectors)

            try:
                contract_verification_result: ContractVerificationResult = contract_impl.verify_on_runner(
                    soda_cloud_impl=soda_cloud_impl,
                    variables=variables,
                    blocking_timeout_in_minutes=soda_cloud_use_runner_blocking_timeout_in_minutes,
                    publish_results=soda_cloud_publish_results,
                    verbose=soda_cloud_verbose,
                    check_paths=check_paths,
                    check_selectors=check_selectors,
                )
                if init_log_records:
                    contract_verification_result.log_records = init_log_records + (
                        contract_verification_result.log_records or []
                    )
                contract_verification_results.append(contract_verification_result)
            except Exception as exc:
                logger.error(msg=f"Could not verify contract {contract_yaml_source}", exc_info=True)
                contract_verification_results.append(ContractImpl.build_error_result(contract_yaml_source, exc))
        return contract_verification_results

    @classmethod
    def _execute_on_agent(cls, *args, **kwargs) -> list[ContractVerificationResult]:
        """Deprecated alias for :py:meth:`_execute_on_runner`."""
        from soda_core.common._deprecation import warn_deprecated

        warn_deprecated(
            "ContractVerificationSessionImpl._execute_on_agent",
            "ContractVerificationSessionImpl._execute_on_runner",
        )
        # Map the legacy timeout kwarg to the canonical one. We accept either name
        # for backwards compatibility; the helper raises on conflicting values.
        kwargs["soda_cloud_use_runner_blocking_timeout_in_minutes"] = deprecated_kwarg(
            kwargs,
            "soda_cloud_use_agent_blocking_timeout_in_minutes",
            "soda_cloud_use_runner_blocking_timeout_in_minutes",
            kwargs.get("soda_cloud_use_runner_blocking_timeout_in_minutes"),
        )
        if kwargs["soda_cloud_use_runner_blocking_timeout_in_minutes"] is None:
            del kwargs["soda_cloud_use_runner_blocking_timeout_in_minutes"]
        return cls._execute_on_runner(*args, **kwargs)


class CheckCollectionImplExtension(Protocol):
    # True on an extension that runs declared scopes in activate_scopes. Core then leaves reporting a scope that
    # stayed inactive to the extension.
    runs_scopes: bool = False

    def __init__(self, contract_impl: CheckCollectionImpl):
        self.contract_impl: CheckCollectionImpl = contract_impl

    def parse_checks(self, contract_impl: CheckCollectionImpl) -> list[CheckImpl]:
        return []

    def build_queries(self, contract_impl: CheckCollectionImpl) -> list[Query]:
        return []

    def activate_scopes(self, contract_impl: CheckCollectionImpl) -> None:
        return None


class ContractImpl(CheckCollectionImpl):
    """Contract subtype — same engine as ``CheckCollectionImpl``, contract identity.

    Engine logic (parse columns/checks, resolve metrics, build queries,
    execute, upload to Cloud) is inherited from ``CheckCollectionImpl``.
    """

    kind: str = "contract"
    wire_source: str = "soda-contract"
    uploads_yaml_file: bool = True
    display_name: str = "contract"
    yaml_class: type[ContractYaml] = ContractYaml
    result_class: type[ContractVerificationResult] = ContractVerificationResult
    # Contracts upload with a bare (un-prefixed) ``checkPath`` — the
    # backend's contract ingestion path doesn't route by
    # ``firstSegmentOf(checkPath)``, so ``collection_id`` is not needed.
    requires_collection_id: bool = False
    # Contracts run declared scopes; see CheckCollectionImpl.scope_support.
    scope_support: ScopeHandling = ScopeSupport()

    # Per-kind extension override slot. Global extensions live on the
    # ``CheckCollectionImpl`` base and apply to every kind; this dict is the
    # contract-only override (empty today — reconciliation registers globally).
    # ``register_extension`` auto-isolates it so a contract-specific
    # registration never touches the base or a sibling subtype.
    impl_extensions: dict[str, type[CheckCollectionImplExtension]] = {}

    def identity_prefix(self) -> tuple:
        """Contracts emit checks with no identity prefix so per-check
        identity hashes stay byte-identical to historical emissions."""
        return ()

    def __init__(
        self,
        logs: Optional[Logs] = None,
        only_validate_without_execute: bool = False,
        data_source_impl: Optional[DataSourceImpl] = None,
        all_data_source_impls: Optional[dict[str, DataSourceImpl]] = None,
        data_timestamp: Optional[datetime] = None,
        execution_timestamp: Optional[datetime] = None,
        publish_results: bool = False,
        check_selectors: Optional[list[CheckSelector]] = None,
        dwh_files: Optional[DiagnosticsWarehouseFiles] = None,
        # Universal kwargs from ``CheckCollectionImpl`` — the session
        # executor passes these and they are the canonical names. The
        # legacy contract-specific aliases (``contract_yaml=`` /
        # ``soda_cloud=``) were dropped: callers in soda-core now pass
        # ``yaml=`` / ``soda_cloud_impl=``. soda-extensions consumers
        # cascade in a follow-up dispatch.
        yaml: Optional[ContractYaml] = None,
        soda_cloud_impl: Optional[SodaCloud] = None,
        execution_dataset: Optional[str] = None,
        publish_schema_metadata: Optional[bool] = None,
    ):
        # Data-source resolution (data_source_impl=None + all_data_source_impls →
        # look up by the dataset's leading name segment) now lives in the base
        # CheckCollectionImpl.__init__, so every kind — contract, data standard,
        # future kinds — resolves identically.
        super().__init__(
            yaml=yaml,
            data_source_impl=data_source_impl,
            soda_cloud_impl=soda_cloud_impl,
            publish_results=publish_results,
            only_validate_without_execute=only_validate_without_execute,
            check_selectors=check_selectors if check_selectors is not None else [],
            execution_timestamp=execution_timestamp,
            data_timestamp=data_timestamp,
            all_data_source_impls=all_data_source_impls,
            dwh_files=dwh_files,
            logs=logs,
            execution_dataset=execution_dataset,
            publish_schema_metadata=publish_schema_metadata,
        )

    @property
    def is_test_verification_on_runner(self) -> bool:
        """Contract-specific test-mode predicate.

        True when running on the Soda Cloud Runner (formerly agent) in test-scan mode
        (as determined by ``EnvConfigHelper`` env vars).
        """
        return self.soda_config.is_running_on_runner and self.soda_config.is_contract_test_scan_definition_type

    @property
    def is_test_verification_on_agent(self) -> bool:
        """Deprecated alias for :pyattr:`is_test_verification_on_runner`."""
        from soda_core.common._deprecation import warn_deprecated

        warn_deprecated(
            "ContractImpl.is_test_verification_on_agent",
            "ContractImpl.is_test_verification_on_runner",
        )
        return self.is_test_verification_on_runner

    def verify_on_runner(
        self,
        soda_cloud_impl: SodaCloud,
        variables: dict,
        blocking_timeout_in_minutes: int,
        publish_results: bool,
        verbose: bool,
        check_paths: Optional[list[str]] = None,
        check_selectors: Optional[list[CheckSelector]] = None,
    ) -> ContractVerificationResult:
        return soda_cloud_impl.verify_contract_on_runner(
            contract_yaml=self.yaml,
            variables=variables,
            blocking_timeout_in_minutes=blocking_timeout_in_minutes,
            publish_results=publish_results,
            verbose=verbose,
            check_paths=check_paths,
            check_selectors=check_selectors,
        )

    def verify_on_agent(self, *args, **kwargs) -> ContractVerificationResult:
        """Deprecated alias for :py:meth:`verify_on_runner`."""
        from soda_core.common._deprecation import warn_deprecated

        warn_deprecated("ContractImpl.verify_on_agent", "ContractImpl.verify_on_runner")
        return self.verify_on_runner(*args, **kwargs)


def _get_contract_verification_status(has_errors: bool, check_results: list[CheckResult]) -> CheckCollectionStatus:
    if has_errors:
        return CheckCollectionStatus.ERROR

    if any(check_result.outcome == CheckOutcome.FAILED for check_result in check_results):
        return CheckCollectionStatus.FAILED

    if any(check_result.outcome == CheckOutcome.WARN for check_result in check_results):
        return CheckCollectionStatus.WARNED

    if all(check_result.outcome == CheckOutcome.PASSED for check_result in check_results):
        return CheckCollectionStatus.PASSED

    return CheckCollectionStatus.UNKNOWN


class MeasurementValues:
    def __init__(self, measurements: list[Measurement]):
        self.metric_values_by_id: dict[str, any] = {
            measurement.metric_id: measurement.value for measurement in measurements
        }
        self.metric_ids_being_derived: set[str] = set()

    def get_value(self, metric_impl: MetricImpl) -> any:
        return self.metric_values_by_id.get(metric_impl.id)

    def is_measured(self, metric_impl: MetricImpl) -> bool:
        """True iff the metric has a measurement, even a NULL one. A failed query records none."""
        return metric_impl.id in self.metric_values_by_id

    def all_measured(self, *metric_impls: "MetricImpl") -> bool:
        """True iff every metric has a non-None measurement.

        Intent: gate threshold-value construction in `evaluate()`. If any dependency
        is unmeasured (upstream aggregation query failed), callers must keep
        `threshold_value=None` so `evaluate_threshold(None)` returns NOT_EVALUATED
        — defaulting it to a Number (e.g. 0) would falsely PASS against thresholds
        like `must_be: 0`.

        Note: this is `is not None`, not `isinstance(Number)`. Diagnostic-dict
        population in `evaluate()` already gates on `isinstance(Number)` for type
        narrowing — that's a different concern and stays as-is.
        """
        return all(self.get_value(m) is not None for m in metric_impls)

    def derive_value(self, derived_metric_impl: DerivedMetricImpl) -> None:
        if derived_metric_impl.id not in self.metric_values_by_id:
            if derived_metric_impl.id in self.metric_ids_being_derived:
                logger.error("Bug: please report circular reference in derived metrics")
            else:
                self.metric_ids_being_derived.add(derived_metric_impl.id)
                for metric_dependency in derived_metric_impl.get_metric_dependencies():
                    if isinstance(metric_dependency, DerivedMetricImpl):
                        self.derive_value(metric_dependency)
                self.metric_ids_being_derived.remove(derived_metric_impl.id)
                value = derived_metric_impl.compute_derived_value(self)
                self.metric_values_by_id[derived_metric_impl.id] = value


class ColumnImpl:
    def __init__(self, contract_impl: ContractImpl, column_yaml: ColumnYaml):
        self.column_yaml: ColumnYaml = column_yaml
        self.missing_and_validity: MissingAndValidity = MissingAndValidity(missing_and_validity_yaml=column_yaml)
        self.check_impls: list[CheckImpl] = []
        if column_yaml.check_yamls:
            for check_yaml in column_yaml.check_yamls:
                if check_yaml:
                    check = CheckImpl.parse_check(
                        contract_impl=contract_impl,
                        column_impl=self,
                        check_yaml=check_yaml,
                    )
                    self.check_impls.append(check)

    @property
    def column_expression(self) -> SqlExpressionStr | COLUMN:
        if self.column_yaml.column_expression:
            return SqlExpressionStr(self.column_yaml.column_expression)

        return COLUMN(self.column_yaml.name)


class ValidReferenceData:
    @classmethod
    def parse(cls, valid_reference_data_yaml: Optional[ValidReferenceDataYaml]) -> Optional[ValidReferenceData]:
        return (
            ValidReferenceData(valid_reference_data_yaml)
            if valid_reference_data_yaml and valid_reference_data_yaml.dataset and valid_reference_data_yaml.column
            else None
        )

    def __init__(self, valid_reference_data_yaml: ValidReferenceDataYaml):
        dataset_identifier: DatasetIdentifier = DatasetIdentifier.parse(valid_reference_data_yaml.dataset)
        self.data_source_name: str = dataset_identifier.data_source_name
        self.dataset_prefix: list[str] = dataset_identifier.prefixes
        self.dataset_name: str = dataset_identifier.dataset_name
        self.column: str = valid_reference_data_yaml.column


class MissingAndValidity:
    def __init__(self, missing_and_validity_yaml: MissingAndValidityYaml):
        self.missing_values: Optional[list] = missing_and_validity_yaml.missing_values
        self.missing_format: Optional[RegexFormat] = missing_and_validity_yaml.missing_format

        self.invalid_values: Optional[list] = missing_and_validity_yaml.invalid_values
        self.invalid_format: Optional[RegexFormat] = missing_and_validity_yaml.invalid_format
        self.valid_values: Optional[list] = missing_and_validity_yaml.valid_values
        self.valid_format: Optional[RegexFormat] = missing_and_validity_yaml.valid_format
        self.valid_min: Optional[Number] = missing_and_validity_yaml.valid_min
        self.valid_max: Optional[Number] = missing_and_validity_yaml.valid_max
        self.valid_length: Optional[int] = missing_and_validity_yaml.valid_length
        self.valid_min_length: Optional[int] = missing_and_validity_yaml.valid_min_length
        self.valid_max_length: Optional[int] = missing_and_validity_yaml.valid_max_length
        self.valid_reference_data: Optional[ValidReferenceData] = ValidReferenceData.parse(
            missing_and_validity_yaml.valid_reference_data
        )

    def is_missing_expr(self, column_expression: COLUMN | SqlExpressionStr) -> SqlExpression:
        is_missing_clauses: list[SqlExpression] = [IS_NULL(column_expression)]
        if isinstance(self.missing_values, list):
            literal_values = [LITERAL(value) for value in self.missing_values]
            is_missing_clauses.append(IN(column_expression, literal_values))
        if isinstance(self.missing_format, RegexFormat) and isinstance(self.missing_format.regex, str):
            is_missing_clauses.append(REGEX_LIKE(column_expression, self.missing_format.regex))
        return OR.optional(is_missing_clauses)

    def is_invalid_expr(self, column_expression: str | COLUMN | SqlExpressionStr) -> Optional[SqlExpression]:
        invalid_clauses: list[SqlExpression] = []
        if isinstance(self.valid_values, list):
            literal_values = [LITERAL(value) for value in self.valid_values if value is not None]
            if None in self.valid_values:
                invalid_clauses.append(
                    AND([NOT(IN(column_expression, literal_values)), IS_NOT_NULL(column_expression)])
                )
            elif not self.valid_values:
                # No value is valid -> every row is invalid. Use a portable always-true predicate
                # (1 = 1) rather than a bare boolean literal: a standalone TRUE/FALSE is not a valid
                # condition on data sources without a native boolean type in predicate position
                # (e.g. pre-23ai Oracle, where it would render as `1` -> ORA-00920).
                invalid_clauses.append(EQ(LITERAL(1), LITERAL(1)))
            else:
                invalid_clauses.append(NOT(IN(column_expression, literal_values)))
        if isinstance(self.invalid_values, list):
            literal_values = [LITERAL(value) for value in self.invalid_values if value is not None]
            if None in self.invalid_values:
                invalid_clauses.append(OR([IN(column_expression, literal_values), IS_NULL(column_expression)]))
            elif not self.invalid_values:
                # No value is explicitly invalid -> always-false predicate (1 = 0); see the
                # valid_values note above on why a bare boolean literal is not portable.
                invalid_clauses.append(EQ(LITERAL(1), LITERAL(0)))
            else:
                invalid_clauses.append(IN(column_expression, literal_values))
        if isinstance(self.valid_format, RegexFormat) and isinstance(self.valid_format.regex, str):
            invalid_clauses.append(NOT(REGEX_LIKE(column_expression, self.valid_format.regex)))
        if isinstance(self.valid_min, Number) or isinstance(self.valid_min, str):
            invalid_clauses.append(LT(column_expression, LITERAL(self.valid_min)))
        if isinstance(self.valid_max, Number) or isinstance(self.valid_max, str):
            invalid_clauses.append(GT(column_expression, LITERAL(self.valid_max)))
        if isinstance(self.invalid_format, RegexFormat) and isinstance(self.invalid_format.regex, str):
            invalid_clauses.append(REGEX_LIKE(column_expression, self.invalid_format.regex))
        if isinstance(self.valid_length, int):
            invalid_clauses.append(NEQ(LENGTH(column_expression), LITERAL(self.valid_length)))
        if isinstance(self.valid_min_length, int):
            invalid_clauses.append(LT(LENGTH(column_expression), LITERAL(self.valid_min_length)))
        if isinstance(self.valid_max_length, int):
            invalid_clauses.append(GT(LENGTH(column_expression), LITERAL(self.valid_max_length)))
        return OR.optional(invalid_clauses)

    def is_valid_expr(self, column_expression: str | COLUMN | SqlExpression) -> SqlExpression:
        return NOT.optional(
            OR.optional([self.is_missing_expr(column_expression), self.is_invalid_expr(column_expression)])
        )

    @classmethod
    def __apply_default(cls, self_value, default_value) -> any:
        if self_value is not None:
            return self_value
        return default_value

    def apply_column_defaults(self, column_impl: ColumnImpl) -> None:
        if not column_impl:
            return
        column_defaults: MissingAndValidity = column_impl.missing_and_validity
        if not column_defaults:
            return

        check_has_missing: bool = self.has_missing_configurations()
        self.missing_values = self.missing_values if check_has_missing else column_defaults.missing_values
        self.missing_format = self.missing_format if check_has_missing else column_defaults.missing_format

        check_has_validity: bool = self.has_validity_configurations()
        self.invalid_values = self.invalid_values if check_has_validity else column_defaults.invalid_values
        self.invalid_format = self.invalid_format if check_has_validity else column_defaults.invalid_format
        self.valid_values = self.valid_values if check_has_validity else column_defaults.valid_values
        self.valid_format = self.valid_format if check_has_validity else column_defaults.valid_format
        self.valid_min = self.valid_min if check_has_validity else column_defaults.valid_min
        self.valid_max = self.valid_max if check_has_validity else column_defaults.valid_max
        self.valid_length = self.valid_length if check_has_validity else column_defaults.valid_length
        self.valid_min_length = self.valid_min_length if check_has_validity else column_defaults.valid_min_length
        self.valid_max_length = self.valid_max_length if check_has_validity else column_defaults.valid_max_length
        self.valid_reference_data = (
            self.valid_reference_data if check_has_validity else column_defaults.valid_reference_data
        )

    def has_missing_configurations(self) -> bool:
        return self.missing_values is not None or self.missing_format is not None

    def has_validity_configurations(self) -> bool:
        return any(
            cfg is not None
            for cfg in [
                self.invalid_values,
                self.invalid_format,
                self.valid_values,
                self.valid_format,
                self.valid_min,
                self.valid_max,
                self.valid_length,
                self.valid_min_length,
                self.valid_max_length,
                self.valid_reference_data,
            ]
        )

    def has_reference_data(self) -> bool:
        return isinstance(self.valid_reference_data, ValidReferenceData)


class MetricsResolver:
    def __init__(self):
        self.metrics: list[MetricImpl] = []

    def resolve_metric(self, metric_impl: MetricImpl) -> MetricImpl:
        existing_metric_impl: Optional[MetricImpl] = next((m for m in self.metrics if m == metric_impl), None)
        if existing_metric_impl:
            return existing_metric_impl
        else:
            self.metrics.append(metric_impl)
            return metric_impl

    def get_resolved_metrics(self) -> list[MetricImpl]:
        return self.metrics


class ThresholdType(Enum):
    SINGLE_COMPARATOR = "single_comparator"
    INNER_RANGE = "inner_range"
    OUTER_RANGE = "outer_range"


class ThresholdLevel(Enum):
    FAIL = "fail"
    WARN = "warn"

    @classmethod
    def from_str(cls, level_str: Optional[str]) -> ThresholdLevel:
        # Normalization lives in contract_yaml so the YAML-level validation (which
        # rejects two thresholds of the same level) and this slot assignment agree on
        # what each level is. Unrecognized values keep coercing to FAIL, as they always
        # have; only the warning is new for a non-str level (which used to raise).
        if not is_known_threshold_level(level_str):
            logger.warning(f"Unknown threshold level '{level_str}', defaulting to 'fail'")
        return ThresholdLevel(normalize_threshold_level(level_str))


def split_threshold_yamls_by_level(
    threshold_yaml: ThresholdYaml,
) -> tuple[ThresholdYaml, ThresholdLevel, ThresholdYaml]:
    """Assign a threshold and its `additional` threshold to the impl slots by level.

    Returns (primary_threshold_yaml, primary_level, other_threshold_yaml). The
    FAIL-level threshold takes the primary slot — that is the outer one unless the
    outer one is the warn threshold and the additional one is the fail threshold.
    Contract parsing rejects two thresholds with the same effective level, so exactly
    one of them is the fail threshold.
    """
    outer_level: ThresholdLevel = ThresholdLevel.from_str(threshold_yaml.level)
    additional_level: ThresholdLevel = ThresholdLevel.from_str(threshold_yaml.additional.level)
    if outer_level == ThresholdLevel.WARN and additional_level == ThresholdLevel.FAIL:
        return threshold_yaml.additional, ThresholdLevel.FAIL, threshold_yaml
    return threshold_yaml, outer_level, threshold_yaml.additional


class ThresholdImpl:
    @classmethod
    def create(
        cls, threshold_yaml: ThresholdYaml, default_threshold: Optional[ThresholdImpl] = None
    ) -> Optional[ThresholdImpl]:
        if threshold_yaml is None:
            if default_threshold:
                return default_threshold
            else:
                logger.error(f"Threshold required, but not specified")
                return None

        if threshold_yaml.additional is not None:
            # Two thresholds: the FAIL-level one takes the primary slot, whether it is
            # the outer threshold or the additional one. Defaults never apply here —
            # a threshold with an `additional` always carries its own comparison (the
            # Cloud contract schema requires the same, so the shapes stay in lockstep).
            if default_threshold and not threshold_yaml.has_any_configurations():
                # The YAML-level arity error already fired; name the default the author
                # has to restate so the fix does not require reading the check type docs.
                logger.error(
                    f"A check type's default threshold does not combine with an 'additional' threshold. "
                    f"State this check type's default explicitly: {default_threshold.describe_comparison()}"
                )
            primary_threshold_yaml, primary_level, _ = split_threshold_yamls_by_level(threshold_yaml)
            return cls.create_from_comparisons(primary_threshold_yaml, primary_level)

        threshold_level: ThresholdLevel = ThresholdLevel.from_str(threshold_yaml.level)

        if default_threshold:
            default_threshold.level = threshold_level

        if not threshold_yaml.has_any_configurations():
            if default_threshold:
                return default_threshold
            logger.error(f"Threshold required, but not specified")
            return None

        return cls.create_from_comparisons(threshold_yaml, threshold_level)

    @classmethod
    def create_from_comparisons(
        cls, threshold_yaml: ThresholdYaml, threshold_level: ThresholdLevel
    ) -> Optional[ThresholdImpl]:
        if threshold_yaml.has_exactly_one_comparison():
            return ThresholdImpl(
                type=ThresholdType.SINGLE_COMPARATOR,
                level=threshold_level,
                must_be_greater_than=threshold_yaml.must_be_greater_than,
                must_be_greater_than_or_equal=threshold_yaml.must_be_greater_than_or_equal,
                must_be_less_than=threshold_yaml.must_be_less_than,
                must_be_less_than_or_equal=threshold_yaml.must_be_less_than_or_equal,
                must_be=threshold_yaml.must_be,
                must_not_be=threshold_yaml.must_not_be,
            )

        elif threshold_yaml.must_be_between:
            range_error: Optional[str] = threshold_yaml.must_be_between.get_between_range_error()
            if range_error:
                logger.error(f"Invalid between threshold range: {range_error}")
                return None
            return ThresholdImpl(
                type=ThresholdType.INNER_RANGE,
                level=threshold_level,
                must_be_greater_than=threshold_yaml.must_be_between.greater_than,
                must_be_greater_than_or_equal=threshold_yaml.must_be_between.greater_than_or_equal,
                must_be_less_than=threshold_yaml.must_be_between.less_than,
                must_be_less_than_or_equal=threshold_yaml.must_be_between.less_than_or_equal,
            )

        elif threshold_yaml.must_be_not_between:
            range_error: Optional[str] = threshold_yaml.must_be_not_between.get_not_between_range_error()
            if range_error:
                logger.error(f"Invalid not between threshold range: {range_error}")
                return None
            return ThresholdImpl(
                type=ThresholdType.OUTER_RANGE,
                level=threshold_level,
                must_be_greater_than=threshold_yaml.must_be_not_between.greater_than,
                must_be_greater_than_or_equal=threshold_yaml.must_be_not_between.greater_than_or_equal,
                must_be_less_than=threshold_yaml.must_be_not_between.less_than,
                must_be_less_than_or_equal=threshold_yaml.must_be_not_between.less_than_or_equal,
            )

        # No threshold is built: the check stays NOT_EVALUATED on every scan. A warning,
        # not an error: published contracts with this shape verify green today, and an
        # error here would flip them to ERRORED on engine upgrade while the Cloud schema
        # still accepts them at publish time. Tightening the two in lockstep is tracked.
        logger.warning(
            f"Threshold does not specify exactly one comparison"
            f"{threshold_yaml._describe_comparisons()}. The check is not evaluated"
        )
        return None

    def __init__(
        self,
        type: ThresholdType,
        level: ThresholdLevel = ThresholdLevel.FAIL,
        must_be_greater_than: Optional[Number] = None,
        must_be_greater_than_or_equal: Optional[Number] = None,
        must_be_less_than: Optional[Number] = None,
        must_be_less_than_or_equal: Optional[Number] = None,
        must_be: Optional[Number] = None,
        must_not_be: Optional[Number] = None,
    ):
        self.type: ThresholdType = type
        self.level: ThresholdLevel = level
        self.must_be_greater_than: Optional[Number] = must_be_greater_than
        self.must_be_greater_than_or_equal: Optional[Number] = must_be_greater_than_or_equal
        self.must_be_less_than: Optional[Number] = must_be_less_than
        self.must_be_less_than_or_equal: Optional[Number] = must_be_less_than_or_equal
        self.must_be: Optional[Number] = must_be
        self.must_not_be: Optional[Number] = must_not_be

    def to_threshold_info(self) -> Threshold:
        if self.must_be is None and self.must_not_be is None:
            return Threshold(
                level=self.level.value,
                must_be_greater_than=self.must_be_greater_than,
                must_be_greater_than_or_equal=self.must_be_greater_than_or_equal,
                must_be_less_than=self.must_be_less_than,
                must_be_less_than_or_equal=self.must_be_less_than_or_equal,
            )
        elif self.must_be is not None:
            return Threshold(
                level=self.level.value,
                must_be=self.must_be,
            )
        elif self.must_not_be is not None:
            return Threshold(
                level=self.level.value,
                must_not_be=self.must_not_be,
            )

    def describe_comparison(self) -> str:
        """The comparison as the author would write it, e.g. "must_be: 0" — for error messages."""
        comparisons: list[str] = [
            f"{key}: {value}"
            for key, value in (
                ("must_be_greater_than", self.must_be_greater_than),
                ("must_be_greater_than_or_equal", self.must_be_greater_than_or_equal),
                ("must_be_less_than", self.must_be_less_than),
                ("must_be_less_than_or_equal", self.must_be_less_than_or_equal),
                ("must_be", self.must_be),
                ("must_not_be", self.must_not_be),
            )
            if value is not None
        ]
        return ", ".join(comparisons)

    @classmethod
    def get_metric_name(cls, metric_name: str, column_impl: Optional[ColumnImpl]) -> str:
        if column_impl:
            return f"{metric_name}({column_impl.column_yaml.name})"
        else:
            return metric_name

    def get_assertion_summary(self, metric_name: str) -> str:
        """
        For ease of reading, thresholds always list small values lef and big values right (where applicable).
        Eg '0 < metric_name', 'metric_name < 25', '0 <= metric_name < 25'
        """
        if self.type == ThresholdType.SINGLE_COMPARATOR:
            if isinstance(self.must_be_greater_than, Number):
                return f"{self.must_be_greater_than} < {metric_name}"
            if isinstance(self.must_be_greater_than_or_equal, Number):
                return f"{self.must_be_greater_than_or_equal} <= {metric_name}"
            if isinstance(self.must_be_less_than, Number):
                return f"{metric_name} < {self.must_be_less_than}"
            if isinstance(self.must_be_less_than_or_equal, Number):
                return f"{metric_name} <= {self.must_be_less_than_or_equal}"
            if isinstance(self.must_be, Number):
                return f"{metric_name} = {self.must_be}"
            if isinstance(self.must_not_be, Number):
                return f"{metric_name} != {self.must_not_be}"
        elif self.type == ThresholdType.INNER_RANGE or self.type == ThresholdType.OUTER_RANGE:
            gt_comparator: str = " < " if isinstance(self.must_be_greater_than, Number) else " <= "
            gt_bound: str = (
                str(self.must_be_greater_than)
                if isinstance(self.must_be_greater_than, Number)
                else str(self.must_be_greater_than_or_equal)
            )
            lt_comparator: str = " < " if isinstance(self.must_be_less_than, Number) else " <= "
            lt_bound: str = (
                str(self.must_be_less_than)
                if isinstance(self.must_be_less_than, Number)
                else str(self.must_be_less_than_or_equal)
            )
            if self.type == ThresholdType.INNER_RANGE:
                return f"{gt_bound}{gt_comparator}{metric_name}{lt_comparator}{lt_bound}"
            else:
                return f"{metric_name}{lt_comparator}{lt_bound} or {gt_bound}{gt_comparator}{metric_name}"

    def passes(self, value: Number) -> bool:
        is_greater_than_ok: bool = (self.must_be_greater_than is None or value > self.must_be_greater_than) and (
            self.must_be_greater_than_or_equal is None or value >= self.must_be_greater_than_or_equal
        )
        is_less_than_ok: bool = (self.must_be_less_than is None or value < self.must_be_less_than) and (
            self.must_be_less_than_or_equal is None or value <= self.must_be_less_than_or_equal
        )
        if self.type == ThresholdType.OUTER_RANGE:
            return is_greater_than_ok or is_less_than_ok
        else:
            return (
                is_greater_than_ok
                and is_less_than_ok
                and (not (isinstance(self.must_be, Number) or isinstance(self.must_be, str)) or value == self.must_be)
                and (
                    not (isinstance(self.must_not_be, Number) or isinstance(self.must_not_be, str))
                    or value != self.must_not_be
                )
            )

    def get_pass_intervals(self) -> list[tuple]:
        """Pass region as a list of (lo, lo_open, hi, hi_open) intervals over the reals."""
        inf = float("inf")
        if self.type == ThresholdType.OUTER_RANGE:
            # passes when below the less-bound OR above the greater-bound
            lower_hi, lower_hi_open = (
                (self.must_be_less_than, True)
                if self.must_be_less_than is not None
                else (self.must_be_less_than_or_equal, False)
            )
            upper_lo, upper_lo_open = (
                (self.must_be_greater_than, True)
                if self.must_be_greater_than is not None
                else (self.must_be_greater_than_or_equal, False)
            )
            return [(-inf, True, lower_hi, lower_hi_open), (upper_lo, upper_lo_open, inf, True)]
        if self.must_be is not None:
            return [(self.must_be, False, self.must_be, False)]
        if self.must_not_be is not None:
            return [(-inf, True, self.must_not_be, True), (self.must_not_be, True, float("inf"), True)]
        lo, lo_open = (-inf, True)
        if self.must_be_greater_than is not None:
            lo, lo_open = self.must_be_greater_than, True
        elif self.must_be_greater_than_or_equal is not None:
            lo, lo_open = self.must_be_greater_than_or_equal, False
        hi, hi_open = (inf, True)
        if self.must_be_less_than is not None:
            hi, hi_open = self.must_be_less_than, True
        elif self.must_be_less_than_or_equal is not None:
            hi, hi_open = self.must_be_less_than_or_equal, False
        return [(lo, lo_open, hi, hi_open)]


def _interval_contains(outer: tuple, inner: tuple) -> bool:
    o_lo, o_lo_open, o_hi, o_hi_open = outer
    i_lo, i_lo_open, i_hi, i_hi_open = inner
    lo_ok = o_lo < i_lo or (o_lo == i_lo and (not o_lo_open or i_lo_open))
    hi_ok = o_hi > i_hi or (o_hi == i_hi and (not o_hi_open or i_hi_open))
    return lo_ok and hi_ok


def warn_can_fire_alone(fail_threshold: ThresholdImpl, warn_threshold: ThresholdImpl) -> bool:
    """True when some value passes the fail threshold but breaches the warn threshold —
    i.e. the warn outcome is actually reachable. Fail's pass region being fully inside
    warn's pass region means warn can never fire alone."""
    return not all(
        any(_interval_contains(w, f) for w in warn_threshold.get_pass_intervals())
        for f in fail_threshold.get_pass_intervals()
    )


class CheckParser(ABC):
    @abstractmethod
    def get_check_type_names(self) -> list[str]:
        pass

    @abstractmethod
    def parse_check(
        self,
        contract_impl: ContractImpl,
        column_impl: Optional[ColumnImpl],
        check_yaml: CheckYaml,
    ) -> Optional[CheckImpl]:
        pass


class CheckImpl:
    check_parsers: dict[str, CheckParser] = {}

    @classmethod
    def register(cls, check_parser: CheckParser) -> None:
        for check_type_name in check_parser.get_check_type_names():
            cls.check_parsers[check_type_name] = check_parser

    @classmethod
    def get_check_type_names(cls) -> list[str]:
        return list(cls.check_parsers.keys())

    @classmethod
    def parse_check(
        cls,
        contract_impl: ContractImpl,
        check_yaml: CheckYaml,
        column_impl: Optional[ColumnImpl] = None,
    ) -> Optional[CheckImpl]:
        if isinstance(check_yaml.type_name, str):
            check_parser: Optional[CheckParser] = cls.check_parsers.get(check_yaml.type_name)
            if check_parser:
                check_impl = check_parser.parse_check(
                    contract_impl=contract_impl,
                    column_impl=column_impl,
                    check_yaml=check_yaml,
                )

                supported: Optional[frozenset[str]] = (
                    contract_impl.data_source_impl.supported_check_types if contract_impl.data_source_impl else None
                )
                # Both refusals build no metrics and therefore no queries: some check types run a
                # user-written query, so reaching setup would send it to a source that cannot run it.
                if supported is not None and check_yaml.type_name not in supported:
                    check_impl.unsupported_by_data_source = (
                        f"data source '{contract_impl.data_source_impl.name}' of type "
                        f"'{contract_impl.data_source_impl.type_name}' does not support "
                        f"'{check_yaml.type_name}' checks"
                    )
                elif reason := check_impl.unsupported_reason(contract_impl.data_source_impl):
                    check_impl.unsupported_by_data_source = reason
                elif not check_impl.skip and not check_impl.in_inactive_scope:
                    check_impl.setup_metrics(
                        contract_impl=contract_impl,
                        column_impl=column_impl,
                        check_yaml=check_yaml,
                    )

                if check_impl and check_impl.threshold and check_impl.warn_threshold:
                    if not warn_can_fire_alone(check_impl.threshold, check_impl.warn_threshold):
                        logger.warning(
                            f"Check '{check_impl.name}': the warn threshold can never produce a warn outcome "
                            f"because every value that breaches it also breaches the fail threshold"
                        )
                    # Reversed orientation heads-up. A Soda Core without 'additional'
                    # support ignores the additional threshold entirely, so with the
                    # fail comparison nested there this check degrades to warn-only —
                    # it can never fail on such an engine. Parse time is the only place
                    # this reaches Cloud-authored contracts (the migrator always emits
                    # the fail comparison on the outer threshold).
                    check_threshold_yaml = getattr(check_yaml, "threshold", None)
                    if (
                        check_threshold_yaml is not None
                        and check_threshold_yaml.get_effective_level() == THRESHOLD_LEVEL_WARN
                    ):
                        logger.warning(
                            f"Check '{check_impl.name}': the fail comparison is the 'additional' threshold. "
                            f"Soda Core versions without 'additional' threshold support evaluate only the "
                            f"outer warn threshold, so this check cannot fail there. Put the fail comparison "
                            f"on the outer threshold if this contract may run on an older Soda runner"
                        )

                return check_impl
            else:
                logger.error(f"Unknown check type '{check_yaml.type_name}'")

    # target_query is soda-reconciliation's, for the target side of a metric_diff or rows_diff check.
    _OWN_SQL_KEYS: tuple[str, ...] = ("query", "keys_query", "target_query")

    def runs_own_sql(self) -> bool:
        """Whether the check reads the tables its own SQL names instead of the contract's dataset by name, which
        execution_dataset can't redirect. A check type whose keys mean otherwise answers for itself."""
        body: dict = self.check_yaml.check_yaml_object.yaml_dict
        return any(isinstance(body.get(key), str) for key in self._OWN_SQL_KEYS)

    def unsupported_reason(self, data_source_impl: Optional[DataSourceImpl]) -> Optional[str]:
        """Why this check cannot run on this data source, or None. Answered by the check because the
        requirement depends on how it is configured — a dataset-level duplicate needs a row hash where
        a per-column one does not."""
        return None

    def __init__(
        self,
        contract_impl: ContractImpl,
        column_impl: Optional[ColumnImpl],
        check_yaml: CheckYaml,
        extra_identity_properties: Optional[dict[str, object]] = None,
    ):
        self.logs: Logs = contract_impl.logs

        self.contract_impl: ContractImpl = contract_impl
        self.check_yaml: CheckYaml = check_yaml
        self.name: str = self._get_name_with_default(check_yaml)
        self.column_impl: Optional[ColumnImpl] = column_impl
        self.type: str = check_yaml.type_name
        self.scope: Scope = contract_impl.scope_for(check_yaml)
        self.identity: str = self._build_identity(
            contract_impl=contract_impl,
            column_impl=column_impl,
            check_type=check_yaml.type_name,
            qualifier=check_yaml.qualifier,
            extra_identity_properties=extra_identity_properties,
            scope_key=None if self.scope.is_base else self.scope.key,
        )

        self.threshold: Optional[ThresholdImpl] = None
        self.warn_threshold: Optional[ThresholdImpl] = None
        check_threshold_yaml: Optional[ThresholdYaml] = getattr(check_yaml, "threshold", None)
        if check_threshold_yaml is not None and check_threshold_yaml.additional is not None:
            # Only a threshold + additional threshold pair fills the warn slot: the one
            # of the two that is not in the primary (fail) slot. A single warn-level
            # threshold keeps the primary slot, as it always has.
            _, _, warn_threshold_yaml = split_threshold_yamls_by_level(check_threshold_yaml)
            self.warn_threshold = ThresholdImpl.create_from_comparisons(warn_threshold_yaml, ThresholdLevel.WARN)
        self.metrics: list[MetricImpl] = []
        self.queries: list[Query] = []

        # Merge attributes before filtering (selectors may query them). The check's own attributes go over the
        # check attributes of its scope. The base scope holds the top-level ones; a declared scope holds its own.
        self.attributes: dict[str, any] = {**self.scope.check_attributes, **check_yaml.attributes}

        # Apply check selectors (subsumes old check_paths logic). A deselected check is skipped and reports EXCLUDED.
        self.skip: bool = not CheckSelector.all_match(contract_impl.check_selectors, self)
        # A check in a scope that no extension activated builds no metrics and reports NOT_EVALUATED: it was asked for
        # and does not run, which is not the same as being deselected.
        self.in_inactive_scope: bool = not self.scope.is_active
        # Set when the data source declares a supported set this check's type is not in. Distinct from
        # `skip`, which means the check is deselected and reports EXCLUDED.
        self.unsupported_by_data_source: Optional[str] = None

    def get_required_metric_impls(self) -> list["MetricImpl"]:
        """Metrics this check needs measured to evaluate. If any is unmeasured at
        dispatch time, the framework short-circuits to NOT_EVALUATED — `evaluate()`
        is not called, so each check's body can assume its required metrics are
        present.

        Default: empty (legacy checks not yet migrated keep their own gating)."""
        return []

    def get_diagnostic_defaults(self) -> dict[str, Number]:
        """Optional diagnostic values populated into `diagnostic_metric_values` when
        the framework short-circuits this check to NOT_EVALUATED. The NOT_EVALUATED
        outcome itself signals "not measured", so the default is empty; override
        only if a specific field must always carry a sentinel."""
        return {}

    @property
    def column_expression(self) -> Optional[SqlExpressionStr | COLUMN]:
        # Use check level column expression if exists, fall-back to column level check expression if possible.
        if self.check_yaml.column_expression:
            return SqlExpressionStr(self.check_yaml.column_expression)
        elif self.column_impl:
            return self.column_impl.column_expression

    __DEFAULT_CHECK_NAMES_BY_TYPE: dict[str, str] = {
        "schema": "Schema matches expected structure",
        "row_count": "Row count meets expected threshold",
        "freshness": "Data is fresh",
        "missing": "No missing values",
        "invalid": "No invalid values",
        "duplicate": "No duplicate values",
        "aggregate": "Metric function meets threshold",
        "metric": "Metric meets threshold",
        "failed_rows": "No rows violating the condition",
    }

    @property
    def relative_path(self) -> str:
        parts: list[str] = []

        column_name = self.column_impl.column_yaml.name if self.column_impl else None
        if column_name:
            parts.append("columns")
            parts.append(column_name)

        parts.append("checks")
        parts.append(self.type)

        qualifier = self.check_yaml.qualifier
        if qualifier:
            parts.append(qualifier)

        return ".".join(parts)

    @property
    def check_path(self) -> str:
        """Wire path emitted to Soda Cloud as ``checkPath``.

        Format (option 3): ``"{wire_source}.{collection_id}:{relative_path}"``
        using exactly one ``:`` as the delimiter between the ``{type}.{id}``
        prefix and the ``{relative}`` path.

        - Contracts (``wire_source == "soda-contract"``): bare
          ``self.relative_path``, byte-identical to today's emission. A check
          in a declared scope gets ``f"scope.{key}:{relative_path}"``, with
          the same single ``:`` delimiter and the wire source unchanged.
        - Non-contract subtypes (e.g. data standards): the full option-3
          prefix ``f"{wire_source}.{collection_id}:{relative_path}"``. They
          reject scope input, so their checks are always in the base scope.
        - Defensive fallback (no ``collection_id``): bare ``self.relative_path``.

        The ``type`` (wire_source) and ``id`` (collection_id) segments must not
        contain ``.`` or ``:``. ``wire_source`` is delimiter-safe **by
        convention** (hardcoded subclass literals, never user input); the
        ``base.py`` guard in ``verify()`` enforces this for ``collection_id``
        (which does come from user-supplied config).

        ``path`` and ``relative_path`` selectors match ``self.relative_path``,
        so they never see a prefix. ``check_path`` selectors, which ``-cp``
        builds, match this value, scope prefix included.
        """
        # ``contract_impl`` is the back-ref to the enclosing
        # ``CheckCollectionImpl`` (name preserved during the rename slice;
        # rename deferred to a follow-up). The wire_source check matches
        # ``ContractImpl.wire_source`` literally so any non-contract
        # subtype automatically opts into prefixing.
        if self.contract_impl.wire_source == "soda-contract":
            if not self.scope.is_base:
                return f"scope.{self.scope.key}:{self.relative_path}"
            return self.relative_path
        collection_id: Optional[str] = self.contract_impl.collection_id
        # Non-contract subtypes MUST declare collection_id: the
        # ``CheckCollectionImpl.verify()`` guard raises before this property
        # is reached when collection_id is missing, but we defensively fall
        # back to the bare path so dataclass-build callers can still
        # instantiate a Check during error paths.
        if not collection_id:
            return self.relative_path
        return f"{self.contract_impl.wire_source}.{collection_id}:{self.relative_path}"

    def _get_name_with_default(self, check_yaml: CheckYaml) -> str:
        if isinstance(check_yaml.name, str):
            return check_yaml.name
        default_check_name: Optional[str] = self.__DEFAULT_CHECK_NAMES_BY_TYPE.get(check_yaml.type_name)
        if isinstance(default_check_name, str):
            return default_check_name
        return check_yaml.type_name

    def _resolve_metric(self, metric_impl: MetricImpl) -> MetricImpl:
        resolved_metric_impl: MetricImpl = self.contract_impl.metrics_resolver.resolve_metric(metric_impl)
        self.metrics.append(resolved_metric_impl)
        return resolved_metric_impl

    @abstractmethod
    def setup_metrics(
        self,
        contract_impl: ContractImpl,
        column_impl: Optional[ColumnImpl],
        check_yaml: CheckYaml,
    ) -> None:
        pass

    @abstractmethod
    def evaluate(self, measurement_values: MeasurementValues) -> CheckResult:
        pass

    def _build_check_info(self) -> Check:
        return Check(
            type=self.type,
            qualifier=self.check_yaml.qualifier,
            name=self.name,
            relative_path=self.relative_path,
            check_path=self.check_path,
            identity=self.identity,
            definition=self._build_definition(),
            column_name=self.column_impl.column_yaml.name if self.column_impl else None,
            contract_file_line=self.check_yaml.check_yaml_object.location.line,
            contract_file_column=self.check_yaml.check_yaml_object.location.column,
            threshold=self._build_threshold(),
            warn_threshold=self._build_warn_threshold(),
            attributes=self.attributes,
            location=self.check_yaml.check_yaml_object.location,
            scope=None if self.scope.is_base else self.scope.key,
        )

    @classmethod
    def _build_identity(
        cls,
        contract_impl: ContractImpl,
        column_impl: Optional[ColumnImpl],
        check_type: str,
        qualifier: Optional[str],
        extra_identity_properties: Optional[dict[str, object]] = None,
        scope_key: Optional[str] = None,
    ) -> str:
        identity_hash_builder: ConsistentHashBuilder = ConsistentHashBuilder(8)

        # The scope term goes first and ends in ':', which no scope key contains, so a scoped identity never
        # equals an unscoped one or one in another scope. The base scope adds nothing, so unscoped identities
        # stay byte-identical.
        if scope_key is not None and scope_key != BASE_SCOPE_KEY:
            identity_hash_builder.add_property("scope", f"{scope_key}:")

        # Identity-prefix mix-in: contracts inherit ``identity_prefix() == ()``
        # so the loop is a no-op and the hash stays byte-identical to every
        # prior contract verification (preserving Cloud history). Non-contract
        # subtypes return ``(wire_source, collection_id)`` so two collections
        # with identical check shapes on the same dataset produce distinct
        # identities. The prefix entries use stable, namespaced keys
        # (``__cc_<index>``) so the contract empty-prefix path emits zero
        # additional bytes into the blake2b stream.
        for index, prefix_value in enumerate(contract_impl.identity_prefix()):
            identity_hash_builder.add_property(f"__cc_{index}", prefix_value)

        if contract_impl.data_source_impl:
            identity_hash_builder.add_property("dso", contract_impl.data_source_impl.name)
        identity_hash_builder.add_property("pr", contract_impl.checked_dataset.dataset.prefixes)
        identity_hash_builder.add_property("ds", contract_impl.checked_dataset.dataset.dataset_name)
        identity_hash_builder.add_property("c", column_impl.column_yaml.name if column_impl else None)
        identity_hash_builder.add_property("t", check_type)
        identity_hash_builder.add_property("q", qualifier)
        if extra_identity_properties:
            for key in sorted(extra_identity_properties):
                identity_hash_builder.add_property(key, extra_identity_properties[key])

        return identity_hash_builder.get_hash()

    def build_identity_path(self) -> str:
        parts: list[Optional[str]] = [
            self.contract_impl.yaml.yaml_source.file_path,
            self.column_impl.column_yaml.name if self.column_impl else None,
            self.type,
            self.check_yaml.qualifier if self.check_yaml else None,
        ]
        parts = [p for p in parts if p is not None]
        return "/".join(parts)

    def _build_definition(self) -> str:
        contract_dict: dict = {}
        # A scope filter replaces the top-level filter. The base scope's filter is the top-level filter.
        dataset_filter: Optional[str] = self.scope.filter
        if dataset_filter:
            contract_dict["filter"] = dataset_filter

        check_dict: dict = self.check_yaml.check_yaml_object.yaml_dict

        if self.column_impl:
            contract_dict["columns"] = [{"name": self.column_impl.column_yaml.name, "checks": [check_dict]}]
        else:
            contract_dict["checks"] = [check_dict]

        text_stream = StringIO()
        yaml = YAML()
        yaml.dump(contract_dict, text_stream)
        text_stream.seek(0)
        return text_stream.read()

    def _build_threshold(self) -> Optional[Threshold]:
        return self.threshold.to_threshold_info() if self.threshold else None

    def _build_warn_threshold(self) -> Optional[Threshold]:
        return self.warn_threshold.to_threshold_info() if self.warn_threshold else None

    def get_threshold_metric_impl(self) -> Optional[MetricImpl]:
        """
        Used in extensions
        """
        raise SodaException(f"Check type '{self.type}' does not support get_threshold_metric_impl'")

    def evaluate_threshold(self, value) -> CheckOutcome:
        outcome: CheckOutcome = CheckOutcome.NOT_EVALUATED

        if self.threshold and isinstance(value, Number):
            if self.threshold.passes(value):
                outcome = CheckOutcome.PASSED
                if self.warn_threshold and not self.warn_threshold.passes(value):
                    outcome = CheckOutcome.WARN
            else:
                if self.threshold.level == ThresholdLevel.WARN:
                    outcome = CheckOutcome.WARN
                else:
                    outcome = CheckOutcome.FAILED

        return outcome


class MissingAndValidityCheckImpl(CheckImpl):
    def __init__(
        self,
        contract_impl: ContractImpl,
        column_impl: Optional[ColumnImpl],
        check_yaml: MissingAncValidityCheckYaml,
        extra_identity_properties: Optional[dict[str, object]] = None,
    ):
        super().__init__(contract_impl, column_impl, check_yaml, extra_identity_properties=extra_identity_properties)
        self.missing_and_validity: MissingAndValidity = MissingAndValidity(missing_and_validity_yaml=check_yaml)
        self.missing_and_validity.apply_column_defaults(column_impl)


class MetricImpl:
    def __init__(
        self,
        contract_impl: ContractImpl,
        metric_type: str,
        column_impl: Optional[ColumnImpl] = None,
        check_filter: Optional[str] = None,
        missing_and_validity: Optional[MissingAndValidity] = None,
        # Associate metric with a non-contract data source if needed. Build queries accordingly.
        data_source_impl: Optional[DataSourceImpl] = None,
        # Associate metric with a non-contract dataset if needed. Build queries accordingly.
        dataset_identifier: Optional[DatasetIdentifier] = None,
        # Support user-provided column expression for type casting and structured data support.
        column_expression: Optional[SqlExpressionStr | COLUMN] = None,
        scope: Optional[Scope] = None,
        # The check the metric is built for. The metric measures the check's scope.
        check_impl: Optional[CheckImpl] = None,
        # False for a metric that must stay out of every scope although it is on the collection's dataset, like a
        # reconciliation source on that same dataset. A metric on another dataset or data source never gets a scope.
        scoped: bool = True,
    ):
        self.contract_impl: ContractImpl = contract_impl
        self.column_impl: Optional[ColumnImpl] = column_impl
        self.type: str = metric_type
        self.check_filter: Optional[str] = check_filter
        self.missing_and_validity: Optional[MissingAndValidity] = missing_and_validity
        self.dataset_identifier = dataset_identifier or contract_impl.checked_dataset.dataset

        self.data_source_impl: Optional[DataSourceImpl] = None
        if self.contract_impl.data_source_impl:
            self.data_source_impl = self.contract_impl.data_source_impl
        if data_source_impl:
            self.data_source_impl = data_source_impl

        self.column_expression: Optional[SqlExpressionStr | COLUMN] = column_expression
        # The scope the metric is measured in: the one given, else its check's. Set before the id, which reads it.
        # Only a metric on the collection's own dataset and data source can be in one, so a builder that forgets
        # scoped=False for a foreign metric never puts it in a scope's query.
        self.scope: Optional[Scope] = None
        if scoped and self._measures_the_collection_dataset():
            self.scope = scope if scope is not None else (check_impl.scope if check_impl is not None else None)

        self.id: str = self._build_id()

    def _measures_the_collection_dataset(self) -> bool:
        """Whether the metric is on the collection's dataset and data source, compared by value."""
        collection_dataset: DatasetIdentifier = self.contract_impl.checked_dataset.dataset
        if not (self.dataset_identifier.is_same_as(collection_dataset)):
            return False
        collection_data_source: Optional[DataSourceImpl] = self.contract_impl.data_source_impl
        return self.data_source_impl is collection_data_source or (
            self.data_source_impl is not None
            and collection_data_source is not None
            and self.data_source_impl.name == collection_data_source.name
        )

    def _build_id(self) -> str:
        hash_builder: ConsistentHashBuilder = ConsistentHashBuilder(hash_string_length=8)
        id_properties: dict[str, any] = self._get_id_properties()
        for k, v in id_properties.items():
            hash_builder.add_property(k, v)
        return hash_builder.get_hash()

    def _get_id_properties(self) -> dict[str, any]:
        id_properties: dict[str, any] = {}
        # A declared scope goes first and ends with ':', like the scope term of a check identity, so it can never
        # run into the next term. Every unscoped id starts with 'type', and the base scope adds nothing, so
        # unscoped metric ids stay byte-identical.
        if self.scope is not None and not self.scope.is_base:
            id_properties["scope"] = f"{self.scope.key}:"
        id_properties["type"] = self.type

        if self.data_source_impl:
            id_properties["data_source"] = self.data_source_impl.name
        id_properties["dataset"] = self.dataset_identifier.dataset_name
        if self.column_impl:
            id_properties["column"] = self.column_impl.column_yaml.name
        if self.check_filter:
            id_properties["check_filter"] = self.check_filter
        if self.missing_and_validity:
            id_properties["missing_values"] = self.missing_and_validity.missing_values
            if self.missing_and_validity.missing_format:
                id_properties["missing_format_regex"] = self.missing_and_validity.missing_format.regex
            id_properties["invalid_values"] = self.missing_and_validity.invalid_values
            if self.missing_and_validity.invalid_format:
                id_properties["invalid_format_regex"] = self.missing_and_validity.invalid_format.regex
            id_properties["valid_values"] = self.missing_and_validity.valid_values
            if self.missing_and_validity.valid_format:
                id_properties["valid_format"] = self.missing_and_validity.valid_format.regex
            id_properties["valid_min"] = self.missing_and_validity.valid_min
            id_properties["valid_max"] = self.missing_and_validity.valid_max
            id_properties["valid_length"] = self.missing_and_validity.valid_length
            id_properties["valid_min_length"] = self.missing_and_validity.valid_min_length
            id_properties["valid_max_length"] = self.missing_and_validity.valid_max_length
            if self.missing_and_validity.valid_reference_data:
                id_properties["ref_prefix"] = self.missing_and_validity.valid_reference_data.dataset_prefix
                id_properties["ref_name"] = self.missing_and_validity.valid_reference_data.dataset_name
                id_properties["ref_column"] = self.missing_and_validity.valid_reference_data.column
        if self.column_expression:
            id_properties["column_expression"] = str(self.column_expression)

        return id_properties

    def __eq__(self, other):
        if type(other) != type(self):
            return False
        return self.id == other.id

    @abstractmethod
    def sql_condition_expression(self) -> Optional[SqlExpression]:
        pass

    def convert_db_value(self, value: any) -> any:
        return value

    def _convert_db_value_to_number(self, value: any, source: str, hint: str) -> Optional[Number]:
        """Read a warehouse value as a number, or skip it.

        Finite numbers pass through unchanged, and numeric text, as produced by a CAST to a string
        type, is parsed. Anything else, NaN and infinity included, is skipped with an error: the
        value becomes None, so the check using it is not evaluated. Soda Cloud types check values
        as numbers, and a single value it cannot carry loses the results of the whole scan.
        """
        if value is None or is_finite_number(value):
            return value
        if isinstance(value, str):
            try:
                number: float = float(value)
            except ValueError:
                pass
            else:
                if is_finite_number(number):
                    return number
        logger.error(
            f"{source} returned {type(value).__name__} {reprlib.repr(value)}, not a finite number, "
            f"so the check is not evaluated. {hint}"
        )
        return None


class AggregationMetricImpl(MetricImpl):
    def __init__(
        self,
        contract_impl: ContractImpl,
        metric_type: str,
        column_impl: Optional[ColumnImpl] = None,
        check_filter: Optional[str] = None,
        missing_and_validity: Optional[MissingAndValidity] = None,
        data_source_impl: Optional[DataSourceImpl] = None,
        dataset_identifier: Optional[DatasetIdentifier] = None,
        column_expression: Optional[SqlExpressionStr | COLUMN] = None,
        scope: Optional[Scope] = None,
        check_impl: Optional[CheckImpl] = None,
        scoped: bool = True,
    ):
        super().__init__(
            contract_impl=contract_impl,
            metric_type=metric_type,
            column_impl=column_impl,
            check_filter=check_filter,
            missing_and_validity=missing_and_validity,
            data_source_impl=data_source_impl,
            dataset_identifier=dataset_identifier,
            column_expression=column_expression,
            scope=scope,
            check_impl=check_impl,
            scoped=scoped,
        )

    @abstractmethod
    def sql_expression(self) -> SqlExpression:
        pass

    @abstractmethod
    def sql_condition_expression(self) -> SqlExpression:
        """
        Used in extensions
        """

    def get_short_description(self) -> str:
        return self.type


class DerivedMetricImpl(MetricImpl, ABC):
    @abstractmethod
    def get_metric_dependencies(self) -> list[MetricImpl]:
        pass

    @abstractmethod
    def compute_derived_value(self, measurement_values: MeasurementValues) -> Optional[Number]:
        pass

    def gather_dependency_values(self, measurement_values: MeasurementValues) -> Optional[list]:
        """Return the dependency values in declaration order, or None if any is unmeasured.

        Use at the top of `compute_derived_value` to short-circuit when an upstream
        aggregation query failed: returning None from the derived metric causes the
        consuming check to evaluate to NOT_EVALUATED, not crash on None arithmetic
        and not falsely PASS against a 0 default.
        """
        values = [measurement_values.get_value(d) for d in self.get_metric_dependencies()]
        return None if any(v is None for v in values) else values

    def _get_id_properties(self) -> dict[str, any]:
        id_properties: dict[str, any] = super()._get_id_properties()
        for index, metric_dependency in enumerate(self.get_metric_dependencies()):
            id_properties[str(index)] = metric_dependency.id
        return id_properties


class DerivedPercentageMetricImpl(DerivedMetricImpl):
    def __init__(self, metric_type: str, fraction_metric_impl: MetricImpl, total_metric_impl: MetricImpl):
        self.fraction_metric_impl: MetricImpl = fraction_metric_impl
        self.total_metric_impl: MetricImpl = total_metric_impl
        # Mind the ordering as the self._build_id() must come last
        super().__init__(
            contract_impl=fraction_metric_impl.contract_impl,
            column_impl=fraction_metric_impl.column_impl,
            metric_type=metric_type,
            check_filter=None,
            scope=fraction_metric_impl.scope,
        )

    def get_metric_dependencies(self) -> list[MetricImpl]:
        return [self.fraction_metric_impl, self.total_metric_impl]

    def compute_derived_value(self, measurement_values: MeasurementValues) -> Optional[Number]:
        values = self.gather_dependency_values(measurement_values)
        if values is None:
            return None
        fraction, total = values
        return (fraction * 100 / total) if total != 0 else 0


class ValidCountMetric(AggregationMetricImpl):
    """TODO -- 3/10/2025: this metric is not used anywhere in the codebase, it's not clear if it's needed."""

    def __init__(self, contract_impl: ContractImpl, column_impl: ColumnImpl, check_impl: MissingAndValidityCheckImpl):
        super().__init__(
            contract_impl=contract_impl,
            column_impl=column_impl,
            metric_type="valid_count",
            check_filter=check_impl.check_yaml.filter,
            missing_and_validity=check_impl.missing_and_validity,
        )

    def sql_expression(self) -> SqlExpression:
        column_name = self.column_impl.column_yaml.name
        filters: list = [SqlExpressionStr.optional(self.check_filter)]
        if self.missing_and_validity:
            filters.append(NOT(self.missing_and_validity.is_missing_expr(column_name)))
            filters.append(NOT.optional(self.missing_and_validity.is_invalid_expr(column_name)))
        if filters:
            return SUM(CASE_WHEN(AND.optional(filters), LITERAL(1)))
        else:
            return COUNT(column_name)

    def convert_db_value(self, value) -> int:
        # Note: expression SUM(CASE WHEN "id" IS NULL THEN 1 ELSE 0 END) gives NULL / None as a result if
        # there are no rows
        return int(value) if value is not None else 0


class Query(ABC):
    def __init__(
        self, data_source_impl: Optional[DataSourceImpl], metrics: list[MetricImpl], sql: Optional[str] = None
    ):
        self.data_source_impl: DataSourceImpl = data_source_impl
        self.metrics: list[MetricImpl] = metrics
        self.sql: Optional[str] = sql

    def build_sql(self) -> str:
        """
        Signals the query building process is done.  The framework assumes that after this call the self.sql is initialized with the query string.
        """
        return self.sql

    @abstractmethod
    def execute(self) -> list[Measurement]:
        pass


class AggregationQuery(Query):
    def __init__(
        self,
        cte: CTE,
        dataset_prefix: list[str],
        dataset_name: str,
        data_source_impl: Optional[DataSourceImpl],
        logs: Logs,
        metric_aliases: Optional[dict[str, list["AggregationMetricImpl"]]] = None,
    ):
        super().__init__(data_source_impl=data_source_impl, metrics=[])
        self.cte: CTE = cte
        self.dataset_prefix: list[str] = dataset_prefix
        self.dataset_name: str = dataset_name
        self.aggregation_metrics: list[AggregationMetricImpl] = []
        self.data_source_impl: DataSourceImpl = data_source_impl
        self.query_size: int = len(self.build_sql())
        self.logs: Logs = logs
        # canonical_metric.id -> [aliased_metric, ...]. After execute() computes
        # a Measurement for a canonical metric, it also emits Measurements with the
        # same value for every aliased metric (those metrics were deduped out of
        # the SQL but still need values for downstream check evaluation). We keep
        # the full metric impls so each Measurement uses the aliased metric's own
        # get_short_description() — two deduped metrics may have different names.
        self.metric_aliases: dict[str, list[AggregationMetricImpl]] = metric_aliases or {}

    def can_accept(self, aggregation_metric_impl: AggregationMetricImpl) -> bool:
        max_query_length: int = self.data_source_impl.sql_dialect.get_max_sql_statement_length()
        return self.query_size + self._estimate_metric_sql_length(aggregation_metric_impl) < max_query_length

    def append_aggregation_metric(self, aggregation_metric_impl: AggregationMetricImpl) -> None:
        # Track cumulative SQL size as metrics are added — `self.query_size` was
        # otherwise frozen at the constructor's `COUNT(*)`-only estimate, so the
        # splitter under-estimated for every metric past the first and could exceed
        # get_max_sql_statement_length() at execute time on large contracts.
        self.query_size += self._estimate_metric_sql_length(aggregation_metric_impl)
        self.aggregation_metrics.append(aggregation_metric_impl)

    def _estimate_metric_sql_length(self, aggregation_metric_impl: AggregationMetricImpl) -> int:
        # Measure the SQL as it will actually be emitted, including the per-position
        # ALIAS wrapper that build_field_expressions adds (`<expr> AS "m_<n>"`).
        aliased = ALIAS(aggregation_metric_impl.sql_expression(), f"m_{len(self.aggregation_metrics)}")
        return len(self.data_source_impl.sql_dialect.build_expression_sql(aliased))

    def build_sql(self) -> str:
        field_expressions: list[SqlExpression] = self.build_field_expressions()
        select = [
            WITH([self.cte]),
            SELECT(field_expressions),
            FROM(self.cte.alias),
        ]
        self.sql = self.data_source_impl.sql_dialect.build_select_sql(select)
        return self.sql

    def build_field_expressions(self) -> list[SqlExpression]:
        if len(self.aggregation_metrics) == 0:
            # This is to get the initial query length in the constructor
            return [COUNT(STAR())]
        # Wrap each aggregation expression with a per-position alias so the result
        # schema always has unique column names. Two metrics may render to byte-identical
        # SQL (e.g. MissingCheckImpl and InvalidCheckImpl both resolve a MissingCount
        # metric that produces the same SUM(CASE WHEN col IS NULL ...) expression);
        # without aliases Spark 4.x rejects the query with "Can't unify schema with
        # duplicate field names". Positional row access in execute() is unaffected.
        return [
            ALIAS(aggregation_metric.sql_expression(), f"m_{i}")
            for i, aggregation_metric in enumerate(self.aggregation_metrics)
        ]

    def execute(self) -> list[Measurement]:
        sql = self.build_sql()
        try:
            query_result: QueryResult = self.data_source_impl.execute_query(sql)
        except Exception as e:
            if invalid_regex_exc := InvalidRegexException.should_raise(e, sql):
                raise invalid_regex_exc
            raise SodaCoreException(f"Could not execute aggregation query: {e}") from e

        measurements: list[Measurement] = []
        row: tuple = query_result.rows[0]
        for i in range(0, len(self.aggregation_metrics)):
            aggregation_metric_impl: AggregationMetricImpl = self.aggregation_metrics[i]
            measurement_value = aggregation_metric_impl.convert_db_value(row[i])
            metric_name = aggregation_metric_impl.get_short_description()
            measurements.append(
                Measurement(metric_id=aggregation_metric_impl.id, value=measurement_value, metric_name=metric_name)
            )
            # Mirror the value onto every aliased metric that was deduped out
            # of this query. Each consumer (check.evaluate) looks up its metric by
            # id; they all need to find a Measurement. Use each aliased metric's own
            # get_short_description() so metric_name reflects the consuming metric,
            # not the canonical one we happened to keep in the SQL.
            for aliased_metric in self.metric_aliases.get(aggregation_metric_impl.id, ()):
                measurements.append(
                    Measurement(
                        metric_id=aliased_metric.id,
                        value=measurement_value,
                        metric_name=aliased_metric.get_short_description(),
                    )
                )
        return measurements
