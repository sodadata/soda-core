"""Per-item verification loop with shared data-source connection.

Universal executor for check-collection YAML sources (contracts, data
standards, mixed). Each yaml is verified inside its own try/except block;
on failure the item gets an ERROR-status placeholder result and the loop
continues.

The single-input contract caller (``ContractVerificationSession.execute``
with a 1-element ``contract_yaml_sources`` list) sets
``abort_on_first_error=True`` to preserve the historical re-raise contract.
"""

from __future__ import annotations

from datetime import datetime
from logging import LogRecord
from typing import Optional, Union

from soda_core.check_collections.base import (
    CheckCollectionImpl,
    CheckCollectionResult,
    CheckCollectionSessionResult,
    describe_construct_failure,
)
from soda_core.common.data_source_impl import DataSourceImpl
from soda_core.common.datetime_conversions import convert_datetime_to_str, convert_str_to_datetime
from soda_core.common.env_config_helper import EnvConfigHelper
from soda_core.common.exceptions import InvalidArgumentException, ResultsRejectedBySodaCloudException
from soda_core.common.logging_constants import soda_logger
from soda_core.common.logs import Logs, preserve_active_logs
from soda_core.common.soda_cloud import SodaCloud
from soda_core.common.yaml import CheckCollectionYamlSource
from soda_core.contracts.impl.check_selector import value_matches
from soda_core.contracts.impl.diagnostics_warehouse_files import DiagnosticsWarehouseFiles
from soda_core.contracts.impl.scope import BASE_SCOPE_KEY

logger = soda_logger


# Each owned impl's Logs activates on construction and is never individually
# closed, so restore the active capture target to its pre-call value on exit
# (no Logs left dangling as active after the session).
@preserve_active_logs()
def execute_check_collections(
    yaml_sources: list[CheckCollectionYamlSource],
    data_source_impl: Optional[DataSourceImpl],
    soda_cloud_impl: Optional[SodaCloud] = None,
    publish_results: bool = False,
    only_validate_without_execute: bool = False,
    variables: Optional[dict[str, str]] = None,
    data_timestamp: Optional[Union[str, datetime]] = None,
    all_data_source_impls: Optional[dict[str, DataSourceImpl]] = None,
    check_selectors: Optional[list] = None,
    dwh_files: Optional[DiagnosticsWarehouseFiles] = None,
    abort_on_first_error: bool = False,
    logs: Optional[Logs] = None,
    primary_data_source_impl: Optional[DataSourceImpl] = None,
    default_impl_class: Optional[type[CheckCollectionImpl]] = None,
    expected_kinds: Optional[set[str]] = None,
    execution_dataset: Optional[str] = None,
    publish_schema_metadata: Optional[bool] = None,
) -> CheckCollectionSessionResult:
    """Run a list of check-collection YAML sources.

    Per-item dispatch: for each ``yaml_source`` the engine reads the
    YAML's top-level ``kind:`` field (defaulting to ``"contract"`` when
    absent for BC with existing contract YAMLs that don't declare one)
    and looks up the impl class via ``CheckCollectionImpl.for_kind(...)``.

    Per-item error isolation: each yaml is verified inside its own
    try/except. On failure, the item gets a ``CheckCollectionResult`` with
    ``status=ERROR`` and the exception attached on ``.error``. The result
    list stays positional with the input.

    ``abort_on_first_error`` (default False) — when True the first
    exception re-raises verbatim. Used by the legacy single-contract
    facade via ``ContractVerificationSession``.

    Upload model: one ``sodaCoreInsertScanResults`` request per
    ``(session, wire_source)`` pair. Subtypes with ``combine_uploads = True``
    issue one combined request per session covering all their files;
    subtypes with the default ``combine_uploads = False`` upload once per
    file inside ``verify()`` itself. The backend cannot ingest a single
    upload that mixes checks from different wire sources — its ingestion
    filter routes the whole batch by the top-level ``source`` and rejects
    the request if any check inside disagrees. Mixed-source items in one
    ``execute_check_collections`` call are therefore safe (each wire-source
    group uploads independently); a single item must never emit checks
    whose ``source`` disagrees with its own ``wire_source``.

    Callers wanting the universal entrypoint pass ``primary_data_source_impl``
    explicitly. The contract path uses ``ContractVerificationSessionImpl``,
    which resolves the primary data source from its named-data-source map
    *before* calling this function — no ``"primary_datasource"`` key
    convention leaks into the universal executor.

    ``data_timestamp`` is parsed once at this boundary: callers may pass
    either an ISO-8601 string (legacy public API form) or a ``datetime``.
    Internally and downstream into ``CheckCollectionImpl.__init__`` the
    value is always ``datetime`` — no string-typed value ever reaches
    ``self.data_timestamp``.

    ``default_impl_class`` is the impl class used to build the ERROR
    placeholder when kind dispatch fails before an ``impl_class`` could be
    resolved (unknown ``kind:`` value, malformed YAML, file-not-found, ...).
    Callers that publish a subtype-narrowed return type
    (e.g. ``ContractVerificationSessionImpl.execute`` returns
    ``list[ContractVerificationResult]``) pass ``ContractImpl`` so the
    fallback's ``build_error_result`` returns the right ``result_class``
    and the typed return stays honest. Defaults to ``CheckCollectionImpl``
    for callers that genuinely don't know a sensible subtype default.

    ``logs`` is the caller's capture target, e.g. the CLI failure boundary's.
    With more than one yaml, each file gets a child of it (``Logs.child()``)
    with its own records, thread label and error count, so one file's errors
    never set another file's status or reach its upload; the caller's ``logs``
    still sees every record once. Each child starts empty, so what ``logs`` held
    before the session sets no file's status. The session keeps those records
    once and adds them to every upload and failure mark it or a file sends,
    ahead of the upload's own records. A single yaml uses ``logs`` itself.
    Without ``logs``, each file gets its own, built before the file is parsed.

    ``expected_kinds`` is an opt-in set of permitted top-level ``kind:``
    values. When set, the executor reads each yaml's ``kind:`` in phase 1
    and — if a yaml declares a kind outside the set — collects it and
    raises ``InvalidArgumentException`` at the end of phase 1 (before any
    impl is verified). Subtype-narrowed public APIs
    (``verify_data_standards``, future ``verify_reconciliations``, ...)
    pass their own ``{kind}`` so dispatch matches the function name's
    promise and per-yaml ``kind:`` is read exactly once (the same parse
    that drives ``CheckCollectionImpl.for_kind(...)``). The universal
    entrypoint leaves it ``None`` and accepts every registered kind.

    ``execution_dataset`` is the dataset the run reads the single yaml's dataset from: a DQN of the same data source,
    written without the data source, see ``checked_dataset.py``. ``publish_schema_metadata=False`` keeps the dataset's
    columns out of the upload.
    """
    if execution_dataset is not None and len(yaml_sources) != 1:
        raise InvalidArgumentException("execution_dataset reads the dataset of one contract, so pass a single contract")
    parsed_data_timestamp: Optional[datetime] = _parse_data_timestamp(data_timestamp)
    # The yaml-level parser still takes the ISO string (it has its own
    # validation path); rebuild a string form when callers supplied a
    # datetime so both representations stay consistent.
    data_timestamp_str: Optional[str] = (
        data_timestamp
        if isinstance(data_timestamp, str)
        else (convert_datetime_to_str(parsed_data_timestamp) if parsed_data_timestamp is not None else None)
    )

    results: list[CheckCollectionResult] = []

    # ---- Phase 1: parse + construct every impl, per-file isolated. ----
    # Each impl's ``Logs`` becomes active as it is constructed, capturing its
    # construction logs; phase 2/3 re-activate it around verify()/handlers.
    # Only one gatherer is ever active, so siblings can't cross-capture.
    # Entries: ``(impl, impl_class, None, yaml_source)`` on success,
    # ``(None, impl_class_or_None, exc, yaml_source)`` on failure. The
    # ``yaml_source`` slot lets phase 1.5 filter ``constructed`` without
    # index-coupling to ``yaml_sources``. Construct failures flow to
    # phase 2 as ERROR placeholders; ``abort_on_first_error`` still
    # re-raises immediately.
    constructed: list[
        tuple[
            Optional[CheckCollectionImpl],
            Optional[type[CheckCollectionImpl]],
            Optional[BaseException],
            CheckCollectionYamlSource,
        ]
    ] = []
    # Offenders for ``expected_kinds`` rejection — collected during the
    # phase 1 kind-dispatch read and raised eagerly after the loop so we
    # never run any verify() for a wrong-kind session.
    kind_offenders: list[tuple[CheckCollectionYamlSource, Optional[str]]] = []
    # Siblings sharing the caller's Logs would share its error count, so each file
    # of a multi-file session gets a child of it instead. The child is built before
    # the parse, so the file's parse records land in it too. What the caller logged
    # before the session belongs to no one file: the session keeps it once and every
    # upload and failure mark carries it.
    child_logs_per_file: bool = logs is not None and len(yaml_sources) > 1
    pre_session_records: list[LogRecord] = list(logs.get_log_records()) if child_logs_per_file else []
    for yaml_source in yaml_sources:
        impl_class: Optional[type[CheckCollectionImpl]] = None
        # Without the caller's ``logs`` the file gets its own here, not in its impl: an error logged while the YAML
        # is parsed, such as a variable that was not resolved, then ends the file in ERROR instead of being lost.
        impl_logs: Logs = logs.child() if child_logs_per_file else (logs if logs is not None else Logs())
        try:
            # Parse the YAML once for kind dispatch; reuse the parsed
            # object inside the subtype's ``yaml_class.parse(...)`` so the
            # subtype's __init__ doesn't re-parse the same source.
            # ``YamlSource.parse()`` either returns a ``YamlObject`` or
            # raises; never ``None``.
            yaml_object = yaml_source.parse()
            # ``raw_kind`` may be ``None`` if the yaml omits the ``kind:``
            # field — we keep it raw for the offender report (so the
            # message reads ``kind=None`` instead of misleadingly saying
            # ``kind='contract'`` for a file that had no kind at all).
            # The ``"contract"`` default is only applied for impl-class
            # dispatch — BC for legacy contract YAMLs without a kind line.
            raw_kind = yaml_object.read_string_opt("kind")
            if expected_kinds is not None and raw_kind not in expected_kinds:
                kind_offenders.append((yaml_source, raw_kind))
                continue
            impl_class = CheckCollectionImpl.for_kind(raw_kind or "contract")
            if execution_dataset is not None and (raw_kind or "contract") != "contract":
                # An override reads a contract's dataset. Other kinds read and publish their own way: data standards
                # upload after every verify(), and monitors run their own _verify.
                raise InvalidArgumentException(
                    f"execution_dataset reads the dataset of a contract, so pass a contract, not a file of kind "
                    f"'{raw_kind}'"
                )

            yaml = impl_class.yaml_class.parse(
                yaml_source=yaml_source,
                yaml_object=yaml_object,
                provided_variable_values=variables,
                data_timestamp=data_timestamp_str,
                primary_data_source_impl=primary_data_source_impl,
            )
            impl = impl_class(
                yaml=yaml,
                data_source_impl=data_source_impl,
                soda_cloud_impl=soda_cloud_impl,
                publish_results=publish_results,
                only_validate_without_execute=only_validate_without_execute,
                check_selectors=check_selectors,
                all_data_source_impls=all_data_source_impls,
                dwh_files=dwh_files,
                logs=impl_logs,
                # ``data_timestamp`` and ``execution_timestamp`` are
                # first-class fields on ``CheckCollectionYaml``: every
                # subtype yaml has them after construction.
                data_timestamp=yaml.data_timestamp,
                execution_timestamp=yaml.execution_timestamp,
                execution_dataset=execution_dataset,
                publish_schema_metadata=publish_schema_metadata,
            )
            impl.session_log_records = tuple(pre_session_records)
            constructed.append((impl, impl_class, None, yaml_source))
        except Exception as exc:
            if abort_on_first_error:
                # Re-raise verbatim, without touching Cloud: the CLI failure boundary
                # (``scan.run_scan``) owns the single mark-scan-failed —
                # a session-level mark here would duplicate it.
                raise
            constructed.append((None, impl_class, exc, yaml_source))

    # ---- Session-wide invariants — raise before any verify() runs. ----
    # These checks are user-input errors at the session boundary, so they
    # ignore ``abort_on_first_error`` (which gates per-file engine errors).
    _raise_if_kind_offenders(kind_offenders, expected_kinds)
    _raise_if_duplicate_collection_ids(constructed)
    _raise_if_combined_session_spans_multiple_datasets(constructed)
    raise_if_unknown_scope_keys(constructed, check_selectors)

    # ---- Phase 2: verify every constructed impl, per-file isolated. ----
    # Construct-failure placeholders from phase 1 become ERROR results.
    # Verify-time exceptions follow the existing isolation semantics.
    for impl, impl_class, construct_exc, yaml_source in constructed:
        if impl is None:
            # On unknown kind or pre-impl failures (where ``impl_class``
            # could not be resolved), fall back to the caller-supplied
            # ``default_impl_class``. Callers that publish a subtype-typed
            # return (e.g. ``list[ContractVerificationResult]``) pass their
            # subtype here so the ERROR placeholder's ``result_class``
            # matches the declared return; callers without a sensible
            # subtype default (or that genuinely want base
            # ``CheckCollectionResult``) leave ``default_impl_class=None``
            # and the universal base is used.
            builder = (
                impl_class
                if impl_class is not None
                else (default_impl_class if default_impl_class is not None else CheckCollectionImpl)
            )
            results.append(builder.build_error_result(yaml_source, construct_exc))
            continue
        # Capture this verify()'s records into this collection's gatherer.
        with impl.activate():
            try:
                results.append(impl.verify())
            except Exception as exc:
                if abort_on_first_error:
                    # Re-raise verbatim, without touching Cloud (see the phase-1 abort above).
                    raise
                results.append(impl_class.build_error_result(yaml_source, exc))

    # ---- Phase 3: combined upload (cloud-gated) + post-processing handlers (always). ----
    # ``constructed`` is positionally aligned with ``results``, so we iterate
    # both together and read the impl_class straight from the construct tuple.
    # Two distinct concerns split by their gating:
    #   - The combined upload runs only when there's a cloud client AND the
    #     caller opted into publish_results — otherwise there's nothing to send.
    #   - Post-processing handlers run for every combine-upload result regardless
    #     of cloud presence, mirroring the non-combine path's "handlers run
    #     unconditionally at the end of verify()" semantics. Handlers receive
    #     the shared response_json when the result was actually uploaded, or
    #     None otherwise (alignment-guard failure, missing file_id, cloud absent,
    #     publish_results=False).
    response_json_by_wire_source: dict[str, Optional[dict]] = {}
    uploaded_ids: set[int] = set()
    if soda_cloud_impl is not None and publish_results:
        combined_by_wire_source: dict[str, list[CheckCollectionResult]] = {}
        combined_suffix_by_wire_source: dict[str, Optional[str]] = {}
        # A runner-created scan id is the precondition for reporting FAILED (it's what
        # mark_scan_as_failed needs). Ad-hoc runs have no scan id, so for those we keep the
        # normal upload behavior and don't special-case errored results.
        soda_scan_id: Optional[str] = EnvConfigHelper().soda_scan_id
        # First collection that errored before producing any check results (e.g. the data
        # source connection failed). Such a result must not be sent as results — see the
        # per-file handling in CheckCollectionImpl.verify(). Held so that, if the whole scan
        # produced nothing to send, we report it as FAILED. Keep the first match so the logs
        # used are deterministic when several collections error.
        errored_without_results_result: Optional[CheckCollectionResult] = None
        for (_, impl_class, _, _), result in zip(constructed, results):
            if impl_class is None or not impl_class.combine_uploads:
                continue
            # Per-file alignment guard or data-source-missing path already
            # flagged this result; don't include it in the combined upload.
            if result.sending_results_to_soda_cloud_failed:
                continue
            if soda_scan_id and result.errored_without_results:
                if errored_without_results_result is None:
                    errored_without_results_result = result
                continue
            # A placeholder for a file that failed before producing output has nothing to send.
            if result.error is not None:
                continue
            combined_by_wire_source.setdefault(impl_class.wire_source, []).append(result)
            combined_suffix_by_wire_source[impl_class.wire_source] = impl_class.scan_definition_suffix
            uploaded_ids.add(id(result))

        for wire_source, group in combined_by_wire_source.items():
            response_json_by_wire_source[wire_source] = soda_cloud_impl.send_check_collection_results(
                results=group,
                wire_source=wire_source,
                scan_definition_suffix=combined_suffix_by_wire_source.get(wire_source),
                session_log_records=pre_session_records,
            )

        # Report the (still-PENDING) scan as FAILED only when the whole scan produced nothing
        # to send and at least one collection errored before producing results. Guarded so we
        # never override a sibling result that already uploaded (scan_id stamped) or mask a
        # genuine send failure (sending_results_to_soda_cloud_failed) — those must keep their
        # own outcome. Sending an errored, result-less batch instead would make Cloud attempt
        # PENDING -> COMPLETED_WITH_ERRORS, which the scan-state machine rejects; PENDING ->
        # FAILED is allowed.
        if (
            soda_scan_id
            and errored_without_results_result is not None
            and not combined_by_wire_source
            and not any(r.scan_id for r in results)
            and not any(r.sending_results_to_soda_cloud_failed for r in results)
        ):
            # Stamp the known scan id (so post-processing failure reporting can update Cloud)
            # and pass it explicitly. Forward any stored exception too: executor placeholders
            # (build_error_result) carry result.error but log_records=None, so without this the
            # scan would be marked FAILED in Cloud with an empty, undiagnosable log payload.
            # NOTE: log_records is [] on a run whose logs stream to Soda Cloud, and this mark
            # REPLACES the scan's stored logs. Move to Logs.records_for_failure_report() before
            # any combine-uploads flow opts into batched ingestion.
            errored_without_results_result.scan_id = soda_scan_id
            marked_as_failed: bool = soda_cloud_impl.mark_scan_as_failed(
                scan_id=soda_scan_id,
                logs=[*pre_session_records, *(errored_without_results_result.log_records or [])],
                exc=errored_without_results_result.error,
            )
            if not marked_as_failed:
                # A rejected mark leaves the failure invisible on Cloud; surface it as a
                # send failure so the exit code goes > 3 and the launcher fallback marks
                # the scan failed itself.
                errored_without_results_result.sending_results_to_soda_cloud_failed = True

    # Post-processing handlers — combine-upload subtypes. The non-combine path
    # runs handlers inline per file inside ``verify()``; combine-upload results are
    # post-processed HERE, after the single combined upload, so handlers see the
    # shared scan_id / response_json. Handlers run ONCE per wire-source group via
    # ``handle_session`` (not once per file): this lets a session-scoped handler
    # do session-level work once (e.g. resolve shared config, reuse one connection,
    # post a single aggregated stage update) instead of repeating it per file. ERROR
    # placeholders are skipped for parity with the non-combine path (an exception
    # in verify() bypasses handlers). Each item carries the shared response when it
    # was part of the upload, else None, so the default per-item ``handle_session``
    # preserves the old "run handlers regardless of upload success" semantics.
    # Log attribution: the default per-item ``handle_session`` activates each
    # item's ``Logs``, so handler emissions are captured for — and ``thread``-
    # labelled as — the emitting file at emit time. A session-scoped override's
    # emissions span files and are not attributed to any single one.
    from soda_core.contracts.impl.contract_verification_impl import (
        PostProcessingSessionItem,
        post_processing_handlers_for_current_scan,
    )

    session_items_by_wire_source: dict[str, list[PostProcessingSessionItem]] = {}
    for (impl, impl_class, _, _), result in zip(constructed, results):
        if impl is None or impl_class is None or not impl_class.combine_uploads:
            continue
        if result.error is not None:
            continue
        response_for_file = (
            response_json_by_wire_source.get(impl_class.wire_source) if id(result) in uploaded_ids else None
        )
        session_items_by_wire_source.setdefault(impl_class.wire_source, []).append(
            PostProcessingSessionItem(
                contract_impl=impl,
                verification_result=result,
                soda_cloud_send_results_response_json=response_for_file,
            )
        )

    for wire_source, session_items in session_items_by_wire_source.items():
        group_response_json = response_json_by_wire_source.get(wire_source)
        for handler in post_processing_handlers_for_current_scan():
            try:
                handler.handle_session(
                    items=session_items,
                    soda_cloud=soda_cloud_impl,
                    soda_cloud_send_results_response_json=group_response_json,
                    dwh_files=dwh_files,
                )
            except Exception as e:
                # Logged per file, into that file's own Logs and under its own redaction: the
                # error may carry what a file's org blocks, and every verify() has returned.
                for item in session_items:
                    with item.contract_impl.activate():
                        item.contract_impl.redaction_policy.log_exception(
                            logger, f"Error in session post-processing handler {type(handler).__name__}", e
                        )
                # Backstop: a well-behaved handle_session isolates per item and posts its own
                # terminal stage state (the documented overrider contract). If the override
                # escapes anyway, mark this handler's stages FAILED per file — mirroring the
                # per-file path's run_post_processing_handlers, so a crashing session handler
                # never leaves a post-processing stage stuck/unreported. (No-ops when
                # scan_id/cloud is absent.)
                #
                # Intentionally conservative: this fires only on a contract violation (an
                # escaping override). If such an override had already posted COMPLETED for some
                # items before raising, those get re-marked FAILED here. We accept over-reporting
                # FAILED over leaving a stage hung — the alternative (tracking which items already
                # reached a terminal stage) lives inside the handler, not the executor. An override
                # that honors the documented contract (isolate per item; always post a terminal
                # stage in ``finally``) never escapes, so this path is unreached in practice.
                for item in session_items:
                    item.contract_impl._handle_post_processing_failure(
                        scan_id=item.verification_result.scan_id,
                        exc=e,
                        contract_verification_handler=handler,
                    )

    session_result = CheckCollectionSessionResult(results, session_log_records=pre_session_records)
    _raise_if_results_rejected_by_soda_cloud(session_result)
    return session_result


def _raise_if_results_rejected_by_soda_cloud(session_result: CheckCollectionSessionResult) -> None:
    """Raise ``ResultsRejectedBySodaCloudException`` when Soda Cloud rejected every failed results
    upload of the session for a customer-caused reason. Runs after the uploads and the
    post-processing handlers, so both still happen for every file. A session with any other
    send failure returns normally and keeps reporting it through
    ``sending_results_to_soda_cloud_failed``."""
    if not session_result.results_rejected_by_soda_cloud:
        return
    rejection_codes: list[str] = sorted(
        {r.soda_cloud_rejection_code for r in session_result.results if r.soda_cloud_rejection_code}
    )
    raise ResultsRejectedBySodaCloudException(session_result=session_result, rejection_codes=rejection_codes)


def _parse_data_timestamp(value: Optional[Union[str, datetime]]) -> Optional[datetime]:
    """Coerce a ``data_timestamp`` value to ``Optional[datetime]``.

    Public callers (``ContractVerificationSession.execute``) pass an
    ISO-8601 string; programmatic callers (universal session, future
    launchers) pass a ``datetime``. We parse once here and keep
    ``datetime`` end-to-end below this boundary.
    """
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    return convert_str_to_datetime(value)


def _raise_if_kind_offenders(
    kind_offenders: list[tuple[CheckCollectionYamlSource, Optional[str]]],
    expected_kinds: Optional[set[str]],
) -> None:
    """Raise ``InvalidArgumentException`` listing every yaml whose ``kind:``
    fell outside ``expected_kinds``.

    Offenders are collected inline during phase 1's kind-dispatch parse
    (single parse per yaml) and handed here for the raise. Subtype-narrowed
    APIs (``verify_data_standards``, future ``verify_reconciliations``, ...)
    rely on this to enforce their function-name promise.
    """
    if not kind_offenders:
        return
    expected_str = ", ".join(repr(k) for k in sorted(expected_kinds or ()))
    offender_str = ", ".join(
        f"{getattr(src, 'file_path', None) or repr(src)} (kind={kind!r})" for src, kind in kind_offenders
    )
    raise InvalidArgumentException(
        f"Every yaml must declare 'kind:' in {{{expected_str}}} at the root. "
        f"Offending file(s): {offender_str}. "
        "Use execute_check_collections directly to verify mixed kinds."
    )


def _raise_if_duplicate_collection_ids(
    constructed: list[
        tuple[
            Optional[CheckCollectionImpl],
            Optional[type[CheckCollectionImpl]],
            Optional[BaseException],
            CheckCollectionYamlSource,
        ]
    ],
) -> None:
    """Raise ``InvalidArgumentException`` if two constructed impls in a
    ``combine_uploads = True`` subtype share ``(wire_source, collection_id)``.

    Duplicates would emit colliding ``checkPath`` prefixes and identity
    hashes into the combined upload, and the backend would resolve them to
    the same entry. Phase 1 failures (impl is None) and impls without a
    ``collection_id`` are skipped; they don't participate in the dedup.
    """
    collisions: dict[tuple[str, str], list[CheckCollectionYamlSource]] = {}
    for impl, impl_class, _construct_exc, yaml_source in constructed:
        if impl is None or impl_class is None or not impl_class.combine_uploads:
            continue
        if not impl.collection_id:
            continue
        collisions.setdefault((impl_class.wire_source, impl.collection_id), []).append(yaml_source)

    dup_lines: list[str] = []
    for (wire_source, collection_id), sources_in_group in collisions.items():
        if len(sources_in_group) < 2:
            continue
        paths = [getattr(src, "file_path", None) or repr(src) for src in sources_in_group]
        dup_lines.append(f"  - {wire_source} '{collection_id}': {', '.join(paths)}")
    if dup_lines:
        raise InvalidArgumentException(
            "Duplicate collection identifier(s) detected in session — each "
            "combine-upload subtype requires a unique identifier per file:\n" + "\n".join(dup_lines)
        )


def _raise_if_combined_session_spans_multiple_datasets(
    constructed: list[
        tuple[
            Optional[CheckCollectionImpl],
            Optional[type[CheckCollectionImpl]],
            Optional[BaseException],
            CheckCollectionYamlSource,
        ]
    ],
) -> None:
    """Raise ``InvalidArgumentException`` if a ``combine_uploads = True`` wire source's
    files target more than one dataset.

    A combine-upload session uploads all its files under ONE ``scanId`` (one per wire
    source). Downstream consumers key a scan by ``scan_id`` and link per-check results to
    it by ``scan_id`` alone, assuming one scan maps to exactly one dataset. Letting a single
    ``scanId`` span multiple datasets would break that 1:1 link (e.g. multiple scan rows
    sharing one ``scan_id``, fanned-out joins). A combine-upload subtype is therefore expected
    to cover a single dataset per session; a multi-dataset combined session is rejected here
    rather than producing an incoherent scan. Non-combine subtypes are exempt — each file is
    its own scan. Impls missing a qualified dataset name are skipped.
    """
    # wire_source -> dataset -> [file path], so the error can point at the offending files
    # (mirrors _raise_if_duplicate_collection_ids).
    files_by_dataset: dict[str, dict[str, list[str]]] = {}
    for impl, impl_class, _construct_exc, yaml_source in constructed:
        if impl is None or impl_class is None or not impl_class.combine_uploads:
            continue
        dataset = getattr(impl, "soda_qualified_dataset_name", None)
        if not dataset:
            continue
        path = getattr(yaml_source, "file_path", None) or repr(yaml_source)
        files_by_dataset.setdefault(impl_class.wire_source, {}).setdefault(dataset, []).append(path)

    offenders = {ws: by_ds for ws, by_ds in files_by_dataset.items() if len(by_ds) > 1}
    if offenders:
        lines: list[str] = []
        for wire_source, by_ds in offenders.items():
            lines.append(f"  - {wire_source}:")
            for dataset, paths in sorted(by_ds.items()):
                lines.append(f"      {dataset}: {', '.join(paths)}")
        raise InvalidArgumentException(
            "A combined (combine_uploads) session must target a single dataset — its files share "
            "one scanId, and a scan is assumed to map to exactly one dataset. "
            "Multiple datasets found in a single wire source:\n" + "\n".join(lines) + "\n"
            "Run one dataset per combined session."
        )


def _matches_a_known_scope_key(value: str, known_keys: set[str]) -> bool:
    """Whether a ``scope`` filter value names a known key, or as a pattern matches one, the way a check filter
    matches it."""
    return any(value_matches(key, value) for key in known_keys)


def raise_if_unknown_scope_keys(
    constructed: list[
        tuple[
            Optional[CheckCollectionImpl],
            Optional[type[CheckCollectionImpl]],
            Optional[BaseException],
            CheckCollectionYamlSource,
        ]
    ],
    check_selectors: Optional[list],
) -> None:
    """Raise ``InvalidArgumentException`` if a ``scope`` check filter names a key that
    no collection in the session declares.

    ``base`` is always known. The other known keys are the declared scopes of every
    constructed impl; a file that failed construction declares none. Positive and negated values are checked
    alike, and a value with a ``*`` or ``?`` wildcard must match at least one known key. A collection
    that does not declare a known key needs nothing here: its checks fail the filter
    and go up as EXCLUDED, so one session-level error replaces an error per file.

    Runs after phase 1, which may open connections and fetch the dataset
    configuration, and before any query against a dataset or any upload. When it
    raises, phase 2 never builds the ERROR placeholders that log construct failures,
    so those are logged here first. A caller checking one file before handing its
    filters to a runner passes a one-entry ``constructed`` list.
    """
    scope_values: list[str] = [selector.value for selector in check_selectors or [] if selector.field == "scope"]
    if not scope_values:
        return

    known_keys: set[str] = {BASE_SCOPE_KEY}
    for impl, _impl_class, _construct_exc, _yaml_source in constructed:
        if impl is not None:
            known_keys.update(impl.scopes)

    unknown_keys: list[str] = list(
        dict.fromkeys(value for value in scope_values if not _matches_a_known_scope_key(value, known_keys))
    )
    if not unknown_keys:
        return

    for impl, _impl_class, construct_exc, yaml_source in constructed:
        if impl is None and construct_exc is not None:
            logger.error(describe_construct_failure(construct_exc, yaml_source))

    # A scope is no list, so '[eu,us]' is read as one key. Repeating the filter selects several scopes.
    list_hint: str = (
        " The [a,b] form matches list attributes only. To select several scopes, give one scope filter per key, "
        "as in scope=eu and scope=us."
        if any(key.startswith("[") and key.endswith("]") for key in unknown_keys)
        else ""
    )
    raise InvalidArgumentException(
        f"Unknown scope key(s) in the check filter: {', '.join(repr(key) for key in unknown_keys)}. "
        "No file in this session declares them. "
        f"Known scope keys: {', '.join(repr(key) for key in sorted(known_keys))}.{list_hint}"
    )
