import hashlib
import json
import platform
import re
import threading
from argparse import SUPPRESS, ArgumentParser, Namespace, _SubParsersAction
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any, Optional

from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.trace.sampling import ALWAYS_ON
from opentelemetry.semconv.resource import ResourceAttributes
from opentelemetry.trace import Span, Tracer
from opentelemetry.util.types import AttributeValue
from soda_core.__version__ import SODA_CORE_VERSION
from soda_core.common.data_source_impl import DataSourceImpl
from soda_core.common.env_config_helper import EnvConfigHelper
from soda_core.common.logging_constants import soda_logger
from soda_core.contracts.contract_verification import ContractVerificationSessionResult
from soda_core.contracts.impl.scope import count_scopes_and_checks
from soda_core.telemetry import plugin_distributions
from soda_core.telemetry.soda_exporter import SodaConsoleSpanExporter, SodaOTLPSpanExporter
from soda_core.telemetry.soda_resource import resource_attributes

if TYPE_CHECKING:
    from soda_core.contracts.impl.contract_yaml import ContractYaml

# The Soda span of the command or API call in progress, set by soda_trace. Attributes go only there, never to a span
# of the caller's own.
current_soda_span: ContextVar[Optional[Span]] = ContextVar("current_soda_span", default=None)
# The fingerprint of each data source of the verification session in progress, by data source name. Set for that session
# only, so a results upload carries the fingerprints of the data sources its own results come from and nothing else.
session_data_source_fingerprints: ContextVar[dict[str, str]] = ContextVar(
    "session_data_source_fingerprints", default={}
)

# Fingerprint fields holding a host name or an account. Their case, scheme and trailing slash say nothing about the
# location, so they're dropped before hashing. Database, catalog and similar names keep their case: some engines
# tell them apart by it.
HOST_LIKE_FINGERPRINT_FIELDS: frozenset[str] = frozenset({"host", "account", "domain"})

DATA_SOURCE_FINGERPRINTS_HEADER: str = "X-Soda-Data-Source-Fingerprints"


class SodaTelemetry:
    """Soda Open Telemetry tracing.

    Minimal usage telemetry for Soda Core. Data source locations go only as a hash, which Soda can recompute for a
    location it knows, so it is pseudonymous, not anonymous.
    """

    ENDPOINT = "https://collect.soda.io/v1/traces"
    # Per connection attempt. One export tries each address the endpoint resolves to, once, so an unreachable collector
    # holds the exit for this long per address, plus the DNS lookup.
    EXPORT_TIMEOUT_SECONDS = 2
    __instance = None

    def __new__(cls):
        if cls.__instance is None:
            cls.__instance = super().__new__(cls)
            cls.__instance.__tracer = None
            cls.__instance.__tracer_lock = threading.Lock()
        return cls.__instance

    @property
    def enabled(self) -> bool:
        """Read on every call, so the opt-out applies whenever it is set. v3's opt-out in ~/.soda/config.yml counts
        too, since v3 and v4 share that file."""
        env = EnvConfigHelper()
        return env.soda_core_telemetry_enabled and not env.v3_telemetry_opted_out

    @property
    def tracer(self) -> Tracer:
        """Soda's own tracer. Its provider is built on first use and never becomes the process-wide one: OpenTelemetry
        allows one per process, and taking it would cut off a user's own tracing."""
        if self.__tracer is None:
            # One provider even when the first traced calls run in parallel: each would start its own export thread.
            with self.__tracer_lock:
                if self.__tracer is None:
                    self.__tracer = self.__build_provider().get_tracer("soda_core")
        return self.__tracer

    def use_tracer_provider(self, provider: Optional[TracerProvider]) -> None:
        """For tests: record Soda's spans with ``provider``. ``None`` goes back to the provider built on first use."""
        self.__tracer = provider.get_tracer("soda_core") if provider else None

    def __build_provider(self) -> TracerProvider:
        soda_config = EnvConfigHelper()
        # Resource(), not Resource.create(), and an explicit sampler: OTEL_RESOURCE_ATTRIBUTES, the resource detectors
        # and OTEL_TRACES_SAMPLER configure the user's own tracing, and must neither add to Soda's spans nor drop them.
        provider = TracerProvider(
            sampler=ALWAYS_ON,
            resource=Resource(
                {
                    "os.architecture": platform.architecture(),
                    "python.version": platform.python_version(),
                    "python.implementation": platform.python_implementation(),
                    ResourceAttributes.OS_TYPE: platform.system(),
                    ResourceAttributes.OS_VERSION: platform.version(),
                    "platform": platform.platform(),
                    ResourceAttributes.SERVICE_VERSION: SODA_CORE_VERSION,
                    ResourceAttributes.SERVICE_NAME: "soda",
                    ResourceAttributes.SERVICE_NAMESPACE: "soda-core",
                    **resource_attributes(),
                }
            ),
        )
        # Test mode records spans and sends them nowhere, so our own CI runs stay out of the usage data.
        if soda_config.soda_core_telemetry_test_mode:
            return provider
        if soda_config.soda_core_telemetry_local_debug_mode:
            provider.add_span_processor(BatchSpanProcessor(SodaConsoleSpanExporter()))
        else:
            otlp_exporter = SodaOTLPSpanExporter(endpoint=self.ENDPOINT, timeout=self.EXPORT_TIMEOUT_SECONDS)
            provider.add_span_processor(BatchSpanProcessor(otlp_exporter))
        return provider

    def set_attribute(self, key: str, value: AttributeValue) -> None:
        """Set an attribute on the open Soda span. Does nothing when no Soda span is open."""
        span = current_soda_span.get()
        if span is not None:
            span.set_attribute(key, value)

    def set_attributes(self, values: dict[str, Any]) -> None:
        """Set attributes on the open Soda span. Does nothing when no Soda span is open."""
        span = current_soda_span.get()
        if span is not None:
            span.set_attributes(values)

    @staticmethod
    def data_source_fingerprint(data_source: DataSourceImpl, legacy: bool = False) -> Optional[str]:
        """sha256 of the type and the connection's fingerprint_fields, the way v3's DataSource.hash_data
        hashes safe_connection_data(). The values are normalized first, unless ``legacy``: the legacy fingerprint
        hashes them as written, as v3 did, so it can match v3's ids. None when the connector declares no fields or all
        of them are None."""
        try:
            connection = data_source.data_source_model.connection_properties
            values = [getattr(connection, field, None) for field in connection.fingerprint_fields]
            if not legacy:
                values = [
                    _normalized_fingerprint_value(field, value)
                    for field, value in zip(connection.fingerprint_fields, values)
                ]
            if all(value is None for value in values):
                return None
            data = [data_source.type_name, *values]
            return hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()
        except Exception as e:
            # The verification runs either way.
            soda_logger.debug(f"Could not fingerprint a data source for telemetry: {type(e).__name__}")
            return None

    def ingest_data_sources(self, data_sources: list[DataSourceImpl]) -> None:
        """One fingerprint per data source the verification built that has one, and its legacy fingerprint at the same
        position in the legacy list."""
        if current_soda_span.get() is None:
            return
        for data_source in data_sources:
            plugin_distributions.used("data_source", data_source.type_name)
        pairs = [
            (self.data_source_fingerprint(data_source), self.data_source_fingerprint(data_source, legacy=True))
            for data_source in data_sources
        ]
        pairs = [(fingerprint, legacy) for fingerprint, legacy in pairs if fingerprint and legacy]
        if pairs:
            self.set_attribute("soda.data_source_fingerprints", [fingerprint for fingerprint, _ in pairs])
            self.set_attribute("soda.data_source_legacy_fingerprints", [legacy for _, legacy in pairs])

    def data_source_fingerprints_by_name(self, data_sources: list[DataSourceImpl]) -> dict[str, str]:
        """The fingerprint of each data source that has one, by name. Empty outside a Soda span."""
        if current_soda_span.get() is None:
            return {}
        fingerprints = {data_source.name: self.data_source_fingerprint(data_source) for data_source in data_sources}
        return {name: fingerprint for name, fingerprint in fingerprints.items() if fingerprint}

    def data_source_fingerprints_header(self, data_source_names: list[Optional[str]]) -> dict[str, str]:
        """The fingerprints of the named data sources of the verification session in progress, as a Soda Cloud request
        header: lowercase sha256 hex, comma separated, deduplicated, at most 32. Empty with telemetry off, in the debug
        and test modes, which send nothing to Soda, or with no fingerprint."""
        env = EnvConfigHelper()
        if (
            current_soda_span.get() is None
            or not self.enabled
            or env.soda_core_telemetry_local_debug_mode
            or env.soda_core_telemetry_test_mode
        ):
            return {}
        fingerprints_by_name = session_data_source_fingerprints.get()
        values = [fingerprints_by_name[name] for name in data_source_names if name in fingerprints_by_name]
        fingerprints = [value for value in dict.fromkeys(values) if re.fullmatch(r"[0-9a-f]{64}", value)][:32]
        return {DATA_SOURCE_FINGERPRINTS_HEADER: ",".join(fingerprints)} if fingerprints else {}

    def ingest_cli_arguments(self, parser: ArgumentParser, args: Namespace) -> None:
        """Which flags the command got, with the value of switches, choices and numbers, and a count for the rest."""
        if current_soda_span.get() is None:
            return
        self.set_attributes(describe_cli_arguments(parser, args))

    def ingest_contract_verification_session_result(
        self, contract_verification_session_result: ContractVerificationSessionResult
    ) -> None:
        self.set_attributes(
            {
                "result__checks_count": contract_verification_session_result.number_of_checks,
                "result__checks_failed_count": contract_verification_session_result.number_of_checks_failed,
                "result__checks_passed_count": contract_verification_session_result.number_of_checks_passed,
                "result__checks_excluded_count": contract_verification_session_result.number_of_checks_excluded,
                "result__scopes_count": contract_verification_session_result.number_of_scopes,
                "result__scoped_checks_count": contract_verification_session_result.number_of_scoped_checks,
                "result__unscoped_checks_count": contract_verification_session_result.number_of_unscoped_checks,
            }
        )
        # The type, never the name: data source names are customer data.
        try:
            results = contract_verification_session_result.results
            if results and results[0].data_source:
                self.set_attribute("result__data_source_type", results[0].data_source.type)
        except Exception as e:
            # The verification already ran, so telemetry must never fail it.
            soda_logger.debug(f"Could not read the data source type for telemetry: {e}")

    def ingest_contract_publication(self, contract_yamls: list["ContractYaml"]) -> None:
        """Counts of the published contracts' scopes and checks, summed, under the names verify and test use.

        Counts the checks core parses, under ``checks`` and under each column. A check that an extension parses
        from a section of its own, such as ``reconciliation``, counts on verify and test but not here. Counts
        nothing when telemetry is off.
        """
        if current_soda_span.get() is None:
            return
        scopes_count, scoped_checks_count, unscoped_checks_count = count_scopes_and_checks(contract_yamls)
        self.set_attributes(
            {
                "result__scopes_count": scopes_count,
                "result__scoped_checks_count": scoped_checks_count,
                "result__unscoped_checks_count": unscoped_checks_count,
            }
        )


def _normalized_fingerprint_value(field: str, value: Any) -> Any:
    """One location written two ways gives one fingerprint: surrounding spaces go, a host-like value loses its case,
    scheme and trailing slash, and a port written as text becomes a number."""
    if not isinstance(value, str):
        return value
    value = value.strip()
    if field in HOST_LIKE_FINGERPRINT_FIELDS:
        return re.sub(r"^[a-z][a-z0-9+.-]*://", "", value.lower()).rstrip("/")
    if field == "port" and value.isdigit():
        return int(value)
    return value


def describe_cli_arguments(parser: ArgumentParser, args: Namespace) -> dict[str, Any]:
    """The telemetry attributes of a parsed command line, read from the parser of the command that ran.

    ``cli__<dest>`` is a subcommand's name, or a flag's value when it is a bool, an int typed flag, or one of a
    flag's ``choices``. An int is sent as given, so a number the user typed, such as a request number, goes too. Every
    other flag sends only ``cli__<dest>__count``, how many values it got, so no free text is sent. ``cli__flags`` names
    the flags given. Plugin commands, added to the same parser tree, get the same treatment.
    """
    attributes: dict[str, Any] = {}
    flags: list[str] = []
    current: Optional[ArgumentParser] = parser
    while current is not None:
        subcommands = _describe_flags(current, args, attributes, flags)
        current = _chosen_subcommand(subcommands, args, attributes)
    attributes["cli__flags"] = flags
    return attributes


def _describe_flags(
    parser: ArgumentParser, args: Namespace, attributes: dict[str, Any], flags: list[str]
) -> Optional[_SubParsersAction]:
    """Adds the flags given at one level of the parser tree to ``attributes`` and ``flags``, and returns that level's
    subcommands, if it has any."""
    subcommands: Optional[_SubParsersAction] = None
    for action in parser._actions:
        if isinstance(action, _SubParsersAction):
            subcommands = action
            continue
        if action.default is SUPPRESS:
            continue
        value = getattr(args, action.dest, None)
        # shortcut: a flag given its default value, like -btm 60, reads as not given. Read sys.argv if that matters.
        if value == action.default:
            continue
        flags.append(action.dest)
        if _is_soda_defined(action, value):
            attributes[f"cli__{action.dest}"] = value
        else:
            attributes[f"cli__{action.dest}__count"] = len(value) if isinstance(value, list) else 1
    return subcommands


def _chosen_subcommand(
    subcommands: Optional[_SubParsersAction], args: Namespace, attributes: dict[str, Any]
) -> Optional[ArgumentParser]:
    """The parser of the subcommand that ran, named in ``attributes``. None when this level has no subcommand."""
    if subcommands is None:
        return None
    chosen = getattr(args, subcommands.dest, None)
    if chosen not in subcommands.choices:
        return None
    attributes[f"cli__{subcommands.dest}"] = chosen
    return subcommands.choices[chosen]


def _is_soda_defined(action, value: Any) -> bool:
    if isinstance(value, bool):
        return True
    if action.type is int and isinstance(value, int):
        return True
    return action.choices is not None and isinstance(value, str) and value in action.choices
