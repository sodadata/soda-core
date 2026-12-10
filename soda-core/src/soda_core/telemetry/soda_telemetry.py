import platform
import threading
import types
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any, Optional, Union

from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.sdk.trace.sampling import ALWAYS_ON
from opentelemetry.semconv.resource import ResourceAttributes
from opentelemetry.trace import Span, Tracer
from soda_core.__version__ import SODA_CORE_VERSION
from soda_core.common.data_source_impl import DataSourceImpl
from soda_core.common.env_config_helper import EnvConfigHelper
from soda_core.common.logging_constants import soda_logger
from soda_core.contracts.contract_verification import ContractVerificationSessionResult
from soda_core.contracts.impl.scope import count_scopes_and_checks
from soda_core.telemetry.soda_exporter import SodaConsoleSpanExporter, SodaOTLPSpanExporter

if TYPE_CHECKING:
    from soda_core.contracts.impl.contract_yaml import ContractYaml

# The Soda span of the command or API call in progress, set by soda_trace. Attributes go only there, never to a span
# of the caller's own.
current_soda_span: ContextVar[Optional[Span]] = ContextVar("current_soda_span", default=None)


class SodaTelemetry:
    """Soda Open Telemetry tracing.

    Minimal, anonymous usage telemetry for Soda Core.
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
        """Read on every call, so the opt-out applies whenever it is set."""
        return EnvConfigHelper().soda_core_telemetry_enabled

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

    def set_attribute(self, key: str, value: Union[str, bool, int]) -> None:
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
    def get_datasource_hash(data_source: DataSourceImpl):
        return data_source.generate_safe_hash()

    def ingest_cli_arguments(self, args: dict[str, Any]) -> None:
        for key, value in args.items():
            self.set_attribute(f"cli__{key}", self.__serialize_arg_value(value))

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

    def __serialize_arg_value(self, value):
        if isinstance(value, types.FunctionType):
            return f"{value.__module__}.{value.__qualname__}"
        elif callable(value):
            return f"{type(value).__name__}::{getattr(value, '__name__', repr(value))}"
        elif value is None:
            return ""
        else:
            return value
