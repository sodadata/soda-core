from collections.abc import Sequence

import requests
from opentelemetry.exporter.otlp.proto.common.trace_encoder import encode_spans
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.sdk.trace.export import ConsoleSpanExporter, SpanExporter, SpanExportResult
from soda_core.common.logging_constants import soda_logger

logger = soda_logger


def get_soda_spans(spans: Sequence[ReadableSpan]) -> Sequence[ReadableSpan]:
    result = []
    for span in spans:
        if span.name.startswith("soda"):
            result.append(span)
        else:
            logger.debug(f"Open Telemetry: Skipping non-soda span '{span.name}'.")

    return result


class SodaConsoleSpanExporter(ConsoleSpanExporter):
    """Soda version of console exporter.

    Does not export any non-soda spans for security and privacy reasons."""

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        return super().export(get_soda_spans(spans))


class SodaOTLPSpanExporter(SpanExporter):
    """Sends Soda's spans to Soda over OTLP/HTTP, once each, and drops every other span.

    Reads no ``OTEL_EXPORTER_OTLP_*`` variable and no netrc file. Those configure the user's own collector, and OpenTelemetry's
    OTLPSpanExporter would send its headers, certificates and credential provider to Soda too. Follows no redirect: requests
    reads netrc again for the redirected request. A failed export logs one debug line: telemetry must never look like Soda
    failed.
    """

    def __init__(self, endpoint: str, timeout: float):
        self._endpoint = endpoint
        self._timeout = timeout
        self._session = requests.Session()
        # Any auth at all stops requests from reading ~/.netrc, whose default entry would otherwise go to Soda. Keeps
        # trust_env, so the user's proxy and CA bundle still apply.
        self._session.auth = lambda request: request

    def export(self, spans: Sequence[ReadableSpan]) -> SpanExportResult:
        soda_spans = get_soda_spans(spans)
        if not soda_spans:
            return SpanExportResult.SUCCESS
        # Any exception: requests raises OSError, not RequestException, for a missing REQUESTS_CA_BUNDLE file.
        try:
            response = self._session.post(
                self._endpoint,
                data=encode_spans(soda_spans).SerializeToString(),
                headers={"Content-Type": "application/x-protobuf"},
                timeout=self._timeout,
                allow_redirects=False,
            )
        except Exception as e:
            logger.debug(f"Could not send usage telemetry: {type(e).__name__}")
            return SpanExportResult.FAILURE
        # Not response.ok: it accepts a redirect, which went unfollowed.
        if not 200 <= response.status_code < 300:
            logger.debug(f"Could not send usage telemetry: HTTP {response.status_code}")
            return SpanExportResult.FAILURE
        return SpanExportResult.SUCCESS

    def shutdown(self) -> None:
        self._session.close()
