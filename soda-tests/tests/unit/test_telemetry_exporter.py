"""Soda's OTLP exporter sends Soda's spans to Soda's endpoint, reads none of the user's OTLP settings, and fails quietly."""

from __future__ import annotations

import logging
import socket
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor, SpanExportResult
from soda_core.telemetry.soda_exporter import SodaOTLPSpanExporter

CANARY: str = "CANARY"

# The settings OpenTelemetry's own OTLP exporter reads, plain and for traces only.
USER_OTLP_SETTINGS: dict[str, str] = {
    "OTEL_EXPORTER_OTLP_HEADERS": f"x-user-key={CANARY}",
    "OTEL_EXPORTER_OTLP_TRACES_HEADERS": f"x-user-traces-key={CANARY}",
    "OTEL_EXPORTER_OTLP_CERTIFICATE": f"/{CANARY}/ca.pem",
    "OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE": f"/{CANARY}/traces-ca.pem",
    "OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE": f"/{CANARY}/client.pem",
    "OTEL_EXPORTER_OTLP_TRACES_CLIENT_CERTIFICATE": f"/{CANARY}/traces-client.pem",
    "OTEL_EXPORTER_OTLP_CLIENT_KEY": f"/{CANARY}/client.key",
    "OTEL_EXPORTER_OTLP_TRACES_CLIENT_KEY": f"/{CANARY}/traces-client.key",
    "OTEL_EXPORTER_OTLP_COMPRESSION": "gzip",
    "OTEL_EXPORTER_OTLP_TRACES_COMPRESSION": "gzip",
    "OTEL_PYTHON_EXPORTER_OTLP_HTTP_TRACES_CREDENTIAL_PROVIDER": CANARY,
}


class _Collector:
    """A local HTTP server that records each request it gets and answers with ``status`` and ``headers``."""

    def __init__(self, status: int = 200, headers: dict[str, str] | None = None):
        self.requests: list[dict] = []
        collector = self

        class _Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                collector.requests.append({"path": self.path, "headers": dict(self.headers), "body": body})
                self.send_response(status)
                for name, value in (headers or {}).items():
                    self.send_header(name, value)
                self.end_headers()

            def log_message(self, *args):
                pass

        self._server = HTTPServer(("127.0.0.1", 0), _Handler)
        self.endpoint = f"http://127.0.0.1:{self._server.server_port}/v1/traces"
        threading.Thread(target=self._server.serve_forever, daemon=True).start()

    def close(self):
        self._server.shutdown()
        self._server.server_close()


@pytest.fixture
def collector():
    collector = _Collector()
    yield collector
    collector.close()


def _span(name: str) -> ReadableSpan:
    span = TracerProvider().get_tracer("test").start_span(name)
    span.end()
    return span


def test_soda_spans_reach_the_endpoint_without_the_users_otlp_settings(collector, monkeypatch):
    for name, value in USER_OTLP_SETTINGS.items():
        monkeypatch.setenv(name, value)
    exporter = SodaOTLPSpanExporter(endpoint=collector.endpoint, timeout=2)

    assert exporter.export([_span("soda_core.cli.cli.execute")]) == SpanExportResult.SUCCESS

    [request] = collector.requests
    assert request["path"] == "/v1/traces"
    assert CANARY not in str(request["headers"])
    assert "Content-Encoding" not in request["headers"]
    assert request["headers"]["Content-Type"] == "application/x-protobuf"
    sent = ExportTraceServiceRequest.FromString(request["body"])
    assert [span.name for span in sent.resource_spans[0].scope_spans[0].spans] == ["soda_core.cli.cli.execute"]
    # requests' own defaults: verify against its CA bundle, present no client certificate.
    assert exporter._session.verify is True and exporter._session.cert is None


def test_no_netrc_credentials_are_sent(collector, monkeypatch, tmp_path):
    netrc = tmp_path / "netrc"
    netrc.write_text(f"machine 127.0.0.1 login {CANARY} password {CANARY}\ndefault login {CANARY} password {CANARY}\n")
    netrc.chmod(0o600)
    monkeypatch.setenv("NETRC", str(netrc))
    exporter = SodaOTLPSpanExporter(endpoint=collector.endpoint, timeout=2)

    assert exporter.export([_span("soda_core.cli.cli.execute")]) == SpanExportResult.SUCCESS

    [request] = collector.requests
    assert "Authorization" not in request["headers"]


def test_a_redirect_is_not_followed_so_no_netrc_credentials_are_sent(collector, monkeypatch, tmp_path):
    # requests reads netrc again for a redirected request, whatever the session's auth.
    netrc = tmp_path / "netrc"
    netrc.write_text(f"default login {CANARY} password {CANARY}\n")
    netrc.chmod(0o600)
    monkeypatch.setenv("NETRC", str(netrc))
    redirecting = _Collector(status=307, headers={"Location": collector.endpoint})
    try:
        exporter = SodaOTLPSpanExporter(endpoint=redirecting.endpoint, timeout=2)
        assert exporter.export([_span("soda_core.cli.cli.execute")]) == SpanExportResult.FAILURE
    finally:
        redirecting.close()

    assert len(redirecting.requests) == 1
    assert "Authorization" not in redirecting.requests[0]["headers"]
    assert collector.requests == []


def test_spans_that_are_not_sodas_are_not_sent(collector):
    exporter = SodaOTLPSpanExporter(endpoint=collector.endpoint, timeout=2)

    assert exporter.export([_span("app_span")]) == SpanExportResult.SUCCESS
    assert collector.requests == []


def test_an_error_response_fails_the_export_quietly(caplog):
    collector = _Collector(status=500)
    try:
        exporter = SodaOTLPSpanExporter(endpoint=collector.endpoint, timeout=2)
        with caplog.at_level(logging.DEBUG):
            assert exporter.export([_span("soda_core.cli.cli.execute")]) == SpanExportResult.FAILURE
    finally:
        collector.close()

    assert [record for record in caplog.records if record.levelno >= logging.WARNING] == []


def test_an_unreachable_collector_fails_the_export_quietly_at_exit(caplog, capfd):
    with socket.socket() as unused:
        unused.bind(("127.0.0.1", 0))
        closed_port = unused.getsockname()[1]
    exporter = SodaOTLPSpanExporter(endpoint=f"http://127.0.0.1:{closed_port}/v1/traces", timeout=2)
    # As SodaTelemetry sets it up: spans go out in a batch, flushed when the provider shuts down at exit.
    provider = TracerProvider()
    provider.add_span_processor(BatchSpanProcessor(exporter))

    with caplog.at_level(logging.DEBUG):
        provider.get_tracer("test").start_span("soda_core.cli.cli.execute").end()
        provider.shutdown()

    assert [record for record in caplog.records if record.levelno >= logging.WARNING] == []
    assert "Could not send usage telemetry: ConnectionError" in caplog.text
    assert capfd.readouterr().err == ""


def test_a_missing_ca_bundle_fails_the_export_quietly(monkeypatch, caplog):
    # requests raises OSError for this, not one of its own exceptions.
    monkeypatch.setenv("REQUESTS_CA_BUNDLE", "/no-such-folder/ca.pem")
    exporter = SodaOTLPSpanExporter(endpoint="https://127.0.0.1:9/v1/traces", timeout=2)

    with caplog.at_level(logging.DEBUG):
        assert exporter.export([_span("soda_core.cli.cli.execute")]) == SpanExportResult.FAILURE

    assert [record for record in caplog.records if record.levelno >= logging.WARNING] == []
    assert "Could not send usage telemetry: OSError" in caplog.text
