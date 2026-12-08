"""Telemetry and a user's own OpenTelemetry setup.

OpenTelemetry allows one process-wide tracer provider, so the cases that set one run in a child process.
"""

from __future__ import annotations

import inspect
import json
import os
import subprocess
import sys
import threading

import pytest
import soda_core
from soda_core.telemetry.soda_telemetry import SodaTelemetry

OUTPUT_PREFIX: str = "TELEMETRY_TEST_OUTPUT "

CHILD_SCRIPT: str = """
import json, sys
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

user_spans = InMemorySpanExporter()
user_provider = TracerProvider()
user_provider.add_span_processor(SimpleSpanProcessor(user_spans))
if sys.argv[1] == "user_first":
    trace.set_tracer_provider(user_provider)

import soda_core
from soda_core.telemetry.soda_tracer import soda_trace

if sys.argv[1] == "soda_first":
    trace.set_tracer_provider(user_provider)

@soda_trace
def soda_command():
    with trace.get_tracer("app").start_as_current_span("inside_soda_command"):
        pass

with trace.get_tracer("app").start_as_current_span("app_span"):
    soda_command()

print("%s" + json.dumps({
    "soda_core_file": soda_core.__file__,
    "user_provider_is_global": trace.get_tracer_provider() is user_provider,
    "user_spans": {span.name: span.parent.span_id if span.parent else None for span in user_spans.get_finished_spans()},
    "app_span_id": {span.name: span.context.span_id for span in user_spans.get_finished_spans()}["app_span"],
}))
"""


@pytest.mark.parametrize("order", ["user_first", "soda_first"])
def test_a_users_own_tracing_keeps_its_spans_and_gets_none_of_sodas(order, tmp_path):
    environment: dict[str, str] = dict(os.environ)
    # The install id goes to ~/.soda/config.yml, so not the real one.
    environment["HOME"] = str(tmp_path)
    environment["SODA_CORE_TELEMETRY_ENABLED"] = "true"
    environment["SODA_CORE_TELEMETRY_TEST_MODE"] = "true"
    environment["PYTHONPATH"] = os.pathsep.join(path for path in sys.path if path)
    completed = subprocess.run(
        [sys.executable, "-c", CHILD_SCRIPT % OUTPUT_PREFIX, order],
        env=environment,
        capture_output=True,
        text=True,
        timeout=300,
        cwd=tmp_path,
    )
    assert completed.returncode == 0, completed.stderr
    assert "Overriding of current TracerProvider is not allowed" not in completed.stderr
    [line] = [line for line in completed.stdout.splitlines() if line.startswith(OUTPUT_PREFIX)]
    output = json.loads(line[len(OUTPUT_PREFIX) :])
    assert output["soda_core_file"] == inspect.getfile(soda_core)

    assert output["user_provider_is_global"] is True
    # The user's span inside a Soda command is still theirs, with their own span as its parent. The Soda span is not.
    assert output["user_spans"] == {"app_span": None, "inside_soda_command": output["app_span_id"]}


@pytest.fixture
def own_provider(monkeypatch, tmp_path):
    """Soda's own provider, built from scratch in test mode, so it records spans and sends them nowhere."""
    monkeypatch.setenv("SODA_CORE_TELEMETRY_TEST_MODE", "true")
    monkeypatch.setenv("HOME", str(tmp_path))
    SodaTelemetry().use_tracer_provider(None)
    yield SodaTelemetry()
    SodaTelemetry().use_tracer_provider(None)


def test_the_users_resource_and_sampler_settings_do_not_reach_sodas_spans(own_provider, monkeypatch):
    monkeypatch.setenv("OTEL_RESOURCE_ATTRIBUTES", "user.key=CANARY")
    monkeypatch.setenv("OTEL_SERVICE_NAME", "CANARY")
    # The process detector would add the full command line.
    monkeypatch.setenv("OTEL_EXPERIMENTAL_RESOURCE_DETECTORS", "process")
    monkeypatch.setenv("OTEL_TRACES_SAMPLER", "always_off")

    span = own_provider.tracer.start_span("soda_core.cli.cli.execute")
    recording = span.is_recording()
    span.end()

    assert recording
    resource = dict(span.resource.attributes)
    assert "CANARY" not in json.dumps(resource, default=str)
    assert not [key for key in resource if key.startswith("process.")]
    assert resource["service.name"] == "soda"


def test_parallel_first_calls_build_one_provider(own_provider):
    tracers = []
    start = threading.Barrier(8)

    def first_call():
        start.wait()
        tracers.append(own_provider.tracer)

    threads = [threading.Thread(target=first_call) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert len({id(tracer) for tracer in tracers}) == 1
