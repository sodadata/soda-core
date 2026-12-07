"""Telemetry and a user's own OpenTelemetry setup, whichever comes first.

OpenTelemetry allows one process-wide tracer provider, so each case runs in a child process.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys

import pytest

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
    "user_provider_is_global": trace.get_tracer_provider() is user_provider,
    "user_spans": {span.name: span.parent.span_id if span.parent else None for span in user_spans.get_finished_spans()},
    "app_span_id": {span.name: span.context.span_id for span in user_spans.get_finished_spans()}["app_span"],
}))
"""


@pytest.mark.parametrize("order", ["user_first", "soda_first"])
def test_a_users_own_tracing_keeps_its_spans_and_gets_none_of_sodas(order):
    environment: dict[str, str] = dict(os.environ)
    environment["SODA_CORE_TELEMETRY_ENABLED"] = "true"
    environment["SODA_CORE_TELEMETRY_TEST_MODE"] = "true"
    environment["PYTHONPATH"] = os.pathsep.join(path for path in sys.path if path)
    completed = subprocess.run(
        [sys.executable, "-c", CHILD_SCRIPT % OUTPUT_PREFIX, order],
        env=environment,
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert completed.returncode == 0, completed.stderr
    assert "Overriding of current TracerProvider is not allowed" not in completed.stderr
    [line] = [line for line in completed.stdout.splitlines() if line.startswith(OUTPUT_PREFIX)]
    output = json.loads(line[len(OUTPUT_PREFIX) :])

    assert output["user_provider_is_global"] is True
    # The user's span inside a Soda command is still theirs, with their own span as its parent. The Soda span is not.
    assert output["user_spans"] == {"app_span": None, "inside_soda_command": output["app_span_id"]}
