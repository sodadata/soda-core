"""Python API calls open their own span, one per call, and the span names no dataset, data source or file."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import duckdb
import pytest
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from soda_core.contracts.api import verify_contract_locally

API_SPAN_NAME: str = "soda_core.contracts.api.verify_api.verify_contract_locally"


@pytest.fixture
def paths(tmp_path: Path) -> dict[str, str]:
    database_path = tmp_path / "telemetry.duckdb"
    connection = duckdb.connect(str(database_path))
    connection.execute("CREATE TABLE main.secret_orders (id INTEGER)")
    connection.execute("INSERT INTO main.secret_orders VALUES (1), (2)")
    connection.close()
    (tmp_path / "contract.yml").write_text(
        "dataset: secret_ds/telemetry/main/secret_orders\ncolumns:\n  - name: id\nchecks:\n  - row_count:\n"
    )
    (tmp_path / "data_source.yml").write_text(
        f"type: duckdb\nname: secret_ds\nconnection:\n  database: {json.dumps(str(database_path))}\n"
    )
    return {
        "contract": str(tmp_path / "contract.yml"),
        "data_source": str(tmp_path / "data_source.yml"),
        "missing_data_source": str(tmp_path / "secret_folder" / "data_source.yml"),
    }


def _verify(paths: dict[str, str], data_source: str = "data_source"):
    return verify_contract_locally(data_source_file_path=paths[data_source], contract_file_path=paths["contract"])


def test_each_call_opens_its_own_root_span(telemetry_spans, paths):
    _verify(paths)
    _verify(paths)

    first, second = telemetry_spans.get_finished_spans()
    assert [first.name, second.name] == [API_SPAN_NAME, API_SPAN_NAME]
    # A call does not become the child of the call before it.
    assert first.parent is None and second.parent is None
    assert first.context.trace_id != second.context.trace_id


def test_the_span_carries_the_result_counts(telemetry_spans, paths):
    _verify(paths)

    [span] = telemetry_spans.get_finished_spans()
    assert span.attributes["result__checks_count"] == 1
    assert span.attributes["result__data_source_type"] == "duckdb"
    assert span.attributes["api__execution_dataset_used"] is False


def test_a_failed_call_records_the_error_type_and_nothing_else(telemetry_spans, paths):
    with pytest.raises(Exception) as raised:
        _verify(paths, data_source="missing_data_source")

    [span] = telemetry_spans.get_finished_spans()
    assert type(raised.value).__name__ == "YamlParserException"
    assert span.status.status_code.name == "ERROR"
    assert span.status.description == "YamlParserException"
    assert span.events == ()


def test_a_span_the_caller_has_open_is_neither_parent_nor_written_to(telemetry_spans, paths):
    caller_spans = InMemorySpanExporter()
    caller_provider = TracerProvider()
    caller_provider.add_span_processor(SimpleSpanProcessor(caller_spans))

    with caller_provider.get_tracer("caller").start_as_current_span("caller_span"):
        _verify(paths)

    [soda_span] = telemetry_spans.get_finished_spans()
    [caller_span] = caller_spans.get_finished_spans()
    assert soda_span.parent is None
    assert soda_span.context.trace_id != caller_span.context.trace_id
    assert dict(caller_span.attributes) == {}


def test_the_cli_keeps_one_span_with_the_results(telemetry_spans, paths, monkeypatch):
    from soda_core.cli.cli import execute

    # execute() would otherwise reset logging for every test that runs after this one.
    monkeypatch.setattr("soda_core.cli.cli._configure_logging", lambda verbose: None)
    monkeypatch.setattr(
        sys, "argv", ["soda", "contract", "verify", "-c", paths["contract"], "-ds", paths["data_source"]]
    )
    with pytest.raises(SystemExit):
        execute()

    # verify_contract is traced too, but it adds to the CLI's span.
    [span] = telemetry_spans.get_finished_spans()
    assert span.name == "soda_core.cli.cli.execute"
    assert span.attributes["result__checks_count"] == 1
    assert span.attributes["result__data_source_type"] == "duckdb"


def test_api_spans_name_no_dataset_data_source_or_file(telemetry_spans, paths, tmp_path):
    _verify(paths)
    with pytest.raises(Exception):
        _verify(paths, data_source="missing_data_source")

    sent: str = "".join(span.to_json() for span in telemetry_spans.get_finished_spans())
    for name in ("secret_ds", "secret_orders", "secret_folder", str(tmp_path)):
        assert name not in sent


def test_opting_out_after_import_stops_the_next_span(telemetry_spans, paths, monkeypatch):
    monkeypatch.setenv("SODA_CORE_TELEMETRY_ENABLED", "false")

    _verify(paths)

    assert telemetry_spans.get_finished_spans() == ()
