"""The data source fingerprints go to Soda Cloud on the results upload only, and not with telemetry off or in the
debug and test modes."""

from __future__ import annotations

import hashlib
import json

import duckdb
import pytest
from helpers.mock_soda_cloud import MockSodaCloud
from soda_core.common.data_source_impl import DataSourceImpl
from soda_core.common.yaml import ContractYamlSource, DataSourceYamlSource
from soda_core.contracts.contract_verification import ContractVerificationSession
from soda_core.telemetry.soda_telemetry import DATA_SOURCE_FINGERPRINTS_HEADER, SodaTelemetry, current_soda_span
from soda_core.telemetry.soda_tracer import soda_trace
from soda_duckdb.common.data_sources.duckdb_data_source_connection import DuckDBConnectionProperties

CONTRACT_YAML = """
dataset: test_ds/main/my_table
columns:
  - name: id
checks:
  - row_count:
"""


@pytest.fixture(autouse=True)
def modes_that_send(monkeypatch):
    """The debug and test modes leave the header off, so these tests run with both off."""
    monkeypatch.delenv("SODA_CORE_TELEMETRY_LOCAL_DEBUG_MODE", raising=False)
    monkeypatch.delenv("SODA_CORE_TELEMETRY_TEST_MODE", raising=False)


@pytest.fixture
def database_path(tmp_path, monkeypatch) -> str:
    path = str(tmp_path / "test.duckdb")
    connection = duckdb.connect(path)
    connection.execute("CREATE TABLE my_table (id VARCHAR)")
    connection.close()
    # duckdb declares no fields, so give it one to fingerprint.
    monkeypatch.setattr(DuckDBConnectionProperties, "fingerprint_fields", ("database",))
    return path


@soda_trace
def _verify(database_path: str, mock_cloud: MockSodaCloud):
    data_source_yaml = f"type: duckdb\nname: test_ds\nconnection:\n  database: {json.dumps(database_path)}\n"
    mock_cloud._upload_contract_yaml_file = lambda *args, **kwargs: "file-id"
    return ContractVerificationSession.execute(
        contract_yaml_sources=[ContractYamlSource.from_str(CONTRACT_YAML)],
        data_source_impls=[DataSourceImpl.from_yaml_source(DataSourceYamlSource.from_str(data_source_yaml))],
        soda_cloud_impl=mock_cloud,
        soda_cloud_publish_results=True,
    )


def _headers_by_type(mock_cloud: MockSodaCloud) -> dict[str, dict]:
    return {request.json["type"]: request.headers for request in mock_cloud.requests if isinstance(request.json, dict)}


def test_the_results_upload_of_a_verify_carries_the_fingerprint(database_path, telemetry_spans, monkeypatch):
    monkeypatch.delenv("SODA_SCAN_ID", raising=False)
    mock_cloud = MockSodaCloud()

    _verify(database_path, mock_cloud)

    expected = hashlib.sha256(json.dumps(["duckdb", database_path], sort_keys=True).encode()).hexdigest()
    assert _headers_by_type(mock_cloud)["sodaCoreInsertScanResults"][DATA_SOURCE_FINGERPRINTS_HEADER] == expected


def test_no_other_command_carries_the_fingerprint(telemetry_spans):
    mock_cloud = MockSodaCloud()

    @soda_trace
    def command():
        current_soda_span.get().set_attribute("soda.data_source_fingerprints", ["a" * 64])
        mock_cloud.mark_scan_as_failed(scan_id="scan-id")
        mock_cloud.insert_scan_data_batch({"type": "sodaCoreInsertScanResults"}, scan_reference="reference")
        mock_cloud.scan_end_async(scan_reference="reference")
        mock_cloud.insert_scan_results({"type": "sodaCoreInsertScanResults"})

    command()

    headers_by_type = _headers_by_type(mock_cloud)
    assert set(headers_by_type) == {
        "sodaCoreMarkScanFailed",
        "sodaCoreInsertScanDataBatch",
        "sodaCoreScanEndAsync",
        "sodaCoreInsertScanResults",
    }
    assert headers_by_type.pop("sodaCoreInsertScanResults")[DATA_SOURCE_FINGERPRINTS_HEADER] == "a" * 64
    assert not [name for name, headers in headers_by_type.items() if DATA_SOURCE_FINGERPRINTS_HEADER in headers]


def test_no_header_with_telemetry_off(database_path, telemetry_spans, monkeypatch):
    monkeypatch.delenv("SODA_SCAN_ID", raising=False)
    monkeypatch.setenv("SODA_CORE_TELEMETRY_ENABLED", "false")
    mock_cloud = MockSodaCloud()

    _verify(database_path, mock_cloud)

    headers = _headers_by_type(mock_cloud)["sodaCoreInsertScanResults"]
    assert DATA_SOURCE_FINGERPRINTS_HEADER not in headers


@pytest.mark.parametrize("mode", ["SODA_CORE_TELEMETRY_LOCAL_DEBUG_MODE", "SODA_CORE_TELEMETRY_TEST_MODE"])
def test_no_header_in_the_debug_and_test_modes(database_path, telemetry_spans, monkeypatch, mode):
    monkeypatch.delenv("SODA_SCAN_ID", raising=False)
    monkeypatch.setenv(mode, "true")
    mock_cloud = MockSodaCloud()

    _verify(database_path, mock_cloud)

    headers = _headers_by_type(mock_cloud)["sodaCoreInsertScanResults"]
    assert DATA_SOURCE_FINGERPRINTS_HEADER not in headers


def test_no_header_without_a_fingerprint(tmp_path, telemetry_spans, monkeypatch):
    monkeypatch.delenv("SODA_SCAN_ID", raising=False)
    path = str(tmp_path / "test.duckdb")
    connection = duckdb.connect(path)
    connection.execute("CREATE TABLE my_table (id VARCHAR)")
    connection.close()
    mock_cloud = MockSodaCloud()

    _verify(path, mock_cloud)

    headers = _headers_by_type(mock_cloud)["sodaCoreInsertScanResults"]
    assert DATA_SOURCE_FINGERPRINTS_HEADER not in headers


def test_the_header_is_deduplicated_lowercase_hex_and_at_most_32(telemetry_spans):
    fingerprints = [f"{i:064x}" for i in range(40)]
    # fingerprints[10] ends in "a", so its uppercase form differs and must be dropped.
    values = [fingerprints[0], fingerprints[0], "NOT-HEX", fingerprints[10].upper(), *fingerprints[1:]]

    @soda_trace
    def command():
        current_soda_span.get().set_attribute("soda.data_source_fingerprints", values)
        return SodaTelemetry().data_source_fingerprints_header()

    header = command()[DATA_SOURCE_FINGERPRINTS_HEADER]

    assert header == ",".join(fingerprints[:32])
