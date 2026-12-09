from __future__ import annotations

import os
from typing import Optional

import pytest
from dotenv import load_dotenv
from helpers.data_source_test_helper import DataSourceTestHelper
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from soda_core.common.env_config_helper import EnvConfigHelper
from soda_core.common.logs import Logs
from soda_core.telemetry.soda_telemetry import SodaTelemetry

project_root_dir = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
load_dotenv(os.path.join(project_root_dir, ".env"), override=False)


# In global scope because it is used in pytest annotations, it would not work as a fixture.
test_datasource = os.getenv("TEST_DATASOURCE", "postgres")

in_memory_data_sources = [
    "duckdb",
]


def is_in_memory_data_source() -> bool:
    return test_datasource in in_memory_data_sources


def is_sampling_supported_data_source() -> bool:
    supported_sampling_data_sources = [
        "snowflake",
    ]
    return test_datasource in supported_sampling_data_sources


@pytest.fixture(scope="function")
def env_vars() -> dict:
    original_env_vars = dict(os.environ)
    yield os.environ
    os.environ.clear()
    os.environ.update(original_env_vars)


@pytest.fixture
def telemetry_spans(monkeypatch) -> InMemorySpanExporter:
    """Telemetry on, and the spans Soda records in this test, in memory. Read them with ``get_finished_spans()``."""
    monkeypatch.setenv("SODA_CORE_TELEMETRY_ENABLED", "true")
    # A developer's own v3 opt-out in ~/.soda/config.yml must not turn these tests off.
    monkeypatch.setattr(EnvConfigHelper, "v3_telemetry_opted_out", property(lambda self: False))
    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    SodaTelemetry().use_tracer_provider(provider)
    try:
        yield exporter
    finally:
        SodaTelemetry().use_tracer_provider(None)


@pytest.fixture(scope="function")
def data_source_test_helper(data_source_test_helper_session: DataSourceTestHelper) -> DataSourceTestHelper:
    yield data_source_test_helper_session
    data_source_test_helper_session.test_method_ended()


@pytest.fixture(scope="function")
def secondary_data_source_test_helper(
    secondary_data_source_test_helper_session: DataSourceTestHelper,
) -> DataSourceTestHelper:
    yield secondary_data_source_test_helper_session
    secondary_data_source_test_helper_session.test_method_ended()


@pytest.fixture(scope="function")
def logs() -> Logs:
    logs: Logs = Logs()
    try:
        yield logs
    finally:
        logs.close()


@pytest.fixture(scope="session")
def data_source_test_helper_session() -> DataSourceTestHelper:
    data_source_test_helper: DataSourceTestHelper = DataSourceTestHelper.create(
        test_datasource,
        name="primary_datasource",  # Do not use '-' in the name, it will cause issues with the dwh when creating tables: some data sources (e.g. Athena) do not support hyphens in table names.
    )
    data_source_test_helper.start_test_session()
    exception: Optional[Exception] = None
    try:
        yield data_source_test_helper
    except Exception as e:
        exception = e
    finally:
        data_source_test_helper.end_test_session(exception=exception)


@pytest.fixture(scope="session")
def secondary_data_source_test_helper_session() -> DataSourceTestHelper:
    data_source_test_helper: DataSourceTestHelper = DataSourceTestHelper.create(
        test_datasource, name="secondary_datasource"
    )
    data_source_test_helper.start_test_session()
    exception: Optional[Exception] = None
    try:
        yield data_source_test_helper
    except Exception as e:
        exception = e
    finally:
        data_source_test_helper.end_test_session(exception=exception)
