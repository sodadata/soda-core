"""soda.packages_used: the distributions whose plugins registered something the span ran."""

from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest
from soda_core import plugins
from soda_core.check_collections.base import CheckCollectionImpl
from soda_core.contracts.api import verify_contract_locally
from soda_core.contracts.impl.contract_verification_impl import (
    CheckImpl,
    ContractVerificationHandler,
    ContractVerificationHandlerRegistry,
    post_processing_handlers_for_current_scan,
)
from soda_core.telemetry import plugin_distributions
from soda_core.telemetry.soda_tracer import soda_trace


class FakeCheckParser:
    def get_check_type_names(self) -> list[str]:
        return ["fake_check"]

    def parse_check(self, contract_impl, column_impl, check_yaml):
        return SimpleNamespace(
            skip=True, in_inactive_scope=False, threshold=None, unsupported_reason=lambda data_source_impl: None
        )


class FakeHandler(ContractVerificationHandler):
    def handle(self, *args, **kwargs) -> None:
        pass

    def provides_post_processing_stages(self) -> list:
        return []


class FakePlugin:
    @classmethod
    def setup_cli(cls, root_parser) -> None:
        pass

    @classmethod
    def load(cls) -> None:
        CheckImpl.register(FakeCheckParser())
        ContractVerificationHandlerRegistry.register(FakeHandler())
        # A check collection kind registers when its class is created.
        type("FakeCollection", (CheckCollectionImpl,), {"kind": "fake_kind"})


class FakeEntryPoints:
    """What ``importlib.metadata.entry_points()`` returns, holding one plugin of a made-up distribution."""

    def __init__(self, entry_points: dict[str, list]):
        self.entry_points = entry_points
        self.groups = list(entry_points)

    def select(self, group: str) -> list:
        return self.entry_points[group]


def _load_fake_plugin(monkeypatch, distribution: str) -> None:
    """Loads FakePlugin through load_plugins as ``distribution``, and undoes its registrations after the test."""
    monkeypatch.setattr(CheckImpl, "check_parsers", dict(CheckImpl.check_parsers))
    monkeypatch.setattr(CheckCollectionImpl, "_REGISTRY", dict(CheckCollectionImpl._REGISTRY))
    monkeypatch.setattr(
        ContractVerificationHandlerRegistry,
        "contract_verification_handlers",
        list(ContractVerificationHandlerRegistry.contract_verification_handlers),
    )
    monkeypatch.setattr(
        plugin_distributions, "_distribution_by_registration", dict(plugin_distributions._distribution_by_registration)
    )
    entry_point = SimpleNamespace(name="fake", dist=SimpleNamespace(name=distribution), load=lambda: FakePlugin)
    monkeypatch.setattr(
        plugins,
        "entry_points",
        lambda: FakeEntryPoints(
            {"soda.plugins.data_source.fakedb": [entry_point], "soda.plugins.check_types.fake": [entry_point]}
        ),
    )
    plugins.load_plugins()


@pytest.fixture
def fake_plugin(monkeypatch):
    _load_fake_plugin(monkeypatch, "Soda_Fake.Pkg")


def _packages_used(span) -> list[str]:
    return list(span.attributes.get("soda.packages_used", ()))


def test_load_plugins_tags_what_a_plugin_registers_with_its_distribution(fake_plugin):
    by_registration = plugin_distributions._distribution_by_registration
    assert by_registration[("data_source", "fakedb")] == "soda-fake-pkg"
    assert by_registration[("check_type", "fake_check")] == "soda-fake-pkg"
    assert by_registration[("kind", "fake_kind")] == "soda-fake-pkg"


def test_a_check_type_that_ran_names_its_distribution(fake_plugin, telemetry_spans):
    @soda_trace
    def command():
        CheckImpl.parse_check(
            contract_impl=SimpleNamespace(data_source_impl=None), check_yaml=SimpleNamespace(type_name="fake_check")
        )

    command()

    [span] = telemetry_spans.get_finished_spans()
    assert _packages_used(span) == ["soda-fake-pkg"]


def test_a_verification_handler_is_never_named(fake_plugin, telemetry_spans):
    # Every handler runs on every verify, whether it does anything or not, so running says nothing about use.
    @soda_trace
    def command():
        post_processing_handlers_for_current_scan()

    command()

    [span] = telemetry_spans.get_finished_spans()
    assert _packages_used(span) == []


def test_a_plugin_from_a_package_not_named_soda_is_never_named(monkeypatch, telemetry_spans):
    _load_fake_plugin(monkeypatch, "acme-inhouse-checks")

    @soda_trace
    def command():
        CheckImpl.parse_check(
            contract_impl=SimpleNamespace(data_source_impl=None), check_yaml=SimpleNamespace(type_name="fake_check")
        )
        CheckCollectionImpl.for_kind("fake_kind")

    command()

    [span] = telemetry_spans.get_finished_spans()
    assert _packages_used(span) == []
    assert "acme-inhouse-checks" not in plugin_distributions._distribution_by_registration.values()


def test_a_check_collection_kind_that_ran_names_its_distribution(fake_plugin, telemetry_spans):
    @soda_trace
    def command():
        CheckCollectionImpl.for_kind("fake_kind")

    command()

    [span] = telemetry_spans.get_finished_spans()
    assert _packages_used(span) == ["soda-fake-pkg"]


def test_registered_but_not_run_is_not_used(fake_plugin, telemetry_spans):
    @soda_trace
    def command():
        pass

    command()

    [span] = telemetry_spans.get_finished_spans()
    assert _packages_used(span) == []


def test_a_registration_outside_load_plugins_is_never_named(fake_plugin, telemetry_spans, monkeypatch):
    class UntaggedParser(FakeCheckParser):
        def get_check_type_names(self) -> list[str]:
            return ["untagged_check"]

    CheckImpl.register(UntaggedParser())

    @soda_trace
    def command():
        CheckImpl.parse_check(
            contract_impl=SimpleNamespace(data_source_impl=None), check_yaml=SimpleNamespace(type_name="untagged_check")
        )

    command()

    [span] = telemetry_spans.get_finished_spans()
    assert _packages_used(span) == []


def test_a_verify_names_the_data_source_and_check_type_packages(telemetry_spans, tmp_path: Path):
    database_path = tmp_path / "telemetry.duckdb"
    connection = duckdb.connect(str(database_path))
    connection.execute("CREATE TABLE main.orders (id INTEGER)")
    connection.close()
    (tmp_path / "contract.yml").write_text(
        "dataset: my_ds/telemetry/main/orders\ncolumns:\n  - name: id\nchecks:\n  - row_count:\n"
    )
    (tmp_path / "data_source.yml").write_text(
        f"type: duckdb\nname: my_ds\nconnection:\n  database: {json.dumps(str(database_path))}\n"
    )

    verify_contract_locally(
        data_source_file_path=str(tmp_path / "data_source.yml"), contract_file_path=str(tmp_path / "contract.yml")
    )

    [span] = telemetry_spans.get_finished_spans()
    assert _packages_used(span) == ["soda-core", "soda-duckdb"]
