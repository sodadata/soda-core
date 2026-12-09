"""What Soda's usage telemetry says about the install and where it runs: the resource attributes."""

from __future__ import annotations

import sys
import uuid
from pathlib import Path
from types import SimpleNamespace

import pytest
from soda_core.common import env_config_helper
from soda_core.telemetry import soda_resource
from soda_core.telemetry.soda_resource import environment, install_id
from soda_core.telemetry.soda_telemetry import SodaTelemetry
from soda_core.telemetry.soda_tracer import soda_trace

ENVIRONMENT_VARIABLES = (
    "SODA_INSTRUCTION_ID",
    "DATABRICKS_RUNTIME_VERSION",
    "CI",
    "TF_BUILD",
    "JENKINS_URL",
    "CODEBUILD_BUILD_ID",
    "TEAMCITY_VERSION",
    "AIRFLOW_CTX_DAG_ID",
    "KUBERNETES_SERVICE_HOST",
)


@pytest.fixture
def config_paths(tmp_path: Path, monkeypatch) -> list[Path]:
    """v3's three config paths, all under tmp_path: home, cwd and the /tmp fallback."""
    home, cwd, fallback = tmp_path / "home", tmp_path / "cwd", tmp_path / "tmp"
    for folder in (home, cwd, fallback):
        folder.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.chdir(cwd)
    monkeypatch.setattr(
        env_config_helper,
        "SODA_CONFIG_PATHS",
        ("~/.soda/config.yml", ".soda/config.yml", str(fallback / ".soda" / "config.yml")),
    )
    return [home / ".soda" / "config.yml", cwd / ".soda" / "config.yml", fallback / ".soda" / "config.yml"]


@pytest.fixture
def clean_environment(monkeypatch):
    for name in ENVIRONMENT_VARIABLES:
        monkeypatch.delenv(name, raising=False)
    monkeypatch.delitem(sys.modules, "ipykernel", raising=False)


@pytest.fixture
def resource(config_paths, clean_environment, monkeypatch) -> dict:
    """The resource of Soda's own provider, built from scratch in test mode, so nothing is sent."""
    monkeypatch.setenv("SODA_CORE_TELEMETRY_TEST_MODE", "true")
    SodaTelemetry().use_tracer_provider(None)
    try:
        span = SodaTelemetry().tracer.start_span("soda_core.cli.cli.execute")
        span.end()
        yield dict(span.resource.attributes)
    finally:
        SodaTelemetry().use_tracer_provider(None)


def _is_uuid(value: str) -> bool:
    return str(uuid.UUID(value)) == value


def test_the_resource_has_the_install_attributes(resource, config_paths):
    assert _is_uuid(resource["soda.install_id"])
    assert resource["soda.install_id"] in config_paths[0].read_text()
    assert resource["soda.environment"] == "other"
    assert isinstance(resource["soda.container"], bool)
    assert isinstance(resource["soda.interactive"], bool)
    packages = resource["soda.packages"]
    assert list(packages) == sorted(packages)
    assert any(package.startswith("soda-core==") for package in packages)
    assert all(package.split("==")[0] == "soda" or package.startswith("soda-") for package in packages)


@pytest.mark.parametrize(
    "variables, modules, expected",
    [
        ({}, (), "other"),
        ({"SODA_INSTRUCTION_ID": "x", "CI": "true", "DATABRICKS_RUNTIME_VERSION": "x"}, (), "soda-agent"),
        ({"DATABRICKS_RUNTIME_VERSION": "15.4", "CI": "true"}, (), "databricks"),
        ({"CI": "true", "AIRFLOW_CTX_DAG_ID": "x"}, (), "ci"),
        ({"CI": "1"}, (), "ci"),
        ({"CI": "false"}, (), "other"),
        ({"CI": "0"}, (), "other"),
        ({"TF_BUILD": "True"}, (), "ci"),
        ({"JENKINS_URL": "x"}, (), "ci"),
        ({"CODEBUILD_BUILD_ID": "x"}, (), "ci"),
        ({"TEAMCITY_VERSION": "x"}, (), "ci"),
        ({"AIRFLOW_CTX_DAG_ID": "x"}, ("ipykernel",), "airflow"),
        ({}, ("ipykernel",), "notebook"),
    ],
)
def test_environment_first_match_wins(clean_environment, monkeypatch, variables, modules, expected):
    for name, value in variables.items():
        monkeypatch.setenv(name, value)
    for module in modules:
        monkeypatch.setitem(sys.modules, module, object())
    assert environment() == expected


def test_no_variable_value_leaves_the_machine(config_paths, clean_environment, monkeypatch):
    for name in ENVIRONMENT_VARIABLES:
        monkeypatch.setenv(name, f"CANARY_{name}")
    assert "CANARY" not in repr(soda_resource.resource_attributes())


def test_a_kubernetes_pod_is_a_container(clean_environment, monkeypatch):
    monkeypatch.setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")
    assert soda_resource.in_container() is True


def test_interactive_needs_both_stdin_and_stdout_on_a_terminal(monkeypatch):
    class Stream:
        def __init__(self, tty: bool):
            self.tty = tty

        def isatty(self) -> bool:
            return self.tty

    monkeypatch.setattr(sys, "stdin", Stream(True))
    monkeypatch.setattr(sys, "stdout", Stream(True))
    assert soda_resource.interactive() is True
    monkeypatch.setattr(sys, "stdout", Stream(False))
    assert soda_resource.interactive() is False
    monkeypatch.setattr(sys, "stdin", None)
    assert soda_resource.interactive() is False


def test_install_id_is_kept_across_runs(config_paths):
    first = install_id()

    assert _is_uuid(first)
    assert install_id() == first


def test_install_id_reads_v3s_id_and_keeps_every_other_key(config_paths):
    config_paths[0].parent.mkdir()
    original = "# written by v3\nsend_anonymous_usage_stats: false\nuser_cookie_id: v3-id\nother: [1, 2]\n"
    config_paths[0].write_text(original)

    assert install_id() == "v3-id"
    assert config_paths[0].read_text() == original


def test_install_id_added_to_an_existing_file_keeps_every_other_key(config_paths):
    config_paths[1].parent.mkdir()
    config_paths[1].write_text("# mine\nsend_anonymous_usage_stats: false\nother: [1, 2]\n")

    new_id = install_id()

    assert config_paths[1].read_text() == (
        f"# mine\nsend_anonymous_usage_stats: false\nother: [1, 2]\nuser_cookie_id: {new_id}\n"
    )
    assert not config_paths[0].exists()


def test_a_failed_write_leaves_the_users_file_whole(config_paths, monkeypatch):
    original = "# mine\nsend_anonymous_usage_stats: false\n"
    config_paths[0].parent.mkdir()
    config_paths[0].write_text(original)

    def fail(*args):
        raise OSError("No space left on device")

    monkeypatch.setattr(soda_resource.os, "replace", fail)

    assert _is_uuid(install_id())
    assert config_paths[0].read_text() == original
    assert [path.name for path in config_paths[0].parent.iterdir()] == ["config.yml"]


def test_a_file_another_process_created_first_gives_its_id(config_paths, monkeypatch):
    config_paths[0].parent.mkdir()
    config_paths[0].write_text("user_cookie_id: the-other-process\n")
    # As if the other process created the file after this one looked for it.
    monkeypatch.setattr(soda_resource.os.path, "exists", lambda path: False)

    assert install_id() == "the-other-process"


def test_a_new_config_file_appears_with_its_id_already_in_it(config_paths, monkeypatch):
    # Another first run that finds the file must never read it empty.
    seen_when_published = []
    link = soda_resource.os.link

    def link_and_record(source, target):
        seen_when_published.append(Path(source).read_text())
        link(source, target)

    monkeypatch.setattr(soda_resource.os, "link", link_and_record)

    new_id = install_id()

    assert seen_when_published == [f"user_cookie_id: {new_id}\n"]
    assert config_paths[0].read_text() == f"user_cookie_id: {new_id}\n"
    assert [p.name for p in config_paths[0].parent.iterdir()] == ["config.yml"]


def test_a_file_system_without_hard_links_still_gets_the_id(config_paths, monkeypatch):
    def no_links(source, target):
        raise PermissionError("hard links not supported")

    monkeypatch.setattr(soda_resource.os, "link", no_links)

    new_id = install_id()

    assert config_paths[0].read_text() == f"user_cookie_id: {new_id}\n"
    assert install_id() == new_id
    assert [p.name for p in config_paths[0].parent.iterdir()] == ["config.yml"]


def test_a_broken_distribution_hides_only_itself_from_the_packages(monkeypatch):
    class Broken:
        @property
        def metadata(self):
            raise KeyError("Name")

    good = SimpleNamespace(metadata={"Name": "Soda_Postgres"}, version="4.0.0")
    monkeypatch.setattr(soda_resource, "distributions", lambda: [Broken(), good])

    assert soda_resource.soda_packages() == ["soda-postgres==4.0.0"]


def test_install_id_with_unwritable_home_and_cwd_goes_to_the_fallback(config_paths):
    # A file where the folder should be fails the same way for root, which ignores permissions.
    config_paths[0].parent.parent.rmdir()
    config_paths[0].parent.parent.write_text("")
    config_paths[1].parent.write_text("")

    new_id = install_id()

    assert _is_uuid(new_id)
    assert new_id in config_paths[2].read_text()


def test_install_id_with_nothing_writable_is_random_and_raises_nothing(config_paths):
    for path in config_paths[:2]:
        path.parent.write_text("")
    config_paths[2].parent.parent.rmdir()
    config_paths[2].parent.parent.write_text("")

    first, second = install_id(), install_id()

    assert _is_uuid(first)
    assert _is_uuid(second)
    assert first != second


def test_install_id_from_an_unreadable_file_is_random_and_leaves_it_alone(config_paths):
    config_paths[0].parent.mkdir()
    config_paths[0].write_text("user_cookie_id: [unclosed\n")

    new_id = install_id()

    assert _is_uuid(new_id)
    assert config_paths[0].read_text() == "user_cookie_id: [unclosed\n"


def test_unwritable_home_and_cwd_still_send_an_id(config_paths, clean_environment, monkeypatch):
    for path in config_paths[:2]:
        path.parent.write_text("")
    config_paths[2].parent.parent.rmdir()
    config_paths[2].parent.parent.write_text("")
    monkeypatch.setenv("SODA_CORE_TELEMETRY_TEST_MODE", "true")
    SodaTelemetry().use_tracer_provider(None)
    try:
        span = SodaTelemetry().tracer.start_span("soda_core.cli.cli.execute")
        span.end()
    finally:
        SodaTelemetry().use_tracer_provider(None)

    assert _is_uuid(span.resource.attributes["soda.install_id"])


def test_nothing_is_written_with_telemetry_off(config_paths, monkeypatch):
    @soda_trace
    def command():
        return "ran"

    monkeypatch.setenv("SODA_CORE_TELEMETRY_TEST_MODE", "true")
    SodaTelemetry().use_tracer_provider(None)
    try:
        monkeypatch.setenv("SODA_CORE_TELEMETRY_ENABLED", "false")
        assert command() == "ran"
        assert not [path for path in config_paths if path.parent.exists()]

        # The same call with telemetry on writes the id, so the check above can fail.
        monkeypatch.setenv("SODA_CORE_TELEMETRY_ENABLED", "true")
        command()
        assert config_paths[0].exists()
    finally:
        SodaTelemetry().use_tracer_provider(None)


def test_v3s_opt_out_stops_telemetry(config_paths, monkeypatch):
    monkeypatch.setenv("SODA_CORE_TELEMETRY_ENABLED", "true")
    config_paths[0].parent.mkdir()
    config_paths[0].write_text("send_anonymous_usage_stats: false\nuser_cookie_id: v3-id\n")
    assert SodaTelemetry().enabled is False

    config_paths[0].write_text("send_anonymous_usage_stats: true\nuser_cookie_id: v3-id\n")
    assert SodaTelemetry().enabled is True


def test_v3s_opt_out_is_read_from_the_first_file_that_exists(config_paths, monkeypatch):
    monkeypatch.setenv("SODA_CORE_TELEMETRY_ENABLED", "true")
    for path in config_paths[:2]:
        path.parent.mkdir()
    config_paths[0].write_text("user_cookie_id: v3-id\n")
    config_paths[1].write_text("send_anonymous_usage_stats: false\n")
    assert SodaTelemetry().enabled is True

    config_paths[0].unlink()
    assert SodaTelemetry().enabled is False


def test_an_unreadable_config_file_leaves_telemetry_on(config_paths, monkeypatch):
    monkeypatch.setenv("SODA_CORE_TELEMETRY_ENABLED", "true")
    config_paths[0].parent.mkdir()
    config_paths[0].write_text("send_anonymous_usage_stats: [unclosed\n")
    assert SodaTelemetry().enabled is True
