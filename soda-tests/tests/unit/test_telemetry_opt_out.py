"""The telemetry variables read any value without failing, and an unrecognised one sends nothing to Soda."""

from __future__ import annotations

import logging
import os
import subprocess
import sys

import pytest
from soda_core.common import env_config_helper
from soda_core.common.env_config_helper import EnvConfigHelper

SWITCHES: dict[str, str] = {
    "SODA_CORE_TELEMETRY_ENABLED": "soda_core_telemetry_enabled",
    "SODA_CORE_TELEMETRY_LOCAL_DEBUG_MODE": "soda_core_telemetry_local_debug_mode",
    "SODA_CORE_TELEMETRY_TEST_MODE": "soda_core_telemetry_test_mode",
}
# Off for the opt-out, on for the modes that keep spans in the process.
UNRECOGNISED_READS_AS: dict[str, bool] = {
    "SODA_CORE_TELEMETRY_ENABLED": False,
    "SODA_CORE_TELEMETRY_LOCAL_DEBUG_MODE": True,
    "SODA_CORE_TELEMETRY_TEST_MODE": True,
}


@pytest.fixture(autouse=True)
def nothing_reported_yet(monkeypatch):
    monkeypatch.setattr(env_config_helper, "_reported_telemetry_variables", set())


@pytest.mark.parametrize("name", SWITCHES)
@pytest.mark.parametrize("value", ["disabled", "nope", ""])
def test_an_unrecognised_value_sends_nothing_with_one_warning(name, value, monkeypatch, caplog):
    monkeypatch.setenv(name, value)
    expected = UNRECOGNISED_READS_AS[name]

    with caplog.at_level(logging.WARNING):
        reads = [getattr(EnvConfigHelper(), SWITCHES[name]) for _ in range(3)]

    assert reads == [expected] * 3
    assert [record.getMessage() for record in caplog.records if name in record.getMessage()] == [
        f"{name}={value!r} is not true or false. Soda reads it as {str(expected).lower()}."
    ]


@pytest.mark.parametrize(
    "value, expected", [("false", False), ("off", False), ("0", False), ("TRUE", True), ("yes", True)]
)
def test_a_recognised_value_reads_as_given_without_a_warning(value, expected, monkeypatch, caplog):
    monkeypatch.setenv("SODA_CORE_TELEMETRY_ENABLED", value)

    with caplog.at_level(logging.WARNING):
        assert EnvConfigHelper().soda_core_telemetry_enabled is expected
    assert "is not true or false" not in caplog.text


def test_unset_switches_keep_their_defaults(monkeypatch):
    for name in SWITCHES:
        monkeypatch.delenv(name, raising=False)

    assert EnvConfigHelper().soda_core_telemetry_enabled is True
    assert EnvConfigHelper().soda_core_telemetry_local_debug_mode is False
    assert EnvConfigHelper().soda_core_telemetry_test_mode is False


COMMAND_SCRIPT: str = """
import soda_core
from soda_core.telemetry.soda_tracer import soda_trace

@soda_trace
def command():
    return "ran"

print(command(), command())
"""


def test_soda_imports_and_runs_with_an_unrecognised_opt_out_value():
    environment: dict[str, str] = dict(os.environ)
    environment["SODA_CORE_TELEMETRY_ENABLED"] = "disabled"
    environment["PYTHONPATH"] = os.pathsep.join(path for path in sys.path if path)
    completed = subprocess.run(
        [sys.executable, "-c", COMMAND_SCRIPT],
        env=environment,
        capture_output=True,
        text=True,
        timeout=300,
    )

    assert completed.returncode == 0, completed.stderr
    assert "ran ran" in completed.stdout
    assert completed.stderr.count("SODA_CORE_TELEMETRY_ENABLED='disabled' is not true or false.") == 1
