from __future__ import annotations

import logging
import os

from dotenv import load_dotenv
from ruamel.yaml import YAML
from soda_core.common._deprecation import warn_deprecated
from soda_core.common.logging_constants import soda_logger
from soda_core.common.utils import strtobool

logger: logging.Logger = soda_logger

# v3's config file, which v4 shares, so an install that ran v3 keeps its id and its opt-out. Tried in this order: the
# first that exists is read, the first that can be created is written.
# /tmp is v3's last resort, kept so its id is found. A write there swaps in a new file, never edits one in place.
SODA_CONFIG_PATHS: tuple[str, ...] = ("~/.soda/config.yml", ".soda/config.yml", "/tmp/.soda/config.yml")  # NOSONAR
# v3's telemetry opt-out in that file. v3 reads it from the first file that exists, and so does v4.
V3_TELEMETRY_OPT_OUT_KEY: str = "send_anonymous_usage_stats"


def soda_config_paths() -> list[str]:
    """``SODA_CONFIG_PATHS`` with ``~`` expanded. An unresolved ``~`` means no home directory, so that path is left out
    rather than a folder named ``~`` created."""
    return [p for p in (os.path.expanduser(p) for p in SODA_CONFIG_PATHS) if not p.startswith("~")]


# The telemetry variables whose unrecognised value was already reported, so each is reported once per process.
_reported_telemetry_variables: set[str] = set()


def _telemetry_switch(name: str, default: bool, unrecognised: bool) -> bool:
    """A telemetry variable as true or false. A value strtobool doesn't know reads as ``unrecognised``, with one warning,
    and never stops Soda from running. Each variable picks the reading that sends nothing to Soda: off for
    SODA_CORE_TELEMETRY_ENABLED, on for the debug and test modes, which keep spans in the process and leave the data
    source fingerprints off Soda Cloud uploads."""
    value = os.getenv(name)
    if value is None:
        return default
    try:
        return bool(strtobool(value))
    except ValueError:
        if name not in _reported_telemetry_variables:
            _reported_telemetry_variables.add(name)
            logger.warning(f"{name}={value!r} is not true or false. Soda reads it as {str(unrecognised).lower()}.")
        return unrecognised


class EnvConfigHelper:
    """
    Helper class to manage environment configuration, feature flags and other config inputs like config files.

    Each attribute is a method for:
    - readibility and consistency
    - to allow for easy mocking in tests
    - to allow overriding of config from different sources (e.g., environment variables, config files) and other logic
    """

    __instance = None

    def __new__(cls):
        if cls.__instance is None:
            cls.__instance = super().__new__(cls)
            cls.__instance._initialize()
        return cls.__instance

    @classmethod
    def reset(cls):
        cls.__instance = None

    def _initialize(self):
        logger.debug("Loading environment variables from .env file.")
        load_dotenv(override=False)

    @property
    def soda_core_telemetry_enabled(self) -> bool:
        return _telemetry_switch("SODA_CORE_TELEMETRY_ENABLED", default=True, unrecognised=False)

    @property
    def soda_core_telemetry_local_debug_mode(self) -> bool:
        return _telemetry_switch("SODA_CORE_TELEMETRY_LOCAL_DEBUG_MODE", default=False, unrecognised=True)

    @property
    def soda_core_telemetry_test_mode(self) -> bool:
        return _telemetry_switch("SODA_CORE_TELEMETRY_TEST_MODE", default=False, unrecognised=True)

    @property
    def v3_telemetry_opted_out(self) -> bool:
        """True when the first config file that exists says ``send_anonymous_usage_stats: false``, v3's opt-out. Read on
        every call, like the environment variables. Never raises."""
        try:
            for path in soda_config_paths():
                if os.path.exists(path):
                    with open(path) as f:
                        config = YAML().load(f)
                    return isinstance(config, dict) and config.get(V3_TELEMETRY_OPT_OUT_KEY) is False
        except Exception as e:
            logger.debug(f"Could not read the v3 telemetry opt-out: {type(e).__name__}")
        return False

    @property
    def soda_instruction_id(self) -> str | None:
        return os.getenv("SODA_INSTRUCTION_ID")

    @property
    def soda_scan_id(self) -> str | None:
        # Set by the Soda Runner/agent for managed scans: the id of the pre-created Cloud scan.
        # Presence of this id is the precondition for reporting a scan as failed
        # (mark_scan_as_failed needs it) — not is_running_on_runner, which only reflects
        # SODA_INSTRUCTION_ID and can be set without a scan id.
        return os.getenv("SODA_SCAN_ID")

    @property
    def soda_scan_data_timestamp(self) -> str | None:
        # Set by the Soda Runner/agent for managed scans: the scan's data time, which the results
        # payload and sodaCoreScanStart must both carry. Parsed by
        # ``datetime_conversions.resolve_data_timestamp``.
        return os.getenv("SODA_SCAN_DATA_TIMESTAMP")

    @property
    def is_running_on_runner(self) -> bool:
        # SODA_INSTRUCTION_ID is only set when running in Soda Runner (formerly Soda Agent).
        # The env var name itself remains SODA_INSTRUCTION_ID for backwards compatibility with
        # existing Runner runtimes that set it.
        return self.soda_instruction_id is not None

    @property
    def is_running_on_agent(self) -> bool:
        warn_deprecated("EnvConfigHelper.is_running_on_agent", "EnvConfigHelper.is_running_on_runner")
        return self.is_running_on_runner

    @property
    def soda_scan_definition_type(self) -> str | None:
        return os.getenv("SODA_SCAN_DEFINITION_TYPE")

    @property
    def is_contract_test_scan_definition_type(self) -> bool:
        return self.soda_scan_definition_type == "contractTest"
