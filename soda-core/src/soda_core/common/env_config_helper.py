from __future__ import annotations

import logging
import os

from dotenv import load_dotenv
from soda_core.common._deprecation import warn_deprecated
from soda_core.common.logging_constants import soda_logger
from soda_core.common.utils import strtobool

logger: logging.Logger = soda_logger

# The environment variable with which whoever runs Soda lets contracts, and other kinds that parse as one such as
# data standards, resolve ${env.NAME}. Off unless it is true.
CONTRACT_USE_ENV_VARS_ENV_VAR: str = "SODA_CONTRACT_USE_ENV_VARS"
# How to turn it on, added to the error for a ${env.NAME} that a field did not resolve.
USE_ENV_VARS_HINT: str = (
    f"To resolve it, set the environment variable {CONTRACT_USE_ENV_VARS_ENV_VAR}=true where Soda runs."
)

# The telemetry variables whose unrecognised value was already reported, so each is reported once per process.
_reported_telemetry_variables: set[str] = set()


def _telemetry_switch(name: str, default: bool, unrecognised: bool) -> bool:
    """A telemetry variable as true or false. A value strtobool doesn't know reads as ``unrecognised``, with one warning,
    and never stops Soda from running. Each variable picks the reading that sends nothing to Soda: off for
    SODA_CORE_TELEMETRY_ENABLED, on for the debug and test modes, which keep spans in the process."""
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
    def soda_contract_use_env_vars(self) -> bool:
        # Whether ${env.NAME} in the fields of a contract, or of a kind that parses as one, resolves against the
        # environment of this process. Off unless whoever runs Soda sets it to true: a file that resolves them can
        # read every variable of this process.
        # A value strtobool doesn't know reads as off.
        try:
            return bool(strtobool(os.getenv(CONTRACT_USE_ENV_VARS_ENV_VAR, "false").strip()))
        except ValueError:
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
