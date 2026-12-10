"""Loaded by every pytest run in this repo, before any test module imports soda_core."""

import os

# Tests never send usage telemetry: test mode keeps the spans in the process. Set it to false to try the real export.
os.environ.setdefault("SODA_CORE_TELEMETRY_TEST_MODE", "true")
