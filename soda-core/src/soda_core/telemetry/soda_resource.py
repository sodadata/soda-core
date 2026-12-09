"""Resource attributes of Soda's usage telemetry that describe the install and where it runs.

Only whether an environment variable is set leaves the machine, never its value.
"""

from __future__ import annotations

import contextlib
import io
import os
import re
import stat
import sys
import tempfile
import uuid
from importlib.metadata import distributions

from ruamel.yaml import YAML
from soda_core.common.env_config_helper import EnvConfigHelper
from soda_core.common.logging_constants import soda_logger

# v3's file and key, so an install that ran v3 keeps its id. Tried in this order: the first that exists is read, the
# first that can be created is written.
# /tmp is v3's last resort, kept so its id is found. A write there swaps in a new file, never edits one in place.
INSTALL_ID_PATHS: tuple[str, ...] = ("~/.soda/config.yml", ".soda/config.yml", "/tmp/.soda/config.yml")  # NOSONAR
INSTALL_ID_KEY: str = "user_cookie_id"
# v3's opt-out in the same file. v3 reads it from the first file that exists, and so does v4.
V3_OPT_OUT_KEY: str = "send_anonymous_usage_stats"

CI_VARIABLES: tuple[str, ...] = ("TF_BUILD", "JENKINS_URL", "CODEBUILD_BUILD_ID", "TEAMCITY_VERSION")


def resource_attributes() -> dict:
    return {
        "soda.install_id": install_id(),
        "soda.environment": environment(),
        "soda.container": in_container(),
        "soda.interactive": interactive(),
        "soda.packages": soda_packages(),
    }


def install_id() -> str:
    """The id in v3's config file, created there if missing. A random id for the process when no file can be read
    or written. Never raises. Called only while telemetry is on, so nothing is written with telemetry off."""
    try:
        return _read_or_create_install_id()
    except Exception as e:
        soda_logger.debug(f"Using a random install id for telemetry: {type(e).__name__}")
        return str(uuid.uuid4())


def v3_opted_out() -> bool:
    """True when the first config file that exists says ``send_anonymous_usage_stats: false``. Never raises."""
    try:
        for path in _config_paths():
            if os.path.exists(path):
                with open(path) as f:
                    config = YAML().load(f)
                return isinstance(config, dict) and config.get(V3_OPT_OUT_KEY) is False
    except Exception as e:
        soda_logger.debug(f"Could not read the v3 telemetry opt-out: {type(e).__name__}")
    return False


def _config_paths() -> list[str]:
    # An unresolved ~ means no home directory. Skip it rather than create a folder named ~.
    return [p for p in (os.path.expanduser(p) for p in INSTALL_ID_PATHS) if not p.startswith("~")]


def _read_or_create_install_id() -> str:
    yaml = YAML()
    paths = _config_paths()
    for path in paths:
        if os.path.exists(path):
            return _install_id_in(yaml, path)
    new_id = str(uuid.uuid4())
    text = _dump(yaml, {INSTALL_ID_KEY: new_id})
    for path in paths:
        try:
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        except OSError:
            continue
        try:
            with open(path, "x") as f:
                f.write(text)
            return new_id
        except FileExistsError:
            # Another Soda process created it first. Use its id, so both runs report one install.
            return _install_id_in(yaml, path)
        except OSError:
            continue
    return new_id


def _install_id_in(yaml: YAML, path: str) -> str:
    """The id in an existing config file, added to it if missing."""
    with open(path) as f:
        config = yaml.load(f)
    if config is None:
        config = {}
    if not isinstance(config, dict):
        raise ValueError("not a mapping")
    existing = config.get(INSTALL_ID_KEY)
    if isinstance(existing, str) and existing:
        return existing
    new_id = str(uuid.uuid4())
    config[INSTALL_ID_KEY] = new_id
    _replace(path, _dump(yaml, config))
    return new_id


def _dump(yaml: YAML, config: dict) -> str:
    text = io.StringIO()
    yaml.dump(config, text)
    return text.getvalue()


def _replace(path: str, text: str) -> None:
    """Writes a temporary file next to ``path`` and renames it over ``path``. A failed write or a concurrent reader
    never sees the user's file empty, and a symlink at ``path`` is replaced, not written through."""
    fd, temporary_path = tempfile.mkstemp(dir=os.path.dirname(os.path.abspath(path)), prefix=".config.", suffix=".yml")
    try:
        with os.fdopen(fd, "w") as f:
            f.write(text)
        os.chmod(temporary_path, stat.S_IMODE(os.stat(path).st_mode))
        os.replace(temporary_path, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(temporary_path)
        raise


def environment() -> str:
    env = os.environ
    if EnvConfigHelper().is_running_on_runner:
        return "soda-agent"
    if "DATABRICKS_RUNTIME_VERSION" in env:
        return "databricks"
    ci = env.get("CI")
    if (ci is not None and ci.lower() not in ("false", "0")) or any(name in env for name in CI_VARIABLES):
        return "ci"
    if "AIRFLOW_CTX_DAG_ID" in env:
        return "airflow"
    if "ipykernel" in sys.modules:
        return "notebook"
    return "other"


def in_container() -> bool:
    return (
        os.path.exists("/.dockerenv") or os.path.exists("/run/.containerenv") or "KUBERNETES_SERVICE_HOST" in os.environ
    )


def interactive() -> bool:
    try:
        return bool(sys.stdin and sys.stdin.isatty() and sys.stdout and sys.stdout.isatty())
    except (ValueError, AttributeError):
        # A closed or replaced stream.
        return False


def soda_packages() -> list[str]:
    """``name==version`` of every installed ``soda`` or ``soda-*`` distribution, names normalized as pip does."""
    try:
        packages = set()
        for dist in distributions():
            name = re.sub(r"[-_.]+", "-", dist.metadata["Name"] or "").lower()
            if name == "soda" or name.startswith("soda-"):
                packages.add(f"{name}=={dist.version}")
        return sorted(packages)
    except Exception as e:
        soda_logger.debug(f"Could not list the installed Soda packages for telemetry: {type(e).__name__}")
        return []
