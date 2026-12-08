"""Resource attributes of Soda's usage telemetry that describe the install and where it runs.

Only whether an environment variable is set leaves the machine, never its value.
"""

from __future__ import annotations

import contextlib
import io
import os
import stat
import sys
import tempfile
import uuid
from importlib.metadata import distributions

from ruamel.yaml import YAML
from soda_core.common.env_config_helper import EnvConfigHelper, soda_config_paths
from soda_core.common.logging_constants import soda_logger
from soda_core.telemetry.plugin_distributions import normalized_name

# v3's key for the install id, in the config file v3 and v4 share. See ``SODA_CONFIG_PATHS``.
INSTALL_ID_KEY: str = "user_cookie_id"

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


def _read_or_create_install_id() -> str:
    yaml = YAML()
    paths = soda_config_paths()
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
            _create(path, text)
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


def _create(path: str, text: str) -> None:
    """Creates ``path`` holding ``text``, complete in one step, so another Soda process never reads it empty. Raises
    ``FileExistsError`` when ``path`` already exists."""
    fd, temporary_path = tempfile.mkstemp(dir=os.path.dirname(os.path.abspath(path)), prefix=".config.", suffix=".yml")
    try:
        with os.fdopen(fd, "w") as f:
            f.write(text)
        try:
            os.link(temporary_path, path)
        except FileExistsError:
            raise
        except OSError:
            # shortcut: a file system without hard links gets a plain create, which another first run can read empty.
            with open(path, "x") as f:
                f.write(text)
    finally:
        with contextlib.suppress(OSError):
            os.unlink(temporary_path)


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
    packages = set()
    try:
        for dist in distributions():
            try:
                name = normalized_name(dist.metadata["Name"] or "")
                if name == "soda" or name.startswith("soda-"):
                    packages.add(f"{name}=={dist.version}")
            except Exception:
                # A broken distribution, such as one an interrupted uninstall left behind, is skipped on its own.
                continue
    except Exception as e:
        soda_logger.debug(f"Could not list the installed Soda packages for telemetry: {type(e).__name__}")
    return sorted(packages)
