"""Find the optional ``rflow-ui`` browser files for the bundled engine.

The engine embeds no web files. ``pip install "rflow[ui]"`` adds the
``rflow-ui`` distribution, whose ``rflow_ui`` package holds the web app, the
single-run reader and a SHA-256 manifest of them. The console finds the
package by its fixed module name (no entry points), requires its version to
equal the core version and names its directory to the engine, which verifies
every file against the manifest. Without it a catalog export writes its data
only.
"""

import json
import os
from importlib import metadata, util
from pathlib import Path

from . import local

PACKAGE = "rflow_ui"
DISTRIBUTION = "rflow-ui"
# The engine reads the verified package directory from this variable only.
ENVIRONMENT = "RFLOW_UI_DIR"
INSTALL = 'pip install "rflow[ui]"'
DATA_ONLY = (
    "rflow: the web UI is not installed, so only the catalog data was written; "
    f"to add the browser files run: {INSTALL}"
)
_MANIFEST_LIMIT = 64 * 1024


class VersionMismatch(local.LocalCommandError):
    """The installed rflow-ui is not the core's exact version."""


def _manifest_version(directory):
    path = directory / "manifest.json"
    try:
        if path.stat().st_size > _MANIFEST_LIMIT:
            return None
        manifest = json.loads(path.read_bytes())
    except (OSError, ValueError):
        return None
    version = manifest.get("version") if type(manifest) is dict else None
    return version if type(version) is str else None


def locate():
    """The installed ``rflow_ui`` directory, or None when it is not installed.

    Raises VersionMismatch when its distribution or manifest version differs
    from the core version (for example after a partial upgrade).
    """
    try:
        spec = util.find_spec(PACKAGE)
    except (ImportError, ValueError):
        spec = None
    if spec is None or not spec.submodule_search_locations:
        return None
    directory = Path(next(iter(spec.submodule_search_locations))).resolve()
    core = local._distribution_version()
    try:
        companion = metadata.version(DISTRIBUTION)
    except (metadata.PackageNotFoundError, OSError, ValueError):
        companion = None
    manifest = _manifest_version(directory)
    if core == "unknown" or companion != core or manifest != core:
        found = companion or manifest or "an unknown version"
        raise VersionMismatch(
            f"rflow-ui {found} does not match rflow {core}; install the same version of both, "
            f'for example: pip install "rflow[ui]=={core}" (or pip uninstall rflow-ui)'
        )
    return directory


def export_environment():
    """Name the verified ``rflow_ui`` directory to every engine this process starts.

    Returns whether the browser files are available. The variable is always
    the console's own lookup, never one inherited from the caller.
    """
    directory = locate()
    if directory is None:
        os.environ.pop(ENVIRONMENT, None)
        return False
    os.environ[ENVIRONMENT] = str(directory)
    return True
