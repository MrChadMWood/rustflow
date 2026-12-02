"""Wheel-only PEP 517 entry point for a trusted, clean RustFlow checkout."""

import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path


def _checkout() -> Path:
    project = Path(__file__).resolve().parent
    repo = project.parents[1]
    error = "local preview requires the complete committed RustFlow Git checkout"
    if project != repo / "packaging/local-preview":
        raise ValueError(error)
    files = {
        "packaging/local-preview/pyproject.toml",
        "packaging/local-preview/preview_backend.py",
        "tools/build_local_preview.py",
    }
    env = dict(os.environ, GIT_NO_REPLACE_OBJECTS="1", GIT_OPTIONAL_LOCKS="0")
    try:
        top = subprocess.check_output(
            ["git", "rev-parse", "--show-toplevel"], cwd=repo, env=env, text=True, stderr=subprocess.DEVNULL,
        )
        tracked = subprocess.check_output(
            ["git", "ls-tree", "-r", "--name-only", "HEAD", "--", *sorted(files)],
            cwd=repo, env=env, text=True, stderr=subprocess.DEVNULL,
        )
    except (OSError, subprocess.CalledProcessError) as cause:
        raise ValueError(error) from cause
    if Path(top.rstrip("\n")).resolve() != repo or set(tracked.splitlines()) != files:
        raise ValueError(error)
    return repo


def build_wheel(
    wheel_directory: str,
    config_settings: dict[str, str | list[str]] | None = None,
    metadata_directory: str | None = None,
) -> str:
    if metadata_directory is not None:
        raise ValueError("local preview does not support precomputed metadata")
    settings = config_settings or {}
    if settings.keys() != {"preview-out-dir"}:
        raise ValueError("pass exactly one config setting: preview-out-dir=/absolute/fresh/directory")
    value = settings["preview-out-dir"]
    if not isinstance(value, str) or not Path(value).is_absolute():
        raise ValueError("preview-out-dir must be a single absolute path")

    repo = _checkout()
    retained, destination = Path(value).resolve(), Path(wheel_directory).resolve()
    if retained.is_relative_to(repo) or destination.is_relative_to(repo):
        raise ValueError("local preview output directories must be outside the source checkout")
    if not destination.is_dir():
        raise ValueError("the frontend must supply an existing wheel directory")

    # Keep the pair even if the frontend builds in a scratch directory and only
    # copies the returned basename. All artifact bytes come from the same builder.
    output = subprocess.check_output(
        [sys.executable, "-I", "-B", str(repo / "tools/build_local_preview.py"),
         "--out-dir", str(retained), "--offline", "--jobs", "2"], cwd=repo, text=True,
    )
    wheel = Path(output.removesuffix("\n"))
    if wheel.parent != retained or wheel.suffix != ".whl" or not wheel.is_file():
        raise ValueError("local preview builder did not return a retained wheel")
    if destination != retained:
        with tempfile.TemporaryDirectory(prefix=".rustflow-wheel-", dir=destination) as stage:
            staged = Path(stage) / wheel.name
            shutil.copyfile(wheel, staged)
            os.link(staged, destination / wheel.name)  # Publish the complete copy without clobbering.
    return wheel.name


def build_sdist(sdist_directory, config_settings=None):
    raise NotImplementedError("local preview is wheel-only; build from a trusted, committed Git checkout")
