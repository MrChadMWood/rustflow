"""Opt-in retention of test fixture scratch.

Fixtures remove their own scratch on success and on failure. To keep copies for
debugging, set FLOW_NATIVE_TEST_RETAIN_FIXTURES to a directory: retained copies
are written there and nowhere else. Unset, nothing is kept.
"""
import os
from pathlib import Path
import shutil
import sys

RETAIN_ENV = "FLOW_NATIVE_TEST_RETAIN_FIXTURES"


def retention_root():
    selected = os.environ.get(RETAIN_ENV)
    return Path(selected) if selected else None


def retain(source, name, *, label=None):
    """Copy `source` to the retention directory as `name`; no-op when unset."""
    root = retention_root()
    if root is None:
        return None
    destination = root / name
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copytree(source, destination)
    print(f"{label or 'retained_fixture'}={destination}", file=sys.stderr, flush=True)
    return destination
