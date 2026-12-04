"""Private opt-in for the staged format-72 sidecar; not a public SDK API."""

import hashlib
from pathlib import Path
import subprocess

from ._local_deferral import _request
from .local import LocalCommandError, _report


def _engine():
    package = Path(__file__).resolve().parent
    bin_dir = package / "_bin"
    engine = bin_dir / "flow-local-deferral"
    pin = bin_dir / "flow-local-deferral.sha256"
    try:
        if any(p.is_symlink() for p in (bin_dir, engine, pin)):
            raise ValueError
        if not pin.is_file() or pin.stat().st_size != 65 or not engine.is_file():
            raise ValueError
        with engine.open("rb") as stream:
            if pin.read_bytes() != (hashlib.file_digest(stream, "sha256").hexdigest() + "\n").encode():
                raise ValueError
    except (OSError, ValueError):
        raise LocalCommandError("private deferral package engine binding refused") from None
    return engine


def _invoke(command, db, *, source=None, workers=1):
    engine = _engine()
    args, frame = _request(command, db, source=source, workers=workers, package=True)
    try:
        reply = subprocess.run(
            [engine, *args], input=frame,
            stdin=subprocess.DEVNULL if frame is None else None,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, env={}, check=False,
        )
    except OSError:
        raise LocalCommandError("cannot launch the private deferral package engine") from None
    return _report(reply, running=command != "inspect", _allow_deferral=True)


def run(source, db, *, workers=1):
    return _invoke("run", db, source=source, workers=workers)


def inspect(db):
    return _invoke("inspect", db)


def resume(source, db, *, workers=1):
    return _invoke("resume", db, source=source, workers=workers)
