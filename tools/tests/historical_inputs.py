"""Explicit provisioned inputs for mixed current/historical journey suites."""

import hashlib
import json
import os
from pathlib import Path


def provisioned_path(setting, *, directory=False):
    value = os.environ.get(setting)
    path = Path(value) if value else None
    kind = "directory" if directory else "file"
    if path is None or not path.is_absolute() or not (
        path.is_dir() if directory else path.is_file()
    ):
        raise AssertionError(f"Set {setting} to the absolute path of the provisioned historical {kind}")
    return path.resolve(strict=True)


def historical_executable(path, digest):
    if not path.is_file() or not os.access(path, os.X_OK):
        raise AssertionError(f"Missing or non-executable historical input: {path}")
    with path.open("rb") as stream:
        actual = hashlib.file_digest(stream, "sha256").hexdigest()
    if actual != digest:
        raise AssertionError(f"Historical executable SHA-256 mismatch: {path} (expected {digest})")
    return path


def independent_pin(label, digest):
    if digest is None:
        raise AssertionError(f"Historical replay unavailable: no independently verified {label} digest")
    return digest


def packet_member(root, relative):
    relative = Path(relative)
    if relative.is_absolute() or '..' in relative.parts:
        raise AssertionError(f"Invalid historical packet member: {relative}")
    member = (root / relative).resolve(strict=True)
    if not member.is_relative_to(root) or not member.is_file():
        raise AssertionError(f"Historical packet member is not a file inside the packet: {relative}")
    return member


def pinned_packet_json(root, relative, digest):
    data = packet_member(root, relative).read_bytes()
    if hashlib.sha256(data).hexdigest() != digest:
        raise AssertionError(f"Historical packet JSON SHA-256 mismatch: {relative}")
    return json.loads(data)
