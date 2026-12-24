"""Fixture defaults, not the product's compatibility declaration."""

import os

# Every supported CPython minor, oldest first, with its gate argument.
PYTHON_LANES = (("3.11", "python311"), ("3.12", "python312"), ("3.13", "python313"), ("3.14", "python314"))
POSTGRES_IMAGE = "postgres:16.4"
POSTGRES_MAJOR = 16


def expected_postgres_major():
    return int(os.environ.get("RUSTFLOW_QUALIFY_PG_MAJOR", POSTGRES_MAJOR))


def check_postgres_version(version, expected):
    if not (version.isascii() and version.isdecimal() and int(version) // 10_000 == expected):
        raise AssertionError(f"expected PostgreSQL major {expected}, got {version!r}")
