"""Explicit, verified inputs for exact compatibility boundaries."""

from copy import copy
import hashlib
import json
import os
from pathlib import Path
import stat
import subprocess

MANIFEST = (
    Path(__file__).resolve().parents[2] / "tests/fixtures/compatibility/readers.json"
)


def bind_reader(case, executable, workspace):
    """Reuse scenario methods against another store without rebinding the test."""
    bound = copy(case)
    bound.flow = executable
    bound.workspace = workspace
    return bound


def _verified_copy(case, role):
    fixture = json.loads(MANIFEST.read_bytes())[role]
    variable = "RUSTFLOW_COMPAT_" + role.upper().replace("-", "_")
    selected = os.environ.get(variable)
    diagnostic = (
        f"{role}: set {variable} to the absolute path of the reader "
        f"with SHA-256 {fixture['sha256']} (see {MANIFEST})"
    )
    if not selected:
        case.fail(diagnostic)
    source = Path(selected)
    case.assertTrue(source.is_absolute() and source.is_file(), diagnostic)
    expected = fixture["size_bytes"]
    with source.open("rb") as stream:
        info = os.fstat(stream.fileno())
        case.assertTrue(stat.S_ISREG(info.st_mode), diagnostic)
        case.assertEqual(info.st_size, expected, diagnostic)
        # Bound the read even if a supplied file grows after the size check.
        content = stream.read(expected + 1)
    case.assertEqual(len(content), expected, diagnostic)
    case.assertEqual(hashlib.sha256(content).hexdigest(), fixture["sha256"], diagnostic)
    executable = case.root / ("compat-" + role)
    executable.write_bytes(content)
    executable.chmod(0o700)
    return executable, dict(fixture, role=role, supplied_path=str(source))


def reader_workspace(case, role, name):
    """Verify a CLI and initialize a fresh store with its exact capabilities."""
    executable, fixture = _verified_copy(case, role)
    version = subprocess.run(
        [str(executable), "--version"], capture_output=True, text=True, timeout=20
    )
    case.assertEqual(version.returncode, 0, (role, version.stderr))
    case.assertEqual(version.stdout.strip(), fixture["version"], role)
    workspace = case.root / name
    case.assertFalse(workspace.exists(), f"{role}: workspace must be fresh: {workspace}")
    initialized = subprocess.run(
        [
            str(executable),
            "init",
            "--workspace",
            str(workspace),
            "--profile",
            str(case.profile),
            "--candidate-profile",
            "--intent",
            "command:r128:" + "e" * 32,
            "--json",
        ],
        capture_output=True,
        text=True,
        timeout=20,
    )
    case.assertEqual(
        initialized.returncode, 0, (role, initialized.stdout, initialized.stderr)
    )
    header = (workspace / "format.json").read_bytes()
    case.assertTrue(header.startswith(b"lf/2\n"), role)
    capabilities = json.loads(header[5:])["record_contracts"]
    encoded = json.dumps(capabilities, sort_keys=True, separators=(",", ":")).encode()
    case.assertEqual(
        hashlib.sha256(encoded).hexdigest(), fixture["record_contracts_sha256"], role
    )
    case.observations.append(
        dict(
            case=case.id(),
            scope="VERIFIED_COMPATIBILITY_READER",
            reader=fixture,
            required_contracts=capabilities["required_contracts"],
        )
    )
    return bind_reader(case, executable, workspace)


def workflow_driver(case, role):
    """This example has no --version; verify its own bytes and usage response."""
    executable, fixture = _verified_copy(case, role)
    usage = subprocess.run([str(executable)], capture_output=True, text=True, timeout=20)
    case.assertEqual(usage.stdout, "", role)
    case.assertEqual(
        dict(exit_code=usage.returncode, stderr=usage.stderr.strip()),
        fixture["driver_usage"],
        role,
    )
    case.observations.append(
        dict(case=case.id(), scope="VERIFIED_COMPATIBILITY_DRIVER", reader=fixture)
    )
    return executable
