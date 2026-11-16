"""Owned executable copies for retained exact semantic-boundary witnesses."""

import hashlib
import json
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[2]
PRE_TIME_PACKET = (
    "qualification/progress/LF-T011/mapping-chain-development-v1/receipt.json"
)


def owned_reader(case, origin, name, binary_name="flow-release"):
    packet = json.loads((ROOT / origin).read_bytes())
    item = next(item for item in packet["binaries"] if item["name"] == binary_name)
    archive = ROOT / item["path"]
    case.assertEqual(hashlib.sha256(archive.read_bytes()).hexdigest(), item["sha256"])
    case.assertEqual(archive.stat().st_size, item["size_bytes"])
    executable = case.root / name
    executable.write_bytes(archive.read_bytes())
    executable.chmod(0o700)
    case.observations.append(
        dict(
            case=case.id(),
            scope="OWNED_HISTORICAL_READER",
            reader=dict(item, origin_receipt=origin),
        )
    )
    return executable


def owned_pre_time_reader(case):
    return owned_reader(case, PRE_TIME_PACKET, "pre-time-graph-reader")


def use_time_binding_reader(case):
    """Preserve the exact TIME-binding successor before invocation revision2."""
    origin = "qualification/progress/LF-T011/time-axes-development-v1/receipt.json"
    executable = owned_reader(case, origin, "time-binding-reader")
    case.flow = executable
    case.workspace = case.root / "time-binding-boundary-workspace"
    result = subprocess.run(
        [
            str(executable),
            "init",
            "--workspace",
            str(case.workspace),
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
    case.assertEqual(result.returncode, 0, result.stdout + result.stderr)
    required = json.loads((case.workspace / "format.json").read_bytes()[5:])[
        "record_contracts"
    ]["required_contracts"]
    case.assertEqual(required["partition-invocation"], 1)
    case.assertEqual(required["partition-time"], 1)
    case.observations.append(
        dict(
            case=case.id(), scope="FROZEN_TIME_BINDING_SUCCESSOR", origin_receipt=origin
        )
    )


def use_time_invocation_reader(case):
    """Keep the exact invocation1/2 witness before membership semantics."""
    origin = (
        "qualification/progress/LF-T011/time-invocation-development-v1/receipt.json"
    )
    executable = owned_reader(case, origin, "time-invocation-reader")
    case.flow = executable
    case.workspace = case.root / "time-invocation-boundary-workspace"
    result = subprocess.run(
        [
            str(executable),
            "init",
            "--workspace",
            str(case.workspace),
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
    case.assertEqual(result.returncode, 0, result.stdout + result.stderr)
    required = json.loads((case.workspace / "format.json").read_bytes()[5:])[
        "record_contracts"
    ]["required_contracts"]
    case.assertEqual(required["partition-invocation"], 2)
    case.assertNotIn("partition-membership", required)
    case.observations.append(
        dict(
            case=case.id(),
            scope="FROZEN_INVOCATION_TWO_SUCCESSOR",
            origin_receipt=origin,
        )
    )


def use_membership_reader(case):
    """Retain the exact membership successor before partition publication."""
    origin = (
        "qualification/progress/LF-T011/typed-membership-development-v1/receipt.json"
    )
    executable = owned_reader(case, origin, "typed-membership-reader")
    case.flow = executable
    case.workspace = case.root / "membership-boundary-workspace"
    result = subprocess.run(
        [
            str(executable),
            "init",
            "--workspace",
            str(case.workspace),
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
    case.assertEqual(result.returncode, 0, result.stdout + result.stderr)
    required = json.loads((case.workspace / "format.json").read_bytes()[5:])[
        "record_contracts"
    ]["required_contracts"]
    case.assertEqual(required["publication"], 1)
    case.assertEqual(required["partition-membership"], 1)
    case.observations.append(
        dict(case=case.id(), scope="FROZEN_MEMBERSHIP_SUCCESSOR", origin_receipt=origin)
    )


def use_pre_time_graph_reader(case):
    """Keep historical graph comparisons exact; TIME has its own successor test."""
    executable = owned_pre_time_reader(case)
    case.flow = executable
    case.workspace = case.root / "pre-time-graph-workspace"
    result = subprocess.run(
        [
            str(executable),
            "init",
            "--workspace",
            str(case.workspace),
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
    case.assertEqual(result.returncode, 0, result.stdout + result.stderr)
    required = json.loads((case.workspace / "format.json").read_bytes()[5:])[
        "record_contracts"
    ]["required_contracts"]
    case.assertNotIn("partition-time", required)
    case.assertEqual(required["asset-graph"], 3)
    case.observations.append(
        dict(
            case=case.id(),
            scope="FROZEN_PRE_TIME_GRAPH_BOUNDARY",
            successor_reader_origin=PRE_TIME_PACKET,
            historical_pair_not_current_time_successor=True,
        )
    )
