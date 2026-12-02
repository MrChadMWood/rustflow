"""Qualify proposed ordinary placement explanations against an installed wheel."""

import argparse
import json
import re
import select
import socket
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

from local_preview import ROOT, require
from ordinary_placement import VALUES, Case, policy, successful
from ordinary_rerun import install
from postgres_preview import Journey

SDK = """\
import json
import sys
from pathlib import Path
from flow_sdk import local

if sys.prefix == sys.base_prefix or not (
    Path(local.__file__).resolve().is_relative_to(sys.prefix)
):
    raise RuntimeError("SDK did not import from the acceptance venv")
source, placement, options = sys.argv[1:]
try:
    report = local.explain(
        source, placement=json.loads(Path(placement).read_text(encoding="utf-8")),
        **json.loads(options),
    )
except (TypeError, ValueError, local.LocalCommandError) as error:
    print(error, file=sys.stderr)
    raise SystemExit(2)
print(json.dumps(report))
"""

ROUTE = {"code": "slot_mismatch"}


def missing(name):
    return {"code": "missing_capability", "capability": name}


def explore(case, variant):
    config = policy(unavailable=None if variant == "online" else variant)
    # One nested task fails both predicates on the other slots; its sibling
    # tests routing alone, and c_capped tests capability alone.
    config["requires"]["a_held"] = ["route_cap"]
    config["profiles"]["primary"]["capabilities"].append("route_cap")
    config["profiles"] = dict(reversed(list(config["profiles"].items())))
    case.set_policy(config)
    slots = ("peer", "primary", "replacement")
    cap = (missing("write"),)
    blocked = (ROUTE, missing("route_cap"))
    impossible = variant == "impossible"
    expected = [
        {
            "task": task,
            "worker": slot,
            "online": slot == "peer" or (slot == "primary" and variant != "offline"),
            "compatible": not reasons,
            "reasons": list(reasons),
        }
        for task, per_slot in (
            ("a_held", (blocked, (), blocked)),
            ("b_routed", ((ROUTE,), (), (ROUTE,))),
            ("c_capped", (cap, cap if impossible else (), cap if impossible else ())),
            ("d_peer", ((), (missing("read"),), (missing("read"),))),
            ("e_joined", ((), (missing("read"),), (missing("read"),))),
        )
        for slot, reasons in zip(slots, per_slot, strict=True)
    ]

    revision = None
    eligible = []
    for direction, names in (("task", VALUES), ("worker", slots)):
        for name in names:
            label = f"{variant} --{direction} {name}"
            report = json.loads(case.run(label, [*explain(case), f"--{direction}", name]))
            sdk = json.loads(
                case.run(label + " (SDK)", sdk_query(case, **{direction: name}))
            )
            if revision is None:
                revision = report["plan_revision"]
                require(
                    re.fullmatch(r"sha256:[0-9a-f]{64}", revision), "wrong plan revision"
                )
            wanted = {
                "version": 1,
                "plan_revision": revision,
                "matches": [row for row in expected if row[direction] == name],
            }
            for result in (report, sdk):
                require(result == wanted, f"{label}: expected {wanted}, got {result}")
                require(type(result["version"]) is int, f"{label}: non-integer version")
                require(
                    all(
                        type(row[key]) is bool
                        for row in result["matches"]
                        for key in ("online", "compatible")
                    ),
                    f"{label}: compatibility/online must be JSON booleans",
                )
            if direction == "worker":
                eligible.extend(
                    row for row in report["matches"] if row["online"] and row["compatible"]
                )

    return revision, eligible


def explain(case):
    return [case.journey.flow, "explain", case.source, "--placement", case.config]


def sdk_query(case, **options):
    return [
        case.journey.flow.with_name("python"),
        "-I",
        "-c",
        SDK,
        case.source,
        case.config,
        json.dumps(options),
    ]


def check_refusals(case):
    for label, flags, opts in (
        ("missing selector", (), {}),
        (
            "both selectors", ("--task", "a_held", "--worker", "peer"),
            {"task": "a_held", "worker": "peer"},
        ),
        ("unknown task", ("--task", "absent"), {"task": "absent"}),
        ("unknown worker", ("--worker", "absent"), {"worker": "absent"}),
        (
            "SQLite backend", ("--task", "a_held", "--db", case.db),
            {"task": "a_held", "db": str(case.db)},
        ),
        (
            "PostgreSQL backend", ("--task", "a_held", "--postgres"),
            {"task": "a_held", "postgres": True},
        ),
    ):
        case.run(label, [*explain(case), *flags], codes=(2,))
        case.run(label + " (SDK)", sdk_query(case, **opts), codes=(2,))
    case.run("missing placement", [*explain(case)[:-2], "--task", "a_held"], codes=(2,))

    invalid_route = policy()
    invalid_route["group_routes"]["route"] = ["absent"]
    for label, config in (
        ("invalid route", invalid_route),
        ("retained revision", policy() | {"expected_revision": 1}),
    ):
        case.set_policy(config)
        case.run(label, [*explain(case), "--task", "a_held"], codes=(2,))
        case.run(label + " (SDK)", sdk_query(case, task="a_held"), codes=(2,))


def check(case, listener):
    case.env = case.journey.flow_env("explain_needs_no_database")

    def check_pure():
        require(case.snapshot() is None, "query initialized the SQLite store")
        require(
            set(case.cwd.iterdir()) == {case.source, case.config},
            "query or refusal imported the DAG, ran a body, or left local state",
        )
        require(not select.select([listener], [], [], 0)[0], "query connected to PostgreSQL")

    # Keep an unused socket at the advertised DSN, not a running database.
    revisions = set()
    for variant, error in (
        ("offline", "offline capacity"),
        ("impossible", "impossible configuration"),
    ):
        revision, _ = explore(case, variant)
        revisions.add(revision)
        check_pure()
        case.run(variant, case.cli("run"), codes=(2,), error=error)
        check_pure()

    check_refusals(case)
    check_pure()

    case.set_policy(policy())
    case.source.write_text(
        'from pathlib import Path\n'
        'from flow_sdk.local import task\n'
        'from pathlib import rustflow_fixture_must_not_import\n'
        '@task(output_codec="json")\n'
        'def a_held():\n    Path("ran").touch()\n    return {"value": 1}\n',
        encoding="utf-8",
    )
    case.run("output codec", [*explain(case), "--task", "a_held"], codes=(2,), error="output_codec")
    case.run("output codec (SDK)", sdk_query(case, task="a_held"), codes=(2,), error="output_codec")
    check_pure()
    case.source.write_bytes(case.exact)

    original, eligible = explore(case, "online")
    require(revisions == {original}, "placement details changed the source plan revision")
    case.source.write_bytes(case.exact + b"\n# exact source changed\n")
    changed = json.loads(case.run("changed source", [*explain(case), "--task", "a_held"]))
    require(changed["plan_revision"] != original, "revision did not pin exact source")
    case.source.write_bytes(case.exact)
    check_pure()

    # Every task in this fixture has exactly one compatible, online slot.
    slots = {row["task"]: row["worker"] for row in eligible}
    require(len(eligible) == len(slots) == len(VALUES), "ambiguous launch oracle")
    case.release.touch()  # This journey does not exercise the fixture's handoff barrier.
    successful(
        case,
        case.run("configured launch", case.cli("run")),
        1,
        slots,
        dict.fromkeys(VALUES, 1),
    )
    require(case.imports.read_bytes(), "import probe did not observe the real launch")
    require(
        case.rows("SELECT graph_revision FROM preview_placement") == [(original,)],
        "configured launch pinned a different plan revision than explain",
    )
    require(not select.select([listener], [], [], 0)[0], "SQLite launch used PostgreSQL")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")

    try:
        with tempfile.TemporaryDirectory(prefix="rf-explain-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            journey = Journey(root, None)
            install(root, wheel, journey.env)
            journey.socket.mkdir()
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener:
                listener.bind(str(journey.socket / ".s.PGSQL.5432"))
                listener.listen()
                check(Case(journey, "explain", False), listener)
    except (
        AssertionError,
        KeyError,
        OSError,
        TypeError,
        ValueError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
    ) as error:
        print(f"FAIL installed ordinary placement explain: {error}", file=sys.stderr)
        return 1
    print(f"PASS installed ordinary placement explain: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
