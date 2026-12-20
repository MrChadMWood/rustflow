"""Verify explicit scalar selected rerun with an installed PostgreSQL wheel."""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from functools import partial
from pathlib import Path

from local_preview import FIXTURES, NO_VALUE, ROOT, check_report, require
from ordinary_rerun import check_effects, check_plan, check_yaml_linked, install
from postgres_preview import Journey

SDK = """\
import json
import sys

from flow_sdk.local import rerun

source, destination, *tasks = sys.argv[1:]
options = {"dry_run": True} if destination == "--dry-run" else {
    "target_database": destination,
}
print(json.dumps(rerun(source, tasks=tasks, postgres=True, workers=2, **options)))
"""


def facts(journey, db):
    # Use native rows only as a read oracle. Public parent inspect does not
    # expose the immutable identities against which rerun lineage is checked.
    identity = json.loads(
        journey.sql(
            db,
            "SELECT json_build_object('namespace', namespace, 'incarnation', incarnation) "
            "FROM flow_native_v1.deployment",
        )
    )
    [(run, revision)] = [
        json.loads(line)
        for line in journey.sql(
            db,
            "SELECT json_build_array(run, revision) FROM "
            "(SELECT DISTINCT run, revision FROM flow_native_v1.invocation) AS runs",
        ).splitlines()
    ]
    receipts = dict(
        json.loads(line)
        for line in journey.sql(
            db,
            "SELECT json_build_array(task, json_build_object('commit', commit_id, "
            "'outcome', outcome)) FROM flow_native_v1.acceptance WHERE succeeded",
        ).splitlines()
    )
    return identity, run, revision, receipts


def cli(journey, source, tasks):
    return [
        journey.flow,
        "rerun",
        source,
        "--postgres",
        *(part for task in tasks for part in ("--task", task)),
    ]


def check_selection(journey, name, value, *, via_sdk):
    cwd = journey.root / name
    cwd.mkdir()
    source, imports = cwd / "dag.py", cwd / "source-imports"
    exact = (FIXTURES / "rerun.py").read_bytes()
    source.write_bytes(exact)
    (cwd / "value.json").write_text(json.dumps(value), encoding="utf-8")
    parent, target = f"{name}_source", f"{name}_target"
    for db in (parent, target):
        journey.sql("postgres", f"CREATE DATABASE {db}")
    empty = journey.snapshot(target)
    env = journey.flow_env(parent)

    def invoke(label, argv, *, code=0):
        return journey.command(label, argv, cwd=cwd, env=env, code=code)

    original = invoke("original failed branch", journey.run_args(source), code=1)
    check_report(
        original,
        {
            "A": ("succeeded", value),
            "B": ("failed", NO_VALUE),
            "C": ("blocked", NO_VALUE),
            "D": ("succeeded", -9),
            "Gate": ("succeeded", 17),
        },
    )
    effects = dict.fromkeys(("A", "B", "D", "Gate"), 1)
    check_effects(cwd, effects)
    initial_imports = imports.read_bytes()
    require(initial_imports, "import probe missed the original run")
    retained = journey.snapshot(parent)
    identity, run, revision, receipts = facts(journey, parent)
    require(receipts.keys() == {"A", "D", "Gate"}, "wrong parent success receipts")
    # B now succeeds without changing any source bytes. Rerunning A would
    # return a different value and B checks the exact original scalar type.
    (cwd / "ready").touch()

    selected = ["B", "C"] if via_sdk else ["B"]
    rerun = cli(journey, source, selected)
    to_target = ["--target-database", target]
    for mode in (["--dry-run"], to_target):
        require(
            not invoke(
                "missing success for omitted B",
                [*cli(journey, source, ["C"]), *mode],
                code=2,
            ),
            "missing prerequisite refusal returned a report",
        )
    source.write_bytes(exact + b"\n# unchanged declarations, different source bytes\n")
    for mode in (["--dry-run"], to_target):
        require(
            not invoke("exact source drift", [*rerun, *mode], code=2),
            "source drift refusal returned a report",
        )
    source.write_bytes(exact)

    sdk = [journey.flow.with_name("python"), "-I", "-c", SDK, source]
    dry = json.loads(invoke("CLI dry-run", [*rerun, "--dry-run"]))
    lineage = check_plan(
        dry,
        identity,
        revision,
        selected,
        {"B": {"A": receipts["A"], "Gate": receipts["Gate"]}},
    )
    require(
        json.loads(invoke("SDK dry-run", [*sdk, "--dry-run", *selected])) == dry,
        "SDK and CLI dry-run disagree",
    )
    require(journey.snapshot(target) == empty, "preflight modified the fresh target")
    require(journey.snapshot(parent) == retained, "preflight modified the parent")
    require(imports.read_bytes() == initial_imports, "preflight imported the source")
    check_effects(cwd, effects)

    argv = [*sdk, target, *selected] if via_sdk else [*rerun, *to_target]
    executed = json.loads(invoke("selected execution", argv))
    require(executed.get("rerun") == lineage, "execution disagrees with its dry-run")
    check_report(
        json.dumps({key: row for key, row in executed.items() if key != "rerun"}),
        {task: ("succeeded", 41 + i) for i, task in enumerate(selected)},
    )
    effects["B"] += 1
    if via_sdk:
        effects["C"] = 1
    check_effects(cwd, effects)

    target_id, target_run, target_revision, target_receipts = facts(journey, target)
    require(
        target_run == run
        and target_revision == lineage["revision"]
        and target_id["namespace"] == identity["namespace"]
        and target_id["incarnation"] != identity["incarnation"],
        "selected rerun did not create a fresh linked target",
    )
    require(target_receipts.keys() == set(selected), "wrong target success receipts")
    target_retained = journey.snapshot(target)
    executed_imports = imports.read_bytes()
    require(
        not invoke("occupied target", [*rerun, *to_target], code=2),
        "occupied target returned a report",
    )

    source.unlink()
    for db, expected, snapshot in (
        (parent, json.loads(original), retained),
        (target, executed, target_retained),
    ):
        # Enforce read-only mode on new connections, as in postgres_preview.
        journey.sql(
            "postgres", f"ALTER DATABASE {db} SET default_transaction_read_only = on"
        )
        require(
            journey.sql(db, "SHOW transaction_read_only").strip() == "on",
            "read-only inspection precondition not met",
        )
        actual = journey.command(
            f"source-free inspect ({db})",
            [journey.flow, "inspect", "--postgres"],
            env=journey.flow_env(db),
        )
        require(json.loads(actual) == expected, f"inspect changed report for {db}")
        require(journey.snapshot(db) == snapshot, f"logical state changed for {db}")
    require(
        imports.read_bytes() == executed_imports,
        "occupied-target refusal or inspect imported the source",
    )
    check_effects(cwd, effects)


def check_uncertainty(journey):
    cwd = journey.root / "uncertain"
    cwd.mkdir()
    source = cwd / "dag.py"
    shutil.copyfile(FIXTURES / "rerun.py", source)
    parent, target = "uncertain_source", "uncertain_target"
    for db in (parent, target):
        journey.sql("postgres", f"CREATE DATABASE {db}")
    empty = journey.snapshot(target)
    env = journey.flow_env(parent)
    (cwd / "value.json").write_text("false", encoding="utf-8")
    (cwd / "lose-b").touch()
    # B's body is lost after its effect while every renewal exchange was
    # acknowledged, so no completion is unconfirmed. As on SQLite, the
    # unconfigured scalar worker leaves B's fence to expiry, finishes D, and
    # the run reports the durable frontier with exit 2: B held, C blocked.
    # (An unacknowledged exchange would instead exit 2 without a report.)
    expected = {
        "A": ("succeeded", False),
        "B": ("held", NO_VALUE),
        "C": ("blocked", NO_VALUE),
        "D": ("succeeded", -9),
        "Gate": ("succeeded", 17),
    }
    lost = check_report(
        journey.command(
            "lose B after its effect", journey.run_args(source), cwd=cwd, env=env, code=2
        ),
        expected,
    )
    check_effects(cwd, dict.fromkeys(("A", "B", "D", "Gate"), 1))
    retained = journey.snapshot(parent)
    inspected = check_report(
        journey.command(
            "inspect held B", [journey.flow, "inspect", "--postgres"], cwd=cwd, env=env
        ),
        expected,
    )
    require(inspected == lost, "inspect differs from the loss run report")
    require(journey.snapshot(parent) == retained, "inspection changed source")
    # Expiry never admits a repeat: resume reports the same hold and runs
    # nothing. (Resume opens its own engine session, so it may write.)
    resumed = check_report(
        journey.command(
            "resume held B",
            [journey.flow, "resume", source, "--postgres", "--workers", "2"],
            cwd=cwd,
            env=env,
            code=1,
        ),
        expected,
    )
    require(resumed == lost, "resume changed the held report")
    check_effects(cwd, dict.fromkeys(("A", "B", "D", "Gate"), 1))
    retained = journey.snapshot(parent)
    effects = {p.stem: p.read_text().count("\n") for p in cwd.glob("*.effect")}
    imports = (cwd / "source-imports").read_bytes()
    (cwd / "lose-b").unlink()
    (cwd / "ready").touch()
    for mode in (["--dry-run"], ["--target-database", target]):
        require(
            not journey.command(
                "uncertain B cannot be rerun",
                [*cli(journey, source, ["B"]), *mode],
                cwd=cwd,
                env=env,
                code=2,
            ),
            "uncertainty refusal returned a report",
        )
    require(journey.snapshot(parent) == retained, "uncertainty refusal changed source")
    require(journey.snapshot(target) == empty, "uncertainty refusal changed target")
    require((cwd / "source-imports").read_bytes() == imports, "refusal imported source")
    check_effects(cwd, effects)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument(
        "--image", default="postgres:16.4", help="cached PostgreSQL 16 Docker image"
    )
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    docker = shutil.which("docker")
    if docker is None:
        parser.error("Docker with a cached PostgreSQL 16 image is required")

    try:
        with tempfile.TemporaryDirectory(prefix="rf-pg-rerun-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            require(
                len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                "set TMPDIR to a shorter path for Unix sockets",
            )
            journey = Journey(root, Path(docker).resolve())
            install(root, wheel, journey.env)  # Includes the passive import probe.
            with journey.server(args.image) as version:
                check_selection(journey, "cli", False, via_sdk=False)
                check_selection(journey, "sdk", None, via_sdk=True)
                check_uncertainty(journey)
                check_yaml_linked(
                    root, journey.flow, journey.flow.with_name("python"), journey.env,
                    postgres=journey, read_facts=partial(facts, journey),
                )
    except (
        AssertionError,
        KeyError,
        OSError,
        ValueError,
        subprocess.TimeoutExpired,
    ) as error:
        print(f"FAIL installed ordinary rerun (PostgreSQL): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed ordinary rerun (PostgreSQL {version}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
