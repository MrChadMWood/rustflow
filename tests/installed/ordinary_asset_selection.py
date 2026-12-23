"""Verify installed ordinary asset-producer selection on SQLite or socket-only PG16."""

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing, contextmanager
from pathlib import Path

from local_preview import (
    FIXTURES, NO_VALUE, ROOT, SENTINELS, check_report, command, require,
)
from ordinary_cancel import check_ack
from ordinary_postgres_artifact import check_effects
from ordinary_postgres_rerun import facts as pg_facts
from ordinary_repair import replace_once, snapshot as sqlite_snapshot
from ordinary_resume import lose_runner
from ordinary_rerun import check_plan, facts as sqlite_facts, install
from postgres_preview import Journey


@contextmanager
def offline(parent, pg):
    """Make the parent database unreachable while the linked target resumes."""
    if pg:
        pg.sql("postgres", f"ALTER DATABASE {parent} WITH ALLOW_CONNECTIONS false")
        try:
            yield
        finally:
            pg.sql("postgres", f"ALTER DATABASE {parent} WITH ALLOW_CONNECTIONS true")
    else:
        moved = [
            (path, path.with_name(f"offline-{path.name}"))
            for path in parent.parent.glob(f"{parent.name}*")
        ]
        for path, saved in moved:
            path.rename(saved)
        try:
            yield
            require(not list(parent.parent.glob(f"{parent.name}*")), "recreated parent")
        finally:
            for path, saved in moved:
                saved.rename(path)


SDK = """\
import json
import sys

from flow_sdk.local import rerun

source, parent, target = sys.argv[1:]
postgres = parent == "--postgres"
options = {"dry_run": True} if target == "--dry-run" else {
    ("target_database" if postgres else "db"): target,
}
print(json.dumps(rerun(
    source, None if postgres else parent, ["side"], postgres=postgres,
    assets=(key for key in (
        "namespace:key", "namespace:sibling", "namespace:auxiliary",
    )),
    include_downstream=True, include_upstream=True, **options,
)))
"""


def check_journey(root, flow, python, env, pg=None):
    cwd, operator = root / "work", root / "operator"
    cwd.mkdir()
    operator.mkdir()
    parent, target, interrupted = (
        f"asset_{name}" if pg else cwd / f"{name}.sqlite"
        for name in ("parent", "target", "interrupted")
    )
    if pg:
        for db in (parent, target, interrupted):
            pg.sql("postgres", f"CREATE DATABASE {db}")

    def db_env(db):
        return pg.flow_env(db) if pg else env

    def storage(db):
        return ["--postgres"] if pg else ["--db", db]

    def destination(db):
        return ["--target-database", db] if pg else storage(db)

    def snapshot(db):
        return pg.snapshot(db) if pg else sqlite_snapshot(db)

    def interrupted_snapshot():
        if pg:
            return snapshot(interrupted)
        # Opening a writer after runner loss can checkpoint WAL bytes even
        # when it refuses the operation. Compare logical state in that case.
        sqlite_snapshot(interrupted)
        with closing(sqlite3.connect(interrupted.as_uri() + "?mode=ro", uri=True)) as con:
            con.execute("BEGIN")
            return tuple(con.iterdump())

    def empty(db):
        return snapshot(db) if pg else tuple(cwd.glob(f"{db.name}*"))

    def facts(db):
        return pg_facts(pg, db) if pg else sqlite_facts(db)

    def invoke(label, argv, *, db=parent, code=0, at=cwd):
        if pg:
            return pg.command(label, argv, cwd=at, env=db_env(db), code=code)
        return command(label, argv, at, env, code=code)

    def inspect(db):
        return json.loads(
            invoke("passive inspect", [flow, "inspect", *storage(db)], db=db, at=operator)
        )

    source, imports = cwd / "dag.py", cwd / "source-imports"
    exact = (FIXTURES / "asset_selection.py").read_bytes()
    drifted = replace_once(exact, b'"namespace:sibling"', b'"namespace:changed"')
    source.write_bytes(exact)
    expected = {
        "a_producer": ("succeeded", 41),
        "auxiliary": ("succeeded", 7),
        "b_held": ("succeeded", None),
        "side": ("succeeded", None),
        "z_consumer": ("succeeded", 42),
    }
    parent_report = invoke("run original DAG", [flow, "run", source, *storage(parent)])
    check_report(parent_report, {**expected, "retained": ("succeeded", False)})
    identity, run, revision, receipts = facts(parent)
    require(receipts.keys() == {*expected, "retained"}, "wrong original receipt set")
    parent_before = snapshot(parent)
    effects = dict.fromkeys((expected.keys() - {"b_held"}) | {"retained", "b_held_complete"}, 1)
    imported = imports.read_bytes()
    require(imported, "import probe did not observe original execution")
    check_effects(cwd, effects)
    (cwd / "different-retained").touch()  # Re-executing upstream would now return True.

    origin = ["--postgres"] if pg else ["--from-db", parent]
    base = [flow, "rerun", source, *origin, "--workers", "1"]
    single = [*base, "--asset", "namespace:key"]
    closure = ["--include-downstream", "--include-upstream"]
    mixed = [
        *single, "--asset", "namespace:sibling", "--asset", "namespace:auxiliary",
        "--task", "side", *closure,
    ]
    sdk = [python, "-I", "-c", SDK, source, "--postgres" if pg else parent]
    unused = {db: empty(db) for db in (target, interrupted)}

    def passive(label):
        require(imports.read_bytes() == imported, f"{label}: imported task source")
        check_effects(cwd, effects)

    def no_target(label):
        require(
            all(empty(db) == saved for db, saved in unused.items()),
            f"{label}: initialized target",
        )
        require(snapshot(parent) == parent_before, f"{label}: changed original history")
        passive(label)

    def refuse(label, argv, expected_error, *, db=parent):
        result = subprocess.run(argv, cwd=cwd, env=db_env(db), capture_output=True, timeout=120)
        for token in (pg.sentinels if pg else SENTINELS):
            require(
                token.encode() not in result.stdout and token.encode() not in result.stderr,
                f"{label}: leaked a sentinel",
            )
        require(result.returncode == 2, f"{label}: expected exit 2, got {result.returncode}")
        require(not result.stdout, f"{label}: returned a report")
        require(expected_error.encode() in result.stderr, f"{label}: wrong refusal reason")

    def refuse_rerun(label, argv, expected_error):
        for mode in (["--dry-run"], destination(target)):
            refuse(label, [*argv, *mode], expected_error)
            no_target(label)

    # Exercise duplicate declarations on a fresh run (not a source-digest
    # mismatch during rerun), with both otherwise valid producers present.
    source.write_bytes(replace_once(exact, b'"namespace:side"', b'"namespace:key"'))
    refuse(
        "duplicate producer", [flow, "run", source, *storage(target)],
        "asset key has multiple producers", db=target,
    )
    no_target("duplicate producer")
    source.write_bytes(drifted)
    refuse_rerun(
        "sibling declaration drift with requested key still present", single,
        "rerun source does not match the retained DAG",
    )
    source.write_bytes(exact)
    repair = cwd / "repair.py"
    repair.write_bytes(drifted)
    refuse_rerun(
        "repair cannot change asset declarations",
        [*single, "--task", "a_producer", "--repair-task", "a_producer", "--repair-source", repair],
        "changes confined to exactly those bodies",
    )
    repair.unlink()
    refuse_rerun(
        "unknown asset alongside a real key", [*single, "--asset", "namespace:missing"],
        "no declared producer for asset namespace:missing",
    )

    sibling_impact = {"namespace:key": "a_producer", "namespace:sibling": "a_producer"}
    closure_impact = {
        **sibling_impact, "namespace:barrier": "b_held", "namespace:report": "z_consumer",
    }
    reused = {"a_producer": {"retained": receipts["retained"]}}
    closure_reused = {**reused, "z_consumer": reused["a_producer"]}

    def preview(argv, selected, retained, requested, affected):
        dry = json.loads(invoke("preview declared asset producers", [*argv, "--dry-run"]))
        base_plan = {**dry, "rerun": dry["rerun"].copy()}
        require(
            base_plan["rerun"].pop("asset_selection")
            == {"requested": requested, "affected": affected},
            "wrong requested/affected assets; declarations are not materializations",
        )
        check_plan(base_plan, identity, revision, selected, retained)
        return dry

    preview(single, ["a_producer"], reused, ["namespace:key"], sibling_impact)
    preview([*base, "--task", "a_producer"], ["a_producer"], reused, [], sibling_impact)
    restart = [*single, *closure]
    closed = preview(
        restart, ["a_producer", "b_held", "z_consumer"], closure_reused,
        ["namespace:key"], closure_impact,
    )
    # Keep source topological order: independent roots precede a_producer.
    combined = preview(
        mixed, ["auxiliary", "side", "a_producer", "b_held", "z_consumer"], closure_reused,
        ["namespace:auxiliary", "namespace:key", "namespace:sibling"],
        {**closure_impact, "namespace:auxiliary": "auxiliary", "namespace:side": "side"},
    )
    require(
        json.loads(invoke("SDK dry run", [*sdk, "--dry-run"])) == combined,
        "SDK preview differs",
    )
    no_target("dry runs")

    def linked(report, plan, tasks):
        rows = report.copy()
        require(rows.pop("rerun") == plan["rerun"], "linked report changed pinned lineage")
        check_report(json.dumps(rows), tasks)

    def target_facts(db, plan, tasks):
        deployment, target_run, target_revision, accepted = facts(db)
        require(
            deployment["namespace"] == identity["namespace"]
            and deployment["incarnation"] != identity["incarnation"]
            and target_run == run and target_revision == plan["rerun"]["revision"]
            and accepted.keys() == set(tasks),
            "wrong linked identity or accepted receipts",
        )
        return deployment, accepted

    complete = json.loads(invoke("execute mixed asset/task selection through SDK", [*sdk, target]))
    linked(complete, combined, expected)
    complete_id, _ = target_facts(target, combined, expected)
    for name in ("a_producer", "auxiliary", "b_held_complete", "side", "z_consumer"):
        effects[name] += 1
    check_effects(cwd, effects)

    def hold():
        check_ack(
            invoke(
                "fence live barrier", [flow, "cancel", "b_held", *storage(interrupted)],
                db=interrupted, at=operator,
            ),
            "b_held", "held",
        )
        require(not (cwd / "late_return.effect").exists(), "body passed closed gate")

    # One worker accepts a_producer then holds b_held before z_consumer starts.
    (cwd / "arm").touch()
    lose_runner([*restart, *destination(interrupted)], cwd, db_env(parent), flow, hold)
    effects["a_producer"] += 1
    effects.update(b_held=1, late_return=1)
    imported = imports.read_bytes()
    passive("interrupted execution")
    interrupted_before = interrupted_snapshot()
    before = inspect(interrupted)
    held = {"a_producer": expected["a_producer"], "b_held": ("held", NO_VALUE)}
    linked(before, closed, {**held, "z_consumer": ("pending", NO_VALUE)})
    target_id, accepted_before = target_facts(interrupted, closed, ["a_producer"])
    require(target_id != complete_id, "distinct targets share an incarnation")
    require(interrupted_snapshot() == interrupted_before, "inspection changed interrupted target")
    resume = [flow, "resume-linked", source, *storage(interrupted)]
    with offline(parent, pg):
        source.write_bytes(drifted)
        refuse("resume with declaration drift", resume, "exact original", db=interrupted)
        require(interrupted_snapshot() == interrupted_before, "refusal changed interrupted target")
        passive("resume refusal")
        source.write_bytes(exact)
        resumed = json.loads(
            invoke("resume exact asset selection without parent", resume, db=interrupted, code=1)
        )
        linked(resumed, closed, {**held, "z_consumer": expected["z_consumer"]})
        final_id, accepted = target_facts(interrupted, closed, ["a_producer", "z_consumer"])
        require(
            final_id == target_id and accepted["a_producer"] == accepted_before["a_producer"]
            and all(resumed["tasks"][name] == before["tasks"][name] for name in held),
            "restart replaced the target or changed accepted/held task history",
        )
    effects["z_consumer"] += 1

    imported = imports.read_bytes()
    source.unlink()
    reports = {parent: json.loads(parent_report), target: complete, interrupted: resumed}
    for db, report in reports.items():
        durable = snapshot(db)
        require(inspect(db) == report, "source-free inspect did not retain report and lineage")
        require(snapshot(db) == durable, "source-free inspect changed durable history")
    require(snapshot(parent) == parent_before, "linked commands wrote original history")
    require(not any(operator.iterdir()), "operator commands created local files")
    passive("source-free reopen")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", help="use disposable socket-only PG16")
    parser.add_argument("--image", default="postgres:16.4", help="cached image for --postgres")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")

    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-asset-select-") as tmp:
            root = Path(tmp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            if args.postgres:
                docker = shutil.which("docker")
                require(docker is not None, "Docker with a cached PostgreSQL 16 image is required")
                require(
                    len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                    "set TMPDIR to a shorter path for Unix sockets",
                )
                pg = Journey(root, Path(docker).resolve())
                flow, python = install(root, wheel, pg.env)
                with pg.server(args.image) as version:
                    backend = f"PostgreSQL {version}"
                    check_journey(root, flow, python, pg.env, pg)
            else:
                env = {
                    "PATH": os.defpath,
                    "HOME": str(root),
                    "TMPDIR": str(root),
                    "LANG": "C.UTF-8",
                }
                flow, python = install(root, wheel, env)
                check_journey(root, flow, python, env)
    except (
        AssertionError, KeyError, OSError, sqlite3.Error, subprocess.TimeoutExpired, ValueError,
    ) as error:
        print(f"FAIL installed ordinary asset selection ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed ordinary asset selection ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
