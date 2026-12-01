"""Verify installed multi-task repair and exact restart on SQLite or socket-only PG16."""

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing, contextmanager
from pathlib import Path

from local_preview import FIXTURES, NO_VALUE, ROOT, check_report, command, require
from ordinary_artifact_recompute import check_artifact
from ordinary_cancel import check_ack
from ordinary_postgres_artifact import check_effects
from ordinary_postgres_rerun import facts as pg_facts
from ordinary_repair import replace_once, snapshot as sqlite_snapshot
from ordinary_resume import lose_runner
from ordinary_rerun import check_plan, facts as sqlite_facts, install
from postgres_preview import Journey

PAYLOAD = bytes(range(256)) * 8
REPAIR = ("B", "C")
NEW_B = b"""\
    if a is not False:
        raise AssertionError("B did not receive exact retained False")
    return 41
"""
NEW_C = """\
    if type(b) is not int or b != 41:
        raise AssertionError("C did not receive repaired B's outcome")
    if type(data) is not bytes or data != bytes(range(256)) * 8:
        raise AssertionError("Réparation did not receive exact retained bytes")
    return b + len(data)
""".encode("utf-8")
SDK = """\
import json
import sys

from flow_sdk.local import rerun

source, parent, edit, target, cas = sys.argv[1:]
postgres = parent == "--postgres"
options = {"dry_run": True} if target == "--dry-run" else {
    ("target_database" if postgres else "db"): target,
}
print(json.dumps(rerun(
    source, None if postgres else parent, (name for name in ("C", "B")),
    postgres=postgres, repair_tasks=(name for name in ("C", "B")),
    repair_source=edit, artifact_root=cas, **options,
)))
"""


def flags(option, names):
    return [part for name in names for part in (option, name)]


@contextmanager
def offline(parent, pg):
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


def check_journey(root, flow, python, env, pg=None):
    cwd, operator = root / "work", root / "operator"
    cwd.mkdir()
    operator.mkdir()
    parent, target, interrupted = (
        f"multi_repair_{name}" if pg else cwd / f"{name}.sqlite"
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
        # After SIGKILL, a refused writer may checkpoint existing WAL bytes.
        # Still scan raw files for leaks, but compare the durable schema and rows.
        sqlite_snapshot(interrupted)
        with closing(sqlite3.connect(interrupted.as_uri() + "?mode=ro", uri=True)) as con:
            con.execute("BEGIN")
            return tuple(con.iterdump())

    def facts(db):
        return pg_facts(pg, db) if pg else sqlite_facts(db)

    def invoke(label, argv, *, db=parent, code=0, at=cwd):
        if pg:
            return pg.command(label, argv, cwd=at, env=db_env(db), code=code)
        return command(label, argv, at, env, code=code)

    def empty(db):
        return snapshot(db) if pg else tuple(cwd.glob(f"{db.name}*"))

    def inspect(db):
        return json.loads(
            invoke(
                "inspect retained history", [flow, "inspect", *storage(db)],
                db=db, at=operator,
            )
        )

    source, edit = cwd / "original.py", cwd / "edited.py"
    imports, cas, input_bytes = (
        cwd / name for name in ("source-imports", "cas", "producer-input")
    )
    original = (FIXTURES / "multi_repair.py").read_bytes()
    edited = replace_once(
        original, b'    raise ValueError("original B deliberately fails")\n', NEW_B
    )
    edited = replace_once(edited, b"    return -1\n", NEW_C)
    source.write_bytes(original)
    edit.write_bytes(edited)
    cas.mkdir(mode=0o700)
    input_bytes.write_bytes(PAYLOAD)
    artifact = ["--artifact-root", cas]

    parent_report = json.loads(
        invoke(
            "run original branching DAG",
            [flow, "run", source, *storage(parent), *artifact], code=1,
        )
    )
    _, relative = check_artifact(
        parent_report,
        PAYLOAD,
        {
            "A": ("succeeded", False),
            "B": ("failed", NO_VALUE),
            "B_hold": ("blocked", NO_VALUE),
            "C": ("blocked", NO_VALUE),
            "D": ("succeeded", False),
        },
    )
    blob = cas / relative
    require(blob.read_bytes() == PAYLOAD, "wrong parent artifact bytes")
    require(inspect(parent) == parent_report, "reopened parent lost its original report")
    identity, run, revision, receipts = facts(parent)
    require(receipts.keys() == {"A", "D", "producer"}, "wrong parent accepted receipts")
    parent_before = snapshot(parent)
    imports_before = imports.read_bytes()
    require(imports_before, "import probe missed execution")
    effects = dict.fromkeys(("A", "B", "D", "producer"), 1)
    check_effects(cwd, effects)
    (cwd / "different-scalar").touch()
    input_bytes.write_bytes(PAYLOAD[::-1])  # Exact reuse, not recomputation of either producer.

    origin = ["--postgres"] if pg else ["--from-db", parent]
    rerun = [
        flow, "rerun", source, *origin, *artifact, "--workers", "1",
        *flags("--repair-task", REPAIR), "--repair-source", edit,
    ]
    select = [*rerun, *flags("--task", REPAIR)]
    with_hold = [*rerun, *flags("--task", (*REPAIR, "B_hold"))]
    sdk = [python, "-I", "-c", SDK, source, "--postgres" if pg else parent, edit]
    unused = {db: empty(db) for db in (target, interrupted)}

    def no_effects(label):
        require(imports.read_bytes() == imports_before, f"{label}: imported source")
        check_effects(cwd, effects)

    def refuse(label, argv):
        for mode in (["--dry-run"], destination(target)):
            require(not invoke(label, [*argv, *mode], code=2), f"{label}: returned a report")
            require(empty(target) == unused[target], f"{label}: initialized a target")
            require(snapshot(parent) == parent_before, f"{label}: wrote to parent")
            no_effects(label)

    refuse(
        "C was included by closure but not explicitly selected",
        [*rerun, "--task", "B", "--include-downstream"],
    )
    for label, old, new in (
        (
            "changed omitted producer body",
            b'return Path("producer-input").read_bytes()',
            b'return b"changed"',
        ),
        ("changed B input binding", b'inputs={"a": "A"}', b'inputs={"a": "D"}'),
    ):
        edit.write_bytes(replace_once(edited, old, new))
        refuse(label, select)
    edit.write_bytes(edited)

    reused = {"B": {"A": receipts["A"]}, "C": {"producer": receipts["producer"]}}
    pin = {
        "tasks": list(REPAIR),
        "source_digest": "sha256:" + hashlib.sha256(edited).hexdigest(),
    }

    def preview(argv, selected):
        dry = json.loads(invoke("CLI preview", [*argv, "--dry-run"]))
        base = {**dry, "rerun": dry["rerun"].copy()}
        require(base["rerun"].pop("repair") == pin, "wrong changed-task or source pin")
        check_plan(base, identity, revision, selected, reused)
        return dry

    dry = preview(select, list(REPAIR))
    require(
        json.loads(invoke("SDK preview", [*sdk, "--dry-run", cas])) == dry,
        "SDK and CLI disagree",
    )
    held_preview = preview(with_hold, ["B", "B_hold", "C"])
    require(
        all(empty(db) == before for db, before in unused.items()),
        "preview initialized a target",
    )
    require(snapshot(parent) == parent_before, "preview wrote to parent")
    no_effects("preview")

    def linked_report(report, expected, plan):
        tasks = report.copy()
        require(tasks.pop("rerun") == plan["rerun"], "report changed pinned lineage")
        check_report(json.dumps(tasks), expected)

    b_ok, c_ok = ("succeeded", 41), ("succeeded", 41 + len(PAYLOAD))
    complete = json.loads(invoke("SDK repair", [*sdk, target, cas]))
    linked_report(complete, {"B": b_ok, "C": c_ok}, dry)
    effects.update(B=2, C=1)
    check_effects(cwd, effects)
    require(inspect(target) == complete, "reopened target differs from repair report")

    def target_receipts(db, plan, expected):
        target_id, target_run, target_revision, accepted = facts(db)
        require(
            target_run == run
            and target_revision == plan["rerun"]["revision"]
            and target_id["namespace"] == identity["namespace"]
            and target_id["incarnation"] != identity["incarnation"]
            and accepted.keys() == expected,
            "wrong linked target identity or accepted receipts",
        )
        return target_id, accepted

    complete_id, _ = target_receipts(target, dry, {"B", "C"})

    def hold():
        ack = invoke(
            "fence live body", [flow, "cancel", "B_hold", *storage(interrupted)],
            db=interrupted, at=operator,
        )
        check_ack(ack, "B_hold", "held")
        require(not (cwd / "late_return.effect").exists(), "body passed closed gate")

    # After B commits, the one-worker runner dispatches B_hold before C.
    lose_runner(
        [*with_hold, *destination(interrupted)],
        cwd, db_env(parent), flow, hold, held_task="B_hold",
    )
    effects.update(B=3, B_hold=1, late_return=1)
    check_effects(cwd, effects)
    before = inspect(interrupted)
    held = {"B": b_ok, "B_hold": ("held", NO_VALUE)}
    linked_report(before, {**held, "C": ("pending", NO_VALUE)}, held_preview)
    interrupted_id, accepted_before = target_receipts(interrupted, held_preview, {"B"})
    require(interrupted_id != complete_id, "distinct targets share an incarnation")
    require(snapshot(parent) == parent_before, "repair or interruption wrote parent history")
    interrupted_before = interrupted_snapshot()
    imports_before = imports.read_bytes()

    resume = [flow, "resume-linked", source, *storage(interrupted), *artifact]
    resume_with_edit = [*resume, "--repair-source", edit]

    def refuse_resume(label, argv):
        require(not invoke(label, argv, db=interrupted, code=2), f"{label}: returned a report")
        require(interrupted_snapshot() == interrupted_before, f"{label}: wrote target state")
        no_effects(label)

    with offline(parent, pg):
        refuse_resume("missing repair argument", resume)
        source.write_bytes(original + b"\n# unchanged declarations, different bytes\n")
        refuse_resume("changed original source", resume_with_edit)
        source.write_bytes(original)
        edit.write_bytes(
            replace_once(edited, b"return b + len(data)", b"return b + len(data) + 1")
        )
        refuse_resume("different valid B/C repair", resume_with_edit)
        edit.write_bytes(edited)
        resumed = json.loads(
            invoke("resume exact repair without parent", resume_with_edit, db=interrupted, code=1)
        )
        linked_report(resumed, {**held, "C": c_ok}, held_preview)
        require(
            all(resumed["tasks"][name] == before["tasks"][name] for name in held),
            "resume changed accepted or held task history",
        )
        final_id, accepted = target_receipts(interrupted, held_preview, {"B", "C"})
        require(
            final_id == interrupted_id and accepted["B"] == accepted_before["B"],
            "resume replaced target identity or the accepted B receipt",
        )
    effects["C"] += 1
    require(blob.read_bytes() == PAYLOAD, "repair changed the original artifact")

    imports_before = imports.read_bytes()
    source.unlink()
    edit.unlink()
    for db, expected in ((parent, parent_report), (target, complete), (interrupted, resumed)):
        retained = snapshot(db)
        require(inspect(db) == expected, "source-free inspect changed report")
        require(snapshot(db) == retained, "source-free inspect changed durable history")
    require(snapshot(parent) == parent_before, "parent history changed")
    require(not any(operator.iterdir()), "operator commands created local files")
    no_effects("source-free inspect")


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
        with tempfile.TemporaryDirectory(prefix="rf-multi-repair-") as tmp:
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
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
        ValueError,
    ) as error:
        print(f"FAIL installed ordinary multi-task repair ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed ordinary multi-task repair ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
