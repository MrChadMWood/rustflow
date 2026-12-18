"""Verify passive copy of settled installed SQLite JSON placement history."""

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import ROOT, command, require
from ordinary_cancel import check_ack
from ordinary_objects import check_object
from ordinary_placed_json_cancel import read_cut
from ordinary_placed_json_retry import CLASSIFIED, Case
from ordinary_rerun import check_effects, install
from ordinary_resume import wait_for
from ordinary_retry import wait_until_eligible

CANCELLED = "cancelled_leaf"


def add_cancelled_leaf(case):
    # This leaf stays pending while the original JSON consumer is waiting
    # for its retry. Cancellation must precede admission on either backend.
    with case.source.open("a", encoding="utf-8") as source:
        source.write(f'\n@task(after=["recover"])\ndef {CANCELLED}():\n    record("{CANCELLED}")\n')
    case.tasks = (*case.tasks, CANCELLED)


def cancel_leaf(case, cut, cancel):
    before = cut()
    require(before["states"][CANCELLED] == ["ready", 0], "leaf must be unadmitted")
    source = case.source.read_bytes()
    case.source.unlink()
    try:
        check_ack(cancel(), CANCELLED, "cancelled_before_dispatch")
    finally:
        case.source.write_bytes(source)
    require(cut() == {**before, "states": {**before["states"], CANCELLED: ["cancelled", 0]}},
            "cancellation changed attempts, receipts or admission history")


def check_cancelled(report, cut):
    require(report["tasks"][CANCELLED] == {"status": "cancelled"}
            and cut["states"][CANCELLED] == ["cancelled", 0]
            and CANCELLED not in cut["attempts"] and CANCELLED not in cut["receipts"]
            and all(row[0] != CANCELLED for row in cut["retry"]),
            "the cancelled leaf gained dispatch or acceptance evidence")


def mutate_copy(source, target, sql, *, trigger=None):
    with (
        closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as reader,
        closing(sqlite3.connect(target)) as copy,
    ):
        reader.backup(copy)
        copy.execute("PRAGMA journal_mode=WAL")
        with copy:
            if trigger:
                (ddl,) = copy.execute("SELECT sql FROM sqlite_schema WHERE name=?", (trigger,)).fetchone()
                copy.execute(f"DROP TRIGGER {trigger}")
            require(copy.execute(sql).rowcount == 1, "fixture did not cross exactly one record")
            if trigger:
                copy.execute(ddl)


def check(case):
    target = case.cwd / "copy.sqlite"
    add_cancelled_leaf(case)

    def invoke(action, db=None, *, incarnation=None, cas=False, destination=None, code=0):
        argv = [case.flow, action, "--db", db or case.db]
        if incarnation is not None:
            argv.extend(("--expect-incarnation", incarnation))
        if cas:
            argv.extend(("--artifact-root", case.cas))
        if destination is not None:
            argv.extend(("--target-db", destination))
        raw = command(action, argv, case.cwd, case.env, code=code)
        if code:
            require(not raw, "a recovery refusal emitted a report")
            return None
        return json.loads(raw)

    def policies(db):
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as reader:
            return reader.execute("SELECT revision, snapshot FROM placement_policy ORDER BY revision").fetchall()

    release = case.cwd / "release"
    case.place()
    with subprocess.Popen(case.args("run"), cwd=case.cwd, env=case.env, stdout=subprocess.PIPE,
                          stderr=subprocess.PIPE) as original:
        try:
            wait_for(case.cwd / "started", original)
            with closing(sqlite3.connect(case.db.as_uri() + "?mode=ro", uri=True)) as db:
                namespace, incarnation = db.execute(
                    "SELECT namespace, incarnation FROM deployment"
                ).fetchone()
            live = case.native()
            invoke("recovery-status", code=2)
            invoke("recovery-deactivate", incarnation=incarnation, code=2)
            require(case.native() == live, "recovery rewrote an admitted attempt")
        finally:
            release.touch()
        raw, stderr = original.communicate(timeout=20)
        require(original.returncode == 1, f"expected a retry after release: {stderr!r}")
    waiting = json.loads(raw)["tasks"]["recover"]
    require(waiting["status"] == "retry_waiting", "no native retry to retain")
    invoke("recovery-deactivate", incarnation=incarnation, code=2)
    cancel_leaf(case, lambda: read_cut(None, case.db, False),
                lambda: command("cancel the idle leaf", [case.flow, "cancel", CANCELLED, "--db", case.db],
                                case.cwd, case.env))
    wait_until_eligible(waiting["eligible_at_ms"], max_delay_ms=1000)

    case.place(1)
    completed = case.report("resume", code=1)
    cut = read_cut(None, case.db, False)
    check_cancelled(completed, cut)
    require(completed["placement_revision"] == 2, "expected two installed policy revisions")
    check_effects(case.cwd, {"producer": 1, "recover": 2, "consumer": 1})
    retained = case.native()
    admitted_policies = policies(case.db)
    blob = check_object(completed["tasks"]["producer"], "json", case.cas)
    check_object(completed["tasks"]["recover"], "json", case.cas)
    require(len(retained["failures"]) == 1, "no settled retry history")
    active = {"version": 1, "namespace": namespace, "incarnation": incarnation, "active": True}
    inactive = {**active, "active": False}
    require(invoke("recovery-status") == active, "wrong original recovery authority")
    invoke("recovery-deactivate", incarnation="stale", code=2)
    invoke("recovery-validate", incarnation=incarnation, cas=True, code=2)
    invoke("recovery-copy", incarnation=incarnation, cas=True, destination=target, code=2)
    require(not target.exists() and invoke("recovery-status") == active,
            "active copy or stale owner changed authority")
    require(invoke("recovery-deactivate", incarnation=incarnation) == inactive,
            "deactivation failed to fence the source")
    require(case.native() == retained and read_cut(None, case.db, False) == cut,
            "deactivation changed receipts, policy or admissions")

    def copy(*, db=None, expected=incarnation, cas=True, code=0):
        report = invoke("recovery-copy", db, incarnation=expected, cas=cas, destination=target, code=code)
        if code:
            require(not target.exists(), "unconfirmed copy published a database")
        return report

    copy(expected="stale", code=2)
    copy(cas=False, code=2)
    original_bytes = blob.read_bytes()
    offline = case.cwd / "original-bytes"
    blob.rename(offline)
    try:
        copy(code=2)
        blob.write_bytes(bytes([original_bytes[0] ^ 1]) + original_bytes[1:])
        blob.chmod(0o400)
        copy(code=2)
    finally:
        offline.replace(blob)

    # Copy can use neither original source text nor its placement file.
    source, policy = case.source.read_bytes(), case.policy.read_bytes()
    case.source.unlink()
    case.policy.unlink()
    require(copy() == inactive and invoke("recovery-status", target) == inactive,
            "copy was not published under the original inactive authority")
    inode = target.stat().st_ino
    invoke("recovery-copy", incarnation=incarnation, cas=True, destination=target, code=2)
    require(target.stat().st_ino == inode, "repeat copy replaced the target")
    invoke("recovery-validate", target, incarnation=incarnation, code=2)
    invoke("recovery-validate", target, incarnation="stale", cas=True, code=2)
    target.chmod(0o400)
    require(invoke("recovery-validate", target, incarnation=incarnation, cas=True) == inactive,
            "read-only validation failed")
    target.chmod(0o600)
    # This copy stays passive; ordinary_restore_activation.py covers
    # deliberate activation under a fresh incarnation.
    invoke("recovery-activate", target, incarnation="stale", cas=True, code=2)

    for name, sql, trigger in (
        ("crossed-admission", "UPDATE attempt SET placement_revision=2 WHERE task='producer'", None),
        ("crossed-receipt", "UPDATE accepted SET digest='sha256:' || printf('%064d', 0) WHERE task='producer'", None),
        ("crossed-retry", "UPDATE preview_retry_failure SET eligible_at_ms=eligible_at_ms+1", None),
        ("crossed-object-pin", "UPDATE preview_object_plan SET digest='sha256:' || printf('%064d', 0)",
         "preview_object_plan_no_update"),
        ("dispatched-leaf", f"UPDATE invocation SET state='ready', epoch=1 WHERE task='{CANCELLED}'", None),
        ("wrong-cancelled-epoch", f"UPDATE invocation SET epoch=1 WHERE task='{CANCELLED}'", None),
    ):
        crossed = case.cwd / (name + ".sqlite")
        mutate_copy(target, crossed, sql, trigger=trigger)
        invoke("recovery-validate", crossed, incarnation=incarnation, cas=True, code=2)
        absent = case.cwd / (name + "-result.sqlite")
        invoke("recovery-copy", crossed, incarnation=incarnation, cas=True, destination=absent, code=2)
        require(not absent.exists(), "crossed history was published")

    # The database is not a CAS backup. Even after a valid copy, validation
    # must refuse when the retained object can no longer be verified.
    blob.rename(offline)
    try:
        invoke("recovery-validate", target, incarnation=incarnation, cas=True, code=2)
        blob.write_bytes(b"x" * len(original_bytes))
        blob.chmod(0o400)
        invoke("recovery-validate", target, incarnation=incarnation, cas=True, code=2)
    finally:
        offline.replace(blob)
    require(invoke("recovery-validate", target, incarnation=incarnation, cas=True) == inactive,
            "restored exact bytes did not verify")

    for db in (case.db, target):
        require(not case.source.exists() and not case.policy.exists(), "original source was still available")
        inspected = json.loads(command("source-free retained outcomes",
                                       [case.flow, "inspect", "--db", db], case.cwd, case.env))
        require(inspected == completed and read_cut(None, db, False) == cut and policies(db) == admitted_policies,
                "passive inspection changed the cancellation, receipts or admission cut")

    case.source.write_bytes(source)
    case.policy.write_bytes(policy)
    case.place(2)
    original_db = case.db
    try:
        for db in (original_db, target):
            case.db = db
            command("inactive resume refused", case.args("resume"), case.cwd, case.env, code=2)
            require(case.native() == retained, "copy or forbidden resume changed retained history")
            require(case.report("inspect") == completed, "inspection lost accepted values")
            require(invoke("recovery-status", db) == inactive, "recovery activated a file")
    finally:
        case.db = original_db
    require(blob.read_bytes() == original_bytes, "recovery changed original CAS bytes")
    check_effects(case.cwd, {"producer": 1, "recover": 2, "consumer": 1})


def check_hold(case):
    case.place()
    case.refuse("run", b"exchange did not complete safely")
    ack = command("hold the unresolved dispatch", [case.flow, "cancel", "recover", "--db", case.db],
                  case.cwd, case.env)
    check_ack(ack, "recover", "held")
    with closing(sqlite3.connect(case.db.as_uri() + "?mode=ro", uri=True)) as db:
        (incarnation,) = db.execute("SELECT incarnation FROM deployment").fetchone()
    before = read_cut(None, case.db, False)
    for args in (["recovery-status"], ["recovery-deactivate", "--expect-incarnation", incarnation]):
        require(not command(args[0], [case.flow, *args, "--db", case.db], case.cwd, case.env, code=2),
                "a held graph emitted a recovery report")
    with closing(sqlite3.connect(case.db.as_uri() + "?mode=ro", uri=True)) as db:
        require(db.execute("SELECT active FROM deployment").fetchone() == (1,), "held source was fenced")
    require(read_cut(None, case.db, False) == before, "recovery changed a held cut")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    wheel = parser.parse_args().wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use Linux CPython compatible with the stock wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside the checkout")
    with tempfile.TemporaryDirectory(prefix="rf-placed-json-copy-") as scratch:
        root = Path(scratch).resolve()
        require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        flow, python = install(root, wheel, env)
        body = CLASSIFIED.replace("count == 2", "count == 1").replace("count <= 2", "count == 1")
        check(Case(root / "copy", flow, python, env, {"delay_ms": 1000}, body))
        check_hold(Case(root / "held", flow, python, env, {"delay_ms": 1000}, "    __import__('os')._exit(23)"))
    print(f"PASS installed passive configured SQLite JSON copy, cancellation and validation: {wheel}")


if __name__ == "__main__":
    main()
