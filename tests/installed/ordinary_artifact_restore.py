"""Verify source-free engine value restoration against an installed wheel.

An engine run keeps a stored value as one object in its store, named by the
digest of its encoded bytes. `flow artifact-restore` puts back an exact copy
of that object without the DAG and without running a task: it verifies the
copy's length and digest first, writes a missing object, atomically replaces
one that no longer verifies and leaves an intact one alone. It never writes
the deployment. A linked rerun then binds the restored bytes again.
"""

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

from local_preview import NO_VALUE, ROOT, command, require
from ordinary_artifact import (
    ENGINE_DAG, ENGINE_PAYLOAD, ENGINE_SCALARS, ENGINE_SDK, check_engine_original,
)
from ordinary_rerun import (
    EngineStore, check_decision, check_effects, check_engine_run, check_linked_facts, install,
)

SDK = """\
import json
import sys
from pathlib import Path

from flow_sdk.local import LocalCommandError, restore_artifact

task, file, db, root = sys.argv[1:]
try:
    report = restore_artifact(task, Path(file), Path(db), artifact_root=Path(root),
                              run_id="parent")
except LocalCommandError as error:
    print(error, file=sys.stderr)
    sys.exit(2)
print(json.dumps(report))
"""


def check_journey(cwd, flow, python, env):
    def invoke(label, argv, *, code=0, error=None):
        return command(label, argv, cwd, env, code=code, error=error)

    source = cwd / "dag.py"
    source.write_text(ENGINE_DAG, encoding="utf-8")
    producer_input = cwd / "producer-input"
    producer_input.write_bytes(ENGINE_PAYLOAD)
    db = cwd / "engine.sqlite"
    store = EngineStore(cwd, env, path=db)
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    original = json.loads(invoke(
        "seed failed run with a stored value",
        [python, "-I", "-c", ENGINE_SDK, "run", source, db, cas], code=1,
    ))
    blob = check_engine_original(original, cas)
    output = original["tasks"]["producer"]["outputs"]["return"]
    accepted = blob.read_bytes()
    identity, revision, receipts, _ = store.facts("parent")
    require(receipts.keys() == {"producer", *ENGINE_SCALARS}, "incorrect parent successes")
    retained = store.snapshot()
    effects = {"producer": 1, "consumer": 1, "verified": 1}

    def unchanged(label):
        require(store.snapshot() == retained, f"{label} changed the deployment")
        check_effects(cwd, effects)

    def cas_entries():
        return {path.relative_to(cas) for path in cas.rglob("*")}

    present = cas_entries()
    relative_blob = blob.relative_to(cas)
    absent = present - {relative_blob}
    backup = cwd / "external backup.bin"
    backup.write_bytes(accepted)
    blob.unlink()

    producer_input.unlink()  # Recomputing the producer would now fail.
    (cwd / "ready").touch()
    select = [flow, "rerun", source, "--db", db, "--parent", "parent", "--from", "consumer",
              "--artifact-root", cas]
    require(
        not invoke("rerun while the object is missing", [*select, "--run-id", "refused"],
                   code=2, error="RERUN_MISSING_PREREQUISITE"),
        "missing object refusal returned a report",
    )
    # The old form wrote a new database; the engine names its linked form.
    target = cwd / "target.sqlite"
    require(
        not invoke(
            "old rerun form on an engine deployment",
            [flow, "rerun", source, "--from-db", db, "--task", "consumer", "--db", target,
             "--artifact-root", cas],
            code=2, error="ENGINE_RERUN_FORM",
        ),
        "old rerun form returned a report",
    )
    require(not list(cwd.glob(f"{target.name}*")), "refusal created a rerun target")
    unchanged("missing object refusal")
    source.unlink()  # All restore operations run with no DAG or producer input.

    def cli(file=backup, *, task="producer", root=cas, extra=()):
        return [flow, "artifact-restore", task, file, "--db", db, "--artifact-root", root,
                *extra]

    def sdk(file=backup):
        return [python, "-I", "-c", SDK, "producer", file, db, cas]

    def refuse(label, argv, error, entries=absent):
        require(not invoke(label, argv, code=2, error=error), f"{label} returned a report")
        require(cas_entries() == entries, f"{label} changed store entries")
        unchanged(label)

    wrong_length = cwd / "short-backup"
    wrong_length.write_bytes(accepted[:-1])
    corrupt = bytes([accepted[0] ^ 1]) + accepted[1:]
    wrong_digest = cwd / "wrong-digest"
    wrong_digest.write_bytes(corrupt)
    alias = cwd / "backup-symlink"
    alias.symlink_to(backup)
    directory = cwd / "backup-directory"
    directory.mkdir()
    empty_root = cwd / "uninitialized-cas"
    empty_root.mkdir(mode=0o700)
    for label, argv, error in (
        ("wrong byte count", cli(wrong_length), "ENGINE_ARTIFACT_RESTORE_MISMATCH"),
        ("wrong digest at correct length via SDK", sdk(wrong_digest),
         "ENGINE_ARTIFACT_RESTORE_MISMATCH"),
        ("inline scalar", cli(task="flag"), "ENGINE_ARTIFACT_RESTORE_INLINE"),
        ("missing task", cli(task="unknown"), "ENGINE_ARTIFACT_RESTORE_TASK"),
        ("failed task", cli(task="consumer"), "ENGINE_ARTIFACT_RESTORE_NOT_ACCEPTED"),
        ("unknown slot", cli(extra=("--slot", "left")), "ENGINE_ARTIFACT_RESTORE_SLOT"),
        ("unknown run", cli(extra=("--run-id", "other")), "other"),
        ("symlink to exact backup", cli(alias), "ENGINE_ARTIFACT_RESTORE_MISMATCH"),
        ("nonregular backup", cli(directory), "ENGINE_ARTIFACT_RESTORE_MISMATCH"),
        ("uninitialized store", cli(root=empty_root), "ENGINE_ARTIFACT_RESTORE_STORE"),
    ):
        refuse(label, argv, error)
    require(not list(empty_root.iterdir()), "restore initialized a new store")
    no_dsn = {key: value for key, value in env.items() if key != "RUSTFLOW_POSTGRES_DSN"}
    require(
        not command("PostgreSQL without an endpoint",
                    [flow, "artifact-restore", "producer", backup, "--postgres",
                     "--artifact-root", cas], cwd, no_dsn, code=2),
        "PostgreSQL without an endpoint returned a report",
    )
    unchanged("PostgreSQL without an endpoint")

    expected = {
        "version": 1, "route": "engine", "run": "parent", "task": "producer",
        "slot": "return", "output": output,
    }

    def restored(label, argv, found):
        report = json.loads(invoke(label, argv))
        require(
            type(report["version"]) is int and report == {**expected, "found": found},
            f"{label} returned the wrong report: {report!r}",
        )
        require(cas_entries() == present, f"{label} wrote outside the expected object")
        require(blob.read_bytes() == accepted, f"{label} did not put back the exact bytes")
        require(backup.read_bytes() == accepted, f"{label} changed the backup")
        unchanged(label)

    for label, argv in (("source-free CLI restore", cli()), ("source-free SDK restore", sdk())):
        blob.unlink(missing_ok=True)
        require(cas_entries() == absent, f"{label} did not start with missing bytes")
        restored(label, argv, "missing")
    occupied = blob.stat()
    restored("restore over an intact object", cli(), "intact")
    require(blob.stat().st_ino == occupied.st_ino, "restore replaced an intact object")
    # An object that no longer verifies is replaced atomically from the copy.
    blob.chmod(0o600)
    blob.write_bytes(corrupt)
    blob.chmod(0o400)
    restored("restore over a corrupt object", cli(), "corrupt")

    backup.unlink()  # The rerun must consume the restored object, not the backup.
    source.write_text(ENGINE_DAG, encoding="utf-8")
    actions = {"consumer": ("run", "selected"), "producer": ("bind", "reused"),
               **{task: ("bind", "reused") for task in ENGINE_SCALARS}}
    dry = check_decision(json.loads(invoke("preview restored reuse", [*select, "--dry-run"])),
                         revision, receipts, actions)
    unchanged("rerun preview")
    reply = json.loads(invoke("rerun with the restored value", [*select, "--run-id", "target"]))
    require(reply["dry_run"] is False and reply["decision"] == dry,
            "the rerun took another decision than its plan")
    report = check_engine_run(reply["report"], {
        **ENGINE_SCALARS, "producer": ("succeeded", NO_VALUE),
        "consumer": ("succeeded", len(ENGINE_PAYLOAD)),
    })
    require(report["tasks"]["producer"]["outputs"] == original["tasks"]["producer"]["outputs"],
            "the bound producer is not the parent's exact bytes")
    check_linked_facts(store, "target", identity, revision, receipts, ["consumer"],
                       ["producer", *ENGINE_SCALARS])
    effects.update(consumer=2, verified=2)
    check_effects(cwd, effects)
    require(blob.read_bytes() == accepted, "rerun changed the restored object")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    wheel = parser.parse_args().wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-artifact-restore-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            env = {
                "PATH": os.defpath,
                "HOME": str(root),
                "TMPDIR": str(root),
                "LANG": "C.UTF-8",
            }
            flow, python = install(root, wheel, env)
            cwd = root / "restore"
            cwd.mkdir()
            check_journey(cwd, flow, python, env)
    except (
        AssertionError,
        KeyError,
        OSError,
        sqlite3.Error,
        subprocess.TimeoutExpired,
        ValueError,
    ) as error:
        print(f"FAIL installed ordinary artifact restore (SQLite): {error}", file=sys.stderr)
        return 1

    print(f"PASS installed ordinary artifact restore (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
