"""Verify source-free ordinary artifact restoration against an installed wheel."""

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

from local_preview import ROOT, check_report, command, db_snapshot, require
from ordinary_artifact import DAG, PAYLOAD, SCALARS, check_original
from ordinary_rerun import check_effects, check_plan, facts, install

SDK = """\
import json
import sys
from pathlib import Path

from flow_sdk.local import LocalCommandError, restore_artifact

task, file, db, root = sys.argv[1:]
try:
    report = restore_artifact(task, Path(file), Path(db), artifact_root=Path(root))
except LocalCommandError as error:
    print(error, file=sys.stderr)
    sys.exit(2)
print(json.dumps(report))
"""


def check_journey(cwd, flow, python, env):
    def invoke(label, argv, *, code=0):
        return command(label, argv, cwd, env, code=code)

    source = cwd / "dag.py"
    source.write_text(DAG, encoding="utf-8")
    producer_input = cwd / "producer-input"
    producer_input.write_bytes(PAYLOAD)
    parent = cwd / "parent.sqlite"
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    original = json.loads(
        invoke(
            "seed failed run with an accepted artifact",
            [flow, "run", source, "--db", parent, "--artifact-root", cas],
            code=1,
        )
    )
    relative_blob = check_original(original)
    blob = cas / relative_blob
    identity, _, revision, receipts = facts(parent)
    require(receipts.keys() == {"producer", *SCALARS}, "incorrect parent successes")
    retained = db_snapshot(parent, ignore_empty_wal=True)
    effects = {"producer": 1, "consumer": 1, "verified": 1}

    def unchanged(label):
        require(
            db_snapshot(parent, ignore_empty_wal=True) == retained,
            f"{label} changed the parent database or journal",
        )
        check_effects(cwd, effects)

    def cas_entries():
        return {path.relative_to(cas) for path in cas.rglob("*")}

    present = cas_entries()
    absent = present - {relative_blob}
    backup = cwd / "external backup.bin"
    backup.write_bytes(blob.read_bytes())
    require(backup.read_bytes() == PAYLOAD, "backup does not contain the accepted bytes")
    blob.unlink()

    producer_input.unlink()  # Recomputing the producer would now fail.
    (cwd / "ready").touch()
    target = cwd / "target.sqlite"
    rerun = [
        flow,
        "rerun",
        source,
        "--from-db",
        parent,
        "--task",
        "consumer",
        "--artifact-root",
        cas,
    ]
    require(
        not invoke("rerun while blob is missing", [*rerun, "--db", target], code=2),
        "missing blob refusal returned a report",
    )
    require(not list(cwd.glob(f"{target.name}*")), "refusal created a rerun target")
    unchanged("missing blob refusal")
    source.unlink()  # All restore operations run with no DAG or producer input.

    def cli(file=backup, *, task="producer", root=cas):
        return [
            flow, "artifact-restore", task, file, "--db", parent, "--artifact-root", root
        ]

    def sdk(file=backup):
        return [python, "-I", "-c", SDK, "producer", file, parent, cas]

    def refuse(label, argv, entries=absent):
        require(not invoke(label, argv, code=2), f"{label} returned a report")
        require(cas_entries() == entries, f"{label} changed CAS entries")
        unchanged(label)

    wrong_length = cwd / "short-backup"
    wrong_length.write_bytes(PAYLOAD[:-1])
    corrupt = bytes([PAYLOAD[0] ^ 1]) + PAYLOAD[1:]
    wrong_digest = cwd / "wrong-digest"
    wrong_digest.write_bytes(corrupt)
    alias = cwd / "backup-symlink"
    alias.symlink_to(backup)
    directory = cwd / "backup-directory"
    directory.mkdir()
    for label, argv in (
        ("wrong byte count", cli(wrong_length)),
        ("wrong digest at correct length via SDK", sdk(wrong_digest)),
        ("accepted scalar", cli(task="flag")),
        ("missing task", cli(task="unknown")),
        ("failed task", cli(task="consumer")),
        ("symlink to exact backup", cli(alias)),
        ("nonregular backup", cli(directory)),
        (
            "PostgreSQL backend",
            [
                flow,
                "artifact-restore",
                "producer",
                backup,
                "--postgres",
                "--artifact-root",
                cas,
            ],
        ),
    ):
        refuse(label, argv)

    empty_root = cwd / "uninitialized-cas"
    empty_root.mkdir(mode=0o700)
    refuse("root without the existing workspace namespace", cli(root=empty_root))
    require(not list(empty_root.iterdir()), "restore initialized a new CAS namespace")

    # Use an otherwise valid slot with different bytes. Restore cannot repair it
    # in place or unlink and replace it, despite being given the exact backup.
    blob.write_bytes(corrupt)
    blob.chmod(0o400)
    occupied = blob.stat()
    refuse("corrupt occupied slot", cli(), present)
    after = blob.stat()
    require(
        blob.read_bytes() == corrupt
        and (after.st_ino, after.st_mode, after.st_mtime_ns)
        == (occupied.st_ino, occupied.st_mode, occupied.st_mtime_ns),
        "restore changed a corrupt occupied slot",
    )

    expected = {
        "version": 1,
        "task": "producer",
        "artifact": original["tasks"]["producer"]["artifact"],
    }
    for label, argv in (
        ("source-free CLI restore", cli()),
        ("source-free SDK restore", sdk()),
    ):
        blob.unlink()
        require(cas_entries() == absent, f"{label} did not start with missing bytes")
        report = json.loads(invoke(label, argv))
        require(
            type(report["version"]) is int and report == expected,
            f"{label} returned the wrong artifact report: {report!r}",
        )
        require(cas_entries() == present, f"{label} wrote outside the expected CAS slot")
        require(blob.read_bytes() == PAYLOAD, f"{label} did not recover exact bytes")
        require(backup.read_bytes() == PAYLOAD, f"{label} changed the backup")
        unchanged(label)

    backup.unlink()  # Rerun must consume the restored CAS object, not the backup.
    source.write_text(DAG, encoding="utf-8")
    lineage = check_plan(
        json.loads(invoke("preview restored reuse", [*rerun, "--dry-run"])),
        identity,
        revision,
        ["consumer"],
        {"consumer": receipts},
    )
    unchanged("rerun preview")
    executed = json.loads(
        invoke("rerun with restored artifact", [*rerun, "--db", target])
    )
    report = executed.copy()
    require(report.pop("rerun") == lineage, "rerun did not bind the original receipts")
    check_report(json.dumps(report), {"consumer": ("succeeded", len(PAYLOAD))})
    effects.update(consumer=2, verified=2)
    require(blob.read_bytes() == PAYLOAD, "rerun changed the restored artifact")
    unchanged("successful rerun")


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
