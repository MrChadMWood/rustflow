"""Verify source-free restoration of one SQLite materialization in an installed wheel."""

import argparse
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

from local_preview import ROOT, command, db_snapshot, require
from ordinary_materialization import ASSET, PAYLOAD, check_artifact, receipts
from ordinary_rerun import check_effects, install

OTHER = "namespace:other"
RESTORE = "artifact-restore-materialization"
SOURCE = '''\
"""Installed selected-rerun fixture: import probe 86d71120."""

from pathlib import Path

from flow_sdk.local import COMPLETED_EMPTY, task


@task(assets={assets!r}{options})
def producer({parameter}):
    with Path("producer.effect").open("ab") as effect:
        effect.write(b"producer\\n")
    {body}
'''
BRANCH = """\

@task(after=["producer"])
def downstream():
    with Path("downstream.effect").open("ab") as effect:
        effect.write(b"downstream\\n")
    return None
"""
SDK = """\
import json
import sys
from pathlib import Path

from flow_sdk.local import LocalCommandError, restore_materialization_artifact

asset, file, db, root = sys.argv[1:]
try:
    report = restore_materialization_artifact(
        asset, Path(file), Path(db), artifact_root=Path(root)
    )
except (LocalCommandError, ValueError) as error:
    print(error, file=sys.stderr)
    sys.exit(2)
print(json.dumps(report))
"""


def artifact_path(cas, artifact):
    return cas / artifact["workspace_id"] / f"blob-{artifact['blob_digest'][7:]}"


def fingerprint(path):
    info = path.lstat()
    return (info.st_ino, info.st_mode, info.st_size, info.st_mtime_ns, info.st_ctime_ns)


def cas_snapshot(cas):
    return {
        path.relative_to(cas): (
            fingerprint(path),
            path.read_bytes() if path.is_file() else None,
        )
        for path in (cas, *cas.rglob("*"))
    }


def check_journey(root, flow, python, env):
    operator = root / "operator"
    operator.mkdir()

    def invoke(label, argv, *, cwd=operator, code=0):
        return command(label, argv, cwd, env, code=code)

    def seed(
        label,
        *,
        assets=(ASSET,),
        body='return Path("producer-input").read_bytes()',
        flags=(),
        code=0,
        verb="materialize",
        subset=False,
        graph=False,
    ):
        cwd = root / label
        cwd.mkdir()
        source, producer_input, db, cas = (
            cwd / name for name in ("dag.py", "producer-input", "run.sqlite", "cas")
        )
        source.write_text(
            SOURCE.format(
                assets=list(assets),
                options=", subsettable=True" if subset else "",
                parameter="requested_asset" if subset else "",
                body=body,
            )
            + (BRANCH if graph else ""),
            encoding="utf-8",
        )
        producer_input.write_bytes(PAYLOAD)
        cas.mkdir(mode=0o700)
        cas_args = [] if "--completed-empty" in flags else ["--artifact-root", cas]
        report = json.loads(
            invoke(
                f"seed {label}",
                [flow, verb, source, "--db", db, *cas_args, *flags],
                cwd=cwd,
                code=code,
            )
        )
        source.unlink()
        producer_input.unlink()
        db.chmod(0o400)
        imports = (cwd / "source-imports").read_bytes()
        require(imports, f"{label}: source import probe did not run")
        effects = {"producer": 1, **({"downstream": 1} if graph else {})}
        check_effects(cwd, effects)
        durable = db_snapshot(db, ignore_empty_wal=True)
        metadata = fingerprint(db)

        def unchanged(operation):
            require(
                db_snapshot(db, ignore_empty_wal=True) == durable
                and fingerprint(db) == metadata,
                f"{operation}: changed the SQLite database or its durable journal",
            )
            require(
                not source.exists() and not producer_input.exists(),
                f"{operation}: recreated deleted source or input",
            )
            require(
                (cwd / "source-imports").read_bytes() == imports,
                f"{operation}: imported source",
            )
            check_effects(cwd, effects)
            require(not list(operator.iterdir()), f"{operation}: wrote operator files")

        return report, db, cas, unchanged

    def cli(db, cas, file, asset=ASSET):
        return [flow, RESTORE, asset, file, "--db", db, "--artifact-root", cas]

    def sdk(db, cas, file, asset=ASSET):
        return [python, "-I", "-c", SDK, asset, file, db, cas]

    def refuse(label, argv, cas, unchanged):
        before = cas_snapshot(cas)
        require(not invoke(label, argv, code=2), f"{label}: returned a restore report")
        require(
            cas_snapshot(cas) == before, f"{label}: changed CAS entries or contents"
        )
        unchanged(label)

    original, db, cas, unchanged = seed("single")
    evidence = original["materialization"]
    artifact = evidence["artifact"]
    check_artifact(artifact, cas)
    [(task, commit, succeeded, bundle, pending)] = receipts(db)
    [output] = bundle["outputs"]
    require(
        original["status"] == "succeeded"
        and task == "producer"
        and succeeded == 1
        and pending == 1
        and commit == evidence["commit"]
        and output["kind"] == "materialized"
        and output["artifact"] == artifact,
        "single-output seed did not accept the reported artifact and outbox entry",
    )
    blob = artifact_path(cas, artifact)
    present = {p.relative_to(cas) for p in cas.rglob("*")}
    backup = root / "exact backup.bin"
    backup.write_bytes(blob.read_bytes())
    backup_state = fingerprint(backup)
    blob.unlink()

    inspect = [flow, "inspect-materialization", ASSET, "--db", db]
    require(
        json.loads(invoke("inspect before restore", inspect)) == original,
        "loss of bytes changed accepted materialization evidence",
    )
    unchanged("inspect before restore")

    wrong_size = root / "wrong-size"
    wrong_size.write_bytes(PAYLOAD[:-1])
    oversized = root / "oversized-backup"
    oversized.write_bytes(PAYLOAD + b"x")
    corrupt = bytes([PAYLOAD[0] ^ 1]) + PAYLOAD[1:]
    wrong_digest = root / "wrong-digest"
    wrong_digest.write_bytes(corrupt)
    symlink = root / "backup-symlink"
    symlink.symlink_to(backup)
    missing_db = root / "missing.sqlite"
    empty_root = root / "unused-cas"
    empty_root.mkdir(mode=0o700)
    empty_before = cas_snapshot(empty_root)
    for label, argv in (
        ("wrong byte count", cli(db, cas, wrong_size)),
        ("backup beyond the 2 KiB limit", cli(db, cas, oversized)),
        ("wrong digest at accepted length via SDK", sdk(db, cas, wrong_digest)),
        ("missing backup", cli(db, cas, root / "missing-backup")),
        ("symlink backup", cli(db, cas, symlink)),
        ("unknown asset", cli(db, cas, backup, "namespace:missing")),
        ("task name is not an asset key", cli(db, cas, backup, "producer")),
        ("missing database", cli(missing_db, cas, backup)),
        ("uninitialized CAS root", cli(db, empty_root, backup)),
        (
            "PostgreSQL backend",
            [flow, RESTORE, ASSET, backup, "--postgres", "--artifact-root", cas],
        ),
    ):
        refuse(label, argv, cas, unchanged)
    require(not list(root.glob("missing.sqlite*")), "restore created a database file")
    require(cas_snapshot(empty_root) == empty_before, "restore changed an unused root")

    blob.write_bytes(corrupt)
    blob.chmod(0o400)
    refuse("corrupt occupied object", cli(db, cas, backup), cas, unchanged)
    blob.unlink()

    expected = {
        "version": 1,
        "task": task,
        "asset": ASSET,
        "commit": commit,
        "artifact": artifact,
    }
    for name, restore in (("CLI", cli), ("SDK", sdk)):
        require(not blob.exists(), f"{name} did not start with a missing object")
        for mode in ("missing", "existing"):
            label = f"source-free {name} restore ({mode})"
            before = cas_snapshot(cas)
            report = json.loads(invoke(label, restore(db, cas, backup)))
            require(
                type(report["version"]) is int and report == expected,
                f"{label}: wrong report: {report!r}",
            )
            require(blob.read_bytes() == PAYLOAD, f"{label}: wrong restored bytes")
            require(
                {p.relative_to(cas) for p in cas.rglob("*")} == present,
                f"{label}: did not restore only the accepted CAS object",
            )
            if mode == "existing":
                require(
                    cas_snapshot(cas) == before, f"{label}: did not reuse the object"
                )
            require(
                backup.read_bytes() == PAYLOAD and fingerprint(backup) == backup_state,
                f"{label}: changed the backup file",
            )
            unchanged(label)
        refuse(
            f"wrong backup with existing object via {name}",
            restore(db, cas, wrong_digest),
            cas,
            unchanged,
        )
        if name == "CLI":
            blob.unlink()
    require(
        json.loads(invoke("inspect after restore", inspect)) == original,
        "restore changed accepted materialization evidence",
    )
    unchanged("inspect after restore")

    # For every excluded route with accepted bytes, remove its selected blob and
    # supply an exact copy. A size/digest failure cannot masquerade as refusal.
    read = 'Path("producer-input").read_bytes()'
    for label, options in (
        ("ordinary run", {"verb": "run"}),
        ("failed materialization", {"body": "raise RuntimeError()", "code": 1}),
        ("single-output graph", {"graph": True}),
        (
            "single selected subset",
            {"assets": (OTHER, ASSET), "subset": True, "flags": ("--asset", ASSET)},
        ),
        (
            "multi-output batch",
            {
                "assets": (ASSET, OTHER),
                "body": f"return {{{ASSET!r}: {read}[:-1], {OTHER!r}: b'x'}}",
            },
        ),
        (
            "mixed batch",
            {
                "assets": (ASSET, OTHER),
                "flags": ("--empty-asset", OTHER),
                "body": f"return {{{ASSET!r}: {read}, {OTHER!r}: COMPLETED_EMPTY}}",
            },
        ),
        (
            "completed-empty",
            {"flags": ("--completed-empty",), "body": "return COMPLETED_EMPTY"},
        ),
    ):
        seeded, db, cas, unchanged = seed(label.replace(" ", "-"), **options)
        if label == "ordinary run":
            row = seeded["tasks"]["producer"]
            require(row["status"] == "succeeded", "ordinary task did not succeed")
            reference = row["artifact"]
        elif label == "failed materialization":
            require(
                seeded["status"] == "failed" and "materialization" not in seeded,
                "failed seed published evidence",
            )
            reference = None
        elif label == "completed-empty":
            require(
                seeded["status"] == "succeeded" and seeded["completed_empty"]["commit"],
                "completed-empty seed did not accept coverage",
            )
            reference = None
        else:
            evidence = {
                "single-output graph": lambda: seeded["producer"]["materialization"],
                "single selected subset": lambda: seeded["materialization"],
                "multi-output batch": lambda: seeded["materializations"][ASSET],
                "mixed batch": lambda: seeded["mixed_outputs"]["materialized"][ASSET],
            }[label]()
            require(evidence["commit"], f"{label}: missing accepted commit")
            reference = evidence["artifact"]
        exact = root / "excluded backup.bin"
        if reference is None:
            exact.write_bytes(PAYLOAD)
        else:
            target = artifact_path(cas, reference)
            exact.write_bytes(target.read_bytes())
            target.unlink()
        refuse(label, cli(db, cas, exact), cas, unchanged)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    wheel = parser.parse_args().wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-materialization-restore-") as tmp:
            root = Path(tmp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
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
        print(
            f"FAIL installed materialization artifact restore (SQLite): {error}",
            file=sys.stderr,
        )
        return 1
    print(f"PASS installed materialization artifact restore (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
