"""Verify installed source-free materialization restore on SQLite or socket-only PG16."""

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import ROOT, command, db_snapshot, require
from ordinary_materialization import ASSET, PAYLOAD, check_artifact, receipts
from ordinary_rerun import check_effects, install
from postgres_preview import Journey

OTHER = "namespace:other"
RESTORE = "artifact-restore-materialization"
SOURCE = '''\
"""Installed selected-rerun fixture: import probe 86d71120."""

from pathlib import Path

from rflow.local import COMPLETED_EMPTY, task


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

from rflow.local import LocalCommandError, restore_materialization_artifact

asset, file, db, root = sys.argv[1:]
try:
    if db == "--postgres":
        report = restore_materialization_artifact(
            asset, Path(file), artifact_root=Path(root), postgres=True
        )
    else:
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


def check_journey(root, flow, python, env, pg=None):
    operator = root / "operator"
    operator.mkdir()

    def invoke(label, argv, db, *, cwd=operator, code=0):
        if pg:
            return pg.command(label, argv, cwd=cwd, env=pg.flow_env(db), code=code)
        return command(label, argv, cwd, env, code=code)

    def backend(db):
        return ["--postgres"] if pg else ["--db", db]

    def snapshot(db):
        if pg:
            return pg.snapshot(db)
        return db_snapshot(db, ignore_empty_wal=True), fingerprint(db)

    def seed(
        label,
        *,
        assets=(ASSET,),
        body='return Path("producer-input").read_bytes()',
        flags=(),
        code=0,
        verb="materialize",
        requested=(),
        graph=False,
    ):
        cwd = root / label
        cwd.mkdir()
        source, producer_input, cas = (
            cwd / name for name in ("dag.py", "producer-input", "cas")
        )
        if pg:
            # Only literal case labels enter these database identifiers.
            db = "restore_" + label.replace("-", "_")
            pg.sql("postgres", f"CREATE DATABASE {db}")
        else:
            db = cwd / "run.sqlite"
        source.write_text(
            SOURCE.format(
                assets=list(assets),
                options=", subsettable=True" if requested else "",
                parameter={1: "requested_asset", 2: "requested_assets"}.get(len(requested), ""),
                body=body,
            )
            + (BRANCH if graph else ""),
            encoding="utf-8",
        )
        producer_input.write_bytes(PAYLOAD)
        cas.mkdir(mode=0o700)
        cas_args = [] if "--completed-empty" in flags else ["--artifact-root", cas]
        selection_args = [arg for key in requested for arg in ("--asset", key)]
        report = json.loads(
            invoke(
                f"seed {label}",
                [flow, verb, source, *backend(db), *cas_args, *flags, *selection_args],
                db,
                cwd=cwd,
                code=code,
            )
        )
        source.unlink()
        producer_input.unlink()
        if pg:
            pg.sql(
                "postgres",
                f"ALTER DATABASE {db} SET default_transaction_read_only = on",
            )
            require(
                pg.sql(db, "SHOW transaction_read_only").strip() == "on",
                f"{label}: read-only database precondition not met",
            )
        else:
            db.chmod(0o400)
        imports = (cwd / "source-imports").read_bytes()
        require(imports, f"{label}: source import probe did not run")
        effects = {"producer": 1, **({"downstream": 1} if graph else {})}
        check_effects(cwd, effects)
        durable = snapshot(db)

        def unchanged(operation):
            require(
                snapshot(db) == durable, f"{operation}: changed durable database state"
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
        return [flow, RESTORE, asset, file, *backend(db), "--artifact-root", cas]

    def sdk(db, cas, file, asset=ASSET):
        return [python, "-I", "-c", SDK, asset, file, "--postgres" if pg else db, cas]

    def refuse(label, argv, db, cas, unchanged):
        before = cas_snapshot(cas)
        require(
            not invoke(label, argv, db, code=2), f"{label}: returned a restore report"
        )
        require(
            cas_snapshot(cas) == before, f"{label}: changed CAS entries or contents"
        )
        unchanged(label)

    def refuse_damaged_copy(label, db, cas, backup, asset, unchanged, *, sqlite, postgres):
        if pg:
            damaged = "restore_" + label.replace("-", "_")
            pg.sql("postgres", f"CREATE DATABASE {damaged} TEMPLATE {db}")
            require(pg.sql(damaged, postgres).strip() in ("UPDATE 1", "DELETE 1"), label)
        else:
            damaged = root / f"{label}.sqlite"
            with (
                closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as original,
                closing(sqlite3.connect(damaged)) as copy,
                copy,
            ):
                original.backup(copy)
                require(copy.execute(*sqlite).rowcount == 1, label)
            damaged.chmod(0o400)
        before = snapshot(damaged)
        refuse(label, cli(damaged, cas, backup, asset), damaged, cas, unchanged)
        require(snapshot(damaged) == before, f"{label}: refusal changed the damaged ledger")

    def refuse_damaged_bundle(label, db, cas, backup, asset, unchanged, bundle):
        # Keep the bundle canonical and its digest valid so that the output
        # contract, not a parse or digest error, has to reject the evidence.
        encoded = json.dumps(bundle, sort_keys=True, separators=(",", ":")).encode()
        digest = "sha256:" + hashlib.sha256(encoded).hexdigest()
        refuse_damaged_copy(
            label, db, cas, backup, asset, unchanged,
            sqlite=("UPDATE accepted SET bundle = ?, digest = ?", (encoded, digest)),
            postgres=(
                "UPDATE flow_native_v1.acceptance "
                f"SET bundle = decode('{encoded.hex()}', 'hex'), outcome = '{digest}'"
            ),
        )

    original, db, cas, unchanged = seed("single")
    evidence = original["materialization"]
    artifact = evidence["artifact"]
    check_artifact(artifact, cas)
    [(task, commit, succeeded, bundle, pending)] = receipts(db, pg)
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

    inspect = [flow, "inspect-materialization", ASSET, *backend(db)]
    require(
        json.loads(invoke("inspect before restore", inspect, db)) == original,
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
    missing_db = "restore_missing_database" if pg else root / "missing.sqlite"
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
        ("uninitialized CAS root", cli(db, empty_root, backup)),
    ):
        refuse(label, argv, db, cas, unchanged)
    refuse("missing database", cli(missing_db, cas, backup), missing_db, cas, unchanged)
    conflicting_db = root / "conflicting.sqlite" if pg else db
    refuse(
        "conflicting backends",
        [
            flow,
            RESTORE,
            ASSET,
            backup,
            "--postgres",
            "--db",
            conflicting_db,
            "--artifact-root",
            cas,
        ],
        db,
        cas,
        unchanged,
    )
    require(not list(root.glob("missing.sqlite*")), "restore created a database file")
    require(not list(root.glob("conflicting.sqlite*")), "restore created a fallback DB")
    if pg:
        require(
            not pg.sql(
                "postgres", f"SELECT 1 FROM pg_database WHERE datname = '{missing_db}'"
            ).strip(),
            "restore created a PostgreSQL database",
        )
    require(cas_snapshot(empty_root) == empty_before, "restore changed an unused root")

    blob.write_bytes(corrupt)
    blob.chmod(0o400)
    refuse("corrupt occupied object", cli(db, cas, backup), db, cas, unchanged)
    refuse("corrupt occupied object via SDK", sdk(db, cas, backup), db, cas, unchanged)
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
            report = json.loads(invoke(label, restore(db, cas, backup), db))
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
            db,
            cas,
            unchanged,
        )
        if name == "CLI":
            blob.unlink()
    require(
        json.loads(invoke("inspect after restore", inspect, db)) == original,
        "restore changed accepted materialization evidence",
    )
    unchanged("inspect after restore")

    def verify_materialized_batch(count, requested_indices=()):
        declared = (ASSET, OTHER, "namespace:third", "namespace:fourth")[:count]
        requested = tuple(declared[index] for index in requested_indices)
        label = f"selected-{count}-{len(requested)}" if requested else f"whole-{count}"
        payloads = {
            key: f"output-{declared.index(key)}\n".encode()
            for key in (requested or declared)
        }
        selected = next(reversed(payloads))
        if len(requested) == 1:
            body = f"assert requested_asset == {selected!r}\n    return {payloads[selected]!r}"
        elif requested:
            body = f"assert requested_assets == {sorted(requested)!r}\n    return {payloads!r}"
        else:
            body = f"return {payloads!r}"
        seeded, db, cas, unchanged = seed(
            label,
            assets=declared,
            requested=requested,
            body=body,
        )
        batch = (
            seeded["materializations"]
            if len(payloads) > 1
            else {selected: seeded["materialization"]}
        )
        require(seeded["status"] == "succeeded" and set(batch) == set(payloads), seeded)
        selection = (
            {"declared_assets": sorted(declared), "requested_assets": sorted(requested)}
            if requested
            else None
        )
        require(seeded.get("selection") == selection, "wrong retained selection")
        [(task, commit, succeeded, bundle, pending)] = receipts(db, pg)
        require(
            task == "producer"
            and succeeded == pending == 1
            and {entry["commit"] for entry in batch.values()} == {commit}
            and {entry["artifact"]["blob_digest"] for entry in batch.values()}
            == {row["artifact"]["blob_digest"] for row in bundle["outputs"]},
            "receipt, outbox or exact sibling set does not match the published batch",
        )
        blobs = {
            key: artifact_path(cas, entry["artifact"]) for key, entry in batch.items()
        }
        for key, blob in blobs.items():
            require(
                blob.read_bytes() == payloads[key],
                f"{key} has the wrong accepted bytes",
            )
        require(
            set(cas.glob("*/blob-*")) == set(blobs.values()), "unexpected CAS output"
        )
        target = blobs[selected]
        sibling = next((key for key in blobs if key != selected), None)
        # In the selected triple, the other selected object's bytes are also
        # unavailable. Its receipt is required, but its object must stay absent.
        offline = sibling if requested and count == 3 else None
        if offline is not None:
            blobs[offline].unlink()
        siblings = {
            key: fingerprint(blob)
            for key, blob in blobs.items()
            if key not in (selected, offline)
        }
        backup = root / f"{label}-backup"
        backup.write_bytes(payloads[selected])
        backup_state = fingerprint(backup)
        wrong_bytes = payloads[sibling] if sibling else b"wrong-xx\n"
        crossed = root / f"{label}-sibling-backup"
        crossed.write_bytes(wrong_bytes)
        entries = set(cas_snapshot(cas))
        target.unlink()
        if len(requested) == 1 and count > 2:
            refuse(
                "single selection from a larger declaration",
                cli(db, cas, backup, selected),
                db,
                cas,
                unchanged,
            )
            return
        refuse(
            "sibling backup for selected output",
            cli(db, cas, crossed, selected),
            db,
            cas,
            unchanged,
        )
        if sibling is not None:
            refuse(
                "selected backup for a different accepted key",
                cli(db, cas, backup, sibling),
                db,
                cas,
                unchanged,
            )
        target.write_bytes(wrong_bytes)
        target.chmod(0o400)
        refuse(
            "corrupt occupied sibling-batch target",
            cli(db, cas, backup, selected),
            db,
            cas,
            unchanged,
        )
        target.unlink()

        if count == 4:
            # In a disposable copy, keep the target entry intact and cross only
            # another binding. Recompute the digest so a bad digest alone
            # cannot account for the refusal.
            other = next(
                output
                for output in bundle["outputs"]
                if output["artifact"] == batch[sibling]["artifact"]
            )
            other["binding"] = "asset_binding:sha256:" + "0" * 64
            refuse_damaged_bundle(
                f"{label}-crossed-sibling-binding",
                db,
                cas,
                backup,
                selected,
                unchanged,
                bundle,
            )

        unrequested = set(declared) - set(payloads)
        if requested:
            for key in sorted(unrequested):
                refuse(
                    "unrequested key with exact selected backup",
                    cli(db, cas, backup, key),
                    db,
                    cas,
                    unchanged,
                )
            refuse(
                "generic artifact restore on a selected materialization",
                [
                    flow,
                    "artifact-restore",
                    task,
                    backup,
                    *backend(db),
                    "--artifact-root",
                    cas,
                ],
                db,
                cas,
                unchanged,
            )
            refuse(
                "missing subset backup",
                cli(db, cas, root / "missing-subset-backup", selected),
                db,
                cas,
                unchanged,
            )
            if len(requested) == 1:
                crossed_pin = json.dumps(
                    {**selection, "requested_assets": sorted(unrequested)},
                    separators=(",", ":"),
                )
                refuse_damaged_copy(
                    f"{label}-crossed-pin",
                    db,
                    cas,
                    backup,
                    selected,
                    unchanged,
                    sqlite=(
                        "UPDATE invocation SET preview_materialization_assets = ?",
                        (crossed_pin,),
                    ),
                    postgres=f"UPDATE flow_native_v1.preview_materialization_v1 SET plan = '{crossed_pin}'",
                )
                refuse_damaged_copy(
                    f"{label}-missing-outbox",
                    db,
                    cas,
                    backup,
                    selected,
                    unchanged,
                    sqlite=("DELETE FROM outcome_outbox", ()),
                    postgres="DELETE FROM flow_native_v1.outcome_outbox",
                )
            elif count == 3:
                # The target's own bytes and reference are valid. Dropping
                # only its selected sibling from acceptance must still refuse.
                missing = {
                    **bundle,
                    "outputs": [
                        output
                        for output in bundle["outputs"]
                        if output["artifact"] == batch[selected]["artifact"]
                    ],
                }
                refuse_damaged_bundle(
                    f"{label}-missing-sibling",
                    db,
                    cas,
                    backup,
                    selected,
                    unchanged,
                    missing,
                )

        def inspect_batch():
            for key in declared:
                expected = (
                    dict(
                        version=1,
                        task=task,
                        asset=key,
                        status="unrequested",
                        selection=selection,
                    )
                    if key in unrequested
                    else {**seeded, "asset": key}
                )
                require(
                    json.loads(
                        invoke(
                            "inspect materialization",
                            [flow, "inspect-materialization", key, *backend(db)],
                            db,
                        )
                    )
                    == expected,
                    f"repair changed retained evidence for {key}",
                )

        inspect_batch()
        expected = dict(
            version=1,
            task=task,
            asset=selected,
            commit=commit,
            artifact=batch[selected]["artifact"],
        )
        require(
            json.loads(
                invoke("restore exact batch output", cli(db, cas, backup, selected), db)
            )
            == expected,
            "did not return the original selected output and commit",
        )
        restored = cas_snapshot(cas)
        require(
            set(restored) == entries,
            "restore added anything besides the missing object",
        )
        if offline is not None:
            require(
                not blobs[offline].exists(), "repair restored unrelated selected bytes"
            )
        for key, state in siblings.items():
            require(
                fingerprint(blobs[key]) == state
                and blobs[key].read_bytes() == payloads[key],
                f"repair touched sibling {key}",
            )
        require(target.read_bytes() == payloads[selected], "wrong restored object")
        require(
            json.loads(
                invoke(
                    "replay batch restore via SDK", sdk(db, cas, backup, selected), db
                )
            )
            == expected
            and cas_snapshot(cas) == restored,
            "batch restore replay changed the CAS or acknowledgement",
        )
        require(fingerprint(backup) == backup_state, "restore changed the backup")
        inspect_batch()
        unchanged("repair and replay of one exact batch output")

    for count in (2, 3, 4):
        verify_materialized_batch(count)
    for count, indexes in ((2, (1,)), (3, (2, 0)), (4, (3, 1)), (3, (0,)), (4, (0,))):
        verify_materialized_batch(count, indexes)

    def verify_mixed(label, asset, empty, payload):
        seeded, db, cas, unchanged = seed(
            label, assets=(ASSET, OTHER), flags=("--empty-asset", empty),
            body=f"return {{{asset!r}: {payload!r}, {empty!r}: COMPLETED_EMPTY}}",
        )
        [(task, commit, succeeded, bundle, pending)] = receipts(db, pg)
        batch = seeded["mixed_outputs"]
        [record] = batch["materialized"].values()
        require(
            seeded["status"] == "succeeded" and task == "producer"
            and succeeded == pending == 1 and record["commit"] == commit
            and set(batch["materialized"]) == {asset}
            and batch["completed_empty"] == {empty: {"commit": commit}},
            "mixed roles must come from the same accepted commit",
        )
        target = artifact_path(cas, record["artifact"])
        require(list(cas.glob("*/blob-*")) == [target], "empty slot has a storage object")
        require(target.read_bytes() == payload, "wrong materialized bytes")
        backup = root / f"{label}-backup"
        backup.write_bytes(payload)
        entries = set(cas_snapshot(cas))
        target.unlink()
        empty_backup = root / "completed-empty-backup"
        empty_backup.write_bytes(b"")
        refuse("empty role with exact artifact bytes", cli(db, cas, backup, empty), db, cas, unchanged)
        refuse("empty role with zero bytes", cli(db, cas, empty_backup, empty), db, cas, unchanged)
        refuse(
            "missing mixed backup", cli(db, cas, root / "missing-mixed-backup", asset),
            db, cas, unchanged,
        )

        if payload:
            wrong = root / "wrong-mixed-backup"
            wrong.write_bytes(corrupt)
            refuse("incorrect mixed backup", cli(db, cas, wrong, asset), db, cas, unchanged)
            target.write_bytes(corrupt)
            target.chmod(0o400)
            refuse("corrupt occupied mixed target", cli(db, cas, backup, asset), db, cas, unchanged)
            target.unlink()

            [published] = [row for row in bundle["outputs"] if row["kind"] == "materialized"]
            [vacant] = [row for row in bundle["outputs"] if row["kind"] == "completed_empty"]
            published["kind"], vacant["kind"] = vacant["kind"], published["kind"]
            vacant["artifact"] = published.pop("artifact")
            refuse_damaged_bundle(
                "crossed-mixed-bundle", db, cas, backup, asset, unchanged, bundle,
            )
            pin = json.dumps({"declared_assets": sorted((ASSET, OTHER)), "empty_asset": asset},
                             separators=(",", ":"))
            refuse_damaged_copy(
                "crossed-mixed-pin", db, cas, backup, asset, unchanged,
                sqlite=("UPDATE invocation SET preview_materialization_assets = ?", (pin,)),
                postgres=f"UPDATE flow_native_v1.preview_materialization_v1 SET plan = '{pin}'",
            )
            refuse_damaged_copy(
                "invalid-mixed-scope", db, cas, backup, asset, unchanged,
                sqlite=(
                    "UPDATE declared_write SET kind = 'resource' "
                    "WHERE name = (SELECT min(name) FROM declared_write)", (),
                ),
                postgres=(
                    "UPDATE flow_native_v1.write_anchor SET kind = 'resource' "
                    "WHERE name = (SELECT min(name) FROM flow_native_v1.write_anchor)"
                ),
            )

        expected = dict(version=1, task=task, asset=asset, commit=commit, artifact=record["artifact"])
        require(
            json.loads(invoke("restore mixed output", cli(db, cas, backup, asset), db)) == expected,
            "mixed repair did not retain the selected output and original commit",
        )
        restored = cas_snapshot(cas)
        require(set(restored) == entries and target.read_bytes() == payload, "wrong repair footprint")
        require(
            json.loads(invoke("replay mixed repair via SDK", sdk(db, cas, backup, asset), db))
            == expected and cas_snapshot(cas) == restored,
            "mixed repair replay did not reuse the object",
        )
        for key in (asset, empty):
            inspect = [flow, "inspect-materialization", key, *backend(db)]
            require(
                json.loads(invoke("inspect repaired mixed batch", inspect, db)) == {**seeded, "asset": key},
                "repair changed mixed batch evidence",
            )
        unchanged("mixed repair and replay")

    verify_mixed("mixed", ASSET, OTHER, PAYLOAD)
    verify_mixed("mixed-zero-byte-object", OTHER, ASSET, b"")

    # For every excluded route with accepted bytes, remove its selected blob and
    # supply an exact copy. A size/digest failure cannot masquerade as refusal.
    for label, options in (
        ("ordinary run", {"verb": "run"}),
        ("failed materialization", {"body": "raise RuntimeError()", "code": 1}),
        ("single-output graph", {"graph": True}),
        (
            "completed-empty",
            {"flags": ("--completed-empty",), "body": "return COMPLETED_EMPTY"},
        ),
    ):
        seeded, db, cas, unchanged = seed(label.replace(" ", "-"), **options)
        if label == "ordinary run":
            # `rflow run` records the asset on the execution engine, whose
            # store keeps the value (no artifact file to restore).
            row = seeded["tasks"]["producer"]
            require(
                seeded["route"] == "engine" and row["state"] == "succeeded"
                and ASSET in row["materializations"],
                f"ordinary task did not record its asset: {row}",
            )
            reference = None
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
            evidence = seeded["producer"]["materialization"]
            require(evidence["commit"], f"{label}: missing accepted commit")
            reference = evidence["artifact"]
        exact = root / "excluded backup.bin"
        if reference is None:
            exact.write_bytes(PAYLOAD)
        else:
            target = artifact_path(cas, reference)
            exact.write_bytes(target.read_bytes())
            target.unlink()
        refuse(label, cli(db, cas, exact), db, cas, unchanged)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument(
        "--postgres", action="store_true", help="use disposable socket-only PG16"
    )
    parser.add_argument(
        "--image", default="postgres:16.4", help="cached image for --postgres"
    )
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    storage = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-materialization-restore-") as tmp:
            root = Path(tmp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            if args.postgres:
                docker = shutil.which("docker")
                require(
                    docker is not None,
                    "Docker with a cached PostgreSQL 16 image is required",
                )
                pg = Journey(root, Path(docker).resolve())
                require(
                    len(os.fsencode(pg.socket / ".s.PGSQL.5432")) < 108,
                    "set TMPDIR to a shorter path for Unix sockets",
                )
                flow, python = install(root, wheel, pg.env)
                with pg.server(args.image) as version:
                    storage = f"PostgreSQL {version}"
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
        ValueError,
    ) as error:
        print(
            f"FAIL installed materialization artifact restore ({storage}): {error}",
            file=sys.stderr,
        )
        return 1
    print(f"PASS installed materialization artifact restore ({storage}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
