"""Exercise installed bounded packs and their retained original batches."""

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import tempfile
from contextlib import closing
from pathlib import Path


def private_json(path, data):
    fd = os.open(path, os.O_CREAT | os.O_TRUNC | os.O_WRONLY, 0o600)
    with os.fdopen(fd, "w") as file:
        json.dump(data, file)


def pin_bytes(root, pin):
    data = (root / pin["path"]).read_bytes()
    assert pin["sha256"] == "sha256:" + hashlib.sha256(data).hexdigest()
    assert pin["size"] == len(data)
    return data


def journey(flow, root, inactive_reader=None):
    work = root / "workspace"
    archive, catalog, control = (work / name for name in ("archive", "catalog", "control"))
    detached = root / "detached"
    detached_pair = root / "detached-pair"
    detached_originals = root / "detached-originals"
    for directory in (work, archive, catalog, control, detached, detached_pair, detached_originals):
        directory.mkdir(mode=0o700)
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)

    def invoke(*args, error=None, console=flow):
        result = subprocess.run(
            [console, *args], cwd=root, env=env, capture_output=True, timeout=30,
        )
        if error:
            assert result.returncode and not result.stdout, result
            assert result.stderr == f"flow-local: {error}\n".encode(), result
        else:
            assert result.returncode == 0 and not result.stderr, result
            return json.loads(result.stdout)

    source = work / "tasks.py"
    source.write_text("from flow_sdk.local import task\n" + "".join(
        f"@task\ndef task_{index}():\n    return {index}\n" for index in range(9)
    ), encoding="utf-8")
    native = work / "native.sqlite"
    invoke("run", source, "--db", native)

    with closing(sqlite3.connect(native.as_uri() + "?mode=ro", uri=True)) as db:
        namespace, incarnation = db.execute("SELECT namespace, incarnation FROM deployment").fetchone()
        rows = db.execute(
            "SELECT commit_id, run, revision, task, epoch, succeeded, digest"
            " FROM accepted ORDER BY commit_id"
        ).fetchall()
    assert len(rows) == 9
    [run] = {row[1] for row in rows}
    events = {
        event: dict(event_id=event, invocation=dict(run=run, revision=rev, task=task),
                    epoch=epoch, succeeded=bool(succeeded), outcome_digest=outcome)
        for event, run, rev, task, epoch, succeeded, outcome in rows
    }
    profile = work / "history.json"
    owner = dict(version=1, namespace=namespace, incarnation=incarnation, native_db=str(native),
                 archive=str(archive), control=str(control), destination=str(catalog))
    private_json(profile, owner)
    owner["scope"] = invoke("history", "enroll", profile)["scope"]
    private_json(profile, owner)

    def export(limit):
        reply = invoke("history", "export-next", profile, "--limit", limit, "--run", run)
        assert reply["status"] == "acknowledged"
        pin = reply["manifest"]
        manifest = json.loads(pin_bytes(archive, pin))
        pin_bytes(archive, manifest["parquet"])
        return pin, manifest

    first, second = export("2"), export("2")
    third, fourth = export("1"), export("2")
    selected = sorted([first, second, third, fourth], key=lambda pair: pair[1]["batch_id"])
    assert [event for _, manifest in [first, second, third, fourth]
            for event in manifest["member_ids"]] == list(events)[:7]
    pair_acks = root / "pair-pins.json"
    private_json(pair_acks, dict(manifests=[first[0], second[0]]))
    acks = root / "ack-pins.json"
    pins = [pin for pin, _ in selected]
    private_json(acks, dict(manifests=pins))
    request = work / "old-generation.json"
    old_batches = sorted([first, second], key=lambda pair: pair[1]["batch_id"])
    request_batch_ids = [manifest["batch_id"] for _, manifest in old_batches]
    private_json(request, dict(generation="old-reader", expected=None, run=run, assets=[],
                               batches=request_batch_ids))
    published = invoke("catalog", "publish-managed", profile, request)
    old = (catalog / "catalog-v1.json").read_bytes()
    assert old == pin_bytes(catalog, published["root"])
    old_generation = (catalog / published["root"]["path"]).parent
    old_root_pin = root / "old-root-pin.json"
    private_json(old_root_pin, published["root"])
    old_copies = []
    for ref, (pin, _) in zip(json.loads(old)["archives"], old_batches, strict=True):
        copy_pin = dict(ref, sha256="sha256:" + ref["sha256"])
        assert pin_bytes(catalog, copy_pin) == pin_bytes(archive, pin)
        old_copies.append(copy_pin)

    def snapshot(directory):
        return {p: (p.stat().st_ino, p.read_bytes()) for p in directory.rglob("*") if p.is_file()}

    old_reader = snapshot(catalog)
    old_generation_files = snapshot(old_generation)
    original_archive = snapshot(archive)

    # A non-root owner may still inspect the archive but cannot stage writes.
    # The stock exporter durably reserves before trying to write its Parquet.
    assert os.geteuid() != 0 and os.access(archive, os.W_OK)
    archive.chmod(0o500)
    try:
        assert not os.access(archive, os.W_OK)
        invoke("history", "export-next", profile, "--limit", "2", "--run", run,
               error="HISTORY_EXPORT_UNCONFIRMED")
    finally:
        archive.chmod(0o700)
    assert snapshot(archive) == original_archive

    def pending_members():
        with closing(sqlite3.connect(native.as_uri() + "?mode=ro", uri=True)) as db:
            return db.execute(
                "SELECT b.id, b.incarnation, o.commit_id FROM history_batch b"
                " JOIN outcome_outbox o ON o.history_batch = b.id"
                " WHERE b.manifest_hash IS NULL ORDER BY o.commit_id"
            ).fetchall()

    pending = pending_members()
    [pending_id] = {batch_id for batch_id, _, _ in pending}
    assert pending == [(pending_id, incarnation, event) for event in list(events)[7:]]
    bad_acks = root / "bad-acks.json"
    for wrong in (pins[0], dict(pins[-1], sha256=pins[0]["sha256"])):
        private_json(bad_acks, dict(manifests=[*pins[:-1], wrong]))
        invoke("history", "pack", profile, bad_acks, error="HISTORY_PACK_UNCONFIRMED")
        assert snapshot(archive) == original_archive
    for invalid_count in (pins[:1], [*pins, pins[0]]):
        private_json(bad_acks, dict(manifests=invalid_count))
        invoke("history", "pack", profile, bad_acks, error="INVALID_HISTORY_PACK_ACKS")
    invoke("history", "pack-two", profile, acks, error="INVALID_HISTORY_PACK_ACKS")
    assert snapshot(archive) == original_archive
    # Validate an original input in the last group before either pack link.
    original_path = archive / selected[-1][1]["parquet"]["path"]
    original = original_archive[original_path][1]
    saved = root / "original"
    original_path.rename(saved)
    missing = snapshot(archive)
    invoke("history", "pack", profile, acks, error="HISTORY_PACK_UNCONFIRMED")
    assert snapshot(archive) == missing
    saved.rename(original_path)
    original_path.write_bytes(bytes([original[0] ^ 1]) + original[1:])
    damaged_archive = snapshot(archive)
    invoke("history", "pack", profile, acks, error="HISTORY_PACK_UNCONFIRMED")
    assert snapshot(archive) == damaged_archive
    original_path.write_bytes(original)

    pair = invoke("history", "pack-two", profile, pair_acks)
    assert invoke("history", "pack", profile, pair_acks) == pair
    before = snapshot(archive)
    packed = invoke("history", "pack", profile, acks)
    assert packed["status"] == "packed"
    after = snapshot(archive)
    assert set(after) - set(before) == {
        archive / packed[key]["path"] for key in ("layout", "parquet")
    }
    assert all(after[path] == state for path, state in before.items())
    private_json(acks, dict(manifests=list(reversed(pins))))
    assert invoke("history", "pack", profile, acks) == packed and snapshot(archive) == after
    for pin in (packed["layout"], packed["parquet"]):
        path = archive / pin["path"]
        inode, original = after[path]
        damaged = bytes([original[0] ^ 1]) + original[1:]
        path.write_bytes(damaged)
        invoke("history", "pack", profile, acks, error="HISTORY_PACK_UNCONFIRMED")
        assert (path.stat().st_ino, path.read_bytes()) == (inode, damaged)
        path.write_bytes(original)
    assert snapshot(archive) == after
    assert pending_members() == pending
    assert snapshot(catalog) == old_reader

    successor_batches = sorted([third, fourth], key=lambda pair: pair[1]["batch_id"])
    private_json(request, dict(generation="successor", expected=published["root"], run=run, assets=[],
                               batches=[manifest["batch_id"] for _, manifest in successor_batches]))
    successor = invoke("catalog", "publish-managed", profile, request)["root"]
    assert successor != published["root"]
    assert (catalog / "catalog-v1.json").read_bytes() == pin_bytes(catalog, successor)
    assert snapshot(old_generation) == old_generation_files

    retained = invoke("history", "inspect-retention", profile, old_root_pin)
    assert retained["previous"]["root"] == published["root"]
    assert retained["head"]["root"] == successor
    assert [entry["batch_id"] for entry in retained["head"]["archives"]] == [
        manifest["batch_id"] for _, manifest in successor_batches
    ]
    assert retained["previous"]["archives"] == [
        dict(batch_id=manifest["batch_id"], catalog_copy=copy_pin,
             archive=dict(manifest=pin, parquet=manifest["parquet"]))
        for copy_pin, (pin, manifest) in zip(old_copies, old_batches, strict=True)
    ]
    assert retained["pending_export"] == {"status": "indeterminate", "batch_id": pending_id}
    assert pending_members() == pending
    remaining, remainder = export("1")
    assert remainder["batch_id"] == pending_id and remainder["member_ids"] == list(events)[7:]
    assert not pending_members()
    final_archive = snapshot(archive)
    assert all(final_archive[path] == state for path, state in after.items())

    layout_pin = root / "layout-pin.json"
    private_json(layout_pin, packed["layout"])
    descriptor = json.loads(pin_bytes(archive, packed["layout"]))
    assert descriptor["format"] == "rustflow.native-history-layout.v1"
    assert descriptor["data"] == packed["parquet"]
    assert len(descriptor["groups"]) == len(selected)
    for index, (group, (pin, manifest)) in enumerate(zip(descriptor["groups"], selected)):
        assert group == dict(row_group=index, row_count=len(manifest["member_ids"]),
                             manifest=pin, manifest_bytes=pin_bytes(archive, pin).decode("utf-8"))
    for pack, destination in ((packed, detached), (pair, detached_pair)):
        for pin in (pack["layout"], pack["parquet"]):
            (destination / pin["path"]).write_bytes(pin_bytes(archive, pin))
    for pin, manifest in old_batches:
        for reference in [pin, manifest["parquet"]]:
            (detached_originals / reference["path"]).write_bytes(pin_bytes(archive, reference))

    if inactive_reader is not None:
        # The stock producer's old reader still pins the original archive
        # directory. The inactive check never opens the enrollment or source.
        inactive_pin = root / "inactive-ack-pin.json"
        unavailable = "HISTORY_BATCH_UNAVAILABLE"

        def inspect_inactive(db, directory=archive, run=None, error=None):
            args = [] if run is None else ["--run", run]
            return invoke("history", "inspect-batch", directory, inactive_pin, "--inactive-db", db,
                          *args, console=inactive_reader, error=error)

        private_json(inactive_pin, old_batches[0][0])
        inspect_inactive(native, error=unavailable)
        target_dir = root / "inactive"
        target_dir.mkdir(mode=0o700)
        target = target_dir / "native.sqlite"
        recovery_source = ["--db", native, "--expect-incarnation", incarnation]
        assert not invoke("recovery-deactivate", *recovery_source)["active"]
        copy = invoke("recovery-copy", *recovery_source, "--target-db", target)
        assert (copy["namespace"], copy["incarnation"], copy["active"]) == (namespace, incarnation, False)
        assert target.stat().st_ino != native.stat().st_ino
        native.rename(root / "offline-native.sqlite")
        source.rename(root / "offline-tasks.py")
        control.rename(root / "offline-control")
        assert not native.exists() and not source.exists() and not control.exists()

        initial_target = target.read_bytes()
        for index, (pin, manifest) in enumerate(old_batches):
            private_json(inactive_pin, pin)
            expected = invoke("history", "inspect-batch", archive, inactive_pin)
            expected["ack_evidence"] = "inactive_sqlite_ack_and_caller_retained_manifest_pin"
            result = inspect_inactive(target)
            assert result == expected == inspect_inactive(target, detached_originals)
            assert result["events"] == [events[event] for event in manifest["member_ids"]]
            assert inspect_inactive(target, run=run) == dict(expected, run=run)
            assert inspect_inactive(target, run="unmatched-run") == dict(
                expected, run="unmatched-run", status="no_match", events=[],
            )
            private_json(root / f"inactive-batch-{index}.json", result)

        pin, manifest = old_batches[0]
        private_json(inactive_pin, pin)
        damaged = target_dir / "damaged.sqlite"
        for statement, params in (
            ("UPDATE history_batch SET manifest_hash = NULL, manifest_size = NULL WHERE id = ?",
             (manifest["batch_id"],)),
            ("UPDATE accepted SET digest = ? WHERE commit_id = ?",
             ("sha256:" + "0" * 64, manifest["member_ids"][0])),
        ):
            shutil.copyfile(target, damaged)
            damaged.chmod(0o600)
            with closing(sqlite3.connect(damaged)) as db:
                assert db.execute(statement, params).rowcount == 1
                db.commit()
            inspect_inactive(damaged, run="unmatched-run", error=unavailable)
            damaged.unlink()

        # The successor head and newer packs cannot fill a missing original.
        path = archive / manifest["parquet"]["path"]
        withheld = root / "withheld-original"
        path.rename(withheld)
        try:
            inspect_inactive(target, error=unavailable)
            assert not path.exists()
        finally:
            withheld.rename(path)
        assert inspect_inactive(target)["manifest"] == pin
        assert target.read_bytes() == initial_target
        assert snapshot(archive) == final_archive
        assert snapshot(old_generation) == old_generation_files
        assert (catalog / "catalog-v1.json").read_bytes() == pin_bytes(catalog, successor)

    # Take the entire enrolled workspace offline together. Leave its original
    # files intact; detached reads below are separate processes with just pins.
    work.rename(root / "offline-workspace")
    assert len(list(detached.iterdir())) == len(list(detached_pair.iterdir())) == 2
    assert not work.exists()

    def check_original(pin, manifest, ack):
        private_json(ack, pin)
        selected_ids = manifest["member_ids"]
        expected_batch = dict(
            format="rustflow.history-batch-inspection/1", status="verified",
            ack_evidence="caller_retained_manifest_pin", batch_id=manifest["batch_id"],
            namespace=namespace, reserved_incarnation=incarnation, batch_member_count=len(selected_ids),
            manifest=pin, parquet=manifest["parquet"], run=None,
            events=[events[event] for event in selected_ids],
        )
        before = snapshot(detached_originals)
        assert invoke("history", "inspect-batch", detached_originals, ack) == expected_batch
        assert snapshot(detached_originals) == before
        return expected_batch

    old_ack = root / "old-ack.json"
    for pin, manifest in old_batches:
        check_original(pin, manifest, old_ack)

    # Keep an independently verified replacement layout (including the same
    # rows) beside the originals. It cannot satisfy an exact original pin.
    for pin in (packed["layout"], packed["parquet"]):
        shutil.copyfile(detached / pin["path"], detached_originals / pin["path"])
    pin, manifest = old_batches[0]
    expected_batch = check_original(pin, manifest, old_ack)
    unavailable_batch = "HISTORY_BATCH_UNAVAILABLE"
    for reference in (pin, manifest["parquet"]):
        path = detached_originals / reference["path"]
        withheld = root / "withheld"
        path.rename(withheld)
        before_refusal = snapshot(detached_originals)
        invoke("history", "inspect-batch", detached_originals, old_ack, error=unavailable_batch)
        assert snapshot(detached_originals) == before_refusal and not path.exists()
        withheld.rename(path)
    assert invoke("history", "inspect-batch", detached_originals, old_ack) == expected_batch

    def inspect(pins=acks, layout=layout_pin, selected_run=run, error=None, directory=detached):
        return invoke("history", "inspect-pack", directory, layout, pins, "--run", selected_run, error=error)

    expected = dict(
        format="rustflow.history-pack-inspection/1", status="verified", layout=packed["layout"], run=run,
        groups=[dict(batch_id=manifest["batch_id"], namespace=namespace, reserved_incarnation=incarnation,
                      batch_member_count=len(manifest["member_ids"]),
                      events=[events[commit] for commit in manifest["member_ids"]])
                for _, manifest in selected],
    )
    assert inspect() == expected
    pair_layout = root / "pair-layout-pin.json"
    private_json(pair_layout, pair["layout"])
    assert inspect(pins=pair_acks, layout=pair_layout, directory=detached_pair) == dict(
        expected, layout=pair["layout"], groups=[group for group in expected["groups"]
                                                 if group["batch_id"] in request_batch_ids]
    )
    assert inspect(selected_run="missing") == dict(
        expected, status="no_match", run="missing",
        groups=[dict(group, events=[]) for group in expected["groups"]],
    )
    unavailable = "HISTORY_PACK_UNAVAILABLE"
    inspect(pair_acks, error=unavailable)
    inspect(layout=pair_layout, directory=detached_pair, error=unavailable)
    private_json(bad_acks, dict(manifests=[*pins[:-1], remaining]))
    inspect(bad_acks, error=unavailable)

    wrong_layout = root / "wrong-layout.json"
    for tamper in (
        dict(descriptor, format="rustflow.native-history-layout-fixture.v1"),
        dict(descriptor, groups=list(reversed(descriptor["groups"]))),
        dict(descriptor, groups=descriptor["groups"][:-1]),
        dict(descriptor, groups=[*descriptor["groups"][:-1],
                                 dict(descriptor["groups"][-1], row_group=0)]),
        dict(descriptor, groups=[*descriptor["groups"][:-1],
                                 dict(descriptor["groups"][-1], manifest_bytes="{}")]),
        dict(descriptor, data=dict(descriptor["data"], size=1024 * 1024 + 1)),
    ):
        data = json.dumps(tamper).encode()
        sha256 = hashlib.sha256(data).hexdigest()
        pin = dict(path=f"layout-{sha256}.json", size=len(data), sha256=f"sha256:{sha256}")
        (detached / pin["path"]).write_bytes(data)
        private_json(wrong_layout, pin)
        inspect(layout=wrong_layout, error=unavailable)
        (detached / pin["path"]).unlink()
    for pin in (packed["layout"], packed["parquet"]):
        path = detached / pin["path"]
        original = path.read_bytes()
        saved = root / "unavailable"
        path.rename(saved)
        inspect(error=unavailable)
        assert not path.exists()
        saved.rename(path)
        path.write_bytes(bytes([original[0] ^ 1]) + original[1:])
        inspect(selected_run="missing", error=unavailable)
        path.write_bytes(original)
    assert inspect() == expected


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("flow", type=Path, help="stock producer console")
    parser.add_argument("--inactive-reader", type=Path, help="also verify inactive ACKs with this console")
    args = parser.parse_args()
    flow = args.flow.resolve(strict=True)
    assert flow.is_file() and flow.name == "flow"
    reader = args.inactive_reader.resolve(strict=True) if args.inactive_reader is not None else None
    with tempfile.TemporaryDirectory(prefix="rf-packed-history-") as temp:
        journey(flow, Path(temp).resolve(), reader)
    print("Stock history pack: pending export replay, detached original and packed rows, and fault refusals verified.")
    if reader is not None:
        print("Inactive copy: original SQL ACKs and rows verified against retained archive paths; invalid evidence refused.")
