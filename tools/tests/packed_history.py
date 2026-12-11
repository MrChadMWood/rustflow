"""Exercise the installed stock two-ACK pack and detached exact-run reader."""

import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import sys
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


def journey(flow, root):
    work = root / "workspace"
    archive, catalog, control = (work / name for name in ("archive", "catalog", "control"))
    detached = root / "detached"
    for directory in (work, archive, catalog, control, detached):
        directory.mkdir(mode=0o700)
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)

    def invoke(*args, error=None):
        result = subprocess.run(
            [flow, *args], cwd=root, env=env, capture_output=True, timeout=30,
        )
        if error:
            assert result.returncode and not result.stdout, result
            assert result.stderr == f"flow-local: {error}\n".encode(), result
        else:
            assert result.returncode == 0 and not result.stderr, result
            return json.loads(result.stdout)

    source = work / "tasks.py"
    source.write_text("from flow_sdk.local import task\n" + "".join(
        f"@task\ndef task_{index}():\n    return {index}\n" for index in range(5)
    ), encoding="utf-8")
    native = work / "native.sqlite"
    invoke("run", source, "--db", native)
    with closing(sqlite3.connect(native.as_uri() + "?mode=ro", uri=True)) as db:
        namespace, incarnation = db.execute("SELECT namespace, incarnation FROM deployment").fetchone()
        rows = db.execute(
            "SELECT commit_id, run, revision, task, epoch, succeeded, digest FROM accepted ORDER BY commit_id"
        ).fetchall()
    assert len(rows) == 5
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
    selected = sorted([first, second], key=lambda pair: pair[1]["batch_id"])
    assert first[1]["member_ids"] + second[1]["member_ids"] == list(events)[:4]
    acks = root / "ack-pins.json"
    private_json(acks, dict(manifests=[pin for pin, _ in selected]))
    request = work / "old-generation.json"
    private_json(request, dict(generation="old-reader", expected=None, run=run, assets=[],
                               batches=[manifest["batch_id"] for _, manifest in selected]))
    published = invoke("catalog", "publish-managed", profile, request)
    old = (catalog / "catalog-v1.json").read_bytes()
    assert old == pin_bytes(catalog, published["root"])

    def snapshot(directory):
        return {p: (p.stat().st_ino, p.read_bytes()) for p in directory.rglob("*") if p.is_file()}

    old_reader = snapshot(catalog)
    original_archive = snapshot(archive)
    bad_acks = root / "bad-acks.json"
    for wrong in (first[0], dict(second[0], sha256=first[0]["sha256"])):
        private_json(bad_acks, dict(manifests=[first[0], wrong]))
        invoke("history", "pack-two", profile, bad_acks, error="HISTORY_PACK_UNCONFIRMED")
        assert snapshot(archive) == original_archive
    packed = invoke("history", "pack-two", profile, acks)
    assert packed["status"] == "packed"
    after = snapshot(archive)
    assert set(after) - set(original_archive) == {
        archive / packed[key]["path"] for key in ("layout", "parquet")
    }
    assert all(after[path] == state for path, state in original_archive.items())
    private_json(acks, dict(manifests=[pin for pin, _ in reversed(selected)]))
    assert invoke("history", "pack-two", profile, acks) == packed and snapshot(archive) == after
    for pin in (packed["layout"], packed["parquet"]):
        path = archive / pin["path"]
        inode, original = after[path]
        damaged = bytes([original[0] ^ 1]) + original[1:]
        path.write_bytes(damaged)
        invoke("history", "pack-two", profile, acks, error="HISTORY_PACK_UNCONFIRMED")
        assert (path.stat().st_ino, path.read_bytes()) == (inode, damaged)
        path.write_bytes(original)
    assert snapshot(archive) == after
    remaining, remainder = export("256")
    assert remainder["member_ids"] == list(events)[4:]
    assert snapshot(catalog) == old_reader

    layout_pin = root / "layout-pin.json"
    private_json(layout_pin, packed["layout"])
    descriptor = json.loads(pin_bytes(archive, packed["layout"]))
    assert descriptor["format"] == "rustflow.native-history-layout.v1"
    assert descriptor["data"] == packed["parquet"]
    for pin in (packed["layout"], packed["parquet"]):
        pin_bytes(archive, pin)
        (archive / pin["path"]).rename(detached / pin["path"])
    shutil.rmtree(work)
    assert len(list(detached.iterdir())) == 2 and not work.exists()

    def inspect(pins=acks, layout=layout_pin, selected_run=run, error=None):
        return invoke("history", "inspect-pack", detached, layout, pins, "--run", selected_run, error=error)

    expected = dict(
        format="rustflow.history-pack-inspection/1", status="verified", layout=packed["layout"], run=run,
        groups=[dict(batch_id=manifest["batch_id"], namespace=namespace, reserved_incarnation=incarnation,
                     batch_member_count=2, events=[events[commit] for commit in manifest["member_ids"]])
                for _, manifest in selected],
    )
    assert inspect() == expected
    assert inspect(selected_run="missing") == dict(
        expected, status="no_match", run="missing",
        groups=[dict(group, events=[]) for group in expected["groups"]],
    )
    unavailable = "HISTORY_PACK_UNAVAILABLE"
    private_json(bad_acks, dict(manifests=[first[0], remaining]))
    inspect(bad_acks, error=unavailable)

    wrong_layout = root / "wrong-layout.json"
    for tamper in (
        dict(descriptor, format="rustflow.native-history-layout-fixture.v1"),
        dict(descriptor, groups=list(reversed(descriptor["groups"]))),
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
    flow = Path(sys.argv[1]).resolve(strict=True)
    assert flow.is_file() and flow.name == "flow"
    with tempfile.TemporaryDirectory(prefix="rf-packed-history-") as temp:
        journey(flow, Path(temp).resolve())
    print("Stock history pack: exact retry, original reader and ACKs preserved, detached rows and fault refusals verified.")
