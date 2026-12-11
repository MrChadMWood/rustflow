"""Exercise the installed bounded history pack and detached exact-run reader."""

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
    detached_pair = root / "detached-pair"
    for directory in (work, archive, catalog, control, detached, detached_pair):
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

    def accepted():
        with closing(sqlite3.connect(native.as_uri() + "?mode=ro", uri=True)) as db:
            return db.execute(
                "SELECT commit_id, run, revision, task, epoch, succeeded, digest"
                " FROM accepted ORDER BY commit_id"
            ).fetchall()

    with closing(sqlite3.connect(native.as_uri() + "?mode=ro", uri=True)) as db:
        namespace, incarnation = db.execute("SELECT namespace, incarnation FROM deployment").fetchone()
    old_rows = accepted()
    assert len(old_rows) == 5
    [run] = {row[1] for row in old_rows}
    other = work / "other.py"
    other.write_text("from flow_sdk.local import task\n" + "".join(
        f"@task\ndef other_{index}():\n    return {index}\n" for index in range(3)
    ), encoding="utf-8")
    invoke("run", other, "--db", native)
    rows = accepted()
    assert len(rows) == 8
    [other_run] = {row[1] for row in rows} - {run}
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

    def export(limit, selected_run=run):
        reply = invoke("history", "export-next", profile, "--limit", limit, "--run", selected_run)
        assert reply["status"] == "acknowledged"
        pin = reply["manifest"]
        manifest = json.loads(pin_bytes(archive, pin))
        pin_bytes(archive, manifest["parquet"])
        return pin, manifest

    first, second = export("2"), export("2")
    third, fourth = export("1", other_run), export("2", other_run)
    selected = sorted([first, second, third, fourth], key=lambda pair: pair[1]["batch_id"])
    assert first[1]["member_ids"] + second[1]["member_ids"] == [row[0] for row in old_rows[:4]]
    assert third[1]["member_ids"] + fourth[1]["member_ids"] == [
        row[0] for row in rows if row[1] == other_run
    ]
    pair_acks = root / "pair-pins.json"
    private_json(pair_acks, dict(manifests=[first[0], second[0]]))
    acks = root / "ack-pins.json"
    pins = [pin for pin, _ in selected]
    private_json(acks, dict(manifests=pins))
    request = work / "old-generation.json"
    private_json(request, dict(generation="old-reader", expected=None, run=run, assets=[],
                               batches=sorted([first[1]["batch_id"], second[1]["batch_id"]])))
    published = invoke("catalog", "publish-managed", profile, request)
    old = (catalog / "catalog-v1.json").read_bytes()
    assert old == pin_bytes(catalog, published["root"])

    def snapshot(directory):
        return {p: (p.stat().st_ino, p.read_bytes()) for p in directory.rglob("*") if p.is_file()}

    old_reader = snapshot(catalog)
    original_archive = snapshot(archive)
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
    remaining, remainder = export("256")
    assert remainder["member_ids"] == [old_rows[-1][0]]
    assert snapshot(catalog) == old_reader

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
            pin_bytes(archive, pin)
            (archive / pin["path"]).rename(destination / pin["path"])
    shutil.rmtree(work)
    assert len(list(detached.iterdir())) == len(list(detached_pair.iterdir())) == 2
    assert not work.exists()

    def inspect(pins=acks, layout=layout_pin, selected_run=run, error=None, directory=detached):
        return invoke("history", "inspect-pack", directory, layout, pins, "--run", selected_run, error=error)

    expected = dict(
        format="rustflow.history-pack-inspection/1", status="verified", layout=packed["layout"], run=run,
        groups=[dict(batch_id=manifest["batch_id"], namespace=namespace, reserved_incarnation=incarnation,
                      batch_member_count=len(manifest["member_ids"]),
                      events=[events[commit] for commit in manifest["member_ids"]
                              if events[commit]["invocation"]["run"] == run])
                for _, manifest in selected],
    )
    assert inspect() == expected
    pair_layout = root / "pair-layout-pin.json"
    private_json(pair_layout, pair["layout"])
    assert inspect(pins=pair_acks, layout=pair_layout, directory=detached_pair) == dict(
        expected, layout=pair["layout"], groups=[group for group in expected["groups"] if group["events"]]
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
    flow = Path(sys.argv[1]).resolve(strict=True)
    assert flow.is_file() and flow.name == "flow"
    with tempfile.TemporaryDirectory(prefix="rf-packed-history-") as temp:
        journey(flow, Path(temp).resolve())
    print("Stock history pack: two- and four-batch retries, detached exact-run rows, and fault refusals verified.")
