"""Inspect one wheel-exported Parquet batch after removing its entire workspace."""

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


def journey(flow, root):
    work = root / "workspace"
    archive, destination, control = (work / name for name in ("archive", "catalog", "control"))
    detached = root / "detached"
    for directory in (work, archive, destination, control, detached):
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
    source.write_text(
        "from flow_sdk.local import task\n"
        "@task\ndef first():\n    return 37\n"
        "@task\ndef second():\n    return False\n",
        encoding="utf-8",
    )
    native = work / "native.sqlite"
    invoke("run", source, "--db", native)
    with closing(sqlite3.connect(native.as_uri() + "?mode=ro", uri=True)) as db:
        namespace, incarnation = db.execute("SELECT namespace, incarnation FROM deployment").fetchone()
        rows = db.execute(
            "SELECT commit_id, run, revision, task, epoch, succeeded, digest FROM accepted ORDER BY commit_id"
        ).fetchall()
    assert {row[3] for row in rows} == {"first", "second"} and all(row[5] for row in rows)
    [run] = {row[1] for row in rows}
    expected = [
        dict(event_id=event, invocation=dict(run=run, revision=revision, task=task),
             epoch=epoch, succeeded=bool(succeeded), outcome_digest=outcome)
        for event, run, revision, task, epoch, succeeded, outcome in rows
    ]
    profile = work / "history.json"
    owner = dict(version=1, namespace=namespace, incarnation=incarnation, native_db=str(native),
                 archive=str(archive), control=str(control), destination=str(destination))
    private_json(profile, owner)
    owner["scope"] = invoke("history", "enroll", profile)["scope"]
    private_json(profile, owner)
    exported = invoke("history", "export-next", profile, "--limit", "256", "--run", run)
    assert exported["status"] == "acknowledged" and exported["run"] == run
    pin = exported["manifest"]
    ack = root / "ack.json"
    private_json(ack, pin)
    manifest = json.loads((archive / pin["path"]).read_bytes())
    assert manifest["member_ids"] == [event["event_id"] for event in expected]
    parquet = manifest["parquet"]
    for reference in [pin, parquet]:
        origin = archive / reference["path"]
        raw = origin.read_bytes()
        assert "sha256:" + hashlib.sha256(raw).hexdigest() == reference["sha256"]
        assert len(raw) == reference["size"]
        origin.rename(detached / reference["path"])
    shutil.rmtree(work)
    assert set(root.iterdir()) == {detached, ack}
    paths = {detached / pin["path"], detached / parquet["path"]}
    assert set(detached.iterdir()) == paths

    def inspect(pinned=ack, *args, error=None):
        return invoke("history", "inspect-batch", detached, pinned, *args, error=error)

    all_rows = dict(
        format="rustflow.history-batch-inspection/1", status="verified",
        ack_evidence="caller_retained_manifest_pin", batch_id=manifest["batch_id"],
        namespace=namespace, reserved_incarnation=incarnation,
        batch_member_count=2, manifest=pin, parquet=parquet, run=None, events=expected,
    )
    before = {p: (p.stat().st_ino, p.read_bytes()) for p in paths}
    assert inspect() == all_rows
    assert inspect(ack, "--run", run) == dict(all_rows, run=run)
    assert inspect(ack, "--run", "absent") == dict(all_rows, run="absent", status="no_match", events=[])
    assert {p: (p.stat().st_ino, p.read_bytes()) for p in detached.iterdir()} == before

    crossed = root / "crossed.json"
    for wrong in (dict(pin, sha256="sha256:" + "0" * 64), dict(pin, path="../" + pin["path"])):
        private_json(crossed, wrong)
        inspect(crossed, error="HISTORY_BATCH_UNAVAILABLE")
    inspect(detached / pin["path"], error="INVALID_HISTORY_ACK_PIN")
    for path in paths:
        original = path.read_bytes()
        withheld = root / "withheld"
        path.rename(withheld)
        inspect(error="HISTORY_BATCH_UNAVAILABLE")
        assert not path.exists()
        withheld.rename(path)
        path.write_bytes(bytes([original[0] ^ 1]) + original[1:])
        inspect(ack, "--run", "absent", error="HISTORY_BATCH_UNAVAILABLE")
        path.write_bytes(original)
    assert inspect() == all_rows
    assert {p: (p.stat().st_ino, p.read_bytes()) for p in detached.iterdir()} == before


if __name__ == "__main__":
    flow = Path(sys.argv[1]).resolve(strict=True)
    assert flow.is_file() and flow.name == "flow"
    with tempfile.TemporaryDirectory(prefix="rf-detached-history-") as temp:
        journey(flow, Path(temp).resolve())
    print("Detached history: exact acknowledged rows, scoped miss, and crossed, missing or damaged evidence refused.")
