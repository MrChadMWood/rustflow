"""Exercise the stock SQLite scalar DATA chain ending in one required asset."""

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path


ASSET = "sales:totals"
SOURCE = """\
import os
from flow_sdk.local import task

@task
def raw():
    return False

@task(inputs={"record": "raw"})
def prepare(record):
    assert record is False
    return 31

@task(inputs={"amount": "prepare"}, assets=["sales:totals"])
def totals(amount):
    assert type(amount) is int and amount == 31
    return b"total=31"
"""


def journey(flow, work):
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)

    def call(*args, code=0, error=None):
        result = subprocess.run([flow, *args], cwd=work, env=env, capture_output=True, timeout=30)
        assert result.returncode == code, result
        if error is not None:
            assert not result.stdout and error in result.stderr, result
            return
        assert not result.stderr, result
        return json.loads(result.stdout)

    def paths(name, source):
        root = work / name
        root.mkdir(mode=0o700)
        cas = root / "cas"
        cas.mkdir(mode=0o700)
        authoring = root / "tasks.py"
        authoring.write_text(source, encoding="utf-8")
        return authoring, root / "native.sqlite", cas

    def materialize(source, db, cas, **kwargs):
        return call("materialize", source, "--db", db, "--artifact-root", cas, **kwargs)

    source, db, cas = paths("accepted", SOURCE)
    report = materialize(source, db, cas)
    assert report["downstream"] == {
        "raw": {"status": "succeeded", "value": False},
        "prepare": {"status": "succeeded", "value": 31},
    }
    assert report["downstream"]["raw"]["value"] is False
    producer = report["producer"]
    assert producer["status"] == "succeeded" and producer["asset"] == ASSET
    [blob] = cas.glob("*/blob-*")
    assert blob.read_bytes() == b"total=31"
    assert producer["materialization"]["artifact"]["blob_digest"] == (
        "sha256:" + hashlib.sha256(blob.read_bytes()).hexdigest()
    )
    for path in (source, cas):
        path.rename(path.with_name(path.name + "-offline"))
    assert call("inspect-materialization", ASSET, "--db", db) == producer
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as native:
        receipts = {task: (attempt, commit, digest) for task, attempt, commit, digest in native.execute(
            "SELECT task, id, commit_id, digest FROM accepted JOIN attempt USING (run, revision, task, epoch)",
        )}
        assert set(receipts) == {"raw", "prepare", "totals"}
        assert producer["materialization"]["commit"] == receipts["totals"][1]
        assert producer["supplied_inputs"] == [
            dict(consumer=consumer, consumer_attempt=receipts[consumer][0],
                 consumer_commit=receipts[consumer][1], input=argument, upstream=upstream,
                 upstream_attempt=receipts[upstream][0], upstream_commit=receipts[upstream][1],
                 upstream_outcome=receipts[upstream][2])
            for consumer, argument, upstream in (
                ("prepare", "record", "raw"), ("totals", "amount", "prepare"),
            )
        ]

    for name, code, edit, attempts in (
        ("failed-root", 1, SOURCE.replace("return False", "raise ValueError()"),
         [("raw", "accepted")]),
        ("failed-middle", 1, SOURCE.replace("return 31", "raise ValueError()"),
         [("prepare", "accepted"), ("raw", "accepted")]),
        ("lost-middle", 2, SOURCE.replace("return 31", "os._exit(23)"),
         [("prepare", "held"), ("raw", "accepted")]),
    ):
        source, db, cas = paths(name, edit)
        if code == 2:
            materialize(source, db, cas, code=code, error=b"materialization")
        else:
            failed = materialize(source, db, cas, code=code)
            assert failed["producer"]["status"] == "pending"
            if name == "failed-root":
                assert failed["downstream"]["prepare"] == {"status": "blocked"}
        passive = call("inspect-materialization", ASSET, "--db", db)
        assert passive == dict(version=1, status="pending", task="totals", asset=ASSET)
        assert not list(cas.glob("*/blob-*"))
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as native:
            assert native.execute("SELECT task,state FROM attempt ORDER BY task").fetchall() == attempts
            assert native.execute("SELECT * FROM write_reservation").fetchall() == []
            assert native.execute("SELECT highwater FROM write_generation").fetchone() == (0,)

    source, db, cas = paths("crossed", SOURCE.replace('"amount": "prepare"', '"amount": "raw"'))
    materialize(source, db, cas, code=2, error=b"materialize supports data inputs only on the producer")
    assert not db.exists()
    # Python rejects before even asking for a PostgreSQL connection.
    call("materialize", source.parent.parent / "accepted" / "tasks.py-offline", "--postgres",
         "--artifact-root", cas, code=2, error=b"materialize supports data inputs only on the producer")


if __name__ == "__main__":
    flow = Path(sys.argv[1]).resolve(strict=True)
    with tempfile.TemporaryDirectory(prefix="dependent-materialization-") as scratch:
        journey(flow, Path(scratch))
    print("Stock SQLite: two exact scalar DATA hops, accepted asset and offline receipt pins; "
          "crossed graph, failures, and uncertain loss left the producer unreserved.")
