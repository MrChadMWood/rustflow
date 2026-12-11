"""Exercise the installed SQLite or dedicated PostgreSQL scalar materialization chain."""

import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from ordinary_scalar_materialization import run_installed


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


def journey(work, flow, _python, env, pg=None):
    def call(db, verb, source, *args, code=0, error=None):
        backend = ["--postgres"] if pg else ["--db", db]
        argv = [flow, verb, source, *backend, *args]
        if pg:
            stdout = pg.command(verb, argv, cwd=work, env=pg.flow_env(db), code=code,
                                error=None if error is None else error.decode())
            if error is not None:
                assert not stdout
                return
            return json.loads(stdout)
        result = subprocess.run(argv, cwd=work, env=env, capture_output=True, timeout=30)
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
        db = root / "native.sqlite"
        if pg:
            db = name.replace("-", "_")
            pg.sql("postgres", f"CREATE DATABASE {db}")
        return authoring, db, cas

    def materialize(source, db, cas, **kwargs):
        return call(db, "materialize", source, "--artifact-root", cas, **kwargs)

    def rows(db, columns, table):
        if pg:
            return [tuple(json.loads(row)) for row in pg.sql(
                db, f"SELECT json_build_array({columns}) FROM flow_native_v1.{table}"
            ).splitlines()]
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as native:
            return native.execute(f"SELECT {columns} FROM {table}").fetchall()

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
    if pg:
        pg.sql("postgres", f"ALTER DATABASE {db} SET default_transaction_read_only = on")
        assert pg.sql(db, "SHOW transaction_read_only").strip() == "on"
        retained = pg.snapshot(db)
        accepted = rows(db, "task, attempt, commit_id, outcome", "acceptance")
    else:
        accepted = rows(db, "task, id, commit_id, digest",
                        "accepted JOIN attempt USING (run, revision, task, epoch)")
    assert call(db, "inspect-materialization", ASSET) == producer
    receipts = {task: (attempt, commit, digest) for task, attempt, commit, digest in accepted}
    assert set(receipts) == {"raw", "prepare", "totals"}
    assert dict(rows(db, "task, id", "attempt")) == {
        task: receipt[0] for task, receipt in receipts.items()
    }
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
    assert rows(db, "task, epoch, released", "write_reservation") == [("totals", 1, True)]
    if pg:
        assert pg.snapshot(db) == retained
        # The argument rename is structurally valid, but contradicts the
        # digest pinned at native admission. Only corrupt a fixture copy.
        pg.sql("postgres", f"CREATE DATABASE crossed_pin TEMPLATE {db}")
        pg.sql("crossed_pin", """
            UPDATE flow_native_v1.preview_materialization_v1
               SET plan = replace(plan, '"amount":"prepare"', '"other":"prepare"')
        """)
        call("crossed_pin", "inspect-materialization", ASSET, code=2, error=b"materialization")

    complete = "complete" if pg else "accepted"
    for name, code, edit, attempts in (
        ("failed-root", 1, SOURCE.replace("return False", "raise ValueError()"),
         [("raw", complete)]),
        ("failed-middle", 1, SOURCE.replace("return 31", "raise ValueError()"),
         [("prepare", complete), ("raw", complete)]),
        ("lost-root", 2, SOURCE.replace("return False", "os._exit(23)"),
         [("raw", "held")]),
        ("lost-middle", 2, SOURCE.replace("return 31", "os._exit(23)"),
         [("prepare", "held"), ("raw", complete)]),
    ):
        source, db, cas = paths(name, edit)
        if code == 2:
            materialize(source, db, cas, code=code, error=b"materialization")
        else:
            failed = materialize(source, db, cas, code=code)
            assert failed["producer"]["status"] == "pending"
            if name == "failed-root":
                assert failed["downstream"]["prepare"] == {"status": "blocked"}
        passive = call(db, "inspect-materialization", ASSET)
        assert passive == dict(version=1, status="pending", task="totals", asset=ASSET)
        assert not list(cas.glob("*/blob-*"))
        assert sorted(rows(db, "task, state", "attempt")) == attempts
        assert rows(db, "task", "write_reservation") == []
        if pg:
            assert rows(db, "last_value, is_called", "write_reservation_generation_seq") == [(1, False)]
            assert rows(db, "name", "write_anchor") == []
        else:
            assert rows(db, "highwater", "write_generation") == [(0,)]

    source, db, cas = paths("crossed", SOURCE.replace('"amount": "prepare"', '"amount": "raw"'))
    materialize(source, db, cas, code=2, error=b"materialize supports data inputs only on the producer")
    if pg:
        assert pg.sql(db, "SELECT to_regnamespace('flow_native_v1') IS NULL").strip() == "t"
    else:
        assert not db.exists()
    assert not list(cas.iterdir())


if __name__ == "__main__":
    if len(sys.argv) != 2 or Path(sys.argv[1]).suffix == ".whl":
        raise SystemExit(run_installed(journey, __doc__, "dependent materialization", "rf-dep-"))
    flow = Path(sys.argv[1]).resolve(strict=True)
    env = dict(os.environ)
    env.pop("PYTHONPATH", None)
    with tempfile.TemporaryDirectory(prefix="dependent-materialization-") as scratch:
        journey(Path(scratch), flow, None, env)
    print("Stock SQLite: two exact scalar DATA hops, accepted asset and offline receipt pins; "
          "crossed graph, failures, and uncertain loss left the producer unreserved.")
