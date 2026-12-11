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

from local_preview import db_snapshot
from ordinary_materialization_artifact_restore import artifact_path, cas_snapshot
from ordinary_scalar_materialization import run_installed


ASSET = "sales:totals"
SOURCE = (Path(__file__).resolve().parents[1] / "fixtures/store/dependent_scalar_materialization.py").read_text(
    encoding="utf-8"
)


def journey(work, flow, _python, env, pg=None):
    def call(db, verb, *args, code=0, error=None):
        backend = ["--postgres"] if pg else ["--db", db]
        return invoke(db, [flow, verb, *args, *backend], code=code, error=error)

    def invoke(db, argv, *, code=0, error=None):
        if pg:
            stdout = pg.command(argv[1], argv, cwd=work, env=pg.flow_env(db), code=code,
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

    def restore(db, cas, backup, **kwargs):
        return call(db, "artifact-restore-materialization", ASSET, backup, "--artifact-root", cas, **kwargs)

    def snapshot(db):
        return pg.snapshot(db) if pg else db_snapshot(db, ignore_empty_wal=True)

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
        accepted = rows(db, "task, attempt, commit_id, outcome", "acceptance")
    else:
        db.chmod(0o400)
        accepted = rows(db, "task, id, commit_id, digest",
                        "accepted JOIN attempt USING (run, revision, task, epoch)")
    retained = snapshot(db)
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

    materialization = producer["materialization"]
    catalog = work / "catalog"
    if not pg:
        catalog.mkdir(mode=0o700)
        export = [flow, "catalog", "export-sqlite", db, catalog, "local-materialization-v1",
                  "--supplied-inputs", ASSET, materialization["id"], materialization["commit"]]
        catalog_before = invoke(db, export)
        head = catalog / "catalog-v1.json"
        before_head = head.read_bytes()

    cas.with_name("cas-offline").rename(cas)
    backup = work / "exact-backup"
    backup.write_bytes(blob.read_bytes())
    assert blob == artifact_path(cas, materialization["artifact"])
    original_entries = set(cas_snapshot(cas))
    blob.unlink()
    missing = cas_snapshot(cas)
    wrong = work / "wrong-backup"
    wrong.write_bytes(b"total=13")
    refused_restore = b"no usable materialization artifact restoration report"
    restore(db, cas, wrong, code=2, error=refused_restore)
    assert cas_snapshot(cas) == missing and snapshot(db) == retained
    blob.write_bytes(wrong.read_bytes())
    blob.chmod(0o400)
    occupied = cas_snapshot(cas)
    restore(db, cas, backup, code=2, error=refused_restore)
    assert cas_snapshot(cas) == occupied and snapshot(db) == retained
    blob.unlink()
    missing = cas_snapshot(cas)

    prefix = "flow_native_v1." if pg else ""
    ledger = prefix + ("acceptance" if pg else "accepted")
    outcome = "outcome" if pg else "digest"
    graph = prefix + ("preview_materialization_v1" if pg else "preview_materialization_dag")
    for name, sql in (
        # The new name is well formed but contradicts the original admission pin.
        ("crossed_pin", f"""UPDATE {graph}
                            SET plan=replace(plan, '"amount":"prepare"', '"other":"prepare"')"""),
        ("crossed_receipt", f"""UPDATE {ledger} SET {outcome} =
                                    (SELECT {outcome} FROM {ledger} WHERE task='raw')
                                 WHERE task='prepare'"""),
        ("damaged_output", f"UPDATE {ledger} SET {outcome}='sha256:{'0' * 64}' WHERE task='totals'"),
        ("damaged_reservation", "UPDATE flow_native_v1.write_anchor SET kind='resource'" if pg else
                               "UPDATE write_generation SET highwater=2"),
    ):
        if pg:
            damaged = name
            pg.sql("postgres", f"CREATE DATABASE {damaged} TEMPLATE {db}")
            assert pg.sql(damaged, sql).strip() == "UPDATE 1"
        else:
            damaged = work / f"{name}.sqlite"
            with (closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as original,
                  closing(sqlite3.connect(damaged)) as copy, copy):
                original.backup(copy)
                assert copy.execute(sql).rowcount == 1
            damaged.chmod(0o400)
        if name == "crossed_pin":
            call(damaged, "inspect-materialization", ASSET, code=2, error=b"materialization")
        damaged_before = snapshot(damaged)
        restore(damaged, cas, backup, code=2, error=refused_restore)
        assert snapshot(damaged) == damaged_before and cas_snapshot(cas) == missing

    expected = dict(version=1, task="totals", asset=ASSET,
                    commit=materialization["commit"], artifact=materialization["artifact"])
    assert restore(db, cas, backup) == expected
    assert blob.read_bytes() == backup.read_bytes() == b"total=31"
    restored = cas_snapshot(cas)
    assert set(restored) == original_entries
    assert restore(db, cas, backup) == expected and cas_snapshot(cas) == restored
    assert call(db, "inspect-materialization", ASSET) == producer
    assert snapshot(db) == retained and not source.exists()
    if not pg:
        assert head.read_bytes() == before_head
        catalog_after = invoke(db, export)
        assert catalog_before["native"] == catalog_after["native"]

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
        before = snapshot(db)
        restore(db, cas, backup, code=2, error=refused_restore)
        assert snapshot(db) == before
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
          "source-free exact output repair; crossed, failed and uncertain evidence refused.")
