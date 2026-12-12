"""Passive recovery of one typed manual stock batch and its empty successor."""

import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import shutil
import sqlite3
import tempfile

from incremental_capture import Capture, batch_pin, check_receipt, digest, record_options
from local_preview import ROOT, command, db_snapshot, require
from ordinary_named_recovery import history
from ordinary_placed_json_recovery import mutate_copy
from ordinary_rerun import install

STREAM = "sample-orders-v1"
V1 = [["seq", "uint64"], ["order", "string"], ["quantity", "uint32"]]
V2 = [*V1, ["currency", "nullable-string"]]
ROWS = [
    {"seq": 2, "order": "A-17", "quantity": 2},
    {"seq": 4, "order": "B-19", "quantity": 3},
]
LANDING = json.dumps(ROWS, separators=(",", ":")).encode()


def observed_poll(root, prior, after, through, columns):
    path = root / f"snapshot-{through}.json"
    raw = json.dumps({"stream": STREAM, "sealed_through": through, "columns": columns,
                      "changes": ROWS}).encode()
    path.write_bytes(raw)
    return path, (
        STREAM, "--snapshot", path, "--snapshot-sha256", digest(raw),
        "--expect-revision", str(prior), "--after", str(after), "--through", str(through),
    )


def check(root, flow, env):
    source = Capture(root, flow, env, "source", STREAM)
    original = source.workspace / "native.sqlite"
    cas = source.workspace / "cas"
    identity = source.invoke("init")
    expect = ["--expect-incarnation", identity["incarnation"]]
    inactive = {**identity, "active": False}
    inactive.pop("status")
    restored = Capture(root, flow, env, "restored", STREAM)
    restored.workspace.mkdir(mode=0o700)
    target, target_cas = (restored.workspace / name for name in ("native.sqlite", "cas"))

    def recover(action, db, *args, code=0):
        raw = command(action, [flow, action, "--db", db, *args], root, env, code=code)
        if code:
            require(not raw, f"{action} emitted a report on refusal")
            return None
        return json.loads(raw)

    def refuse_copy(db, *artifact_args, authority=expect):
        before = db_snapshot(db, ignore_empty_wal=True)
        recover("recovery-copy", db, *authority, "--target-db", target, *artifact_args, code=2)
        require(not list(restored.workspace.glob("native.sqlite*")), "refusal published a database or sidecar")
        require(db_snapshot(db, ignore_empty_wal=True) == before, "copy refusal changed source history")

    first_file, first_args = observed_poll(root, 0, 0, 4, V1)
    empty_file, empty_args = observed_poll(root, 1, 4, 7, V2)
    first = source.invoke("poll", *first_args)
    schema1, schema2 = (digest(json.dumps(["fixture-order-columns-v1", columns],
                                        separators=(",", ":")).encode()) for columns in (V1, V2))
    check_receipt(first, 1, schema1, 1)
    original_args = ["--artifact-root", cas]
    source_only = source.snapshot()
    recover("recovery-status", original, code=2)
    recover("recovery-deactivate", original, *expect, code=2)
    require(source.snapshot() == source_only, "recovery changed an incomplete pair")
    incomplete = root / "missing-successor.sqlite"
    mutate_copy(original, incomplete, "UPDATE deployment SET active = 0")
    refuse_copy(incomplete, *original_args)
    empty = source.invoke("poll", *empty_args)
    check_receipt(empty, 2, schema2, 0)
    cursor = digest(f"fixture-order-sequence-v1\0{STREAM}\0{7}".encode())
    source.checkpoint(2, cursor)
    reader = digest(b"original orders reader policy")
    selection = source.pending(2, f"{schema1}={reader}")
    require(selection["batches"] == [batch_pin(first, reader)], "empty poll discarded the accepted backlog")
    freshness = source.freshness(first, 0)
    accepted_ms = int(freshness["evidence"]["accepted_ms"])
    require(accepted_ms > 0, "capture did not retain the acceptance clock")
    fresh_at_acceptance = source.freshness(first, accepted_ms)
    require(fresh_at_acceptance["status"] == "fresh", "capture was not fresh at acceptance")

    # Raw record can supply precisely the same keys and bytes. Replaying as
    # typed poll must not bless an ambiguous or mixed native history.
    with closing(sqlite3.connect(original.as_uri() + "?mode=ro", uri=True)) as reader_db:
        pins = reader_db.execute("SELECT cursor, window, schema FROM source_capture ORDER BY revision").fetchall()
    raw = root / "exact-landing-backup"
    raw.write_bytes(LANDING)
    for name in ("raw", "mixed"):
        other = Capture(root, flow, env, name, STREAM)
        other_db = other.workspace / "native.sqlite"
        other_id = other.invoke("init")
        for prior, ((raw_cursor, window, schema), args) in enumerate(zip(pins, (first_args, empty_args))):
            if name == "mixed" and prior == 0:
                other.invoke("poll", *args)
            else:
                poll = ["--empty"] if prior else ["--batch", raw]
                receipt = other.invoke("record", STREAM,
                                       *record_options(prior, *poll, cursor=raw_cursor,
                                                       window=window, schema=schema))
                require(other.invoke("poll", *args) == receipt, "replay changed an existing raw receipt")
        before = other.snapshot()
        other_expect = ["--expect-incarnation", other_id["incarnation"]]
        recover("recovery-status", other_db, code=2)
        recover("recovery-deactivate", other_db, *other_expect, code=2)
        require(other.snapshot() == before, "refusal changed raw or mixed history")
        parked = root / f"inactive-{name}.sqlite"
        mutate_copy(other_db, parked, "UPDATE deployment SET active = 0")
        refuse_copy(parked, "--artifact-root", other.workspace / "cas", authority=other_expect)
    raw.unlink()

    require(recover("recovery-status", original) == {**inactive, "active": True}, "wrong source authority")
    refuse_copy(original, *original_args)
    require(recover("recovery-deactivate", original, *expect) == inactive, "source was not fenced")
    retained = history(original)
    original_bytes = source.snapshot()
    for path in (first_file, empty_file):
        path.unlink()
    shutil.copytree(cas, target_cas)
    cas.rename(root / "source-landing-offline")
    verified_args = ["--artifact-root", target_cas]
    refuse_copy(original)
    refuse_copy(original, *original_args)

    (blob,) = (target_cas / identity["namespace"]).glob("blob-*")
    require(blob.read_bytes() == LANDING, "wrong independently provisioned landing")
    parked = root / "missing-landing"
    blob.rename(parked)
    refuse_copy(original, *verified_args)
    blob.write_bytes(b" " + LANDING[1:])
    blob.chmod(0o400)
    refuse_copy(original, *verified_args)
    parked.replace(blob)
    for label, sql, trigger in (
        ("held-attempt", "UPDATE attempt SET state = 'held' WHERE id = "
         "(SELECT t.id FROM attempt t JOIN accepted a USING (run,revision,task,epoch) "
         "JOIN source_capture c USING (commit_id) WHERE c.revision=2)", None),
        ("crossed-head", "UPDATE source_capture SET cursor = "
         "(SELECT cursor FROM source_capture WHERE revision=1) WHERE revision=2", None),
        ("missing-recency", "DELETE FROM capture_landing_clock", "capture_landing_clock_delete"),
    ):
        damaged = root / f"{label}.sqlite"
        mutate_copy(original, damaged, sql, trigger=trigger)
        refuse_copy(damaged, *verified_args)
        recover("recovery-validate", damaged, *expect, *verified_args, code=2)

    require(recover("recovery-copy", original, *expect, "--target-db", target, *verified_args) == inactive,
            "typed manual copy did not retain the original inactive incarnation")
    require(recover("recovery-validate", target, *expect, *verified_args) == inactive,
            "independent landing did not validate")
    require(history(target) == retained, "passive copy changed the native receipt and checkpoint history")
    restored.fetch(1, first["commit"], first["materializations"][0], expected_bytes=LANDING)
    snapshot = restored.snapshot()
    recover("recovery-activate", target, *expect, *verified_args, code=2)
    later_file, later = observed_poll(root, 2, 7, 9, V2)
    restored.invoke("poll", *later, code=2)
    later_file.unlink()
    target_cas.rename(root / "target-landing-offline")
    recover("recovery-validate", target, *expect, *verified_args, code=2)
    require(recover("recovery-status", target) == inactive, "stopped copy acquired authority")
    require(restored.freshness(first, accepted_ms) == fresh_at_acceptance,
            "offline copy changed the original landing recency or receipt")
    require(restored.pending(2, f"{schema1}={reader}") == selection, "offline copy changed the exact backlog")
    restored.checkpoint(2, cursor)
    require(source.snapshot() == original_bytes and restored.snapshot() == snapshot,
            "passive validation or refused writes changed history")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    wheel = parser.parse_args().wheel.resolve()
    require(wheel.is_file() and not wheel.is_relative_to(ROOT), "provide a wheel outside the checkout")
    with tempfile.TemporaryDirectory(prefix="rf-manual-orders-restore-") as temp:
        root = Path(temp).resolve()
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        flow, _ = install(root, wheel, env)
        check(root, flow, env)
    print(f"PASS installed passive manual typed orders recovery: {wheel}")


if __name__ == "__main__":
    main()
