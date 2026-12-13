"""Passive recovery of settled stock manual typed orders windows."""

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
CORRECTION = {"seq": 10, "order": "A-17", "quantity": 8, "currency": "USD"}
CORRECTED_LANDING = json.dumps([CORRECTION], separators=(",", ":")).encode()


def observed_poll(root, prior, after, through, columns, changes=ROWS):
    path = root / f"snapshot-{through}.json"
    raw = json.dumps({"stream": STREAM, "sealed_through": through, "columns": columns,
                      "changes": changes}).encode()
    path.write_bytes(raw)
    return path, (
        STREAM, "--snapshot", path, "--snapshot-sha256", digest(raw),
        "--expect-revision", str(prior), "--after", str(after), "--through", str(through),
    )


def check(root, flow, env, *, extended=False):
    root.mkdir(mode=0o700)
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

    def repair(capture, receipt, backup, *, source_key=STREAM, materialization=None, code=0, state=None):
        return capture.invoke(
            "repair-landing", source_key, "--revision", str(receipt["revision"]),
            "--commit", receipt["commit"], "--materialization",
            materialization or receipt["materializations"][0], "--file", backup,
            code=code, state=state,
        )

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
    polls = [(first_file, first_args, first), (empty_file, empty_args, empty)]
    landings = [(first, LANDING)]
    readers = (digest(b"original orders reader policy"), digest(b"revised orders reader policy"))
    schema_pins = [f"{schema1}={readers[0]}"]
    through = 7
    if extended:
        for end, changes, landing in (
            (11, [*ROWS, CORRECTION], CORRECTED_LANDING),
            (13, [*ROWS, CORRECTION], None),
            (14, [*ROWS, CORRECTION], None),
        ):
            path, args = observed_poll(root, len(polls), through, end, V2, changes)
            receipt = source.invoke("poll", *args)
            check_receipt(receipt, len(polls) + 1, schema2, int(landing is not None))
            polls.append((path, args, receipt))
            if landing is not None:
                landings.append((receipt, landing))
            through = end
        schema_pins.append(f"{schema2}={readers[1]}")
    head = len(polls)
    cursor = digest(f"fixture-order-sequence-v1\0{STREAM}\0{through}".encode())
    source.checkpoint(head, cursor)
    selection = source.pending(head, *schema_pins)
    expected = [batch_pin(receipt, reader) for (receipt, _), reader in zip(landings, readers)]
    require(selection["batches"] == expected, "empty polls discarded the accepted backlog")
    clocks = []
    for receipt, _ in landings:
        accepted_ms = int(source.freshness(receipt, 0)["evidence"]["accepted_ms"])
        require(accepted_ms > 0, "capture did not retain the acceptance clock")
        at_acceptance = source.freshness(receipt, accepted_ms)
        require(at_acceptance["status"] == "fresh", "capture was not fresh at acceptance")
        clocks.append((receipt, accepted_ms, at_acceptance))

    # Raw record can supply precisely the same keys and bytes. Replaying as
    # typed poll must not bless an ambiguous or mixed native history.
    with closing(sqlite3.connect(original.as_uri() + "?mode=ro", uri=True)) as reader_db:
        pins = reader_db.execute("SELECT cursor, window, schema FROM source_capture ORDER BY revision").fetchall()
    raw = root / "exact-landing-backup"
    payloads = {receipt["revision"]: data for receipt, data in landings}
    for name in ("raw", "mixed"):
        other = Capture(root, flow, env, name, STREAM)
        other_db = other.workspace / "native.sqlite"
        other_id = other.invoke("init")
        for prior, (capture_pin, (_, args, accepted)) in enumerate(zip(pins, polls, strict=True)):
            raw_cursor, window, schema = capture_pin
            if name == "mixed" and prior < head - 1:
                other.invoke("poll", *args)
            else:
                if payload := payloads.get(accepted["revision"]):
                    raw.write_bytes(payload)
                    poll = ["--batch", raw]
                else:
                    poll = ["--empty"]
                receipt = other.invoke("record", STREAM,
                                       *record_options(prior, *poll, cursor=raw_cursor,
                                                       window=window, schema=schema))
                require(other.invoke("poll", *args) == receipt, "replay changed an existing raw receipt")
        before = other.snapshot()
        other_expect = ["--expect-incarnation", other_id["incarnation"]]
        recover("recovery-status", other_db, code=2)
        recover("recovery-deactivate", other_db, *other_expect, code=2)
        raw.write_bytes(LANDING)
        repair(other, first, raw, code=2)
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
    for path, _, _ in polls:
        path.unlink()
    verified_args = ["--artifact-root", cas]
    refuse_copy(original)

    def blob_path(landing):
        return cas / identity["namespace"] / f"blob-{digest(landing).removeprefix('sha256:')}"

    wrong = root / "wrong-landing-backup"
    exact = root / "exact-landing-backup"
    for receipt, landing in landings:
        blob = blob_path(landing)
        require(blob.read_bytes() == landing, "wrong independently provisioned landing")
        landing_id = receipt["materializations"][0]
        siblings = {item: (item.stat().st_ino, item.read_bytes())
                    for item in blob.parent.iterdir() if item != blob}
        blob.rename(exact)
        refuse_copy(original, *verified_args)
        if receipt == first:
            repair(source, first, exact, source_key="orders", code=2)
            repair(source, empty, exact, materialization=landing_id, code=2)
            repair(source, {**first, "revision": head + 1}, exact, code=2)
            if extended:
                later = landings[1][0]
                repair(source, {**first, "commit": later["commit"]}, exact, code=2)
                repair(source, first, exact, materialization=later["materializations"][0], code=2)
        wrong.write_bytes(b" " + landing[1:])
        repair(source, receipt, wrong, code=2)
        require(not blob.exists(), "refused repair installed bytes")
        blob.write_bytes(wrong.read_bytes())
        blob.chmod(0o400)
        refuse_copy(original, *verified_args)
        inode = blob.stat().st_ino
        repair(source, receipt, exact, code=2)
        require(blob.stat().st_ino == inode and blob.read_bytes() == wrong.read_bytes(),
                "repair replaced a corrupt occupied object")
        blob.unlink()

        report = repair(source, receipt, exact)
        require(report == {
            "version": 1, "source": STREAM, "revision": receipt["revision"],
            "commit": receipt["commit"], "materialization": landing_id,
            "artifact": {"format": "artifact-ref-v1", "backend": "local",
                         "workspace_id": identity["namespace"], "blob_digest": digest(landing),
                         "byte_count": str(len(landing))},
        }, "repair did not report the original landing reference")
        inode = blob.stat().st_ino
        require(repair(source, receipt, exact) == report and blob.stat().st_ino == inode,
                "exact repair replaced the occupied good object")
        exact.unlink()
        source.fetch(receipt["revision"], receipt["commit"], landing_id, expected_bytes=landing)
        require({item: (item.stat().st_ino, item.read_bytes())
                 for item in blob.parent.iterdir() if item != blob} == siblings,
                "repair changed a sibling or leaked an entry")
        require(source.snapshot() == original_bytes and history(original) == retained,
                "repair changed native history")
    exact.write_bytes(LANDING)
    for label, sql, trigger in (
        ("held-attempt", "UPDATE attempt SET state = 'held' WHERE id = "
         "(SELECT t.id FROM attempt t JOIN accepted a USING (run,revision,task,epoch) "
         "JOIN source_capture c USING (commit_id) WHERE c.revision=2)", None),
        ("crossed-cursor", "UPDATE source_capture SET cursor = "
         "(SELECT cursor FROM source_capture WHERE revision=1) WHERE revision=2", None),
        ("gapped-revisions", f"UPDATE source_capture SET revision={head + 1} WHERE revision=2", None),
        ("missing-recency", "DELETE FROM capture_landing_clock WHERE commit_id = "
         "(SELECT commit_id FROM source_capture WHERE revision=1)", "capture_landing_clock_delete"),
    ):
        damaged_workspace = root / label
        damaged_workspace.mkdir(mode=0o700)
        damaged = damaged_workspace / "native.sqlite"
        mutate_copy(original, damaged, sql, trigger=trigger)
        damaged.chmod(0o600)
        shutil.copytree(cas, damaged_workspace / "cas")
        source.invoke("checkpoint", STREAM, state=damaged_workspace)
        repair(source, first, exact, code=2, state=damaged_workspace)
        refuse_copy(damaged, *verified_args)
        recover("recovery-validate", damaged, *expect, *verified_args, code=2)

    require(recover("recovery-copy", original, *expect, "--target-db", target, *verified_args) == inactive,
            "typed manual copy did not retain the original inactive incarnation")
    shutil.copytree(cas, target_cas)
    cas.rename(root / "source-landing-offline")
    recover("recovery-validate", target, *expect, *original_args, code=2)
    verified_args = ["--artifact-root", target_cas]
    require(recover("recovery-validate", target, *expect, *verified_args) == inactive,
            "independent landing did not validate")
    require(history(target) == retained, "passive copy changed the native receipt and checkpoint history")
    for receipt, landing in landings:
        restored.fetch(receipt["revision"], receipt["commit"], receipt["materializations"][0],
                       expected_bytes=landing)
    snapshot = restored.snapshot()
    recover("recovery-activate", target, *expect, *verified_args, code=2)
    later_file, later = observed_poll(root, head, through, through + 2, V2)
    restored.invoke("poll", *later, code=2)
    later_file.unlink()
    target_cas.rename(root / "target-landing-offline")
    recover("recovery-validate", target, *expect, *verified_args, code=2)
    require(recover("recovery-status", target) == inactive, "stopped copy acquired authority")
    for receipt, accepted_ms, at_acceptance in clocks:
        require(restored.freshness(receipt, accepted_ms) == at_acceptance,
                "offline copy changed the original landing recency or receipt")
    require(restored.pending(head, *schema_pins) == selection, "offline copy changed the exact backlog")
    restored.checkpoint(head, cursor)
    require(source.snapshot() == original_bytes and restored.snapshot() == snapshot,
             "passive validation or refused writes changed history")


def check_bound(root, flow, env):
    source = Capture(root, flow, env, "all-empty", STREAM)
    initialized = source.invoke("init")
    db = source.workspace / "native.sqlite"
    expect = ["--expect-incarnation", initialized["incarnation"]]

    def recover(verb, path, *args, code=0):
        authority = [] if verb == "recovery-status" else expect
        return command(verb, [flow, verb, "--db", path, *authority, *args], root, env, code=code)

    for prior in range(33):
        path, args = observed_poll(root, prior, prior, prior + 1, V1, [])
        receipt = source.invoke("poll", *args)
        require(not receipt["materializations"], "empty poll stored a landing")
        path.unlink()
        if prior == 31:
            # Copy the bounded history without deactivating the original,
            # which must remain able to accept one more poll.
            parked, retained = root / "bounded.sqlite", root / "retained.sqlite"
            mutate_copy(db, parked, "UPDATE deployment SET active = 0")
            recover("recovery-copy", parked, "--target-db", retained)
            recover("recovery-validate", retained)
            require(history(parked) == history(retained), "copy changed the all-empty history")
    before = source.snapshot()
    require(not recover("recovery-status", db, code=2), "over-limit status emitted a report")
    require(not recover("recovery-deactivate", db, code=2), "over-limit deactivation emitted a report")
    require(source.snapshot() == before, "over-limit refusal changed the source")
    oversized, target = root / "oversized.sqlite", root / "refused.sqlite"
    mutate_copy(db, oversized, "UPDATE deployment SET active = 0")
    require(not recover("recovery-copy", oversized, "--target-db", target, code=2),
            "over-limit copy emitted a report")
    require(not list(root.glob("refused.sqlite*")), "over-limit copy published a database or sidecar")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    wheel = parser.parse_args().wheel.resolve()
    require(wheel.is_file() and not wheel.is_relative_to(ROOT), "provide a wheel outside the checkout")
    with tempfile.TemporaryDirectory(prefix="rf-manual-orders-restore-") as temp:
        root = Path(temp).resolve()
        env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
        flow, _ = install(root, wheel, env)
        check(root / "pair", flow, env)
        check(root / "history", flow, env, extended=True)
        check_bound(root, flow, env)
    print(f"PASS installed exact landing byte repair and passive manual typed orders recovery: {wheel}")


if __name__ == "__main__":
    main()
