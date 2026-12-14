"""Exercise raw and typed local capture and durable history from an offline wheel."""

import argparse
import hashlib
import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from local_preview import ROOT, command, db_snapshot, require
from ordinary_rerun import install

SOURCE = "orders"
CAPTURE_RUN = "local-preview-inbox-capture-v1"
TIMESTAMPED_SOURCE = "timestamped-sample-orders-v1"


def digest(data):
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def record_options(expected, *poll, cursor, window, schema):
    return (
        "--expect-revision",
        str(expected),
        "--cursor",
        cursor,
        "--window",
        window,
        "--schema",
        schema,
        *poll,
    )


def check_receipt(receipt, revision, schema, materializations):
    require(isinstance(receipt["commit"], str) and receipt["commit"], "missing commit")
    require(
        len(receipt["materializations"]) == materializations
        and all(isinstance(item, str) and item for item in receipt["materializations"]),
        f"revision {revision}: unexpected materializations",
    )
    require(
        receipt
        == {
            "version": 1,
            "status": "accepted",
            "commit": receipt["commit"],
            "revision": revision,
            "schema": schema,
            "materializations": receipt["materializations"],
        },
        f"revision {revision}: wrong acceptance receipt",
    )


def batch_pin(receipt, reader):
    return {
        "revision": receipt["revision"],
        "commit": receipt["commit"],
        "schema": receipt["schema"],
        "materializations": receipt["materializations"],
        "reader": reader,
    }


def export_capture_history(capture, deployment, commits):
    profile = {
        "version": 1,
        "namespace": deployment["namespace"],
        "incarnation": deployment["incarnation"],
        "native_db": str(capture.workspace / "native.sqlite"),
    }
    for name in ("archive", "control", "destination"):
        directory = capture.root / f"history-{name}"
        directory.mkdir(mode=0o700)
        profile[name] = str(directory)
    archive = Path(profile["archive"])
    config = capture.root / "history.json"
    config.touch(mode=0o600)

    def history(verb, *args):
        config.write_text(json.dumps(profile), encoding="utf-8")
        return json.loads(command(
            f"history {verb}", [capture.flow, "history", verb, config, *args],
            capture.root, capture.env,
        ))

    def verify_pin(pin):
        body = (archive / pin["path"]).read_bytes()
        require(len(body) == pin["size"] and digest(body) == pin["sha256"],
                f"wrong retained archive bytes for {pin['path']}")
        return body

    enrolled = history("enroll")
    require(enrolled["status"] == "enrolled" and enrolled["scope"], "history not enrolled")
    profile["scope"] = enrolled["scope"]
    before = set(archive.iterdir())
    require(
        history("export-next", "--limit", "256", "--run", "unrelated-run")
        == {"status": "no_work", "run": "unrelated-run"}
        and set(archive.iterdir()) == before,
        "a different run was credited with capture history",
    )
    exported = history("export-next", "--limit", "256", "--run", CAPTURE_RUN)
    require(
        exported["status"] == "acknowledged" and exported["run"] == CAPTURE_RUN,
        "capture history was not acknowledged for the exact run",
    )
    manifest = json.loads(verify_pin(exported["manifest"]))
    require(
        manifest["namespace"] == deployment["namespace"]
        and manifest["reserved_incarnation"] == deployment["incarnation"]
        and manifest["member_ids"] == sorted(commits),
        "archive did not retain the exact accepted capture commits",
    )
    verify_pin(manifest["parquet"])
    files = set(archive.iterdir())
    require(history("export-next", "--limit", "1") == {"status": "no_work"},
            "acknowledged capture history was exported again")
    require(set(archive.iterdir()) == files, "an empty cycle changed the archive")
    verify_pin(exported["manifest"])
    verify_pin(manifest["parquet"])
    return config, history, manifest


class Capture:
    def __init__(self, root, flow, env, directory, source):
        self.root = root
        self.flow = flow
        self.env = env
        self.workspace = root / directory
        self.source = source

    def invoke(self, verb, *args, code=0, state=None):
        stdout = command(
            f"capture {verb} {args}",
            [self.flow, "capture", verb, state or self.workspace, *args],
            self.root,
            self.env,
            code=code,
        )
        if code != 0:
            require(stdout == "", f"capture {verb}: refusal produced stdout")
        else:
            return json.loads(stdout)

    def checkpoint(self, revision, cursor, source=None):
        source = source or self.source
        require(
            self.invoke("checkpoint", source)
            == {
                "version": 1,
                "source": source,
                "revision": revision,
                "cursor": cursor,
            },
            f"{source}: wrong checkpoint at revision {revision}",
        )

    def snapshot(self):
        return db_snapshot(self.workspace / "native.sqlite", ignore_empty_wal=True)

    def freshness(self, batch, at_ms, max_age_ms=1000, *, source=None, materialization=None, code=0):
        return self.invoke(
            "freshness", source or self.source,
            "--revision", str(batch["revision"]),
            "--commit", batch["commit"],
            "--materialization", materialization or batch["materializations"][0],
            "--at-ms", str(at_ms),
            "--max-age-ms", str(max_age_ms),
            code=code,
        )

    def event_time(self, batch, evaluated_at, *, source=None, materialization=None, code=0):
        return self.invoke(
            "freshness", source or self.source,
            "--revision", str(batch["revision"]),
            "--commit", batch["commit"],
            "--materialization", materialization or batch["materializations"][0],
            "--at-unix-seconds", str(evaluated_at),
            code=code,
        )

    def fetch(self, revision, commit, materialization, *, source=None, expected_bytes=None):
        source = source or self.source
        result = subprocess.run(
            [
                self.flow,
                "capture",
                "fetch",
                self.workspace,
                source,
                "--revision",
                str(revision),
                "--commit",
                commit,
                "--materialization",
                materialization,
            ],
            cwd=self.root,
            env=self.env,
            capture_output=True,
            timeout=120,
            check=False,
        )
        expected_code = 2 if expected_bytes is None else 0
        require(
            result.returncode == expected_code,
            f"{source} fetch at revision {revision}: expected exit {expected_code}, "
            f"got {result.returncode}: {result.stderr!r}",
        )
        require(
            result.stdout == (expected_bytes or b""),
            f"{source} fetch at revision {revision}: wrong raw stdout for exit {expected_code}",
        )

    def pending(
        self,
        cut,
        *pins,
        consumer="primary",
        target="warehouse",
        target_incarnation="warehouse-v1",
        source=None,
        after=0,
        limit=None,
        code=0,
    ):
        source = source or self.source
        args = [
            source,
            "--cut",
            str(cut),
            "--consumer",
            consumer,
            "--target",
            target,
            "--target-incarnation",
            target_incarnation,
            "--policy",
            digest(b"policy"),
        ]
        if after:
            args.extend(("--after", str(after)))
        if limit is not None:
            args.extend(("--limit", str(limit)))
        for pin in pins:
            args.extend(("--reader", pin))
        page = self.invoke("pending", *args, code=code)
        if code == 0:
            require(
                page["version"] == 1
                and page["status"] == "pending_page"
                and (page["source"], page["cut"], page["after"])
                == (source, cut, after),
                f"{source}: wrong pending page for cut {cut} after {after}",
            )
        return page


def capture_journey(root, flow, env):
    capture = Capture(root, flow, env, "capture", SOURCE)
    workspace = capture.workspace
    cas = workspace / "cas"
    invoke, checkpoint, snapshot = capture.invoke, capture.checkpoint, capture.snapshot
    fetch, pending = capture.fetch, capture.pending

    schema_a = digest(b"orders schema A")
    schema_empty = digest(b"orders schema observed only during the empty poll")
    schema_b = digest(b"orders schema B")
    reader_a = digest(b"reader A")
    reader_b = digest(b"reader B")
    first_pin = f"{schema_a}={reader_a}"
    second_pin = f"{schema_b}={reader_b}"

    initialized = invoke("init")
    for directory in (workspace, cas):
        require(
            directory.is_dir() and stat.S_IMODE(directory.stat().st_mode) == 0o700,
            f"capture init did not create a private {directory.name} directory",
        )
    fresh = snapshot()
    invoke("init", code=2)
    checkpoint(0, None)
    require(
        snapshot() == fresh, "repeated init or a fresh checkpoint read changed SQLite"
    )

    cursor_a, cursor_empty, cursor_b = (
        digest(f"cursor {i}".encode()) for i in (1, 2, 3)
    )
    window_a, window_empty, window_b = (
        digest(f"window {i}".encode()) for i in (1, 2, 3)
    )
    batch_a = root / "first.batch"
    batch_b = root / "later.batch"
    oversized = root / "too-large.batch"
    raw_a = b"\x00orders\xff\x80\r\n"
    raw_b = bytes(range(256)) * 256  # Exactly 64 KiB, including non-UTF-8.
    batch_a.write_bytes(raw_a)
    batch_b.write_bytes(raw_b)
    oversized.write_bytes(raw_b + b"\x00")

    first_args = record_options(
        0,
        "--batch",
        batch_a,
        cursor=cursor_a,
        window=window_a,
        schema=schema_a,
    )
    first = invoke("record", SOURCE, *first_args)
    check_receipt(first, 1, schema_a, 1)
    other_workspace = root / "other-capture"
    other = invoke("init", state=other_workspace)
    require(other["namespace"] != initialized["namespace"], "capture workspaces share a namespace")
    duplicate = invoke("record", SOURCE, *first_args, state=other_workspace)
    check_receipt(duplicate, 1, schema_a, 1)
    require(
        duplicate["materializations"] != first["materializations"],
        "matching polls in independent workspaces share a materialization identity",
    )
    checkpoint(1, cursor_a)
    pin_a = batch_pin(first, reader_a)
    fixed = pending(1, first_pin)
    require(
        fixed["batches"] == [pin_a] and fixed["next_after"] is None,
        "first cut did not retain the exact batch",
    )

    empty_args = record_options(
        1,
        "--empty",
        cursor=cursor_empty,
        window=window_empty,
        schema=schema_empty,
    )
    empty = invoke("record", SOURCE, *empty_args)
    check_receipt(empty, 2, schema_empty, 0)
    checkpoint(2, cursor_empty)
    later = pending(2, first_pin)
    require(
        later["batches"] == [pin_a]
        and later["next_after"] is None
        and later["scope"] == fixed["scope"]
        and later["digest"] != fixed["digest"],
        "the empty poll changed backlog or lost the explicit cut binding",
    )

    # Reject stale/crossed evidence while CAS is available. Each request has
    # enough input to create a different result if the guard is broken.
    retained = snapshot()
    for expected, poll, cursor, window, schema in (
        (0, ("--batch", batch_b), cursor_b, window_b, schema_b),
        (0, ("--batch", batch_b), cursor_a, window_a, schema_a),
        (0, ("--empty",), cursor_a, window_a, schema_a),
        (1, ("--empty",), cursor_b, window_empty, schema_empty),
        (1, ("--empty",), cursor_empty, window_b, schema_empty),
        (1, ("--empty",), cursor_empty, window_empty, schema_a),
        (3, ("--empty",), cursor_b, window_b, schema_b),
        (2, ("--batch", oversized), cursor_b, window_b, schema_b),
        (2, (), cursor_b, window_b, schema_b),
        (2, ("--batch", batch_b, "--empty"), cursor_b, window_b, schema_b),
        (
            2,
            ("--empty",),
            "sha256:" + cursor_b.removeprefix("sha256:").upper(),
            window_b,
            schema_b,
        ),
    ):
        invoke(
            "record",
            SOURCE,
            *record_options(
                expected, *poll, cursor=cursor, window=window, schema=schema
            ),
            code=2,
        )
    checkpoint(2, cursor_empty)
    require(snapshot() == retained, "a rejected record changed SQLite")

    second = invoke(
        "record",
        SOURCE,
        *record_options(
            2, "--batch", batch_b, cursor=cursor_b, window=window_b, schema=schema_b
        ),
    )
    check_receipt(second, 3, schema_b, 1)
    require(
        len({first["commit"], empty["commit"], second["commit"]}) == 3
        and first["materializations"] != second["materializations"],
        "different revisions shared acceptance or materialization identity",
    )
    for raw in (raw_a, raw_b):
        blob_name = "blob-" + digest(raw).removeprefix("sha256:")
        blobs = list(cas.glob(f"*/{blob_name}"))
        require(
            len(blobs) == 1 and blobs[0].read_bytes() == raw,
            "capture did not store the exact raw batch",
        )
    pin_b = batch_pin(second, reader_b)

    # Separate CLI processes reopen the workspace. With CAS unavailable, exact
    # retry still compares the original batch file to accepted metadata.
    retained = snapshot()
    cas.rename(root / "parked-cas")
    require(
        invoke("record", SOURCE, *first_args) == first,
        "nonempty replay changed the receipt",
    )
    require(
        invoke("record", SOURCE, *empty_args) == empty,
        "empty replay changed the receipt",
    )
    require(
        snapshot() == retained and not cas.exists(), "exact replay wrote durable state"
    )

    checkpoint(3, cursor_b)
    checkpoint(0, None, source="returns")
    require(
        pending(1, first_pin) == fixed and pending(2, first_pin) == later,
        "reopened fixed cuts changed after a later batch",
    )
    head = pending(3, first_pin, second_pin)
    require(
        head["batches"] == [pin_a, pin_b] and head["next_after"] is None,
        "mixed-schema backlog did not retain exact per-batch readers",
    )
    front = pending(3, first_pin, second_pin, limit=1)
    require(
        front["batches"] == [pin_a] and front["next_after"] == 1,
        "bounded page did not return the first batch and its continuation",
    )
    tail = pending(3, first_pin, second_pin, after=front["next_after"], limit=1)
    require(
        tail["batches"] == [pin_b] and tail["next_after"] is None,
        "continuation did not cross the empty revision to the later batch",
    )
    independent = (
        pending(3, first_pin, second_pin, consumer="secondary"),
        pending(3, first_pin, second_pin, target="replica"),
        pending(3, first_pin, second_pin, target_incarnation="warehouse-v2"),
    )
    require(
        len({page["scope"] for page in (head, *independent)}) == 4
        and all(page["batches"] == head["batches"] for page in independent),
        "independent consumption scopes did not resolve the same unconsumed inputs",
    )
    pending(3, first_pin, code=2)  # Missing reader refuses the whole page.
    pending(3, first_pin, first_pin, second_pin, code=2)
    pending(3, first_pin, second_pin, source="returns", code=2)
    pending(4, first_pin, second_pin, code=2)
    require(
        snapshot() == retained and not cas.exists(), "capture reads wrote durable state"
    )

    first_id = first["materializations"][0]
    second_id = second["materializations"][0]
    fetch(1, first["commit"], first_id)  # Exact pins, but CAS is parked.
    require(not cas.exists(), "failed fetch recreated the CAS")
    (root / "parked-cas").rename(cas)
    fetch(1, first["commit"], first_id, expected_bytes=raw_a)
    fetch(3, second["commit"], second_id, expected_bytes=raw_b)
    fetch(3, first["commit"], first_id)
    fetch(1, second["commit"], first_id)
    fetch(1, first["commit"], second_id)
    fetch(1, first["commit"], first_id, source="returns")

    # Keep the path, mode and length valid. A late-byte mismatch must still
    # result in an empty stdout rather than a partially streamed payload.
    blob_name = "blob-" + digest(raw_b).removeprefix("sha256:")
    (blob,) = cas.glob(f"*/{blob_name}")
    blob_mode = stat.S_IMODE(blob.stat().st_mode)
    original = root / "original-blob"
    blob.rename(original)
    corrupted = raw_b[:-1] + b"\xfe"
    blob.write_bytes(corrupted)
    blob.chmod(blob_mode)
    fetch(3, second["commit"], second_id)
    require(blob.read_bytes() == corrupted, "failed fetch modified the corrupt object")
    original.replace(blob)
    fetch(3, second["commit"], second_id, expected_bytes=raw_b)
    require(snapshot() == retained, "capture fetch changed durable SQLite bytes")
    # Archive after the batch, explicit empty and successor have all settled.
    export_capture_history(
        capture, initialized, (first["commit"], empty["commit"], second["commit"]),
    )


def typed_capture_journey(root, flow, env):
    stream = "sample-orders-v1"
    capture = Capture(root, flow, env, "typed-capture", stream)
    cas = capture.workspace / "cas"
    columns_v1 = [["seq", "uint64"], ["order", "string"], ["quantity", "uint32"]]
    columns_v2 = [*columns_v1, ["currency", "nullable-string"]]

    def schema_pin(columns):
        return digest(
            json.dumps(["fixture-order-columns-v1", columns], separators=(",", ":")).encode()
        )

    def source_snapshot(sealed_through, columns, changes):
        return json.dumps(
            {
                "stream": stream,
                "sealed_through": sealed_through,
                "columns": columns,
                "changes": changes,
            },
            indent=2,
        ).encode()

    def poll_args(name, raw, revision, after, through, *, pin=None):
        path = root / f"{name}.json"
        path.write_bytes(raw)
        return (
            stream,
            "--snapshot",
            path,
            "--snapshot-sha256",
            pin or digest(raw),
            "--expect-revision",
            str(revision),
            "--after",
            str(after),
            "--through",
            str(through),
        )

    def checkpoint(revision, seq):
        cursor = digest(f"fixture-order-sequence-v1\0{stream}\0{seq}".encode())
        capture.checkpoint(revision, cursor)

    def durable_state():
        return capture.snapshot(), {
            path.relative_to(cas): path.read_bytes() if path.is_file() else None
            for path in cas.rglob("*")
        }

    # Sparse source sequence numbers differ from the accepted poll revisions.
    # Every snapshot is cumulative: the V2 empty poll still contains the V1 row.
    original = {"order": "A-17", "quantity": 2, "seq": 4}
    correction = {"currency": "USD", "order": "A-17", "quantity": 3, "seq": 10}
    new_order = {"order": "B-19", "currency": None, "seq": 12, "quantity": 1}
    initial_raw = source_snapshot(4, columns_v1, [original])
    empty_raw = source_snapshot(7, columns_v2, [original])
    corrected_raw = source_snapshot(12, columns_v2, [original, correction, new_order])
    first_args = poll_args("typed-first", initial_raw, 0, 0, 4)
    empty_args = poll_args("typed-empty", empty_raw, 1, 4, 7)
    corrected_args = poll_args("typed-corrected", corrected_raw, 2, 7, 12)
    schema_v1, schema_v2 = schema_pin(columns_v1), schema_pin(columns_v2)
    reader_v1 = digest(b"sample-order-reader-v1")
    reader_v2 = digest(b"sample-order-reader-v2")
    pin_v1, pin_v2 = f"{schema_v1}={reader_v1}", f"{schema_v2}={reader_v2}"

    initialized = capture.invoke("init")
    # Close the receiving end before launching the real console. The original
    # capture must commit even though its JSON acknowledgement cannot arrive.
    read_end, write_end = os.pipe()
    os.close(read_end)
    with os.fdopen(write_end, "wb") as broken_reply:
        lost = subprocess.run(
            [flow, "capture", "poll", capture.workspace, *first_args],
            cwd=root, env=env, stdout=broken_reply, stderr=subprocess.PIPE,
            timeout=120, check=False,
        )
    require(lost.returncode != 0, "broken reply unexpectedly acknowledged")
    checkpoint(1, 4)
    cut1 = capture.pending(1, pin_v1)
    (first_batch,) = cut1["batches"]
    unknown = capture.freshness(first_batch, 0)
    evidence = unknown["evidence"]
    accepted_ms = int(evidence["accepted_ms"])
    deadline = accepted_ms + 1000
    completion = evidence["receipt"]["completion"]
    require(
        unknown == {
            "version": 1,
            "basis": "native_materialization_recency",
            "status": "unknown",
            "at_ms": "0",
            "max_age_ms": "1000",
            "fresh_until_ms": str(deadline),
            "evidence": evidence,
        }
        and accepted_ms > 0
        and evidence["source"] == stream
        and evidence["revision"] == "1"
        and evidence["schema"] == schema_v1
        and evidence["materialization"] == first_batch["materializations"][0]
        and completion["commit"] == first_batch["commit"]
        and completion["status"] == "Succeeded"
        and completion["fence"]["deployment"] == {
            "namespace": initialized["namespace"], "incarnation": initialized["incarnation"],
        },
        "clock report lost its exact accepted capture evidence",
    )
    fresh = capture.freshness(first_batch, deadline - 1)
    require(
        fresh == {**unknown, "status": "fresh", "at_ms": str(deadline - 1)},
        "materialization did not stay fresh up to its deadline",
    )
    first = capture.invoke("poll", *first_args)
    check_receipt(first, 1, schema_v1, 1)
    require(batch_pin(first, reader_v1) == first_batch, "replay changed the original capture")
    require(capture.freshness(first_batch, deadline - 1) == fresh, "replay resampled the clock")

    empty = capture.invoke("poll", *empty_args)
    check_receipt(empty, 2, schema_v2, 0)
    checkpoint(2, 7)
    cut2 = capture.pending(2, pin_v1)
    require(cut2["batches"] == [first_batch], "V2 empty poll changed the V1 backlog")
    expired = capture.freshness(first_batch, deadline)
    require(
        expired == {**fresh, "status": "stale", "at_ms": str(deadline)},
        "later empty poll freshened the old landing or changed its deadline",
    )
    capture.freshness(
        empty, deadline, materialization=first_batch["materializations"][0], code=2,
    )
    capture.freshness(first_batch, deadline, source="returns", code=2)
    capture.freshness(first_batch, deadline, max_age_ms=0, code=2)

    retained = durable_state()
    for args in (
        # A pin of the original file must not authenticate a byte-different
        # export with identical parsed rows and columns.
        poll_args("substituted", corrected_raw + b"\n", 2, 7, 12, pin=digest(corrected_raw)),
        poll_args("wrong-predecessor", corrected_raw, 2, 4, 12),
        poll_args("wrong-seal", corrected_raw, 2, 7, 13),
        poll_args("truncated", corrected_raw[:-1], 2, 7, 12),
        poll_args("wrong-columns", source_snapshot(12, columns_v2[::-1], [correction]), 2, 7, 12),
        poll_args("v1-currency", source_snapshot(12, columns_v1, [correction]), 2, 7, 12),
        poll_args("unsorted", source_snapshot(12, columns_v2, [new_order, correction]), 2, 7, 12),
    ):
        capture.invoke("poll", *args, code=2)
        require(durable_state() == retained, f"refused poll {args} changed SQLite or CAS")
    checkpoint(2, 7)

    corrected = capture.invoke("poll", *corrected_args)
    check_receipt(corrected, 3, schema_v2, 1)
    final_batch = batch_pin(corrected, reader_v2)
    require(
        corrected["materializations"] != first["materializations"],
        "correction replaced the original materialization identity",
    )
    retained = durable_state()
    require(capture.invoke("poll", *first_args) == first, "old V1 replay changed its receipt")
    require(capture.invoke("poll", *empty_args) == empty, "old empty V2 replay changed its receipt")
    conflicting = poll_args("repinned-retry", initial_raw + b"\n", 0, 0, 4)
    capture.invoke("poll", *conflicting, code=2)
    checkpoint(3, 12)

    require(
        capture.pending(1, pin_v1) == cut1 and capture.pending(2, pin_v1) == cut2,
        "typed fixed cuts changed after the correction",
    )
    head = capture.pending(3, pin_v1, pin_v2)
    independent = capture.pending(3, pin_v1, pin_v2, consumer="secondary")
    require(
        head["batches"] == independent["batches"] == [first_batch, final_batch]
        and head["scope"] != independent["scope"],
        "typed backlog lost order, mixed-schema pins, or independent scope",
    )
    # Fetch accepted output, not the raw source file. Old rows are excluded from
    # the correction, and the nullable V2 field is omitted when it has no value.
    capture.fetch(
        1,
        first["commit"],
        first["materializations"][0],
        expected_bytes=b'[{"seq":4,"order":"A-17","quantity":2}]',
    )
    capture.fetch(
        3,
        corrected["commit"],
        corrected["materializations"][0],
        expected_bytes=(
            b'[{"seq":10,"order":"A-17","quantity":3,"currency":"USD"},'
            b'{"seq":12,"order":"B-19","quantity":1}]'
        ),
    )
    require(durable_state() == retained, "typed replay, refusal or reads changed SQLite or CAS")
    # Clock and receipt resolve without the source snapshots, artifacts or
    # running producer. A same-source correction cannot satisfy the older pin.
    capture.freshness(first_batch, deadline, materialization=final_batch["materializations"][0], code=2)
    cas.rename(root / "parked-typed-cas")
    for name in ("typed-first", "typed-empty", "typed-corrected"):
        (root / f"{name}.json").unlink()
    require(capture.freshness(first_batch, deadline) == expired, "offline evidence changed")
    require(capture.snapshot() == retained[0], "freshness read changed SQLite")
    no_attestation = capture.event_time(first_batch, accepted_ms // 1000)
    require(no_attestation["freshness"]["assessment"] == {
        "status": "UNKNOWN", "reason": "NO_ACCEPTED_SOURCE_ATTESTATION",
    } and no_attestation["evidence"]["closure_commitment"] is None,
        "ordinary accepted capture was interpreted as event-time testimony")
    capture.event_time(empty, accepted_ms // 1000, materialization=first_batch["materializations"][0], code=2)


def event_time_journey(root, flow, env, catalog_output=None, inactive_catalog_output=None):
    root = root / "owner-event-time"
    root.mkdir(mode=0o700)
    capture = Capture(root, flow, env, "timestamped-capture", TIMESTAMPED_SOURCE)
    initialized = capture.invoke("init")
    deployment = {name: initialized[name] for name in ("namespace", "incarnation")}
    source_owner = root / "timestamped-source-owner"
    policy_owner = root / "timestamped-policy-owner"
    for directory in (source_owner, policy_owner):
        directory.mkdir(mode=0o700)

    def provision(path, value):
        path.touch(mode=0o600, exist_ok=False)
        body = canonical(value)
        path.write_bytes(body)
        return digest(body)

    # This source owner owns the whole one-row append stream and explicitly
    # closes its first time window. The policy owner sets its horizon
    # before that closure and never reads the attestation's complete-before.
    row = {"seq": 1, "order": "A-17", "event_at": int(time.time())}
    required_before = row["event_at"] + 1
    snapshot = source_owner / "snapshot.json"
    snapshot_pin = provision(snapshot, {"stream": TIMESTAMPED_SOURCE, "sealed_through": 1, "row": row})
    coordinate = "asset_coordinate:" + digest(
        f"{CAPTURE_RUN}\0landing\0{TIMESTAMPED_SOURCE}".encode()
    )
    binding = "asset_binding:" + digest(CAPTURE_RUN.encode())
    capture_pin = digest(f"rustflow/empty-capture-contract/v1\0{TIMESTAMPED_SOURCE}\0{0}".encode())
    commit = f"{CAPTURE_RUN}:{capture_pin}"
    time.sleep(1)
    observed_at = int(time.time())
    require(observed_at >= required_before, "the source owner has not closed the first window")
    evaluated_at = observed_at + 1
    prefix = source_owner / "prefix.json"
    prefix_pin = provision(prefix, {
        "kind": "fixture-owner-event-time-prefix-unix-seconds-v1",
        "coordinate": coordinate, "snapshot": snapshot_pin, "cut": 1,
        "observed_at": observed_at, "complete_before": observed_at,
    })
    policy = {
        "format": "rustflow.native-pinned-prefix-unix-seconds.v1",
        "deployment": deployment,
        "producer": {"run": CAPTURE_RUN, "revision": capture_pin, "task": "poll-attested"},
        "coordinate": coordinate, "binding": binding, "snapshot": snapshot_pin,
        "observed_at": observed_at, "required_before": required_before,
        "expires_at": evaluated_at + 60, "evaluated_at": evaluated_at,
    }
    policy_file = policy_owner / "policy.json"
    policy_pin = provision(policy_file, policy)
    other_policy = policy_owner / "other-policy.json"
    other_policy_pin = provision(other_policy, {**policy, "required_before": observed_at + 1})
    crossed_policy = policy_owner / "crossed-policy.json"
    crossed_policy_pin = provision(crossed_policy, {**policy, "binding": coordinate})
    poll = (
        TIMESTAMPED_SOURCE, "--snapshot", snapshot, "--snapshot-sha256", snapshot_pin,
        "--expect-revision", "0", "--after", "0", "--through", "1",
    )
    attestation = ("--source-attestation", prefix, "--attestation-sha256", prefix_pin)
    policy_args = ("--event-time-policy", policy_file, "--policy-sha256", policy_pin)
    arguments = (*poll, *attestation, *policy_args)

    pristine = capture.snapshot()
    capture.invoke("poll", *poll, code=2)
    capture.invoke("poll", *poll, *attestation, code=2)
    capture.invoke("poll", *poll, *attestation, "--event-time-policy", policy_file,
                   "--policy-sha256", other_policy_pin, code=2)
    capture.invoke("poll", *poll, *attestation, "--event-time-policy", crossed_policy,
                   "--policy-sha256", crossed_policy_pin, code=2)
    capture.checkpoint(0, None)
    require(capture.snapshot() == pristine, "refused proof changed the native store")

    # Lose the acknowledgement of real installed acceptance. Recovery starts
    # from the exact derived commit and owner pins; it doesn't repeat the poll.
    read_end, write_end = os.pipe()
    os.close(read_end)
    with os.fdopen(write_end, "wb") as broken_reply:
        lost = subprocess.run(
            [flow, "capture", "poll", capture.workspace, *arguments],
            cwd=root, env=env, stdout=broken_reply, stderr=subprocess.PIPE,
            timeout=120, check=False,
        )
    require(lost.returncode != 0, "broken reply unexpectedly acknowledged attested capture")
    cursor = digest(f"{TIMESTAMPED_SOURCE}\0{1}".encode())
    capture.checkpoint(1, cursor)
    accepted = capture.invoke("poll", *arguments)
    require(accepted["commit"] == commit and accepted["revision"] == 1, "wrong original capture")
    report = capture.event_time(accepted, evaluated_at)
    evidence = report["evidence"]
    require(
        report["basis"] == "owner_attested_event_time_prefix" and report["evaluated_at"] == evaluated_at
        and report["freshness"] == {
            "assessment": {"status": "FRESH", "reaches_horizon": True},
            "snapshot_sha256": snapshot_pin, "attestation_sha256": prefix_pin,
            "policy_sha256": policy_pin, "observed_at": observed_at, "complete_before": observed_at,
            "required_before": required_before, "expires_at": policy["expires_at"],
        }
        and evidence["cursor"] == cursor and evidence["revision"] == "1"
        and evidence["receipt"]["completion"]["commit"] == commit
        and evidence["receipt"]["completion"]["fence"]["deployment"] == deployment
        and evidence["receipt"]["completion"]["fence"]["invocation"] == policy["producer"]
        and evidence["materialization"] == accepted["materializations"][0]
        and evidence["closure_commitment"].startswith("sha256:"),
        "accepted source/policy/fence did not produce the exact event-time proof",
    )
    recency = capture.freshness(accepted, 0)
    require(recency["basis"] == "native_materialization_recency" and recency["status"] == "unknown",
            "event-time attachment changed native recency")
    capture.fetch(1, commit, evidence["materialization"], expected_bytes=canonical([row]))
    capture.event_time(accepted, evaluated_at + 1, code=2)
    capture.event_time({**accepted, "revision": 2}, evaluated_at, code=2)
    capture.event_time(accepted, evaluated_at, source=SOURCE, code=2)
    capture.event_time(accepted, evaluated_at, materialization="materialization:" + digest(b"other"), code=2)
    capture.invoke("poll", *poll, *attestation, "--event-time-policy", other_policy,
                   "--policy-sha256", other_policy_pin, code=2)
    raw = root / "timestamped-landing.json"
    raw.write_bytes(canonical([row]))
    raw_record = record_options(
        0, "--batch", raw, cursor=cursor, window=evidence["window"], schema=evidence["schema"]
    )
    capture.invoke("record", TIMESTAMPED_SOURCE, *raw_record, code=2)

    # An original ordinary capture of the same bytes and window cannot later
    # acquire an attachment, even with policy pinned to its own deployment.
    ordinary = Capture(root, flow, env, "ordinary-timestamped-capture", TIMESTAMPED_SOURCE)
    ordinary_id = ordinary.invoke("init")
    ordinary_outcome = ordinary.invoke("record", TIMESTAMPED_SOURCE, *raw_record)
    ordinary_policy = policy_owner / "ordinary-policy.json"
    ordinary_pin = provision(ordinary_policy, {
        **policy, "deployment": {name: ordinary_id[name] for name in deployment},
    })
    ordinary_state = ordinary.snapshot()
    ordinary.invoke("poll", *poll, *attestation, "--event-time-policy", ordinary_policy,
                    "--policy-sha256", ordinary_pin, code=2)
    require(ordinary.event_time(ordinary_outcome, evaluated_at)["freshness"]["assessment"] == {
        "status": "UNKNOWN", "reason": "NO_ACCEPTED_SOURCE_ATTESTATION",
    } and ordinary.snapshot() == ordinary_state, "proof was attached after ordinary acceptance")

    if catalog_output is not None or inactive_catalog_output is not None:
        profile, history, original_batch = export_capture_history(capture, deployment, (commit,))
    # A later empty poll does not supply testimony or change the original cut.
    later = capture.invoke("record", TIMESTAMPED_SOURCE, *record_options(
        1, "--empty", cursor=digest(b"next"), window=digest(b"later"), schema=evidence["schema"]
    ))
    capture.event_time(later, evaluated_at, materialization=evidence["materialization"], code=2)
    if catalog_output is None and inactive_catalog_output is None:
        export_capture_history(capture, deployment, (commit, later["commit"]))
    else:
        exported = history("export-next", "--limit", "1", "--run", CAPTURE_RUN)
        later_batch = json.loads((root / "history-archive" / exported["manifest"]["path"]).read_bytes())
        require(later_batch["member_ids"] == [later["commit"]], "wrong later archive selection")
    require(capture.event_time(accepted, evaluated_at) == report, "archive ACK changed the source proof")
    retained = capture.snapshot()
    for path in (snapshot, prefix, policy_file):
        path.unlink()
    (capture.workspace / "cas").rename(root / "parked-timestamped-landing")
    require(capture.event_time(accepted, evaluated_at) == report, "stopped proof used producer or landing bytes")
    for name in ("event-time-source", "event-time-policy"):
        hold = capture.workspace / name
        parked = root / f"parked-{name}"
        hold.rename(parked)
        capture.event_time(accepted, evaluated_at, code=2)
        require(capture.invoke("poll", *arguments) == accepted, "exact replay required hold bytes")
        parked.rename(hold)
    require(capture.event_time(accepted, evaluated_at) == report, "original holds changed")
    require(capture.snapshot() == retained, "stopped queries or replay changed native history")
    if catalog_output is not None:
        sealed = attested_catalog(capture, report, recency, profile, original_batch, later_batch)
    if inactive_catalog_output is not None:
        inactive_attested_catalog(
            capture, deployment, accepted, report, recency, canonical([row]),
            original_batch, later_batch, inactive_catalog_output,
        )
    else:
        restore_event_time(capture, deployment, accepted, report, canonical([row]))
    if catalog_output is not None:
        detach_catalog(root / "history-destination", catalog_output, sealed)


def attested_pins(report):
    evidence = report["evidence"]
    return {
        "source": evidence["source"], "revision": int(evidence["revision"]),
        "commit": evidence["receipt"]["completion"]["commit"], "materialization": evidence["materialization"],
        "evaluated_at": report["evaluated_at"],
    }


def catalog_evidence(destination, report, recency):
    view = json.loads((destination / "catalog-v1.json").read_bytes())
    [index] = view["indexes"]["run"]
    [row] = json.loads((destination / index["ref"]["path"]).read_bytes())["data"]
    detail = json.loads((destination / row["detail"]["path"]).read_bytes())["data"]
    require(detail["attested_capture"] == {
        "event_time": report, "acceptance_clock": {"accepted_ms": recency["evidence"]["accepted_ms"]},
    }, "catalog did not preserve exact passive evidence")
    require(detail["attempts"] == [{
        "id": report["evidence"]["receipt"]["completion"]["fence"]["attempt"],
        "status": "accepted success (task poll-attested)",
    }], "catalog projected later or unrelated attempts")
    [archive] = view["archives"]
    return detail, (
        "catalog-v1.json", "index.html", "catalog.js", "source.js", "catalog.css",
        index["ref"]["path"], row["detail"]["path"], archive["path"],
    )


def detach_catalog(destination, output, sealed):
    output.mkdir(mode=0o700)
    for name in sealed:
        target = output / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(destination / name, target)


def attested_catalog(capture, report, recency, profile, original_batch, later_batch):
    root = capture.root
    pins = attested_pins(report)
    selection = {
        "generation": "original-attested", "expected": None, "run": CAPTURE_RUN,
        "assets": [], "batches": [original_batch["batch_id"]],
    }
    request, pin_file = root / "request.json", root / "capture-pins.json"
    for path in (request, pin_file):
        path.touch(mode=0o600, exist_ok=False)
    destination = root / "history-destination"
    head = destination / "catalog-v1.json"
    retained = capture.snapshot()

    def publish(selection, pins, code=0):
        request.write_bytes(canonical(selection))
        pin_file.write_bytes(canonical(pins))
        result = command(
            "attested capture catalog",
            [capture.flow, "catalog", "publish-managed", profile, request, "--attested-capture-pins", pin_file],
            root, capture.env, code=code,
        )
        if code:
            require(not result, "refused export emitted a receipt")
            return None
        return json.loads(result)["root"]

    pin = publish(selection, pins)
    original = head.read_bytes()
    require(digest(original) == pin["sha256"], "wrong managed root")
    require(publish(selection, pins) == pin and head.read_bytes() == original, "exact replay changed head")
    _, sealed = catalog_evidence(destination, report, recency)

    def refuse(generation, *, selection_changes=None, pins_changes=None):
        publish(
            {**selection, "expected": pin, "generation": generation, **(selection_changes or {})},
            {**pins, **(pins_changes or {})},
            code=2,
        )
        require(head.read_bytes() == original, "refused selection changed served head")
        require(not (destination / "generations" / generation).exists(), "refusal staged a generation")

    refuse("crossed-source", pins_changes={"source": SOURCE})
    refuse("crossed-commit", pins_changes={"commit": later_batch["member_ids"][0]})
    refuse("crossed-materialization", pins_changes={"materialization": "materialization:" + digest(b"other")})
    refuse("crossed-time", pins_changes={"evaluated_at": pins["evaluated_at"] + 1})
    refuse("crossed-batch", selection_changes={"batches": [later_batch["batch_id"]]})
    refuse("caller-report", pins_changes={"report": report})
    for name, pin_name in (("event-time-source", "attestation_sha256"), ("event-time-policy", "policy_sha256")):
        hold = capture.workspace / name
        parked = root / f"parked-{name}"
        hold.rename(parked)
        refuse(f"missing-{name}")
        parked.rename(hold)
        [held] = hold.glob("*/blob-" + report["freshness"][pin_name][7:])
        saved = root / f"original-{name}-blob"
        held.rename(saved)
        held.write_bytes(b"x" * saved.stat().st_size)
        held.chmod(0o400)
        try:
            refuse(f"corrupt-{name}")
        finally:
            saved.replace(held)
    require(capture.snapshot() == retained, "catalog export or refusal changed native data")
    return sealed


def inactive_attested_catalog(capture, deployment, accepted, report, recency, rows,
                              original_batch, later_batch, output):
    root = capture.root
    archive = root / "retained-archive"
    archive.mkdir(mode=0o700)
    source_archive = root / "history-archive"
    # Both ACKs have intact archive bytes; the later one must still fail the
    # original receipt join rather than failing on an unavailable archive.
    for batch in (original_batch, later_batch):
        manifest = source_archive / f"batch-{batch['batch_id'][7:]}.json"
        require(json.loads(manifest.read_bytes()) == batch, "wrong retained history manifest")
        for source in (manifest, source_archive / batch["parquet"]["path"]):
            shutil.copyfile(source, archive / source.name)
    manifest_name = f"batch-{original_batch['batch_id'][7:]}.json"
    destination = root / "inactive-catalog"
    destination.mkdir(mode=0o700)
    head = destination / "catalog-v1.json"
    pin_file = root / "inactive-capture-pins.json"
    pin_file.touch(mode=0o600, exist_ok=False)
    pins = attested_pins(report)

    def export(workspace, *, identity=deployment, batch=original_batch["batch_id"],
               selection=pins, target=destination, code=0):
        pin_file.write_bytes(canonical(selection))
        result = command(
            "inactive attested catalog",
            [capture.flow, "catalog", "export-sqlite", workspace / "native.sqlite", target, CAPTURE_RUN,
             "--inactive-attested-capture", identity["namespace"], identity["incarnation"], archive, batch,
             "--attested-capture-pins", pin_file],
            root, capture.env, code=code,
        )
        require(not code or not result, "refused inactive export emitted a receipt")

    export(capture.workspace, code=2)
    require(not head.exists(), "active database published through inactive catalog selection")
    restored = restore_event_time(capture, deployment, accepted, report, rows)
    capture.workspace.rename(root / "offline-original")
    source_archive.rename(root / "offline-original-archive")
    (restored.workspace / "cas").rename(root / "offline-copy-cas")
    inactive_state = restored.snapshot()
    archive_state = {p.name: p.read_bytes() for p in archive.iterdir()}

    export(restored.workspace)
    original = head.read_bytes()
    detail, sealed = catalog_evidence(destination, report, recency)
    require("inactive SQLite deployment" in detail["status"], "catalog omitted inactive source status")
    require((destination / sealed[-1]).read_bytes() == archive_state[manifest_name],
            "detached manifest differs from original SQL-acknowledged manifest")
    staged = set((destination / "generations").iterdir())

    def refuse(**selection):
        export(restored.workspace, **selection, code=2)
        require(head.read_bytes() == original, "refused inactive export changed served head")
        require(set((destination / "generations").iterdir()) == staged, "refused inactive export staged a generation")

    refuse(identity={**deployment, "incarnation": "another-incarnation"})
    refuse(identity={**deployment, "namespace": "another-workspace"})
    refuse(batch=later_batch["batch_id"])
    refuse(batch=digest(b"missing SQL acknowledgment"))
    refuse(selection={**pins, "materialization": "materialization:" + digest(b"crossed")})
    refuse(selection={**pins, "evaluated_at": pins["evaluated_at"] + 1})
    refuse(target=root / "history-destination")
    require(not (root / "history-destination" / "catalog-v1.json").exists(),
            "inactive export entered the managed destination")

    source_hold = restored.workspace / "event-time-source"
    policy_hold = restored.workspace / "event-time-policy"
    crossed = root / "crossed-inactive-hold"
    source_hold.rename(crossed)
    policy_hold.rename(source_hold)
    crossed.rename(policy_hold)
    refuse()
    policy_hold.rename(crossed)
    source_hold.rename(policy_hold)
    crossed.rename(source_hold)

    [source_operand] = source_hold.glob("*/blob-" + report["freshness"]["attestation_sha256"][7:])
    [policy_operand] = policy_hold.glob("*/blob-" + report["freshness"]["policy_sha256"][7:])
    for path in (
        source_operand, policy_operand,
        archive / manifest_name,
        archive / original_batch["parquet"]["path"],
    ):
        saved = root / "pristine-evidence"
        path.rename(saved)
        try:
            refuse()
            path.write_bytes(b"x" * saved.stat().st_size)
            path.chmod(0o400)
            refuse()
        finally:
            saved.replace(path)
    require(restored.snapshot() == inactive_state, "catalog export changed inactive SQLite state")
    require({p.name: p.read_bytes() for p in archive.iterdir()} == archive_state,
            "catalog export changed retained archive")
    detach_catalog(destination, output, sealed)


def restore_event_time(capture, deployment, accepted, report, rows):
    root = capture.root
    source_db = capture.workspace / "native.sqlite"
    restored = Capture(root, capture.flow, capture.env, "inactive-timestamped-copy", capture.source)
    restored.workspace.mkdir(mode=0o700)
    target_db = restored.workspace / "native.sqlite"
    target_cas = restored.workspace / "cas"
    earlier_landing = root / "parked-timestamped-landing"
    shutil.copytree(earlier_landing, target_cas)
    for name in ("event-time-source", "event-time-policy"):
        shutil.copytree(capture.workspace / name, restored.workspace / name)

    def recover(verb, db, *args, code=0):
        stdout = command(
            f"event-time {verb}", [capture.flow, verb, "--db", db, *args],
            root, capture.env, code=code,
        )
        if code:
            require(not stdout, f"{verb}: refusal claimed a recovery result")
            return None
        return json.loads(stdout)

    incarnation = ("--expect-incarnation", deployment["incarnation"])
    target = ("--target-db", target_db)
    cas = ("--artifact-root", target_cas)
    inactive = {"version": 1, **deployment, "active": False}
    require(recover("recovery-status", source_db) == {**inactive, "active": True},
            "attested source cannot report its existing authority")
    recover("recovery-copy", source_db, *incarnation, *target, *cas, code=2)
    require(not target_db.exists(), "active copy published")
    require(recover("recovery-deactivate", source_db, *incarnation) == inactive,
            "attested source did not fence under its exact incarnation")
    later_empty = record_options(
        2, "--empty", cursor=digest(b"post-fence"), window=digest(b"post-fence-window"),
        schema=accepted["schema"],
    )
    capture.invoke("record", capture.source, *later_empty, code=2)
    source_state = capture.snapshot()

    # Keep the source database and original identity, but remove access to its
    # held operands. Only the independently provisioned target can be verified.
    for name in ("event-time-source", "event-time-policy"):
        (capture.workspace / name).rename(root / f"source-detached-{name}")
    capture.event_time(accepted, report["evaluated_at"], code=2)

    def refuse_copy(*artifacts):
        recover("recovery-copy", source_db, *incarnation, *target, *artifacts, code=2)
        require(not list(restored.workspace.glob("native.sqlite*")),
                "bad target proof published the database or a sidecar")

    refuse_copy()
    refuse_copy("--artifact-root", earlier_landing)
    for name in ("event-time-source", "event-time-policy", "cas"):
        directory = restored.workspace / name
        parked = root / f"copy-missing-{name}"
        directory.rename(parked)
        refuse_copy(*cas)
        parked.rename(directory)

    target_source = restored.workspace / "event-time-source"
    target_policy = restored.workspace / "event-time-policy"
    parked = root / "copy-crossed-hold"
    target_source.rename(parked)
    target_policy.rename(target_source)
    parked.rename(target_policy)
    refuse_copy(*cas)
    target_policy.rename(parked)
    target_source.rename(target_policy)
    parked.rename(target_source)

    for directory in (target_source, target_policy, target_cas):
        object_path = next((directory / deployment["namespace"]).iterdir())
        content = object_path.read_bytes()
        object_path.chmod(0o600)
        object_path.write_bytes(bytes([content[0] ^ 1]) + content[1:])
        object_path.chmod(0o400)
        refuse_copy(*cas)
        object_path.chmod(0o600)
        object_path.write_bytes(content)
        object_path.chmod(0o400)

    require(recover("recovery-copy", source_db, *incarnation, *target, *cas) == inactive,
            "exact attested copy did not preserve the original incarnation")
    recover("recovery-copy", source_db, *incarnation, *target, *cas, code=2)
    require(recover("recovery-status", target_db) == inactive, "copy acquired active authority")
    require(recover("recovery-validate", target_db, *incarnation, *cas) == inactive,
            "copy did not validate its exact target evidence")
    require(restored.event_time(accepted, report["evaluated_at"]) == report,
            "stopped copy changed the original source assessment")
    restored.fetch(1, accepted["commit"], accepted["materializations"][0], expected_bytes=rows)
    restored.checkpoint(2, digest(b"next"))
    recover("recovery-activate", target_db, *incarnation, *cas, code=2)
    restored.invoke("record", restored.source, *later_empty, code=2)
    state = restored.snapshot()
    target_policy.rename(parked)
    recover("recovery-validate", target_db, *incarnation, *cas, code=2)
    restored.event_time(accepted, report["evaluated_at"], code=2)
    parked.rename(target_policy)
    require(restored.snapshot() == state and capture.snapshot() == source_state,
            "recovery changed the original or passive-copy history")
    return restored


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    catalog = parser.add_mutually_exclusive_group()
    catalog.add_argument("--attested-catalog-output", type=Path, help="run only the attested journey; save its sealed catalog")
    catalog.add_argument("--inactive-attested-catalog-output", type=Path, help="save the sealed catalog exported from the inactive attested copy")
    options = parser.parse_args()
    wheel = options.wheel.resolve()
    for output in (options.attested_catalog_output, options.inactive_attested_catalog_output):
        if output is not None and (output.resolve().exists() or output.resolve().is_relative_to(ROOT)):
            parser.error("provide a fresh catalog output directory outside this checkout")
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")

    try:
        with tempfile.TemporaryDirectory(prefix="rf-capture-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            env = {
                "PATH": os.defpath,
                "HOME": str(root),
                "TMPDIR": str(root),
                "LANG": "C.UTF-8",
            }
            flow, _ = install(root, wheel, env)
            if options.attested_catalog_output is None and options.inactive_attested_catalog_output is None:
                capture_journey(root, flow, env)
                typed_capture_journey(root, flow, env)
            event_time_journey(root, flow, env, options.attested_catalog_output, options.inactive_attested_catalog_output)
    except (
        AssertionError,
        KeyError,
        OSError,
        subprocess.TimeoutExpired,
        ValueError,
    ) as error:
        print(f"FAIL installed incremental capture (SQLite): {error}", file=sys.stderr)
        return 1

    print(f"PASS installed incremental capture (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
