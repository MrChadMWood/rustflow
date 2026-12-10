"""Exercise the public local capture CLI from a fresh, offline wheel install."""

import argparse
import hashlib
import json
import os
import stat
import subprocess
import sys
import tempfile
from pathlib import Path

from local_preview import ROOT, command, db_snapshot, require
from ordinary_rerun import install

SOURCE = "orders"


def digest(data):
    return f"sha256:{hashlib.sha256(data).hexdigest()}"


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


def capture_journey(root, flow, env):
    workspace = root / "capture"
    db = workspace / "native.sqlite"
    cas = workspace / "cas"

    def invoke(verb, *args, code=0, state=workspace):
        stdout = command(
            f"capture {verb} {args}",
            [flow, "capture", verb, state, *args],
            root,
            env,
            code=code,
        )
        if code != 0:
            require(stdout == "", f"capture {verb}: refusal produced stdout")
        else:
            return json.loads(stdout)

    def checkpoint(revision, cursor, source=SOURCE):
        require(
            invoke("checkpoint", source)
            == {
                "version": 1,
                "source": source,
                "revision": revision,
                "cursor": cursor,
            },
            f"{source}: wrong checkpoint at revision {revision}",
        )

    def snapshot():
        return db_snapshot(db, ignore_empty_wal=True)

    def fetch(revision, commit, materialization, *, source=SOURCE, expected_bytes=None):
        result = subprocess.run(
            [
                flow,
                "capture",
                "fetch",
                workspace,
                source,
                "--revision",
                str(revision),
                "--commit",
                commit,
                "--materialization",
                materialization,
            ],
            cwd=root,
            env=env,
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

    schema_a = digest(b"orders schema A")
    schema_empty = digest(b"orders schema observed only during the empty poll")
    schema_b = digest(b"orders schema B")
    reader_a = digest(b"reader A")
    reader_b = digest(b"reader B")
    first_pin = f"{schema_a}={reader_a}"
    second_pin = f"{schema_b}={reader_b}"

    def pending(
        cut,
        *pins,
        consumer="primary",
        target="warehouse",
        target_incarnation="warehouse-v1",
        source=SOURCE,
        after=0,
        limit=None,
        code=0,
    ):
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
        page = invoke("pending", *args, code=code)
        if code == 0:
            require(
                page["version"] == 1
                and page["status"] == "pending_page"
                and (page["source"], page["cut"], page["after"])
                == (source, cut, after),
                f"{source}: wrong pending page for cut {cut} after {after}",
            )
        return page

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
    pin_a = {
        key: first[key] for key in ("revision", "commit", "schema", "materializations")
    }
    pin_a["reader"] = reader_a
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
    pin_b = {
        key: second[key] for key in ("revision", "commit", "schema", "materializations")
    }
    pin_b["reader"] = reader_b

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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    wheel = parser.parse_args().wheel.resolve()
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
            capture_journey(root, flow, env)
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
