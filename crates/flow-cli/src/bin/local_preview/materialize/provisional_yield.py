"""Trusted test source, not a generator authoring API."""

import sqlite3
from contextlib import closing
from pathlib import Path

from flow_sdk.local import task


def root():
    return Path("FIXTURE_ROOT")


def mark(event):
    with (root() / "trace").open("a", encoding="ascii") as file:
        file.write(f"{event}\n")


def yields():
    from flow_sdk.local import _ARTIFACT_LIMIT

    mode = root().name
    yield "ns:a", b"a"
    if mode == "duplicate":
        yield "ns:a", b"a"
    if mode != "incomplete":
        yield "ns:b", b"b" * (_ARTIFACT_LIMIT - (mode != "overflow"))

    # Independent, read-only observation while the callable is still live.
    # In the raise and success cases the collector already has the full batch.
    with closing(sqlite3.connect((root() / "tasks.sqlite").as_uri() + "?mode=ro", uri=True)) as db:
        assert db.execute("SELECT task, state FROM attempt").fetchall() == [
            ("producer", "dispatch")
        ]
        assert db.execute("SELECT count(*) FROM accepted").fetchone() == (0,)
        assert db.execute("SELECT count(*) FROM outcome_outbox").fetchone() == (0,)
        assert all(not list(namespace.iterdir()) for namespace in (root() / "cas").iterdir())
    mark("nothing accepted before terminal")
    if mode == "raises":
        mark("raise after both yields")
        raise RuntimeError("private fixture exception after both records")


def collect(records):
    from flow_sdk.local import _ARTIFACT_LIMIT, _MATERIALIZATION_ASSET_LIMIT, _asset_key

    # Per-yield portion of the seam. Keep bounded, ephemeral bytes only;
    # _local_worker owns the exact declared-set check on the final dict.
    outputs = {}
    total = 0
    for key, data in records:
        if not _asset_key(key) or type(data) is not bytes:
            raise ValueError("invalid materialization")
        if key in outputs:
            mark("duplicate refused")
            raise ValueError("duplicate materialization")
        total += len(data)
        if len(outputs) >= _MATERIALIZATION_ASSET_LIMIT or total > _ARTIFACT_LIMIT:
            mark("bound refused")
            raise ValueError("materialization limit exceeded")
        outputs[key] = data
        mark(f"buffered {key} {len(data)}")
    mark("normally exhausted")
    return outputs


@task(assets=["ns:a", "ns:b"])
def producer():
    return collect(yields())


@task(after=["producer"])
def follower():
    mark("follower ran")
    return False
