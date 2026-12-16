"""Trusted authored source for ordinary provisional-yield tests."""

import sqlite3
from contextlib import closing
from pathlib import Path
from time import monotonic, sleep

from flow_sdk.local import task


def root():
    return Path("FIXTURE_ROOT")


def postgres():
    return "FIXTURE_BACKEND" == "postgres"


def mark(event):
    with (root() / "trace").open("a", encoding="ascii") as file:
        file.write(f"{event}\n")


@task(assets=["ns:a", "ns:b"], semantic_yield="bytes_v1")
def producer():
    from flow_sdk.local import _ARTIFACT_LIMIT

    mode = root().name
    mark("producer entered")
    yield "ns:a", b"a"
    if mode == "duplicate":
        yield "ns:a", b"a"
    if mode == "unknown":
        yield "ns:c", b"c"
    if mode == "wrong_type":
        yield "ns:b", bytearray(b"b")
    if mode == "wrong_shape":
        yield ["ns:b", b"b"]
    if mode != "incomplete":
        yield "ns:b", b"b" * (_ARTIFACT_LIMIT - (mode != "overflow"))

    # Independent, read-only observation while the callable is still live.
    # In the raise and success cases the collector already has the full batch.
    if postgres():
        (root() / "emitted").write_bytes(b"once\n")
        until = monotonic() + 15
        while not (root() / "release").exists():
            assert monotonic() < until, "fixture did not observe the in-flight producer"
            sleep(0.01)
    else:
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
        raise RuntimeError("private semantic yield exception after both records")
    mark("normally exhausted")
    # The generator's return value is not a yielded record.
    return {"ns:a": b"not accepted"}


@task(after=["producer"])
def follower():
    if not postgres():
        with closing(sqlite3.connect((root() / "tasks.sqlite").as_uri() + "?mode=ro", uri=True)) as db:
            assert db.execute("SELECT count(*) FROM accepted").fetchone() == (1,)
            assert db.execute("SELECT count(*) FROM outcome_outbox").fetchone() == (1,)
    mark("follower ran")
    return False
