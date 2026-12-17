"""R32-W09 on installed SQLite: a captured batch whose destination load fails
stays pending and retained, while the source checkpoint keeps advancing.

The inbox is write-locked by another connection, so the authorized delivery
transaction aborts with nothing applied. The record reports an unconfirmed
delivery; the native attempt keeps its reservation and later becomes the
original durable hold. No destination row or consumption is invented. A later
poll still advances source progress, and identity-based pending selection at
the new cut still returns both exact batches with their retained bytes.
"""

import argparse
import sqlite3
import subprocess
import sys
import tempfile
import time
from contextlib import closing
from pathlib import Path

from historical_capture_window import COLUMNS, DECLARATION, SCHEMA, SOURCE, AppendInbox
from incremental_capture import Capture, batch_pin, canonical, digest
from local_preview import ROOT, require
from ordinary_capture_declaration import private_file
from ordinary_retry import install_sqlite_venv

LEASE_SECONDS = 60


def journey(root, flow, env):
    capture = Capture(root, flow, env, "capture", SOURCE)
    workspace = capture.invoke("init")
    deployment = {key: workspace[key] for key in ("namespace", "incarnation")}
    declaration = private_file(root / "capture_rows.py", DECLARATION)
    positions = [digest(f"inventory feed position {offset}".encode()) for offset in (1, 2)]

    def issue(name, revision, day, available):
        rows = canonical([{"available": available, "business_day": day, "sku": "A-17"}])
        snapshot = private_file(root / f"{name}.rows.json", rows)
        plan = private_file(root / f"{name}.plan.json", canonical({
            "version": 3, "mode": "sealed-json-rows-v1", "deployment": deployment,
            "source": SOURCE, "expected_revision": revision,
            "expected_cursor": positions[revision - 1] if revision else None,
            "next_cursor": positions[revision],
            "window": digest(canonical(["inventory-business-day", day])),
            "schema": SCHEMA, "columns": COLUMNS, "coverage": "batch",
            "declaration_sha256": digest(DECLARATION), "snapshot": str(snapshot),
            "snapshot_sha256": digest(rows), "snapshot_bytes": len(rows),
        }))
        return plan, snapshot, rows

    first_plan, first_snapshot, first_bytes = issue("first", 0, "2026-11-01", 2)
    first = capture.invoke(
        "ordinary-poll", "--plan", first_plan, "--snapshot", first_snapshot,
        "--declaration", declaration,
    )
    require(first["status"] == "accepted" and first["revision"] == 1, "first batch was not accepted")
    capture.checkpoint(1, positions[0])
    inbox = AppendInbox(capture)
    first_pin = batch_pin(first, inbox.reader)
    require(inbox.pending(1) == [first_pin], "the accepted batch is not pending for the target")

    # Another writer holds the inbox's write lock for longer than the
    # destination's busy timeout: the delivery transaction cannot commit.
    blocker = sqlite3.connect(inbox.destination, timeout=0, isolation_level=None)
    try:
        blocker.execute("BEGIN IMMEDIATE")
        started = time.monotonic()
        result = subprocess.run(
            [flow, "capture", "append-inbox-record", capture.workspace,
             "--destination", inbox.destination, "--plan", first_plan,
             "--target-incarnation", inbox.binding["target_incarnation"],
             "--commit", first["commit"], "--materialization", first["materializations"][0]],
            cwd=root, env=env, capture_output=True, text=True, timeout=120, check=False,
        )
        require(result.returncode == 2 and result.stdout == ""
                and "inbox delivery not confirmed" in result.stderr,
                f"a failed load was not reported as unconfirmed: {result.returncode} {result.stderr!r}")
        require(time.monotonic() - started >= 4, "the delivery did not wait for the destination lock")
    finally:
        blocker.execute("ROLLBACK")
        blocker.close()
    require(inbox.rows() == {}, "the aborted load left a destination effect")

    # Source progress is independent of the failed load.
    second_plan, second_snapshot, second_bytes = issue("second", 1, "2026-11-02", 7)
    second = capture.invoke(
        "ordinary-poll", "--plan", second_plan, "--snapshot", second_snapshot,
        "--declaration", declaration,
    )
    require(second["status"] == "accepted" and second["revision"] == 2,
            "a failed load blocked later source capture")
    capture.checkpoint(2, positions[1])
    second_pin = batch_pin(second, inbox.reader)
    require(inbox.pending(2) == [first_pin, second_pin],
            "target progress was confused with source progress")
    require(inbox.pending(1) == [first_pin], "a fixed cut changed after the failed load")

    # The accepted bytes stay retained and verified with the source offline.
    for snapshot in (first_snapshot, second_snapshot):
        snapshot.unlink()
    capture.fetch(1, first["commit"], first["materializations"][0], expected_bytes=first_bytes)
    capture.fetch(2, second["commit"], second["materializations"][0], expected_bytes=second_bytes)

    def recover():
        return capture.invoke(
            "append-inbox-recover", "--plan", first_plan,
            "--target-incarnation", inbox.binding["target_incarnation"],
            "--commit", first["commit"], "--materialization", first["materializations"][0],
        )

    require(recover()["status"] == "unconfirmed", "a live attempt was converted early")
    deadline = time.monotonic() + LEASE_SECONDS + 30
    while (held := recover())["status"] != "held":
        require(time.monotonic() < deadline, "the expired failed load did not retain a hold")
        time.sleep(2)
    require(held["hold"]["reason"] == "prior_dispatch_unresolved" and held["hold"]["epoch"] == 1,
            "the failed load lost its original attempt")
    require(recover() == held, "repeating recovery changed the hold")

    # The failed load grants no repeat and no other application into the
    # held write scope; both batches stay pending and retained.
    inbox.record(first_plan, first, code=2)
    inbox.record(second_plan, second, code=2)
    require(inbox.rows() == {}, "a held failed load authorized a destination effect")
    require(inbox.pending(2) == [first_pin, second_pin], "held work dropped pending inputs")
    capture.checkpoint(2, positions[1])
    capture.fetch(1, first["commit"], first["materializations"][0], expected_bytes=first_bytes)
    for plan, report in ((first_plan, first), (second_plan, second)):
        require(capture.invoke("ordinary-receipt", "--plan", plan) == report,
                "the original capture receipt changed")
    with closing(sqlite3.connect(f"{(capture.workspace / 'native.sqlite').as_uri()}?mode=ro",
                                 uri=True)) as native:
        consumed = native.execute("SELECT count(*) FROM consumed_input").fetchone()[0]
    require(consumed == 0, "a failed load recorded consumption")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    options = parser.parse_args()
    wheel = options.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-load-failure-") as temp:
            root = Path(temp).resolve()
            flow, env = install_sqlite_venv(root, wheel)
            journey(root, flow, env)
    except (AssertionError, KeyError, OSError, sqlite3.Error, subprocess.TimeoutExpired,
            ValueError) as error:
        print(f"FAIL installed load failure with pending capture (SQLite): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed load failure with pending capture (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
