"""Competing protected writers of one target scope through the installed wheel (R32-W13).

Two deliveries of different accepted input batches (distinct source windows,
i.e. input partitions) are offered to the same mutable target while the
first is admitted and its process is stopped between dispatch authorization
and its destination write. The target's declared write scope arbitrates: the
second delivery is refused without an attempt, reservation or destination
effect, while another input is admitted on a different target. When the
original continues and completes, the refused delivery is admitted on the
same target with the next reservation generation.

The route is the stock SQLite `flow capture append-inbox-record`, whose
write scope is the bound target incarnation and which imposes no source order
between landings, so only the write scope can serialize the two writers.
"""

import argparse
import json
import os
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from contextlib import closing
from pathlib import Path

from historical_capture_window import COLUMNS, DECLARATION, SCHEMA, SOURCE
from incremental_capture import Capture, canonical, digest
from local_preview import ROOT, require
from ordinary_capture_declaration import private_file
from ordinary_retry import install_sqlite_venv
from protected_once_inbox import Inbox


def wait_for(probe, message, *, seconds=30):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if probe():
            return
        time.sleep(0.02)
    require(False, message)


def stopped(pid):
    return Path(f"/proc/{pid}/stat").read_text().split(") ", 1)[1][0] == "T"


class Paused:
    """Admit one delivery, then stop its process group before its destination write.

    The test holds the destination's SQLite write lock until the attempt's
    dispatch is authorized, stops the process group (not kill) and releases
    the lock, so the original is admitted and live but has written nothing.
    """

    def __init__(self, command, cwd, env, destination, authorized):
        self.lock = sqlite3.connect(destination, isolation_level=None, timeout=0)
        self.lock.execute("BEGIN EXCLUSIVE")
        self.process = subprocess.Popen(command, cwd=cwd, env=env, stdout=subprocess.PIPE,
                                        stderr=subprocess.PIPE, start_new_session=True)
        try:
            def admitted():
                require(self.process.poll() is None, "the original delivery exited before admission")
                return authorized()
            wait_for(admitted, "the original delivery was never authorized")
            os.killpg(self.process.pid, signal.SIGSTOP)
            wait_for(lambda: stopped(self.process.pid), "the original delivery did not stop")
            self.lock.execute("ROLLBACK")
        except BaseException:
            self.close()
            raise

    def resume(self):
        os.killpg(self.process.pid, signal.SIGCONT)
        stdout, stderr = self.process.communicate(timeout=60)
        require(self.process.returncode == 0,
                f"the continued original failed: {self.process.returncode} {stderr!r}")
        return json.loads(stdout)

    def close(self):
        if self.process.poll() is None:
            os.killpg(self.process.pid, signal.SIGKILL)
            os.killpg(self.process.pid, signal.SIGCONT)
            self.process.communicate(timeout=10)
        if self.lock.in_transaction:
            self.lock.execute("ROLLBACK")
        self.lock.close()


def sqlite_journey(root, flow, env):
    capture = Capture(root, flow, env, "capture", SOURCE)
    workspace = capture.invoke("init")
    deployment = {key: workspace[key] for key in ("namespace", "incarnation")}
    declaration = private_file(root / "capture_rows.py", DECLARATION)
    native_db = capture.workspace / "native.sqlite"

    def native(statement):
        with closing(sqlite3.connect(f"{native_db.as_uri()}?mode=ro", uri=True)) as db:
            return db.execute(statement).fetchall()

    def attempts():
        return native("""SELECT revision, epoch, state, dispatch_gate FROM attempt
                          WHERE run = 'sealed-json-append-inbox-v1' ORDER BY revision, epoch""")

    def reservations():
        return native("""SELECT generation, revision, epoch, released FROM write_reservation
                          WHERE run = 'sealed-json-append-inbox-v1' ORDER BY generation""")

    def waiting():
        return native("""SELECT revision, epoch FROM invocation
                          WHERE run = 'sealed-json-append-inbox-v1' AND epoch = 0 ORDER BY revision""")

    cursor, revision = None, 0

    def poll(name, day, available):
        nonlocal cursor, revision
        batch = canonical([{"available": available, "business_day": day, "sku": "A-17"}])
        snapshot = private_file(root / f"{name}.rows.json", batch)
        following = digest(f"competing writers feed position {revision + 1}".encode())
        plan = private_file(root / f"{name}.plan.json", canonical({
            "version": 3, "mode": "sealed-json-rows-v1", "deployment": deployment,
            "source": SOURCE, "expected_revision": revision, "expected_cursor": cursor,
            "next_cursor": following,
            "window": digest(canonical(["inventory-business-day", day])),
            "schema": SCHEMA, "columns": COLUMNS, "coverage": "batch",
            "declaration_sha256": digest(DECLARATION), "snapshot": str(snapshot),
            "snapshot_sha256": digest(batch), "snapshot_bytes": len(batch),
        }))
        report = capture.invoke("ordinary-poll", "--plan", plan, "--snapshot", snapshot,
                                "--declaration", declaration)
        require(report["status"] == "accepted" and len(report["materializations"]) == 1,
                f"{name}: capture did not accept one landing")
        cursor, revision = following, revision + 1
        return plan, report

    # Three accepted batches for distinct business-day windows (input partitions).
    b1 = poll("b1", "2026-12-01", 3)
    b2 = poll("b2", "2026-12-02", 5)
    b3 = poll("b3", "2026-12-03", 7)
    b4 = poll("b4", "2026-12-04", 11)
    require(len({report["materializations"][0] for _, report in (b1, b2, b3, b4)}) == 4,
            "the windows did not produce distinct materializations")
    target = Inbox(capture, "target")
    other = Inbox(capture, "other")
    require(target.binding["target_incarnation"] != other.binding["target_incarnation"],
            "two bound targets reused one write scope")

    before = attempts()
    paused = Paused(target.argv(*b1), root, env, target.destination,
                    lambda: any(row[3] == "authorized" for row in attempts() if row not in before))
    try:
        [original] = [row for row in attempts() if row not in before]
        held = reservations()
        require([row for row in held if row[1] == original[0]] == [(held[-1][0], original[0], 1, 0)]
                and target.rows() == [],
                f"the paused original did not hold an unreleased reservation without a write: {held}")
        operation = original[0]

        # Different input windows on the same target scope: refused, no attempt
        # or reservation, no destination effect, in this and a fresh process.
        for label, batch in (("b2", b2), ("b3", b3), ("b2 again", b2)):
            target.record(*batch, code=2)
            require(attempts() == [*before, original] and reservations() == held
                    and target.rows() == [],
                    f"{label} on the held target scope was admitted or applied")
        require(len(waiting()) == 2,
                f"the refused windows were not left submitted at epoch zero: {waiting()}")
        # Another window on a different target scope proceeds while the
        # original is live; the refused windows stay unconsumed on the target.
        independent = other.record(*b4)
        require(independent["status"] == "accepted" and len(other.rows()) == 1
                and target.rows() == [], "an independent target scope did not progress")
        print("SQLite: with B1 admitted and stopped before its write, B2 and B3 (other windows) on the "
              "same target were refused with no attempt, reservation or append; B4 on another target "
              "was admitted")

        first = paused.resume()
    finally:
        paused.close()
    require(first["status"] == "accepted" and first["materialization"] == b1[1]["materializations"][0]
            and first["receipt"]["completion"]["fence"]["epoch"] == 1,
            "the continued original did not complete with its original fence")
    second = target.record(*b2)
    third = target.record(*b3)
    rows = target.rows()
    require([row[0] for row in rows] == sorted(
        report["materializations"][0] for _, report in (b1, b2, b3)) and len(rows) == 3,
        f"the target did not apply each window exactly once: {rows}")
    settled = reservations()
    target_generations = [row for row in settled if row[1] in {
        operation, second["receipt"]["completion"]["fence"]["invocation"]["revision"],
        third["receipt"]["completion"]["fence"]["invocation"]["revision"]}]
    require(len(target_generations) == 3 and all(row[3] == 1 for row in settled)
            and target_generations[0][1] == operation
            and [row[0] for row in target_generations] == sorted(row[0] for row in target_generations),
            f"the target writes did not serialize through released reservations: {settled}")
    require(target.record(*b2) == second and target.record(*b1) == first and len(target.rows()) == 3,
            "a completed window became repeatable")
    print("SQLite: after the original completed, B2 and B3 were admitted once each on the target "
          "with later reservation generations; repeats return their receipts")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    options = parser.parse_args()
    wheel = options.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-competing-writers-") as temp:
            root = Path(temp).resolve()
            flow, env = install_sqlite_venv(root, wheel)
            sqlite_journey(root, flow, env)
    except (AssertionError, KeyError, OSError, ValueError, sqlite3.Error,
            subprocess.SubprocessError) as error:
        print(f"FAIL installed competing target writers (SQLite): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed competing target writers (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
