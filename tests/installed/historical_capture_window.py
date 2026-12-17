"""Find a newly accepted correction for an older owner-defined logical window."""

import argparse
import json
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from incremental_capture import Capture, batch_pin, canonical, digest
from local_preview import ROOT, require
from ordinary_capture_declaration import private_file
from ordinary_retry import install_sqlite_venv

SOURCE = "sealed-json:daily-inventory"
COLUMNS = [["available", "integer"], ["business_day", "string"], ["sku", "string"]]
SCHEMA = digest(canonical(["rustflow/sealed-json-rows-schema/v1", COLUMNS]))
DECLARATION = b"""\
from flow_sdk.capture import sealed_json_rows
from flow_sdk.local import task

@task
def capture_rows():
    return sealed_json_rows()
"""


def journey(root, flow, env, *, append_inbox=False):
    capture = Capture(root, flow, env, "capture", SOURCE)
    workspace = capture.invoke("init")
    deployment = {key: workspace[key] for key in ("namespace", "incarnation")}
    declaration = private_file(root / "capture_rows.py", DECLARATION)
    reader = digest(b"daily inventory rows reader v1")
    reader_pin = f"{SCHEMA}={reader}"

    def issue(name, expected_revision, expected_cursor, next_cursor, day, available):
        batch = canonical([{"available": available, "business_day": day, "sku": "A-17"}])
        snapshot = private_file(root / f"{name}.rows.json", batch)
        plan = {
            "version": 3,
            "mode": "sealed-json-rows-v1",
            "deployment": deployment,
            "source": SOURCE,
            "expected_revision": expected_revision,
            "expected_cursor": expected_cursor,
            "next_cursor": next_cursor,
            "window": digest(canonical(["inventory-business-day", day])),
            "schema": SCHEMA,
            "columns": COLUMNS,
            "coverage": "batch",
            "declaration_sha256": digest(DECLARATION),
            "snapshot": str(snapshot),
            "snapshot_sha256": digest(batch),
            "snapshot_bytes": len(batch),
        }
        plan_path = private_file(root / f"{name}.plan.json", canonical(plan))
        return plan_path, snapshot, batch

    def poll(plan, snapshot, *, declare=True, code=0):
        args = ("--declaration", declaration) if declare else ()
        return capture.invoke(
            "ordinary-poll", "--plan", plan, "--snapshot", snapshot, *args, code=code
        )

    # These are positions in the owner's export feed, independent of the
    # business day whose data each export describes.
    first_position, later_position, corrected_position = (
        digest(f"inventory feed position {offset}".encode()) for offset in (1, 2, 3)
    )
    old_day, later_day = "2026-11-01", "2026-11-02"
    first_plan, first_source, first_bytes = issue("first", 0, None, first_position, old_day, 2)
    later_plan, later_source, later_bytes = issue(
        "later", 1, first_position, later_position, later_day, 7
    )
    correction_plan, correction_source, correction_bytes = issue(
        "correction", 2, later_position, corrected_position, old_day, 3
    )
    first = poll(first_plan, first_source)
    later = poll(later_plan, later_source)
    original_page = capture.pending(2, reader_pin)
    require(
        original_page["batches"] == [batch_pin(first, reader), batch_pin(later, reader)],
        "the original business days are not retained at cut 2",
    )

    # Changing bytes at the original feed position is neither fresh capture
    # nor an exact replay. The same history is still present after refusal.
    replacement_plan, replacement_source, _ = issue(
        "replacement", 0, None, first_position, old_day, 3
    )
    before = capture.snapshot()
    poll(replacement_plan, replacement_source, code=2)
    require(capture.snapshot() == before, "a replacement changed settled history")
    capture.checkpoint(2, later_position)

    if append_inbox:
        inbox = AppendInbox(capture)
        # The append policy has no business-day prerequisite. Settle the
        # November 2 record before the original November 1 record.
        later_delivery = inbox.record(later_plan, later)
        first_delivery = inbox.record(first_plan, first)
        originals = inbox.rows()
        require(
            len(originals) == 2 and inbox.pending(2) == [],
            "both original versions must be consumed before the correction",
        )

    correction = poll(correction_plan, correction_source)
    reports = (first, later, correction)
    require(
        [report["revision"] for report in reports] == [1, 2, 3],
        "capture revisions did not advance in acceptance order",
    )
    require(
        all(
            report["status"] == "accepted"
            and report["schema"] == SCHEMA
            and len(report["materializations"]) == 1
            for report in reports
        ),
        "the source did not accept three singleton batches of the declared schema",
    )
    require(
        len({report["commit"] for report in reports}) == 3
        and len({report["window"] for report in reports}) == 3
        and len({report["materializations"][0] for report in reports}) == 3,
        "a logical day was used to replace an earlier native acceptance",
    )
    capture.checkpoint(3, corrected_position)

    settled = capture.snapshot()
    require(capture.pending(2, reader_pin) == original_page, "the correction changed a fixed cut")
    front = capture.pending(3, reader_pin, limit=2)
    require(
        front["batches"] == original_page["batches"] and front["next_after"] == 2,
        "the new cut rewrote or reordered the original acceptance prefix",
    )
    tail = capture.pending(3, reader_pin, after=front["next_after"], limit=2)
    [pending] = tail["batches"]
    require(pending == batch_pin(correction, reader), "pending lost the exact historical correction")

    for report, expected in zip(reports, (first_bytes, later_bytes, correction_bytes), strict=True):
        capture.fetch(
            report["revision"],
            report["commit"],
            report["materializations"][0],
            expected_bytes=expected,
        )
    capture.fetch(first["revision"], first["commit"], pending["materializations"][0])
    crossed_plan = json.loads(correction_plan.read_bytes())
    crossed_plan["window"] = digest(canonical(["inventory-business-day", later_day]))
    crossed = private_file(root / "crossed.plan.json", canonical(crossed_plan))
    capture.invoke("ordinary-receipt", "--plan", crossed, code=2)

    if append_inbox:
        correction_pin = batch_pin(correction, inbox.reader)
        require(
            inbox.pending(3) == [correction_pin],
            "the destination scope did not discover only the historical correction",
        )
        inbox.record(first_plan, correction, code=2)
        inbox.record(crossed, correction, code=2)
        inbox.record(
            correction_plan, correction, incarnation="incarnation:r128:" + "0" * 32, code=2
        )
        require(
            capture.snapshot() == settled and inbox.rows() == originals,
            "crossed operands touched native or destination state",
        )
        (capture.workspace / "cas").rename(root / "offline-cas")
        inbox.record(correction_plan, correction, code=2)
        require(
            inbox.rows() == originals and inbox.pending(3) == [correction_pin],
            "missing CAS bytes advanced destination effects or confirmation",
        )
        (root / "offline-cas").rename(capture.workspace / "cas")
        correction_delivery = inbox.record(correction_plan, correction)
        recorded = inbox.rows()
        require(
            set(recorded) == {report["materializations"][0] for report in reports}
            and all(recorded[key] == value for key, value in originals.items()),
            "the correction did not append exactly one effect while preserving prior receipts",
        )
        require(
            inbox.record(correction_plan, correction) == correction_delivery
            and inbox.rows() == recorded,
            "a repeated delivery wrote to the inbox",
        )
        require(inbox.pending(3) == [], "the confirmed correction is still pending")
        capture.checkpoint(3, corrected_position)
        inbox.destination.rename(root / "offline-inbox.sqlite")
        settled = capture.snapshot()

    # With all input files and CAS offline, exact replay and metadata reads
    # still return the original acceptances, without a new claim or cursor.
    declaration.unlink()
    for snapshot in (first_source, later_source, correction_source, replacement_source):
        snapshot.unlink()
    (capture.workspace / "cas").rename(root / "offline-cas")
    inputs = (
        (first_plan, first_source),
        (later_plan, later_source),
        (correction_plan, correction_source),
    )
    for (plan, snapshot), report in zip(inputs, reports, strict=True):
        require(
            capture.invoke("ordinary-receipt", "--plan", plan) == report,
            "receipt was rewritten",
        )
        require(poll(plan, snapshot, declare=False) == report, "poll replay changed its receipt")
    if append_inbox:
        for (plan, _), report, delivery in zip(
            inputs, reports, (first_delivery, later_delivery, correction_delivery), strict=True
        ):
            require(inbox.record(plan, report) == delivery, "inbox replay changed its receipt")
        require(inbox.pending(3) == [], "offline replay changed confirmed consumer progress")
    require(
        capture.pending(3, reader_pin, after=2, limit=2) == tail,
        "the correction ceased to be pending with its source offline",
    )
    require(capture.snapshot() == settled, "read or replay changed native capture state")


class AppendInbox:
    def __init__(self, capture):
        self.capture = capture
        self.destination = capture.root / "inbox.sqlite"
        self.binding = capture.invoke("append-inbox-init", "--destination", self.destination)
        self.reader = self.binding["reader"]
        require(self.binding["status"] == "initialized", "inbox was not initialized")
        capture.invoke("append-inbox-init", "--destination", self.destination, code=2)

    def pending(self, cut):
        result = self.capture.invoke(
            "pending", SOURCE, "--cut", str(cut),
            "--consumer", self.binding["consumer"],
            "--target", self.binding["target"],
            "--target-incarnation", self.binding["target_incarnation"],
            "--policy", self.binding["policy"],
            "--reader", f"{SCHEMA}={self.reader}",
        )
        return result["batches"]

    def record(self, plan, report, *, incarnation=None, code=0):
        [materialization] = report["materializations"]
        delivery = self.capture.invoke(
            "append-inbox-record", "--destination", self.destination, "--plan", plan,
            "--target-incarnation", incarnation or self.binding["target_incarnation"],
            "--commit", report["commit"], "--materialization", materialization, code=code,
        )
        if code == 0:
            confirmation = delivery["confirmation"]
            require(
                delivery["status"] == "accepted"
                and delivery["capture_commit"] == report["commit"]
                and delivery["materialization"] == materialization
                and confirmation["applied"] == [materialization]
                and confirmation["changed_rows"] == 1
                and delivery["receipt"]["completion"]["fence"]["epoch"] == 1,
                "receipt did not confirm a single append of the exact version",
            )
        return delivery

    def rows(self):
        with closing(sqlite3.connect(f"{self.destination.as_uri()}?mode=ro", uri=True)) as db:
            return {
                input_id: (intent, confirmation)
                for input_id, intent, confirmation in db.execute(
                    """SELECT materialization, intent, confirmation
                         FROM inbox_delivery JOIN inbox_terminal USING (operation)"""
                )
            }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--append-inbox", action="store_true", help="verify destination application")
    options = parser.parse_args()
    wheel = options.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-historical-capture-") as temp:
            root = Path(temp).resolve()
            flow, env = install_sqlite_venv(root, wheel)
            journey(root, flow, env, append_inbox=options.append_inbox)
    except (AssertionError, KeyError, OSError, subprocess.TimeoutExpired, ValueError) as error:
        print(f"FAIL installed historical capture (SQLite): {error}", file=sys.stderr)
        return 1
    case = "historical capture and inbox append" if options.append_inbox else "historical capture"
    print(f"PASS installed {case} (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
