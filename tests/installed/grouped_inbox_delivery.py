"""Explicitly grouped source-order delivery through the stock SQLite append inbox.

Covers the installed SQLite part of R32-P33/W25 (regroup a previously
admitted batch) and R32-P34/W26 (strict predecessors within a group). Every
delivery is the public `flow capture append-inbox-record` command. Strict
per-landing delivery stays the default; `append-inbox-init --grouped` declares
an `AtomicGroupInSourceOrder` target incarnation up front, rooted at the
source's first accepted landing, and `append-inbox-record --grouped` names the
group members in source order. Native state is read through a separate
read-only SQLite connection.
"""

import argparse
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from historical_capture_window import COLUMNS, DECLARATION, SCHEMA, SOURCE
from incremental_capture import Capture, canonical, digest
from local_preview import ROOT, command, require
from ordinary_capture_declaration import private_file
from ordinary_retry import install_sqlite_venv

STRICT_RUN = "sealed-json-append-inbox-v1"
GROUP_RUN = "sealed-json-append-inbox-group-v1"


def landing(report):
    [materialization] = report["materializations"]
    return report["commit"], materialization


class Target:
    def __init__(self, capture, name, origin=None):
        self.capture = capture
        self.destination = capture.root / f"{name}.sqlite"
        if origin is None:
            self.binding = capture.invoke("append-inbox-init", "--destination", self.destination)
            require("acceptance" not in self.binding, f"{name}: strict init changed its report")
        else:
            plan, report = origin
            commit, materialization = landing(report)
            self.binding = capture.invoke(
                "append-inbox-init", "--destination", self.destination, "--grouped",
                "--plan", plan, "--commit", commit, "--materialization", materialization,
            )
            require(self.binding["acceptance"] == "atomic-group-in-source-order"
                    and self.binding["origin"]["commit"] == commit,
                    f"{name}: grouped target did not declare its contract")
        require(self.binding["status"] == "initialized", f"{name}: inbox was not initialized")
        self.incarnation = self.binding["target_incarnation"]

    def operands(self, members, grouped):
        operands = ["--destination", self.destination, "--target-incarnation", self.incarnation]
        if grouped:
            operands.append("--grouped")
        for plan, report in members:
            commit, materialization = landing(report)
            operands += ["--plan", plan, "--commit", commit, "--materialization", materialization]
        return operands

    def strict(self, member, *, code=0):
        delivery = self.capture.invoke("append-inbox-record", *self.operands([member], False), code=code)
        if code == 0:
            require(delivery["status"] == "accepted"
                    and delivery["confirmation"]["applied"] == member[1]["materializations"],
                    "strict delivery did not confirm its single landing")
        return delivery

    def group(self, *members, code=0):
        return self.capture.invoke("append-inbox-record", *self.operands(members, True), code=code)

    def refused(self, code, *members):
        """A definite refusal decided before any write: CONFLICT exit 7, no report."""
        kind = "inbox" if code.startswith("INBOX_") else "ordered"
        command(f"refused group {code}",
                [self.capture.flow, "capture", "append-inbox-record", self.capture.workspace,
                 *self.operands(members, True)],
                self.capture.root, self.capture.env, code=7,
                error=f"flow-local: {code}: {kind} delivery refused before any write")

    def rows(self):
        with closing(sqlite3.connect(f"{self.destination.as_uri()}?mode=ro", uri=True)) as db:
            return sorted(db.execute(
                """SELECT d.operation, d.materialization FROM inbox_delivery d
                     JOIN inbox_terminal USING (operation)"""
            ))


def workspace(root, flow, env, name):
    capture = Capture(root, flow, env, name, SOURCE)
    initialized = capture.invoke("init")
    deployment = {key: initialized[key] for key in ("namespace", "incarnation")}
    declaration = private_file(root / f"{name}-capture_rows.py", DECLARATION)
    native_db = capture.workspace / "native.sqlite"
    state = {"cursor": None, "revision": 0}

    def native(statement):
        with closing(sqlite3.connect(f"{native_db.as_uri()}?mode=ro", uri=True)) as db:
            return db.execute(statement).fetchall()

    def poll(label, day, available):
        revision, cursor = state["revision"], state["cursor"]
        batch = canonical([{"available": available, "business_day": day, "sku": "A-17"}])
        snapshot = private_file(root / f"{name}-{label}.rows.json", batch)
        following = digest(f"{name} grouped inbox feed position {revision + 1}".encode())
        plan = private_file(root / f"{name}-{label}.plan.json", canonical({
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
                f"{label}: capture did not accept one landing")
        state["cursor"], state["revision"] = following, revision + 1
        return plan, report

    return capture, native, poll


def strict_predecessors_within_a_group(root, flow, env):
    capture, native, poll = workspace(root, flow, env, "groups")
    b1, b2, b3, b4, b5 = (poll(f"b{day}", f"2026-11-0{day}", day * 3) for day in range(1, 6))

    def attempts():
        return native(f"""SELECT a.revision, a.epoch, a.state, a.dispatch_gate
                            FROM attempt a WHERE a.run = '{GROUP_RUN}' ORDER BY a.revision, a.epoch""")

    def epoch_zero():
        return native(f"SELECT count(*) FROM invocation WHERE run = '{GROUP_RUN}' AND epoch = 0")[0][0]

    # Contracts are declared before any consumption; a grouped target is rooted
    # at the source's first accepted landing, never at a later one.
    grouped = Target(capture, "grouped", origin=b1)
    regrouped = Target(capture, "regrouped", origin=b1)
    capture.invoke("append-inbox-init", "--destination", root / "late-origin.sqlite", "--grouped",
                   "--plan", b2[0], "--commit", landing(b2[1])[0],
                   "--materialization", landing(b2[1])[1], code=2)
    strict = Target(capture, "strict")

    # Strict per-landing delivery is the default: two landings are not one
    # strict delivery, and the grouped contract is never inferred.
    capture.invoke("append-inbox-record", *strict.operands([b1, b2], False), code=2)
    capture.invoke("append-inbox-record", *grouped.operands([b1, b2], False), code=2)
    require(strict.rows() == [] and grouped.rows() == [] and attempts() == [],
            "a strict request delivered two landings or used the group contract")

    # Unexecuted members are not successful predecessors.
    waiting = grouped.group(b3, b4)
    require(waiting["status"] == "not_admitted" and grouped.rows() == [] and attempts() == []
            and epoch_zero() == 1, f"a later group passed its unexecuted predecessor: {waiting}")
    overlap = grouped.group(b2, b3)
    require(overlap["status"] == "not_admitted" and grouped.rows() == [] and attempts() == [],
            "an overlapping group passed its unexecuted predecessor")
    grouped.refused("ORDERED_SELECTION_MISMATCH", b1, b3)
    grouped.group(b2, b1, code=2)
    require(grouped.rows() == [] and attempts() == [] and epoch_zero() == 2,
            "a skipping or reordered group was declared or applied")
    print("P34/W26 strict default, unexecuted predecessor group, skip and reorder refused")

    first = grouped.group(b1, b2)
    members = [landing(b1[1])[1], landing(b2[1])[1]]
    require(first["status"] == "accepted" and first["confirmation"]["applied"] == members
            and first["receipt"]["completion"]["fence"]["epoch"] == 1,
            f"the first group was not applied atomically in source order: {first}")
    [(operation, _), _] = rows = grouped.rows()
    require([row[1] for row in rows] == sorted(members) and {row[0] for row in rows} == {operation},
            "the group was not one destination operation over both members")
    later = grouped.group(b3, b4)
    require(later["status"] == "accepted"
            and later["confirmation"]["applied"] == [landing(b3[1])[1], landing(b4[1])[1]],
            "the declared later group did not proceed after its exact predecessor group")
    settled = (attempts(), grouped.rows())
    require(len(settled[0]) == 2 and all(row[1:] == (1, "accepted", "authorized") for row in settled[0]),
            f"expected one accepted attempt per group: {settled[0]}")
    require(grouped.group(b1, b2) == first and grouped.group(b3, b4) == later,
            "a requested-again group changed its original receipt")
    print("P34/W26 grouped delivery: one atomic operation per group, external predecessor only")

    # Regrouping admitted members manufactures no permission (P33/W25): an
    # overlapping group on the same target, the same members under a fresh
    # grouped target incarnation, and B1 alone on a strict target.
    grouped.refused("INBOX_MEMBER_ALREADY_CONSUMED", b2, b3)
    regroup = regrouped.group(b1, b2)
    require(regroup["status"] == "not_admitted" and regrouped.rows() == [],
            "a fresh target incarnation regrouped admitted members")
    strict.strict(b1, code=2)
    require(strict.rows() == [] and (attempts(), grouped.rows()) == settled,
            "an admitted member was applied again through another route")
    independent = strict.strict(b5)
    require(independent["materialization"] == landing(b5[1])[1],
            "independent B5 did not proceed on the strict target")
    print("P33/W25 admitted group members refused regrouped, through a fresh target and alone;"
          " independent B5 admitted")


def regroup_after_strict_admission(root, flow, env):
    capture, native, poll = workspace(root, flow, env, "regroup")
    b1, b2, b3 = (poll(f"b{day}", f"2026-12-0{day}", day) for day in range(1, 4))
    grouped = Target(capture, "after-strict", origin=b1)
    production = Target(capture, "production")
    first = production.strict(b1)
    for label in ("same process", "fresh process"):
        blocked = grouped.group(b1, b2)
        require(blocked["status"] == "not_admitted" and grouped.rows() == [],
                f"{label}: B1 regrouped with B2 after its strict admission")
    # The group containing B1 was never executed, so it is not a predecessor.
    require(grouped.group(b3)["status"] == "not_admitted" and grouped.rows() == [],
            "a later group passed a refused regroup")
    require(production.strict(b1) == first
            and native(f"SELECT count(*) FROM attempt WHERE run = '{GROUP_RUN}'") == [(0,)]
            and native(f"SELECT count(*) FROM attempt WHERE run = '{STRICT_RUN}'") == [(1,)],
            "regroup attempts dispatched or changed the original strict receipt")
    print("P33/W25 strictly admitted B1 regrouped with B2 refused; original receipt unchanged")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    options = parser.parse_args()
    wheel = options.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-grouped-inbox-") as temp:
            root = Path(temp).resolve()
            flow, env = install_sqlite_venv(root, wheel)
            strict_predecessors_within_a_group(root, flow, env)
            regroup_after_strict_admission(root, flow, env)
    except (AssertionError, KeyError, OSError, sqlite3.Error, subprocess.SubprocessError,
            ValueError) as error:
        print(f"FAIL installed grouped inbox delivery (SQLite): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed grouped inbox delivery (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
