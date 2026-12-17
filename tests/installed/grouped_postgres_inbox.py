"""Explicitly grouped source-order delivery through the PostgreSQL ordered stock inbox.

Covers the installed PostgreSQL part of R32-P34/W26 (strict predecessors
within a group) and R32-P33/W25 (regroup a previously admitted batch) with the
public `flow capture ordered-*` commands. Strict per-landing delivery stays the
default; `ordered-init --grouped` declares an `AtomicGroupInSourceOrder` target
incarnation up front, and `ordered-deliver --grouped --plan FIRST --group-plan
NEXT...` names one contiguous group in source order. A group checks only its
external predecessor; a held group is not a successful predecessor until exact
original-group reconciliation. Under an active placement revision a group is
one placed `orders-inbox` invocation (`--worker-incarnation`).
"""

import argparse
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from contextlib import closing
from pathlib import Path

from incremental_capture import canonical, digest
from local_preview import ROOT, require
from ordinary_capture_declaration import COLUMNS, ROW, STREAM, private_file
from postgres_preview import Journey

DATABASE = "grouped_owner_orders"


def wait_for(probe, message, *, seconds=5):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if probe():
            return
        time.sleep(0.04)
    require(False, message)


def journey(root, wheel, pg):
    pg.install(wheel)
    pg.sql("postgres", f"CREATE DATABASE {DATABASE}")
    workspace = root / "capture"
    env = pg.flow_env(DATABASE)
    destinations = root / "destinations"
    destinations.mkdir(mode=0o700)

    def args(operation, *operands):
        return [pg.flow, "capture", operation, workspace, *operands]

    def run(operation, *operands, code=0, error=None):
        if error is not None:
            error = f"flow-local: {error}: ordered delivery refused before any write"
        output = pg.command(operation, args(operation, *operands), env=env, code=code, error=error)
        require(code == 0 or not output, "refused operation reported accepted output")
        return json.loads(output) if code == 0 else None

    def native(statement):
        return pg.sql(DATABASE, statement).strip()

    initialized = run("init", "--postgres")
    deployment = {name: initialized[name] for name in ("namespace", "incarnation")}

    def poll(revision):
        seq = revision + 1
        raw = canonical({"stream": STREAM, "sealed_through": seq, "columns": COLUMNS,
                         "changes": [{**ROW, "seq": seq}]})
        snapshot = private_file(root / f"source-{seq}.json", raw)
        plan = private_file(root / f"plan-{seq}.json", canonical({
            "version": 1, "deployment": deployment, "expected_revision": revision,
            "after": revision, "through": seq, "snapshot_sha256": digest(raw),
            "schema": digest(canonical(["fixture-order-columns-v1", COLUMNS])), "coverage": "batch",
        }))
        receipt = run("ordinary-poll", "--postgres", "--plan", plan, "--snapshot", snapshot)
        require(receipt["status"] == "accepted" and len(receipt["materializations"]) == 1,
                "owner capture was not accepted")
        snapshot.unlink()
        return plan, receipt

    b = [None, *(poll(revision) for revision in range(7))]
    plans = [None, *(item[0] for item in b[1:])]

    class Target:
        def __init__(self, name, grouped):
            self.destination = destinations / f"{name}.sqlite"
            self.grouped = grouped
            bound = run("ordered-init", "--plan", plans[1], "--destination", self.destination,
                        *(("--grouped",) if grouped else ()))
            require(bound["acceptance"] == ("atomic-group-in-source-order" if grouped else "strict-per-batch")
                    and bound["capture_receipt"] == b[1][1]["receipt"],
                    f"{name}: target did not declare its contract at the origin")
            self.incarnation = bound["target_incarnation"]

        def pins(self, members, *, prior=None, grouped=None):
            grouped = self.grouped if grouped is None else grouped
            first, *rest = members
            return ("--plan", plans[first], *(x for m in rest for x in ("--group-plan", plans[m])),
                    "--cut", str(members[-1]), "--target-incarnation", self.incarnation,
                    *(("--prior-plan", plans[prior]) if prior else ()),
                    *(("--grouped",) if grouped else ()))

        def deliver(self, members, *, prior=None, grouped=None, worker=None, code=0, error=None):
            placed = ("--worker-incarnation", worker) if worker else ()
            return run("ordered-deliver", *self.pins(members, prior=prior, grouped=grouped), *placed,
                       "--destination", self.destination, code=code, error=error)

        def rows(self):
            with closing(sqlite3.connect(f"{self.destination.as_uri()}?mode=ro", uri=True)) as inbox:
                return inbox.execute("""
                    SELECT d.operation, d.materialization FROM inbox_delivery d
                    JOIN inbox_terminal t USING (operation) ORDER BY d.materialization
                """).fetchall()

    def mat(index):
        [materialization] = b[index][1]["materializations"]
        return materialization

    # Contracts are declared before any consumption and never switch.
    grouped = Target("grouped", True)
    strict = Target("strict", False)
    regrouped = Target("regrouped", True)
    run("ordered-init", "--plan", plans[1], "--destination", destinations / "audit.sqlite",
        "--grouped", "--normalize-orders", code=2)

    def invocations(pattern):
        return int(native(f"SELECT count(*) FROM flow_native_v1.invocation WHERE task LIKE '{pattern}'"))

    # P34/W26: strict per-landing delivery is the default. A two-landing load
    # is not one strict delivery, a strict scope refuses the group contract
    # and a grouped scope refuses a strict delivery.
    run("ordered-deliver", *strict.pins([1, 2], grouped=False), "--destination", strict.destination, code=2)
    # Contract mismatches are definite native refusals decided before any write.
    strict.deliver([1, 2], grouped=True, code=7, error="ORDERED_CONTRACT_MISMATCH")
    grouped.deliver([1], grouped=False, code=7, error="ORDERED_CONTRACT_MISMATCH")
    require(invocations("group-%") == 0 and invocations("orders-%") == 0
            and strict.rows() == [] and grouped.rows() == [],
            "a refused contract mismatch declared or applied a delivery")

    def epoch(task):
        return native(f"SELECT epoch FROM flow_native_v1.invocation WHERE task = '{task}'"
                      f" AND revision = '{digest(grouped.incarnation.encode())}'")

    # Unexecuted members are not successful predecessors.
    waiting = grouped.deliver([3, 4], prior=2)
    require(waiting["status"] == "not_admitted" and grouped.rows() == [] and epoch("group-3-4") == "0",
            f"a later group passed its unexecuted predecessor group: {waiting}")
    grouped.deliver([1, 3], code=7, error="ORDERED_GROUP_NOT_CONTIGUOUS")
    require(invocations("group-1-3") == 0, "a skipping group was declared")
    first = grouped.deliver([1, 2])
    rows = grouped.rows()
    require(first["status"] == "accepted" and first["receipt"]["completion"]["fence"]["epoch"] == 1
            and [row[1] for row in rows] == sorted([mat(1), mat(2)]) and len({row[0] for row in rows}) == 1,
            f"the first group was not one atomic destination operation: {first}")
    later = grouped.deliver([3, 4], prior=2)
    require(later["status"] == "accepted" and len(grouped.rows()) == 4,
            "the declared later group did not proceed after its exact predecessor group")
    require(grouped.deliver([1, 2]) == first
            and run("ordered-status", *grouped.pins([3, 4], prior=2)) == later,
            "a requested-again group changed its original receipt")
    print("P34/W26 grouped delivery: strict default, unexecuted predecessor group waits,"
          " one atomic operation per group")

    # P33/W25: admitted members are not repeatable through a fresh grouped
    # target incarnation or alone on a strict target.
    for label, delivery in (("regrouped", regrouped.deliver([1, 2])), ("strict B1", strict.deliver([1]))):
        require(delivery["status"] == "not_admitted", f"{label}: admitted B1 was repeated: {delivery}")
    require(regrouped.rows() == [] and strict.rows() == []
            and native("SELECT count(*) FROM flow_native_v1.consumed_input") == "4",
            "a regrouped admitted member was applied again")
    print("P33/W25 admitted B1 refused regrouped under a fresh target incarnation and alone")

    # Hold the group {B5, B6} after its destination commit: block only the
    # PostgreSQL acceptance insert and kill the delivering process.
    psql = [*pg.docker, "exec", pg.name, "psql", "-h", "/run/rustflow", "-U", "postgres",
            "-d", DATABASE, "-XAt", "-v", "ON_ERROR_STOP=1", "-c"]
    lock = subprocess.Popen(
        [*psql, "BEGIN; LOCK TABLE flow_native_v1.acceptance IN SHARE MODE; SELECT pg_sleep(15)"],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
    )
    held_pins = grouped.pins([5, 6], prior=4)
    delivery = None
    try:
        wait_for(lambda: native("""
            SELECT EXISTS (SELECT 1 FROM pg_locks WHERE relation = 'flow_native_v1.acceptance'::regclass
                           AND mode = 'ShareLock' AND granted)""") == "t",
                 "acceptance blockade was not installed")
        delivery = subprocess.Popen(
            args("ordered-deliver", *held_pins, "--destination", grouped.destination), env=env, cwd=root,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True,
        )
        wait_for(lambda: len(grouped.rows()) == 6, "the group did not commit its destination effect")
        attempt = native("""SELECT id FROM flow_native_v1.attempt WHERE task = 'group-5-6'
                            AND epoch = 1 AND dispatch_gate = 'authorized'""")
        require(attempt and delivery.poll() is None, "lost the original authorized group attempt")
        os.killpg(delivery.pid, signal.SIGKILL)
        stdout, _ = delivery.communicate(timeout=5)
        require(not stdout, "interrupted group delivery returned a native acceptance")
    finally:
        if delivery is not None and delivery.poll() is None:
            os.killpg(delivery.pid, signal.SIGKILL)
            delivery.communicate(timeout=5)
        native("""SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE pid <> pg_backend_pid()
                  AND query LIKE 'BEGIN; LOCK TABLE flow_native_v1.acceptance IN SHARE MODE;%'""")
        lock.communicate(timeout=5)
    effects = grouped.rows()
    recovered = None

    def recover():
        nonlocal recovered
        recovered = run("ordered-recover", *held_pins)
        return recovered["status"] == "held"

    wait_for(recover, "expired group dispatch did not retain its original hold", seconds=20)
    require(recovered["fence"]["attempt"] == attempt and recovered["fence"]["epoch"] == 1,
            "the hold replaced the original group fence")
    for label in ("held", "held after a fresh status read"):
        successor = grouped.deliver([7], prior=6)
        require(successor["status"] == "not_admitted" and grouped.rows() == effects
                and epoch("group-7-7") == "0"
                and native("SELECT count(*) FROM flow_native_v1.consumed_input") == "4",
                f"{label}: the held group's destination effect authorized its successor")
        require(run("ordered-status", *held_pins) == recovered, f"{label}: the hold changed")
    require(grouped.deliver([5, 6], prior=4) == recovered and grouped.rows() == effects,
            "repeat delivery of a held group reapplied it")
    print("P34/W26 held group after destination commit: successor waits, no member consumed")

    selector = ("--attempt", attempt, "--hold-generation", str(recovered["hold_generation"]))
    reconciled = run("ordered-reconcile", *held_pins, *selector, "--destination", grouped.destination)
    require(reconciled["status"] == "accepted" and reconciled["receipt"]["completion"]["fence"] == recovered["fence"]
            and grouped.rows() == effects
            and native("SELECT count(*) FROM flow_native_v1.consumed_input") == "6",
            "reconciliation did not accept the exact original group once")
    resumed = grouped.deliver([7], prior=6)
    require(resumed["status"] == "accepted" and len(grouped.rows()) == 7,
            "exact original-group reconciliation did not release the successor")
    require(native("SELECT count(*) FROM flow_native_v1.attempt WHERE task = 'group-5-6'") == "1"
            and regrouped.deliver([1, 2])["status"] == "not_admitted"
            and strict.deliver([1])["status"] == "not_admitted",
            "reconciliation authorized another attempt or a regrouped repeat")
    print("P34/W26 exact original-group reconciliation releases the successor; no repeat")

    # A group coexists with placement: under an active placement revision the
    # whole group is one placed invocation of the fixed `orders-inbox` task.
    # Its claim validates the revision once; a denial admits no member.
    # Capture first: stock polls are unplaced work an active policy refuses.
    b.extend(poll(revision) for revision in (7, 8))
    plans.extend(item[0] for item in b[8:])
    policy = private_file(root / "placement-v1.json", canonical({
        "groups": {"merging": {"tasks": ["orders-merge"]}, "auditing": {"tasks": ["orders-inbox"]}},
        "group_routes": {"merging": {"pools": ["merge"]}, "auditing": {"pools": ["audit"]}},
        "profiles": {
            "merge-a": {"pools": ["merge"], "capabilities": ["destination:orders-merge"],
                        "allow": {"groups": ["merging"]}},
            "inbox-a": {"pools": ["audit"], "capabilities": ["destination:orders-inbox"],
                        "allow": {"groups": ["auditing"]}},
            "inbox-plain": {"pools": ["audit"], "allow": {"groups": ["auditing"]}},
        },
    }))
    activated = run("ordered-placement", "--plan", plans[1], "--placement", policy)
    require(activated["status"] == "activated" and activated["placement_revision"] == 1,
            "placement revision 1 was not activated")
    workers = activated["workers"]

    def facts():
        return native("""
            SELECT (SELECT count(*) FROM flow_native_v1.attempt),
                   (SELECT count(*) FROM flow_native_v1.write_reservation),
                   (SELECT count(*) FROM flow_native_v1.protected_key),
                   (SELECT count(*) FROM flow_native_v1.consumed_input)
        """)

    before = facts()
    plain = grouped.deliver([8, 9], prior=7, worker=workers["inbox-plain"])
    require(plain["status"] == "not_admitted" and plain["placement_denial"] == {
        "code": "incompatible",
        "reasons": [{"code": "missing_capability", "capability": "destination:orders-inbox"}],
    }, f"a group was admitted on a worker without the destination capability: {plain}")
    crossed = grouped.deliver([8, 9], prior=7, worker=workers["merge-a"])
    require(crossed["status"] == "not_admitted" and crossed["placement_denial"]["code"] == "incompatible",
            f"a group was admitted on the merge worker: {crossed}")
    # The placement binding is part of the retained group declaration: the
    # same group cannot be redeclared unplaced.
    grouped.deliver([8, 9], prior=7, code=7, error="ORDERED_DECLARATION_CONFLICT")
    require(facts() == before and len(grouped.rows()) == 7,
            "a refused or redeclared group consumed an attempt, key, reservation, member or effect")
    placed = grouped.deliver([8, 9], prior=7, worker=workers["inbox-a"])
    require(placed["status"] == "accepted" and len(grouped.rows()) == 9
            and placed["receipt"]["completion"]["fence"]["worker_incarnation"] == workers["inbox-a"]
            and native("SELECT string_agg(concat_ws(':', epoch, placement_revision), ',') "
                       "FROM flow_native_v1.attempt WHERE task = 'group-8-9'") == "1:1"
            and native("SELECT count(*) FROM flow_native_v1.consumed_input") == "9",
            f"the approved worker did not deliver the placed group once: {placed}")
    require(grouped.deliver([8, 9], prior=7, worker=workers["inbox-a"])["status"] == "accepted"
            and len(grouped.rows()) == 9
            and native("SELECT count(*) FROM flow_native_v1.attempt WHERE task = 'group-8-9'") == "1",
            "a placed group was repeated")
    print("Placed group: incompatible workers and an unplaced redeclaration refused with no effect; approved worker"
          " delivered the whole group once at placement revision 1")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default="postgres:16.4")
    options = parser.parse_args()
    wheel = options.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-pg-grouped-inbox-") as temp:
            root = Path(temp).resolve()
            docker = shutil.which("docker")
            require(docker, "Docker with a cached PostgreSQL image is required")
            pg = Journey(root, docker)
            with pg.server(options.image):
                journey(root, wheel, pg)
    except (AssertionError, KeyError, OSError, ValueError, sqlite3.Error, subprocess.TimeoutExpired) as error:
        print(f"FAIL installed grouped PostgreSQL inbox: {error}", file=sys.stderr)
        return 1
    print(f"PASS installed grouped PostgreSQL inbox: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
