"""Placed protected ordered delivery on PostgreSQL: no-repeat recovery (R32-WP11).

Drives only the public wheel CLI. `flow capture ordered-placement` activates
complete placement revisions for the stock ordered destinations; a placed
`ordered-deliver --worker-incarnation` claims as an approved worker and its
protected reservation validates the current revision in the claim transaction,
exactly like ordinary placed work. Incompatible workers are refused with every
hard reason and consume no attempt, operation key or reservation.

After a placed merge is lost and held, a route/pool change, regrouping of the
merge task, a replacement merge worker and replacement of the audit worker
never repeat it: every request for the held operation returns the original
hold, its ordered successor is not admitted, and attempts and reservations are
unchanged. Independent eligible work (the audit consumer, under its own
resource) proceeds under the new revision. Native state is read only.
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
from contextlib import closing
from pathlib import Path

from incremental_capture import canonical, digest
from local_preview import ROOT, require
from ordinary_capture_declaration import COLUMNS, ROW, STREAM, private_file
from ordinary_postgres_ordered_inbox import wait_for
from postgres_preview import Journey

DATABASE = "placed_orders_merge"
COLUMNS_V2 = [*COLUMNS, ["currency", "nullable-string"]]
MERGE_CAPABILITY = "destination:orders-merge"
INBOX_CAPABILITY = "destination:orders-inbox"


def journey(root, wheel, pg):
    pg.install(wheel)
    pg.sql("postgres", f"CREATE DATABASE {DATABASE}")
    workspace = root / "capture"
    destination = root / "merge.sqlite"
    unplaced_merge = root / "unplaced-merge.sqlite"
    other = root / "audit.sqlite"
    env = pg.flow_env(DATABASE)

    def args(operation, *operands):
        return [pg.flow, "capture", operation, workspace, *operands]

    def run(operation, *operands, code=0, error=None):
        output = pg.command(operation, args(operation, *operands), env=env, code=code, error=error)
        require(code == 0 or not output, "refused operation produced a receipt")
        return json.loads(output) if code == 0 else None

    def native(statement):
        return pg.sql(DATABASE, statement).strip()

    initialized = run("init", "--postgres")
    deployment = {name: initialized[name] for name in ("namespace", "incarnation")}

    def poll(sequence, quantity, *, columns=COLUMNS_V2):
        coverage = "empty" if quantity is None else "batch"
        changes = [] if quantity is None else [{**ROW, "seq": sequence, "quantity": quantity}]
        if changes and columns == COLUMNS_V2:
            changes[0]["currency"] = None
        snapshot = canonical({
            "stream": STREAM, "sealed_through": sequence, "columns": columns, "changes": changes,
        })
        path = private_file(root / f"source-{sequence}.json", snapshot)
        plan = private_file(root / f"plan-{sequence}.json", canonical({
            "version": 1, "deployment": deployment, "expected_revision": sequence - 1,
            "after": sequence - 1, "through": sequence, "snapshot_sha256": digest(snapshot),
            "schema": digest(canonical(["fixture-order-columns-v1", columns])), "coverage": coverage,
        }))
        receipt = run("ordinary-poll", "--postgres", "--plan", plan, "--snapshot", path)
        path.unlink()
        require(receipt["status"] == "accepted", "stock capture did not accept")
        return plan, receipt

    # Capture first: stock polls are unplaced ordinary work, which an active
    # PostgreSQL placement policy refuses (see the runbook).
    first, first_capture = poll(1, 2, columns=COLUMNS)
    poll(2, None)
    same, same_capture = poll(3, 2)
    changed, _ = poll(4, 3)
    merge = run("ordered-init", "--plan", first, "--destination", destination, "--merge-orders")
    unplaced = run("ordered-init", "--plan", first, "--destination", unplaced_merge, "--merge-orders")
    audit = run("ordered-init", "--plan", first, "--destination", other, "--normalize-orders")

    def pins(plan, cut, prior=None, *, target=merge):
        mode = "--normalize-orders" if target == audit else "--merge-orders"
        reader = "orders-v1" if plan == first else "orders-v2"
        return ("--plan", plan, "--cut", str(cut), "--target-incarnation", target["target_incarnation"],
                *(("--prior-plan", prior) if prior else ()), mode, "--reader", reader)

    def deliver(delivery_pins, worker, path=destination, code=0):
        placed = ("--worker-incarnation", worker) if worker else ()
        return run("ordered-deliver", *delivery_pins, *placed, "--destination", path, code=code)

    def terminals(path=destination):
        with closing(sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True)) as conn:
            return conn.execute("SELECT count(*) FROM inbox_terminal").fetchone()[0]

    def attempts(task):
        return native(f"""
            SELECT coalesce(string_agg(concat_ws(':', run, epoch, state, dispatch_gate, placement_revision),
                                       ',' ORDER BY run, epoch), '')
            FROM flow_native_v1.attempt WHERE task = '{task}'
        """)

    def merge_state():
        """The original merge's attempts and reservations, compared in full."""
        return native("""
            SELECT (SELECT string_agg(concat_ws(':', id, task, epoch, state, dispatch_gate,
                                                placement_revision), ',' ORDER BY id)
                    FROM flow_native_v1.attempt WHERE run = 'local-postgres-stock-orders-merge-v1'),
                   (SELECT string_agg(concat_ws(':', generation, task, epoch, released), ','
                                      ORDER BY generation) FROM flow_native_v1.write_reservation
                    WHERE run = 'local-postgres-stock-orders-merge-v1'),
                   (SELECT count(*) FROM flow_native_v1.protected_key
                    WHERE run = 'local-postgres-stock-orders-merge-v1')
        """)

    def facts():
        return native("""
            SELECT (SELECT string_agg(concat_ws(':', id, run, task, epoch, state, dispatch_gate,
                                                placement_revision), ',' ORDER BY id)
                    FROM flow_native_v1.attempt),
                   (SELECT string_agg(concat_ws(':', generation, task, epoch, released), ','
                                      ORDER BY generation) FROM flow_native_v1.write_reservation),
                   (SELECT count(*) FROM flow_native_v1.protected_key),
                   (SELECT count(*) FROM flow_native_v1.consumed_input)
        """)

    def placement(name, body):
        path = private_file(root / f"{name}.json", canonical(body))
        activated = run("ordered-placement", "--plan", first, "--placement", path)
        require(activated["status"] == "activated", f"{name} was not activated")
        return activated

    merging = {"tasks": ["orders-merge"]}
    auditing = {"tasks": ["orders-inbox"]}
    v1 = placement("placement-v1", {
        "groups": {"merging": merging, "auditing": auditing},
        "group_routes": {"merging": {"pools": ["merge"]}, "auditing": {"pools": ["audit"]}},
        "profiles": {
            "merge-a": {"pools": ["merge"], "capabilities": [MERGE_CAPABILITY],
                        "allow": {"groups": ["merging"]}},
            "merge-plain": {"pools": ["merge"], "allow": {"groups": ["merging"]}},
            "audit-a": {"pools": ["audit"], "capabilities": [INBOX_CAPABILITY],
                        "allow": {"groups": ["auditing"]}},
        },
    })
    workers = v1["workers"]
    require(v1["placement_revision"] == 1 and set(workers) == {"merge-a", "merge-plain", "audit-a"},
            "first placement revision did not register each profile")
    # A stale compare-and-set refuses and changes nothing.
    stale = private_file(root / "placement-stale.json", canonical({
        "profiles": {"merge-a": {"worker_incarnation": workers["merge-a"]}},
    }))
    run("ordered-placement", "--plan", first, "--placement", stale, code=2)
    first_pins = pins(first, 2)

    # Hard placement on the protected merge: each incompatible worker is
    # refused with every reason; no attempt, operation key or reservation.
    before = facts()
    for _ in range(2):
        plain = deliver(first_pins, workers["merge-plain"])
        require(plain["status"] == "not_admitted" and plain["placement_denial"] == {
            "code": "incompatible",
            "reasons": [{"code": "missing_capability", "capability": MERGE_CAPABILITY}],
        }, f"a merge worker without the destination capability was not refused: {plain}")
        crossed = deliver(first_pins, workers["audit-a"])
        require(crossed["placement_denial"] == {
            "code": "incompatible",
            "reasons": [{"code": "outside_allow_list"}, {"code": "pool_mismatch"},
                        {"code": "missing_capability", "capability": MERGE_CAPABILITY}],
        }, f"the audit worker was not refused for the merge route: {crossed}")
    # A delivery that is not placed claims as a fresh worker no revision approves.
    unbound = deliver(pins(first, 2, target=unplaced), None, unplaced_merge)
    require(unbound["status"] == "not_admitted"
            and unbound["placement_denial"] == {"code": "worker_not_accepted"},
            f"unplaced protected delivery was admitted under an active placement policy: {unbound}")
    # An unregistered worker identity cannot claim: a definite refusal of the
    # claim transaction, reported as such rather than as an unconfirmed one.
    refusal = subprocess.run(
        [pg.flow, "capture", "ordered-deliver", workspace, *first_pins,
         "--worker-incarnation", "0" * 32, "--destination", destination],
        env=env, cwd=pg.root, capture_output=True, text=True, timeout=60, check=False)
    require(refusal.returncode == 2 and not refusal.stdout
            and "worker registration or deployment is stale or absent" in refusal.stderr,
            f"an unregistered worker was not refused definitely: {refusal}")
    require(facts() == before and attempts("orders-1") == "" and terminals() == 0
            and terminals(unplaced_merge) == 0,
            "a refused placed claim consumed an attempt, key, reservation or destination effect")
    print("Incompatible merge workers refused with every hard reason; no attempt or reservation")

    accepted = deliver(first_pins, workers["merge-a"])
    require(accepted["status"] == "accepted" and terminals() == 1
            and accepted["receipt"]["completion"]["fence"]["worker_incarnation"] == workers["merge-a"],
            "the compatible merge worker did not deliver B1 once")
    audit_first = deliver(pins(first, 2, target=audit), workers["audit-a"], other)
    require(audit_first["status"] == "accepted", "the compatible audit worker did not deliver B1")
    first_attempts = attempts("orders-1").split(",")
    require(len(first_attempts) == 2 and all(row.endswith(":1") for row in first_attempts),
            f"placed attempts did not record placement revision 1: {first_attempts}")

    # Lose the authorized original B3 merge before its destination write.
    same_pins = pins(same, 3, first)
    changed_pins = pins(changed, 4, same)
    command = args("ordered-deliver", *same_pins, "--worker-incarnation", workers["merge-a"],
                   "--destination", destination)
    lock = sqlite3.connect(destination, isolation_level=None)
    delivery = None
    try:
        lock.execute("BEGIN IMMEDIATE")
        delivery = subprocess.Popen(command, env=env, cwd=pg.root, stdout=subprocess.PIPE,
                                    stderr=subprocess.PIPE, start_new_session=True)
        wait_for(lambda: native("""
            SELECT count(*) FROM flow_native_v1.attempt
            WHERE task = 'orders-3' AND epoch = 1 AND dispatch_gate = 'authorized'
        """) == "1", "the original placed merge was not authorized")
        os.killpg(delivery.pid, signal.SIGKILL)
        stdout, _ = delivery.communicate(timeout=5)
        require(not stdout, "the lost delivery returned a receipt")
    finally:
        lock.close()
        if delivery is not None and delivery.poll() is None:
            os.killpg(delivery.pid, signal.SIGKILL)
            delivery.communicate(timeout=5)
    require(terminals() == 1, "the lost delivery wrote to the destination")
    held = None

    def recover():
        nonlocal held
        held = run("ordered-recover", *same_pins)
        return held["status"] == "held"

    wait_for(recover, "the lost placed merge was not held", seconds=30)
    original = held["fence"]
    require(original["worker_incarnation"] == workers["merge-a"] and original["epoch"] == 1,
            "the hold did not retain the original placed fence")
    held_facts = facts()
    held_merge = merge_state()
    held_attempt = attempts("orders-3")
    require(held_attempt.endswith(":1:held:authorized:1"),
            f"the held attempt did not record revision 1: {held_attempt}")
    print(f"Placed original {original['attempt']} held at generation {held['hold_generation']}")

    # Revision 2: regroup the merge task, move its route to a recovery pool,
    # add a replacement merge worker and replace the audit worker. The
    # original merge worker stays approved but is outside the new route.
    v2 = placement("placement-v2", {
        "expected_revision": v1["placement_revision"],
        "groups": {"recovery-merging": merging, "auditing": auditing},
        "group_routes": {"recovery-merging": {"pools": ["recovery"]}, "auditing": {"pools": ["audit"]}},
        "profiles": {
            "merge-a": {"worker_incarnation": workers["merge-a"], "pools": ["merge"],
                        "capabilities": [MERGE_CAPABILITY], "allow": {"groups": ["recovery-merging"]}},
            "merge-b": {"pools": ["recovery"], "capabilities": [MERGE_CAPABILITY],
                        "allow": {"groups": ["recovery-merging"]}},
            "audit-b": {"pools": ["audit"], "capabilities": [INBOX_CAPABILITY],
                        "allow": {"groups": ["auditing"]}},
        },
    })
    require(v2["placement_revision"] == 2 and v2["workers"]["merge-a"] == workers["merge-a"]
            and v2["workers"]["merge-b"] not in workers.values(),
            "the second revision did not retain the original and add a replacement")
    replacement = v2["workers"]["merge-b"]

    # No worker, route, pool or group change repeats the held original.
    for worker in (replacement, workers["merge-a"], workers["merge-plain"], None):
        require(deliver(same_pins, worker) == held,
                f"a request for the held original from {worker} did not return the hold")
    require(run("ordered-recover", *same_pins) == held and run("ordered-status", *same_pins) == held,
            "recovery or status changed the original hold")
    successor = deliver(changed_pins, replacement)
    require(successor["status"] == "not_admitted" and "placement_denial" not in successor,
            "the ordered successor passed the held merge on an eligible replacement")
    moved = deliver(changed_pins, workers["merge-a"])
    require(moved["placement_denial"] == {"code": "incompatible", "reasons": [{"code": "pool_mismatch"}]},
            f"the original worker was not refused by the new route: {moved}")
    require(facts() == held_facts, "a policy change or refused request changed native admission state")
    require(attempts("orders-3") == held_attempt and attempts("orders-4") == "" and terminals() == 1,
            "a policy change created an attempt for the held original or its successor")
    print("Revision 2 (regrouped, rerouted, replacement worker): held original returned, successor refused")

    # Independent eligible work proceeds under revision 2 on its own resource.
    audit_pins = pins(same, 3, first, target=audit)
    retired = deliver(audit_pins, workers["audit-a"], other)
    require(retired["placement_denial"] == {"code": "worker_not_accepted"},
            f"a worker absent from the current revision was not refused: {retired}")
    audit_result = deliver(audit_pins, v2["workers"]["audit-b"], other)
    require(audit_result["status"] == "accepted"
            and audit_result["capture_receipt"] == same_capture["receipt"]
            and audit_result["receipt"]["completion"]["fence"]["worker_incarnation"]
            == v2["workers"]["audit-b"],
            "the held merge blocked independent eligible audit work")
    audit_attempt = native("""
        SELECT placement_revision FROM flow_native_v1.attempt
        WHERE task = 'orders-3' AND run = 'local-postgres-stock-orders-inbox-v1'
    """)
    require(audit_attempt == "2", f"independent work did not record revision 2: {audit_attempt}")

    # Everything about the held original is unchanged, and still refused.
    for worker in (replacement, workers["merge-a"]):
        require(deliver(same_pins, worker) == held, "the held original was repeated after other work")
    require(merge_state() == held_merge,
            "the held merge attempts, reservation or operation keys changed after the policy changes")
    [held_reservation] = [row for row in held_merge.split("|")[1].split(",") if ":orders-3:" in row]
    require(held_reservation.endswith(":1:f"), f"the held reservation was released: {held_reservation}")
    require(terminals() == 1, "the merge destination changed")
    print(f"Independent audit admitted under revision 2 while {original['attempt']} stayed held")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default="postgres:16.4")
    options = parser.parse_args()
    wheel = options.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-pg-placed-merge-") as temp:
            root = Path(temp).resolve()
            docker = shutil.which("docker")
            require(docker, "Docker with a cached PostgreSQL image is required")
            pg = Journey(root, docker)
            with pg.server(options.image):
                journey(root, wheel, pg)
    except (AssertionError, KeyError, OSError, ValueError, sqlite3.Error, subprocess.TimeoutExpired) as error:
        print(f"FAIL installed placed PostgreSQL orders merge: {error}", file=sys.stderr)
        return 1
    print(f"PASS installed placed PostgreSQL orders merge no-repeat recovery: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
