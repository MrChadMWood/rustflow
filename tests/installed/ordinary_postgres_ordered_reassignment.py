"""Ordered reassignment of a placed task group on PostgreSQL (R32-WP08).

Drives only the public wheel CLI against a disposable PostgreSQL server. The
stock `orders-merge` task delivers an ordered capture scope bound at
`ordered-init` to the first accepted landing (its initial boundary). Each later
delivery names its exact accepted predecessor.

Revision 1 routes the merge group to pool `merge`. B1 is accepted there as the
initial delivery, and B3 is admitted there too. While B3 is in flight, a
complete placement revision regroups the merge task, routes the new group to
pool `relocated` and replaces the whole merge roster with a new worker.

The move keeps everything already decided. B3 completes on its original fence
and revision. Requests for B1 and B3 return their original receipts to the new
worker without another attempt or destination write. The scope keeps its
initial boundary: a later batch cannot restart the scope as initial, skip its
accepted predecessor or cite one that does not precede it, and the retired
worker is no longer accepted. B4 is then admitted once on the new pool under
revision 2, and its retained recipe pins B3's receipt as predecessor evidence.
Scope, recipes, attempts, acceptances, reservations and operation keys of the
earlier deliveries are compared in full before and after.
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

DATABASE = "ordered_reassignment"
COLUMNS_V2 = [*COLUMNS, ["currency", "nullable-string"]]
MERGE_CAPABILITY = "destination:orders-merge"
RUN = "local-postgres-stock-orders-merge-v1"


def journey(root, wheel, pg):
    pg.install(wheel)
    pg.sql("postgres", f"CREATE DATABASE {DATABASE}")
    workspace = root / "capture"
    destination = root / "merge.sqlite"
    env = pg.flow_env(DATABASE)

    def run(operation, *operands, code=0, error=None):
        output = pg.command(operation, [pg.flow, "capture", operation, workspace, *operands],
                            env=env, code=code, error=error)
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
        return plan, receipt["receipt"]

    # Capture first: stock polls are unplaced ordinary work.
    first, first_capture = poll(1, 2, columns=COLUMNS)
    poll(2, None)
    third, third_capture = poll(3, 2)
    fourth, fourth_capture = poll(4, 3)
    merge = run("ordered-init", "--plan", first, "--destination", destination, "--merge-orders")
    target = merge["target_incarnation"]

    def pins(plan, cut, prior=None):
        reader = "orders-v1" if plan == first else "orders-v2"
        return ("--plan", plan, "--cut", str(cut), "--target-incarnation", target,
                *(("--prior-plan", prior) if prior else ()), "--merge-orders", "--reader", reader)

    def deliver(delivery_pins, worker, *, code=0, error=None):
        placed = ("--worker-incarnation", worker) if worker else ()
        return run("ordered-deliver", *delivery_pins, *placed, "--destination", destination,
                   code=code, error=error)

    def terminals():
        with closing(sqlite3.connect(f"{destination.as_uri()}?mode=ro", uri=True)) as conn:
            return conn.execute("SELECT count(*) FROM inbox_terminal").fetchone()[0]

    def scope():
        return native("""
            SELECT string_agg(concat_ws(':', scope, source, policy, initial_revision, initial_commit),
                              ',' ORDER BY scope)
            FROM flow_native_v1.ordered_capture_scope
        """)

    def recipe(task):
        return native(f"""
            SELECT concat_ws('|', scope, recipe) FROM flow_native_v1.ordered_capture_recipe
            WHERE run = '{RUN}' AND task = '{task}'
        """)

    def attempts(task):
        return native(f"""
            SELECT coalesce(string_agg(concat_ws(':', id, worker, epoch, state, dispatch_gate,
                                                 placement_revision), ',' ORDER BY epoch), '')
            FROM flow_native_v1.attempt WHERE run = '{RUN}' AND task = '{task}'
        """)

    def decided(tasks):
        """Every retained admission fact of the given deliveries, in full."""
        listed = ", ".join(f"'{task}'" for task in tasks)
        return native(f"""
            SELECT (SELECT string_agg(concat_ws(':', id, task, worker, epoch, state, dispatch_gate,
                                                placement_revision), ',' ORDER BY id)
                    FROM flow_native_v1.attempt WHERE run = '{RUN}' AND task IN ({listed})),
                   (SELECT string_agg(a::text, ',' ORDER BY a::text)
                    FROM flow_native_v1.acceptance a WHERE run = '{RUN}' AND task IN ({listed})),
                   (SELECT string_agg(concat_ws(':', generation, task, epoch, released), ','
                                      ORDER BY generation)
                    FROM flow_native_v1.write_reservation WHERE run = '{RUN}' AND task IN ({listed})),
                   (SELECT string_agg(r.recipe, ',' ORDER BY r.task)
                    FROM flow_native_v1.ordered_capture_recipe r
                    WHERE run = '{RUN}' AND task IN ({listed})),
                   (SELECT string_agg(concat_ws(':', kind, key, task, epoch), ',' ORDER BY kind, key)
                    FROM flow_native_v1.protected_key WHERE run = '{RUN}' AND task IN ({listed})),
                   (SELECT string_agg(concat_ws(':', c.scope, c.materialization, c.commit_id), ','
                                      ORDER BY c.materialization)
                    FROM flow_native_v1.consumed_input c
                    JOIN flow_native_v1.acceptance a USING (commit_id)
                    WHERE a.run = '{RUN}' AND a.task IN ({listed}))
        """)

    def placement(name, body):
        path = private_file(root / f"{name}.json", canonical(body))
        activated = run("ordered-placement", "--plan", first, "--placement", path)
        require(activated["status"] == "activated", f"{name} was not activated")
        return activated

    initial_scope = scope()
    require(initial_scope.endswith(f":1:{first_capture['completion']['commit']}"),
            f"the scope was not bound to the first landing as its initial boundary: {initial_scope}")

    v1 = placement("placement-v1", {
        "groups": {"merging": {"tasks": ["orders-merge"]}},
        "group_routes": {"merging": {"pools": ["merge"]}},
        "profiles": {
            "merge-a": {"pools": ["merge"], "capabilities": [MERGE_CAPABILITY],
                        "allow": {"groups": ["merging"]}},
        },
    })
    merge_a = v1["workers"]["merge-a"]
    require(v1["placement_revision"] == 1, "the first placement revision was not 1")

    # B1 is the initial delivery of the scope; it has no prior plan.
    b1 = deliver(pins(first, 2), merge_a)
    require(b1["status"] == "accepted" and terminals() == 1
            and b1["receipt"]["completion"]["fence"]["worker_incarnation"] == merge_a,
            f"the initial delivery was not accepted on the first pool: {b1}")
    require(recipe("orders-1") != "" and attempts("orders-1").endswith(":1:complete:authorized:1"),
            f"the initial delivery did not record revision 1: {attempts('orders-1')}")

    # B3 (after B1; the empty B2 is sparse, not a required file) is admitted on
    # the first pool and stays in flight while the group moves.
    b3_pins = pins(third, 3, first)
    lock = sqlite3.connect(destination, isolation_level=None)
    in_flight = None
    try:
        lock.execute("BEGIN IMMEDIATE")
        in_flight = subprocess.Popen(
            [pg.flow, "capture", "ordered-deliver", workspace, *b3_pins,
             "--worker-incarnation", merge_a, "--destination", destination],
            env=env, cwd=pg.root, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            start_new_session=True)
        wait_for(lambda: native(f"""
            SELECT count(*) FROM flow_native_v1.attempt
            WHERE run = '{RUN}' AND task = 'orders-3' AND epoch = 1 AND dispatch_gate = 'authorized'
        """) == "1", "B3 was not admitted on the first pool")
        admitted = attempts("orders-3")

        # Revision 2 regroups the merge task, routes it to another pool and
        # replaces the whole merge roster while B3 is admitted.
        v2 = placement("placement-v2", {
            "expected_revision": 1,
            "groups": {"relocated-merging": {"tasks": ["orders-merge"]}},
            "group_routes": {"relocated-merging": {"pools": ["relocated"]}},
            "profiles": {
                "merge-b": {"pools": ["relocated"], "capabilities": [MERGE_CAPABILITY],
                            "allow": {"groups": ["relocated-merging"]}},
            },
        })
        merge_b = v2["workers"]["merge-b"]
        require(v2["placement_revision"] == 2 and merge_b != merge_a,
                "the second revision did not install a fresh merge worker")
        require(attempts("orders-3") == admitted, "moving the group changed the admitted attempt")
        lock.rollback()
        stdout, stderr = in_flight.communicate(timeout=30)
        require(in_flight.returncode == 0,
                f"the admitted delivery failed after the move: {stdout!r} {stderr!r}")
    finally:
        lock.close()
        if in_flight is not None and in_flight.poll() is None:
            os.killpg(in_flight.pid, signal.SIGKILL)
            in_flight.communicate(timeout=5)
    b3 = json.loads(stdout)
    require(b3["status"] == "accepted"
            and b3["receipt"]["completion"]["fence"]["worker_incarnation"] == merge_a
            and terminals() == 2,
            f"the admitted delivery was not accepted on its original fence: {b3}")
    require(attempts("orders-3").endswith(":1:complete:authorized:1"),
            f"B3 did not keep its original revision 1 attempt: {attempts('orders-3')}")
    print("B3 admitted on pool merge completed on its original fence after the group moved")

    settled = decided(("orders-1", "orders-3"))
    require(all(settled.split("|")), f"earlier deliveries lack a retained admission fact: {settled}")
    scope_after_move = scope()
    require(scope_after_move == initial_scope, "moving the group changed the ordered scope")

    # Accepted deliveries are never repeated: the new worker gets the
    # original receipts, which name the retired worker's fences.
    for delivery_pins, original in ((pins(first, 2), b1), (b3_pins, b3)):
        for worker in (merge_b, merge_a):
            replay = deliver(delivery_pins, worker)
            require(replay == original,
                    f"an accepted delivery was not returned unchanged to {worker}: {replay}")

    # The initial boundary and predecessor order survive the move. None of
    # these requests creates an attempt, reservation, key or effect. A native
    # order refusal is decided before any write, so the stock route reports
    # its precise code with the CONFLICT exit status (7) and no report; the
    # identical request with the true predecessor succeeds below.
    def refused(delivery_pins, code):
        result = subprocess.run(
            [pg.flow, "capture", "ordered-deliver", workspace, *delivery_pins,
             "--worker-incarnation", merge_b, "--destination", destination],
            env=env, cwd=pg.root, capture_output=True, text=True, timeout=60, check=False)
        require(result.returncode == 7 and not result.stdout
                and result.stderr.startswith(f"flow-local: {code}: ordered delivery refused before any write")
                and "not confirmed" not in result.stderr and "native store failed" not in result.stderr,
                f"an out-of-order request was not refused with {code}: {result}")

    # B4 cannot restart the scope as a new initial boundary,
    refused(pins(fourth, 4), "ORDERED_SCOPE_ALREADY_INITIAL")
    # skip its accepted predecessor B3,
    refused(pins(fourth, 4, first), "ORDERED_PREDECESSOR_MISSING")
    # or redeclare accepted B3 after a later batch.
    refused(pins(third, 3, fourth), "ORDERED_BATCH_OUT_OF_ORDER")
    require(native(f"SELECT count(*) FROM flow_native_v1.invocation "
                   f"WHERE run = '{RUN}' AND task = 'orders-4'") == "0",
            "a refused ordered request declared the successor")
    retired = deliver(pins(fourth, 4, third), merge_a)
    require(retired["status"] == "not_admitted"
            and retired["placement_denial"] == {"code": "worker_not_accepted"},
            f"the retired worker was still accepted for the moved group: {retired}")
    # The denied claim leaves the declared successor queued at epoch zero.
    require(native(f"SELECT concat_ws(':', epoch, state) FROM flow_native_v1.invocation "
                   f"WHERE run = '{RUN}' AND task = 'orders-4'") == "0:ready"
            and attempts("orders-4") == "" and decided(("orders-1", "orders-3")) == settled
            and scope() == initial_scope and terminals() == 2,
            "a refused request changed retained ordered admission")
    print("After the move: accepted receipts replayed; initial restart, skipped and reversed "
          "predecessors refused; retired worker not accepted")

    # B4 is admitted once on the new pool, pinned to B3's receipt.
    b4 = deliver(pins(fourth, 4, third), merge_b)
    require(b4["status"] == "accepted"
            and b4["receipt"]["completion"]["fence"]["worker_incarnation"] == merge_b
            and terminals() == 3,
            f"the next ordered delivery was not accepted on the new pool: {b4}")
    require(attempts("orders-4").endswith(":1:complete:authorized:2"),
            f"B4 was not admitted under revision 2: {attempts('orders-4')}")
    scope_pin, retained = recipe("orders-4").split("|", 1)
    edge = json.loads(retained)[1]["edge"]
    require(edge == [[3, third_capture["completion"]["commit"]], [4, fourth_capture["completion"]["commit"]]],
            f"B4 did not retain B3's accepted landing as its predecessor evidence: {edge}")
    bound = native("SELECT scope FROM flow_native_v1.ordered_capture_scope")
    require(recipe("orders-3").split("|", 1)[0] == scope_pin == bound,
            "B4 was not admitted in the original ordered scope")
    require(deliver(pins(fourth, 4, third), merge_b) == b4, "B4 was not replayed unchanged")
    require(decided(("orders-1", "orders-3")) == settled and scope() == initial_scope,
            "admitting the successor changed earlier ordered admission")
    print("B4 admitted once on pool relocated under revision 2, pinned to B3's accepted landing")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default="postgres:16.4")
    options = parser.parse_args()
    wheel = options.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-pg-ordered-move-") as temp:
            root = Path(temp).resolve()
            docker = shutil.which("docker")
            require(docker, "Docker with a cached PostgreSQL image is required")
            pg = Journey(root, docker)
            with pg.server(options.image):
                journey(root, wheel, pg)
    except (AssertionError, KeyError, OSError, ValueError, sqlite3.Error,
            subprocess.TimeoutExpired) as error:
        print(f"FAIL installed PostgreSQL ordered reassignment: {error}", file=sys.stderr)
        return 1
    print(f"PASS installed PostgreSQL ordered reassignment: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
