"""Prove a distinct stock capture is confirmed without a business data change."""

import argparse
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

from incremental_capture import canonical, digest
from local_preview import ROOT, require, wait_past, wait_until
from ordinary_capture_declaration import COLUMNS, ROW, STREAM, private_file
from ordinary_postgres_ordered_inbox import copy_inbox
from postgres_preview import Journey

DATABASE = "orders_merge"
COLUMNS_V2 = [*COLUMNS, ["currency", "nullable-string"]]


def journey(root, wheel, pg, *, late_trigger=False, publish=None, scheduled=False,
            sensor=False, sensor_paged=False, restart_held=False, paused_held=False, once_cases=False,
            sensor_race=False):
    pg.install(wheel)
    pg.sql("postgres", f"CREATE DATABASE {DATABASE}")
    workspace = root / "capture"
    destination = root / "merge.sqlite"
    second_merge = root / "second-merge.sqlite"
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

    def attempts():
        return native("""
            SELECT task, epoch, state, dispatch_gate FROM flow_native_v1.attempt ORDER BY task, epoch
        """)
    deployment = {name: initialized[name] for name in ("namespace", "incarnation")}

    def progress():
        return native("""
            SELECT (SELECT count(*) FROM flow_native_v1.source_capture),
                   (SELECT count(*) FROM flow_native_v1.attempt),
                   (SELECT count(*) FROM flow_native_v1.consumed_input)
        """)

    def poll(sequence, quantity, *, columns=COLUMNS_V2, manual=False):
        coverage = "empty" if quantity is None else "batch"
        changes = [] if quantity is None else [{**ROW, "seq": sequence, "quantity": quantity}]
        if changes and columns == COLUMNS_V2:
            changes[0]["currency"] = None
        snapshot = canonical({
            "stream": STREAM, "sealed_through": sequence, "columns": columns, "changes": changes,
        })
        path = private_file(root / f"source-{sequence}.json", snapshot)
        body = {
            "version": 1, "deployment": deployment, "expected_revision": sequence - 1,
            "after": sequence - 1, "through": sequence, "snapshot_sha256": digest(snapshot),
            "schema": digest(canonical(["fixture-order-columns-v1", columns])), "coverage": coverage,
        }
        use_schedule = scheduled and not manual
        if use_schedule:
            body["scheduled_day"] = 20_000 + sequence
        plan = private_file(root / f"plan-{sequence}.json", canonical(body))
        if use_schedule:
            before = progress()
            registration = run("scheduled-register", "--plan", plan)
            wake_args = ("--plan", plan, "--observed-utc", str(body["scheduled_day"] * 86_400))
            wake = run("scheduled-wake", *wake_args)
            replay = run("scheduled-wake", *wake_args)
            require(wake["status"] == "evaluated" and wake["requests"] == 1
                    and replay == {**wake, "status": "evaluation-replay"},
                    "wake replay changed the original evaluation")
            require(progress() == before, "wake advanced source or consumer progress")
            handoff = ("--evaluation", wake["evaluation"], "--snapshot", path)
            crossed = private_file(root / f"crossed-{sequence}.json",
                                   canonical({**body, "snapshot_sha256": digest(b"wrong")}))
            run("scheduled-poll", "--plan", crossed, *handoff, code=2)
            require(progress() == before, "crossed plan advanced source or consumer progress")
            receipt = run("scheduled-poll", "--plan", plan, *handoff)
            path.unlink()
            require(run("scheduled-wake", *wake_args) == replay
                    and run("scheduled-poll", "--plan", plan, *handoff) == receipt,
                    "accepted wake or handoff replay required the source")
            run("scheduled-poll", "--plan", crossed, *handoff, code=2)
            require(progress() == f"{sequence}|{sequence}|0",
                    "accepted capture or replay did not advance only its source position")
            fence = receipt["receipt"]["completion"]["fence"]
            require(fence["epoch"] == 1 and fence["invocation"]["run"].startswith("trigger-run-v1:")
                    and native(f"""
                        SELECT count(*) FROM flow_native_v1.daily_schedule_admission a
                        JOIN flow_native_v1.trigger_logical_run r USING (trigger_key, request_key)
                        JOIN flow_native_v1.attempt t ON t.run = r.run_id
                        WHERE a.trigger_key = '{registration['trigger']}' AND a.ordinal = 1
                    """) == "1", "the handoff did not use one canonical trigger root")
        else:
            receipt = run("task-poll", "--postgres", "--plan", plan, "--snapshot", path)
            path.unlink()
        require(receipt["status"] == "accepted", "stock capture did not accept")
        return plan, receipt

    first, first_capture = poll(1, 2, columns=COLUMNS)
    empty, empty_capture = poll(2, None)
    same, same_capture = poll(3, 2)
    changed, changed_capture = poll(4, 3)
    late = poll(5, 3)[0] if late_trigger else None
    if sensor_paged:
        earlier, earlier_capture = poll(5, 4, manual=True)
        for revision in range(6, 39):
            poll(revision, None, manual=True)
        later, later_capture = poll(39, 5, manual=True)
    require(not empty_capture["materializations"]
            and first_capture["materializations"] != same_capture["materializations"]
            and first_capture["schema"] != same_capture["schema"],
            "the no-op did not start with a distinct nonempty capture")
    source_history = native("""
        SELECT revision, next_cursor, commit_id, batch_digest
        FROM flow_native_v1.source_capture ORDER BY revision
    """)
    merge = run("ordered-init", "--plan", first, "--destination", destination, "--merge-orders")
    run("ordered-init", "--plan", first, "--destination", destination, "--merge-orders", code=2)
    second = run("ordered-init", "--plan", first, "--destination", second_merge, "--merge-orders")
    audit = run("ordered-init", "--plan", first, "--destination", other, "--normalize-orders")
    if once_cases:
        rebound_path = root / "rebound-merge.sqlite"
        rebound = run("ordered-init", "--plan", first, "--destination", rebound_path, "--merge-orders")

    def pins(plan, cut, prior=None, *, target=merge):
        mode = "--normalize-orders" if target == audit else "--merge-orders"
        reader = "orders-v1" if plan == first else "orders-v2"
        return ("--plan", plan, "--cut", str(cut), "--target-incarnation", target["target_incarnation"],
                *(("--prior-plan", prior) if prior else ()), mode, "--reader", reader)

    def merge_snapshot():
        with closing(sqlite3.connect(f"{destination.as_uri()}?mode=ro", uri=True)) as conn:
            rows = conn.execute("SELECT id, body FROM orders").fetchall()
            terminal = conn.execute("SELECT operation, confirmation FROM inbox_terminal").fetchall()
        return rows, {operation: json.loads(confirmation) for operation, confirmation in terminal}

    def deliver(delivery_pins, path=destination):
        return run("ordered-deliver", *delivery_pins, "--destination", path)

    def wake(cut, revision, reader, *, target=merge, code=0):
        result = run("ordered-sensor-wake", "--plan", first, "--cut", str(cut),
                     "--target-incarnation", target["target_incarnation"],
                     "--expected-revision", str(revision), "--reader", reader, code=code)
        return result["wake"] if result else None

    def issued(wake_result, capture, *, revision):
        request = wake_result["request"]
        require(request["producer_commit"] == capture["commit"]
                and request["capture_revision"] == revision
                and [request["materialization"]] == capture["materializations"],
                "sensor handed off a different landing")
        return ("--sensor-evaluation", wake_result["evaluation"])

    first_pins = pins(first, 1 if sensor else 2)
    same_pins = pins(same, 3, first)
    changed_pins = pins(changed, 4, same)
    run("ordered-deliver", *first_pins, "--destination", other, code=2)
    run("ordered-deliver", *pins(first, 2, target=audit), "--destination", destination, code=2)
    require(native("SELECT count(*) FROM flow_native_v1.attempt WHERE task = 'orders-1'") == "0",
            "a crossed audit/merge destination reserved an attempt")
    if sensor:
        wake(2, 0, "orders-v2", code=2)
        wake(2, 0, "orders-v1", target=audit, code=2)
        wake(40 if sensor_paged else 5, 0, "orders-v1", code=2)
        if sensor_race:
            def wake_command(cut, revision):
                return args("ordered-sensor-wake", "--plan", first, "--cut", str(cut),
                            "--target-incarnation", merge["target_incarnation"],
                            "--expected-revision", str(revision), "--reader", "orders-v1")

            race_wakes(pg, env, wake_command, native)
            return
        with ThreadPoolExecutor(max_workers=2) as pool:
            competing = list(pool.map(lambda _: wake(2, 0, "orders-v1"), range(2)))
        fresh, replay = sorted(competing, key=lambda result: result["replayed"])
        require(not fresh["replayed"] and replay == {**fresh, "replayed": True},
                "competing wakes did not retain one original decision")
        first_handoff = issued(fresh, first_capture, revision=1)
        require(not merge_snapshot()[1]
                and native("SELECT count(*) FROM flow_native_v1.consumed_input") == "0",
                "acknowledged handoff performed destination work")
        wake(1, 0, "orders-v1", code=2)
        wake(2, 0, "orders-v2", code=2)
        run("ordered-deliver", *pins(first, 1, target=second), *first_handoff,
            "--destination", second_merge, code=2)
        run("ordered-deliver", *pins(first, 2), *first_handoff, "--destination", destination, code=2)
        first_pins += first_handoff
    first_result = deliver(first_pins)
    require(first_result["status"] == "accepted"
            and first_result["capture_receipt"] == first_capture["receipt"],
            "initial merge did not retain the exact producer receipt")
    before, first_terminal = merge_snapshot()
    require(len(before) == len(first_terminal) == 1
            and next(iter(first_terminal.values()))["changed_rows"] == 1,
            "initial merge did not write one business row")
    require(deliver(pins(first, 2, target=audit), other)["status"] == "accepted",
            "independent audit consumer could not confirm the same input")
    if once_cases:
        # R32-P31: requesting the completed operation again replays its receipt.
        completed = (attempts(), merge_snapshot())
        require(deliver(first_pins) == first_result and (attempts(), merge_snapshot()) == completed,
                "a completed delivery requested again dispatched or applied a second time")
        print("Completed B1 requested again: original receipt, no new attempt or destination effect")
        # A freshly bound target incarnation is a new operation for the same
        # logical consumer; it cannot reuse completed B1's application key.
        refused = deliver(pins(first, 2, target=rebound), rebound_path)
        with closing(sqlite3.connect(f"{rebound_path.as_uri()}?mode=ro", uri=True)) as conn:
            rebound_effects = conn.execute("SELECT count(*) FROM inbox_terminal").fetchone()
        require(refused["status"] == "not_admitted" and "receipt" not in refused
                and rebound_effects == (0,) and (attempts(), merge_snapshot()) == completed,
                "a fresh target incarnation repeated completed B1")
        print("Completed B1 through a fresh target incarnation: not admitted, no attempt or effect")

    if sensor:
        require(wake(2, 0, "orders-v1") == replay and deliver(first_pins) == first_result,
                "wake or delivery replay substituted the original accepted operation")
        empty_wake = wake(2, 1, "orders-v1")
        require(empty_wake["request"] is None and not empty_wake["awaiting_confirmation"],
                "explicit empty issued its own request after the earlier landing settled")
        same_wake = wake(3, 2, "orders-v2")
        same_pins += issued(same_wake, same_capture, revision=3)

    delivery_command = args("ordered-deliver", *same_pins, "--destination", destination)
    if paused_held:
        new_attempt, paused_hold = pause_delivery(
            pg, env, delivery_command, destination,
            recover=lambda: run("ordered-recover", *same_pins),
            status=lambda: run("ordered-status", *same_pins),
            redeliver=lambda: deliver(same_pins),
            successor=lambda: deliver(changed_pins),
            terminals=lambda: len(merge_snapshot()[1]),
        )
    else:
        new_attempt = interrupt_confirmation(pg, env, delivery_command, lambda: len(merge_snapshot()[1]) == 2)
    after, terminal = merge_snapshot()
    [noop] = [receipt for operation, receipt in terminal.items() if operation not in first_terminal]
    require(after == before and noop["changed_rows"] == 0
            and noop["applied"] == same_capture["materializations"],
            "the distinct capture did not commit a destination-confirmed business no-op")
    with closing(sqlite3.connect(f"{destination.as_uri()}?mode=ro", uri=True)) as conn:
        [ddl] = conn.execute("SELECT sql FROM sqlite_schema WHERE type = 'table' AND name = 'orders'").fetchone()
        [retained] = conn.execute("""
            SELECT before_body, after_body, target_schema, target_version, changed_rows
            FROM inbox_order_merge WHERE changed_rows = 0
        """).fetchall()
        body = before[0][1]
        require(retained == (body, body, digest(ddl.encode()), digest(body), 0),
                "no-op evidence did not retain the observed target schema and unchanged business version")
    require(native("SELECT count(*) FROM flow_native_v1.consumed_input") == "2",
            "interrupted no-op advanced PostgreSQL progress")

    def recover():
        nonlocal held
        held = run("ordered-recover", *same_pins)
        return held["status"] == "held"

    held = None
    wait_past(recover, "the interrupted no-op's original hold", 15)
    require(held["fence"]["attempt"] == new_attempt, "the original dispatch fence changed")
    if paused_held:
        require(held == paused_hold, "the late original return changed the expired attempt's hold")
    if sensor:
        require(wake(3, 2, "orders-v2") == {**same_wake, "replayed": True}
                and deliver(same_pins) == held, "replayed wake changed the original held operation")
        blocked = wake(4, 3, "orders-v2")
        require(blocked["request"] is None and blocked["awaiting_confirmation"],
                "the sensor skipped an earlier held merge")
        run("ordered-deliver", *changed_pins, "--sensor-evaluation", same_wake["evaluation"],
            "--destination", destination, code=2)
        require(native("""
            SELECT count(*) FROM flow_native_v1.trigger_request_intent
            WHERE starts_with(trigger_key, 'ordered-merge-sensor-v1:') AND NOT pending
        """) == "2", "the held input or its successor gained another request")
    else:
        require(deliver(changed_pins)["status"] == "not_admitted",
                "a destination receipt alone released the ordered successor")
    alias_pins = pins(first, 2, target=second)
    run("ordered-deliver", *alias_pins, "--destination", destination, code=2)
    require(run("ordered-status", *alias_pins)["status"] == "unissued",
            "a second target declared delivery into the held target's physical database")
    audit_pins = pins(same, 3, first, target=audit)
    audit_result = deliver(audit_pins, other)
    require(audit_result["status"] == "accepted" and audit_result["capture_receipt"] == same_capture["receipt"],
            "the merged target hold blocked an independent consumer")
    require(merge_snapshot() == (after, terminal), "another attempt modified the no-op effect")
    if once_cases:
        # R32-P29/P30: the expired original stays held; neither a fresh request
        # for it nor the successor on the held target is dispatched.
        held_attempts = attempts()
        require(deliver(same_pins) == held and run("ordered-recover", *same_pins) == held
                and deliver(changed_pins)["status"] == "not_admitted"
                and attempts() == held_attempts and merge_snapshot() == (after, terminal),
                "a request against the held scope dispatched or changed the original hold")
        print("Held B3 after lease loss: repeat returns the hold; successor not admitted; no new attempt")

    offline_cas = (workspace / "cas").rename(root / "offline-cas")
    if publish:
        publish(deployment, (merge, same_capture, held), (audit, same_capture, audit_result),
                empty_capture, None, (destination, other))
    selector = ("--attempt", new_attempt, "--hold-generation", str(held["hold_generation"]))
    if restart_held:
        def original_reservation():
            return native(f"""
                SELECT a.id, a.state,
                       a.deadline_ms <= floor(extract(epoch FROM clock_timestamp()) * 1000),
                       r.generation, r.released
                FROM flow_native_v1.attempt a
                JOIN flow_native_v1.write_reservation r USING (run, revision, task, epoch)
                WHERE a.id = '{new_attempt}' AND a.epoch = 1 AND a.dispatch_gate = 'authorized'
            """)

        def consumptions():
            return set(native("SELECT scope, materialization, commit_id FROM flow_native_v1.consumed_input")
                       .splitlines())

        def reservations():
            return native("""
                SELECT generation, run, revision, task, epoch, released
                FROM flow_native_v1.write_reservation ORDER BY generation
            """)

        held_progress = progress()
        held_consumptions = consumptions()
        held_reservations = reservations()
        held_reservation = f"{new_attempt}|held|t|{held['hold_generation']}|f"
        observed_reservation = original_reservation()
        require(observed_reservation == held_reservation,
                f"expired reservation changed: expected {held_reservation!r}, got {observed_reservation!r}")
        successor_status = run("ordered-status", *changed_pins)
        pg.crash_and_reopen()
        require(run("ordered-status", *same_pins) == held
                and progress() == held_progress and merge_snapshot() == (after, terminal)
                and original_reservation() == held_reservation,
                "reopening PostgreSQL changed the original hold or destination receipt")
        if once_cases:
            require(deliver(same_pins) == held and run("ordered-recover", *same_pins) == held
                    and attempts() == held_attempts and merge_snapshot() == (after, terminal),
                    "a request after restart dispatched against the held scope")
            print("After PostgreSQL SIGKILL restart: hold retained; repeat returns the hold, no new attempt")
        run("ordered-reconcile", *same_pins, "--attempt", new_attempt,
            "--hold-generation", str(int(held["hold_generation"]) + 1), "--destination", destination, code=2)
        require(run("ordered-status", *same_pins) == held
                and progress() == held_progress and merge_snapshot() == (after, terminal),
                "a different hold generation changed the original operation")
        # Move the real terminal receipt out of reach, not a copy or a substituted destination.
        saved_destination = destination.rename(root / "held-merge.sqlite")
        require(not os.path.lexists(destination), "merge destination was not made unavailable")
        # The public capture command maps missing private inbox metadata to its generic pin diagnostic.
        unavailable = "invalid local capture workspace or pins; capture init requires a fresh directory"
        run("ordered-reconcile", *same_pins, *selector, "--destination", destination, code=2, error=unavailable)
        require(not os.path.lexists(destination), "unavailable lookup created the merge destination")
        require(run("ordered-status", *same_pins) == held
                and progress() == held_progress
                and consumptions() == held_consumptions and reservations() == held_reservations,
                "unavailable lookup changed the original hold, reservations, attempts or consumption")
        require(run("ordered-status", *changed_pins) == successor_status
                and run("ordered-status", *audit_pins) == audit_result,
                "unavailable lookup changed the ordered successor or independent consumer")
        print(f"Unavailable destination: exit 2 ({unavailable}); no receipt, target, or native progress")
        saved_destination.rename(destination)
    damaged = copy_inbox(destination, root / "damaged-count.sqlite",
                         "UPDATE inbox_order_merge SET changed_rows = 1 WHERE changed_rows = 0")
    run("ordered-reconcile", *same_pins, *selector, "--destination", damaged, code=2)
    require(run("ordered-status", *same_pins) == held, "incorrect zero-row readback settled the hold")
    reconciled = run("ordered-reconcile", *same_pins, *selector, "--destination", destination)
    require(reconciled["status"] == "accepted"
            and reconciled["receipt"]["completion"]["fence"] == held["fence"]
            and reconciled["capture_receipt"] == same_capture["receipt"]
            and merge_snapshot() == (after, terminal),
            "reconciliation did not settle the original no-op without repeat")
    commit = reconciled["receipt"]["completion"]["commit"]
    expected_commit = digest(
        f"rustflow/protected-consumption-commit/v1\0{deployment['namespace']}"
        f"\0{deployment['incarnation']}\0{new_attempt}".encode()
    )
    require(commit == expected_commit, "reconciliation replaced the original commit")
    records = native(f"""
        SELECT a.captured, a.bundled, a.reconciled, a.consumption
        FROM flow_native_v1.acceptance a WHERE commit_id = '{commit}'
    """).split("|", 3)
    require(records[:3] == ["f", "f", "t"] and json.loads(records[3]) == noop,
            "native no-op fabricated coverage or changed the destination confirmation")
    require(native("SELECT count(*) FROM flow_native_v1.consumed_input") == "4",
            "reconciliation did not advance just the exact held input")
    if restart_held:
        first_commit = first_result["receipt"]["completion"]["commit"]
        [merge_scope] = [row.split("|")[0] for row in held_consumptions if row.endswith(f"|{first_commit}")]
        [materialization] = noop["applied"]
        require(progress().split("|")[:2] == held_progress.split("|")[:2]
                and consumptions() == held_consumptions | {f"{merge_scope}|{materialization}|{commit}"}
                and run("ordered-status", *audit_pins) == audit_result,
                "restoring the original target changed attempts or settled anything beyond the held input")
        require(native(f"""
            SELECT hold_generation FROM flow_native_v1.consumption_reconciliation WHERE commit_id = '{commit}'
        """) == str(held["hold_generation"]), "the original receipt did not settle its original hold generation")
        require(original_reservation() == f"{new_attempt}|complete|t|{held['hold_generation']}|t",
                "exact reconciliation did not settle the original attempt and release its reservation")
        print("Restored destination: settled only the original fence, receipt, and consumed input; audit unchanged")

    offline_cas.rename(workspace / "cas")
    if sensor:
        changed_pins += issued(wake(4, 4, "orders-v2"), changed_capture, revision=4)
    successor = deliver(changed_pins)
    require(successor["status"] == "accepted" and successor["capture_receipt"] == changed_capture["receipt"],
            "the original confirmation did not release the successor")
    successor_rows, successor_terminal = merge_snapshot()
    require(successor_rows != before and len(successor_terminal) == 3
            and all(successor_terminal[operation] == receipt for operation, receipt in terminal.items()),
            "the changed successor did not update business state exactly once")
    require(run("ordered-reconcile", *same_pins, *selector, "--destination", destination) == reconciled
            and merge_snapshot() == (successor_rows, successor_terminal),
            "original no-op replay depended on the changed current row")
    if once_cases:
        # R32-P31/W19: every settled operation stays unrepeatable after the
        # distinct successor operation was admitted.
        settled = (attempts(), merge_snapshot())
        require(deliver(first_pins) == first_result and deliver(same_pins) == reconciled
                and deliver(changed_pins) == successor and (attempts(), merge_snapshot()) == settled,
                "a settled operation requested again dispatched or applied a second time")
        print("Settled B1/B3/B4 requested again: original receipts, no new attempt or effect")
    if sensor_paged:
        old_wake = wake(39, 5, "orders-v2")
        old_pins = (*pins(earlier, 5, changed), *issued(old_wake, earlier_capture, revision=5))
        outstanding = wake(39, 6, "orders-v2")
        require(outstanding["awaiting_confirmation"] and outstanding["request"] is None
                and outstanding["continuation"] is None,
                "a wider cut skipped its oldest unresolved landing")
        require(run("ordered-status", *old_pins)["status"] == "unconfirmed"
                and deliver(old_pins)["capture_receipt"] == earlier_capture["receipt"],
                "the oldest retained handoff did not confirm through the existing merge")
        page = wake(39, 7, "orders-v2")
        require(page["continuation"] == 36 and not page["awaiting_confirmation"]
                and page["request"] is None,
                "a bounded empty page was reported as exhausted or issued a request")
        wake(38, 8, "orders-v2", code=2)
        wake(39, 7, "orders-v1", code=2)
        wake(39, 8, "orders-v2", target=second, code=2)
        require(wake(39, 7, "orders-v2") == {**page, "replayed": True},
                "restart or crossed inputs substituted the original continuation")
        resumed = wake(39, 8, "orders-v2")
        require(resumed["request"]["prior_commit"] == earlier_capture["commit"]
                and resumed["continuation"] is None,
                "the later request lost its exact last nonempty predecessor")
        later_pins = (*pins(later, 39, earlier), *issued(resumed, later_capture, revision=39))
        delivered = deliver(later_pins)
        require(delivered["status"] == "accepted"
                and delivered["capture_receipt"] == later_capture["receipt"],
                "the continued wake did not release the exact later landing")
        require(deliver(later_pins) == delivered, "continuation replay created a new merge outcome")
    if late is not None:
        # This insert used to run after the business effect had been observed.
        with closing(sqlite3.connect(destination)) as conn:
            conn.executescript("""
                CREATE TABLE unrelated (value INTEGER);
                CREATE TRIGGER late_receipt_effect AFTER INSERT ON inbox_delivery BEGIN
                    UPDATE orders SET body = CAST('unobserved' AS BLOB) WHERE id = 1;
                    INSERT INTO unrelated VALUES (1);
                END;
            """)
        consumed = native("SELECT count(*) FROM flow_native_v1.consumed_input")
        refusal = deliver(pins(late, 5, changed))
        require(native("""
            SELECT count(*) FROM flow_native_v1.attempt
            WHERE task = 'orders-5' AND epoch = 1 AND dispatch_gate = 'authorized'
        """) == "1", "the trigger control did not reach the authorized destination write")
        require(merge_snapshot() == (successor_rows, successor_terminal)
                and native("SELECT count(*) FROM flow_native_v1.consumed_input") == consumed,
                f"the late trigger mutated the target or advanced consumption (status: {refusal['status']})")
        require(refusal["status"] == "unconfirmed" and "receipt" not in refusal,
                "the late trigger produced a receipt")
        with closing(sqlite3.connect(f"{destination.as_uri()}?mode=ro", uri=True)) as conn:
            require(conn.execute("SELECT count(*) FROM unrelated").fetchone() == (0,),
                    "the late trigger wrote to the unrelated table")
    require(native("""
        SELECT revision, next_cursor, commit_id, batch_digest
        FROM flow_native_v1.source_capture ORDER BY revision
    """) == source_history, "delivery changed the original source checkpoint or history")
    (workspace / "cas").rename(offline_cas)
    destination.rename(root / "offline-merge.sqlite")
    pg.sql("postgres", f"ALTER DATABASE {DATABASE} SET default_transaction_read_only = on")
    require(run("ordered-status", *same_pins) == reconciled
            and run("ordered-reconcile", *same_pins, *selector, "--destination", destination) == reconciled
            and run("task-receipt", "--postgres", "--plan", same) == same_capture,
            "exact replay did not recover the original no-op with all operands offline")
    if publish:
        publish(deployment, (merge, same_capture, reconciled), (audit, same_capture, audit_result),
                empty_capture, (merge, changed_capture, successor), (other,))


HOLDER = "rf-sensor-race-holder"
# Hold the deployment row that every native write transaction shares, without
# changing it, until two other sessions wait behind it (at most 30 s).
HOLD_DEPLOYMENT = """\
BEGIN;
SELECT pg_backend_pid() FROM flow_native_v1.deployment WHERE singleton FOR UPDATE;
DO $$
DECLARE waiting int;
BEGIN
  -- No wall-clock deadline: a wake that never contends ends its command,
  -- and the test then stops this holder (see gated()).
  LOOP
    PERFORM pg_stat_clear_snapshot();
    SELECT count(*) INTO waiting FROM pg_stat_activity
      WHERE datname = current_database() AND pid <> pg_backend_pid()
        AND cardinality(pg_blocking_pids(pid)) > 0;
    EXIT WHEN waiting >= 2;
    PERFORM pg_sleep(0.005);
  END LOOP;
END $$;
SELECT json_agg(json_build_object('pid', pid, 'blocked_by', pg_blocking_pids(pid), 'query', query))
  FROM pg_stat_activity
  WHERE datname = current_database() AND pid <> pg_backend_pid()
    AND cardinality(pg_blocking_pids(pid)) > 0;
COMMIT;
"""


def gated(pg, env, commands):
    """Run two public commands that both wait on one held row, then release them together."""
    holder = subprocess.Popen(
        [*pg.docker, "exec", "-i", "--env", f"PGAPPNAME={HOLDER}", pg.name, "psql", "-h", "/run/rustflow",
         "-U", "postgres", "-d", DATABASE, "-XAtq", "-v", "ON_ERROR_STOP=1"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=pg.env,
    )
    try:
        holder.stdin.write(HOLD_DEPLOYMENT)
        holder.stdin.close()
        wait_until(lambda: pg.sql(DATABASE, "SELECT count(*) FROM pg_stat_activity "
                                  f"WHERE application_name = '{HOLDER}' AND query LIKE 'DO $$%'").strip()
                   == "1", "the lock holder's deployment row", holder)
        require(holder.poll() is None, "lock holder exited early")
        wakes = [subprocess.Popen(command, env=env, cwd=pg.root, stdout=subprocess.PIPE,
                                  stderr=subprocess.PIPE, text=True) for command in commands]
        try:
            # Both wakes wait on the held row until the holder sees them both;
            # a wake that ends first never contended. No wall-clock deadline.
            wait_until(lambda: holder.poll() is not None, "two contending sensor wakes", *wakes)
        except AssertionError:
            pg.sql(DATABASE, "SELECT pg_cancel_backend(pid) FROM pg_stat_activity "
                             f"WHERE application_name = '{HOLDER}'")
            raise
        finally:
            results = [subprocess.CompletedProcess(wake.args, None, *wake.communicate())
                       for wake in wakes]
            for wake, result in zip(wakes, results):
                result.returncode = wake.returncode
        out, err = holder.communicate()
    finally:
        if holder.poll() is None:
            holder.kill()
            holder.wait()
    require(holder.returncode == 0, f"lock holder failed: {err}")
    holder_pid, waiters = out.strip().splitlines()
    waiters = json.loads(waiters)
    require(len(waiters) == 2 and all(int(holder_pid) in row["blocked_by"]
                                      and "flow_native_v1.deployment" in row["query"] for row in waiters),
            f"expected two wake sessions waiting on the held deployment row: {waiters}")
    return results, waiters


def race_wakes(pg, env, wake_command, native):
    """R32-P09: two different public wakes of one cursor revision; at most one advances it."""
    def head():
        return native("""
            SELECT h.revision, count(DISTINCT e.evaluation_id), count(DISTINCT i.request_key),
                   max(convert_from(e.cursor, 'UTF8')::json -> 'origin' ->> 'cut')
                     FILTER (WHERE e.revision = h.revision)
            FROM flow_native_v1.trigger_head h
            LEFT JOIN flow_native_v1.trigger_evaluation e USING (trigger_key)
            LEFT JOIN flow_native_v1.trigger_request_intent i USING (trigger_key)
            WHERE starts_with(h.trigger_key, 'ordered-merge-sensor-v1:')
            GROUP BY h.revision
        """)

    for revision, cuts, requests in ((0, (1, 2), 1), (1, (2, 3), 1)):
        before = head()
        require(before == ("" if revision == 0 else f"{revision}|{revision}|1|{previous}"),
                f"unexpected sensor head before round {revision}: {before!r}")
        commands = [wake_command(cut, revision) for cut in cuts]
        results, waiters = gated(pg, env, commands)
        codes = [result.returncode for result in results]
        require(sorted(codes) == [0, 2], f"expected one accepted wake and one refusal: {results}")
        winner = codes.index(0)
        loser = 1 - winner
        wake = json.loads(results[winner].stdout)["wake"]
        require(not wake["replayed"] and wake["revision"] == revision + 1,
                f"the winner did not advance revision {revision}: {wake}")
        require((wake["request"] is not None) == (revision == 0)
                and wake["awaiting_confirmation"] == (revision == 1),
                f"unexpected wake decision: {wake}")
        require(not results[loser].stdout, "the refused wake produced a receipt")
        after = head()
        require(after == f"{revision + 1}|{revision + 1}|{requests}|{cuts[winner]}",
                f"round {revision}: expected one evaluation at the winner's cut, got {after!r}")
        # Neither the refused origin nor a replay changes the retained decision.
        pg.command("refused wake retry", commands[loser], env=env, code=2)
        replay = json.loads(pg.command("winning wake replay", commands[winner], env=env))["wake"]
        require(replay == {**wake, "replayed": True} and head() == after,
                "retry or replay changed the retained sensor decision")
        print(f"PostgreSQL sensor round {revision}: cut {cuts[winner]} won, cut {cuts[loser]} refused; "
              f"waiters {json.dumps(waiters, sort_keys=True)}", flush=True)
        previous = cuts[winner]


def interrupt_confirmation(pg, env, command, committed):
    def native(sql):
        return pg.sql(DATABASE, sql).strip()

    psql = [*pg.docker, "exec", pg.name, "psql", "-h", "/run/rustflow", "-U", "postgres",
            "-d", DATABASE, "-XAt", "-v", "ON_ERROR_STOP=1", "-c"]
    lock = subprocess.Popen(
        [*psql, "BEGIN; LOCK TABLE flow_native_v1.acceptance IN SHARE MODE; SELECT pg_sleep(86400)"],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
    )
    delivery = None
    # The blockade holds until the test cancels it below, never for a fixed
    # time, and no wait has a wall-clock deadline: each is bounded by the
    # process that must make it true.
    try:
        wait_until(
            lambda: native("""
                SELECT EXISTS (SELECT 1 FROM pg_locks WHERE relation = 'flow_native_v1.acceptance'::regclass
                               AND mode = 'ShareLock' AND granted)
            """) == "t", "the acceptance blockade", lock,
        )
        delivery = subprocess.Popen(command, env=env, cwd=pg.root, stdout=subprocess.PIPE,
                                    stderr=subprocess.PIPE, start_new_session=True)
        wait_until(committed, "the destination commit of an original no-op receipt", delivery)
        attempt = native("""
            SELECT id FROM flow_native_v1.attempt
            WHERE task = 'orders-3' AND epoch = 1 AND dispatch_gate = 'authorized'
        """)
        require(attempt and delivery.poll() is None, "no original authorized attempt to interrupt")
        os.killpg(delivery.pid, signal.SIGKILL)
        stdout, _ = delivery.communicate(timeout=5)
        require(not stdout, "interrupted command returned a native receipt")
        return attempt
    finally:
        if delivery is not None and delivery.poll() is None:
            os.killpg(delivery.pid, signal.SIGKILL)
            delivery.communicate(timeout=5)
        native("""
            SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE pid <> pg_backend_pid()
              AND query LIKE 'BEGIN; LOCK TABLE flow_native_v1.acceptance IN SHARE MODE;%'
        """)
        lock.communicate()


def pause_delivery(pg, env, command, destination, *, recover, status, redeliver, successor, terminals):
    """Let the original attempt's resource claim expire while its process stays alive.

    The test holds the destination's SQLite write lock, so the authorized delivery waits
    before its destination write with no PostgreSQL transaction open. The process group
    is stopped (not killed), native recovery holds the expired attempt, and then the
    original continues: its destination write lands after recovery and its native
    confirmation must be refused without releasing the reservation or the hold.
    """
    def native(sql):
        return pg.sql(DATABASE, sql).strip()

    def reservation():
        return native(f"""
            SELECT a.state, r.generation, r.released
            FROM flow_native_v1.attempt a
            JOIN flow_native_v1.write_reservation r USING (run, revision, task, epoch)
            WHERE a.id = '{attempt}' AND a.epoch = 1 AND a.dispatch_gate = 'authorized'
        """)

    def facts():
        return native("""
            SELECT (SELECT count(*) FROM flow_native_v1.attempt WHERE task = 'orders-3'),
                   (SELECT count(*) FROM flow_native_v1.consumed_input),
                   (SELECT count(*) FROM flow_native_v1.acceptance WHERE task = 'orders-3'),
                   (SELECT count(*) FROM flow_native_v1.write_reservation WHERE NOT released)
        """)

    before_terminals = terminals()
    lock = sqlite3.connect(destination, isolation_level=None)
    delivery = None
    attempt = None
    try:
        lock.execute("BEGIN IMMEDIATE")
        delivery = subprocess.Popen(command, env=env, cwd=pg.root, stdout=subprocess.PIPE,
                                    stderr=subprocess.PIPE, start_new_session=True)

        def authorized():
            nonlocal attempt
            attempt = native("""
                SELECT id FROM flow_native_v1.attempt
                WHERE task = 'orders-3' AND epoch = 1 AND dispatch_gate = 'authorized'
            """)
            return bool(attempt)

        wait_until(authorized, "the original delivery's authorization", delivery)
        # Stop, not kill: the original process keeps its native fence and pending write.
        os.killpg(delivery.pid, signal.SIGSTOP)
        wait_until(lambda: Path(f"/proc/{delivery.pid}/stat").read_text().split(") ", 1)[1][0] == "T",
                   "the original delivery's stop", delivery)
        require(delivery.poll() is None, "the original delivery exited before its write")
        require(native(f"""
            SELECT count(*) FROM pg_stat_activity
            WHERE datname = '{DATABASE}' AND pid <> pg_backend_pid()
              AND (state <> 'idle' OR xact_start IS NOT NULL)
        """) == "0", "the stopped delivery kept a PostgreSQL transaction open")
        lock.execute("ROLLBACK")
        require(terminals() == before_terminals, "the destination changed before the original write")

        held = None

        def expired():
            nonlocal held
            held = recover()
            return held["status"] == "held"

        wait_past(expired, "the expired resource claim's hold", 30)
        require(held["fence"]["attempt"] == attempt
                and set(held) == {"version", "status", "capture_receipt", "fence", "hold_generation"},
                "the hold changed the original fence or reported more than the native hold")
        held_reservation = reservation()
        require(held_reservation == f"held|{held['hold_generation']}|f",
                f"lease expiry released the original reservation: {held_reservation!r}")
        held_facts = facts()
        require(delivery.poll() is None, "the original process is no longer alive")
        # A fresh CLI process registers a new worker; neither it nor a successor proceeds.
        require(redeliver() == held and status() == held,
                "a fresh worker replaced the held original operation")
        require(successor()["status"] == "not_admitted", "the ordered successor passed the held claim")
        require(facts() == held_facts and reservation() == held_reservation,
                "redelivery or the successor created attempts, receipts, or released the claim")
        require(terminals() == before_terminals, "the destination changed while the original was stopped")

        os.killpg(delivery.pid, signal.SIGCONT)
        stdout, stderr = delivery.communicate()
        stderr = stderr.decode("utf-8", errors="replace")
        require(delivery.returncode == 2 and not stdout
                and "inbox delivery not confirmed; resolve the exact retained plan, do not repeat" in stderr,
                f"the late original return was not refused: exit {delivery.returncode}, stderr {stderr!r}")
        # The old process did act: its write reached the unfenced destination after the hold.
        require(terminals() == before_terminals + 1, "the continued original did not reach the destination")
        require(status() == held and facts() == held_facts and reservation() == held_reservation,
                "the late original confirmation changed native state or released the claim")
        print(f"Paused original {attempt}: lease expired while alive; held generation "
              f"{held['hold_generation']}; its later destination write committed and native confirmation "
              f"was refused (exit 2); reservation unreleased")
        return attempt, held
    finally:
        lock.close()
        if delivery is not None and delivery.poll() is None:
            os.killpg(delivery.pid, signal.SIGKILL)
            os.killpg(delivery.pid, signal.SIGCONT)
            delivery.communicate(timeout=5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default="postgres:16.4")
    extra = parser.add_mutually_exclusive_group()
    extra.add_argument("--late-receipt-trigger", action="store_true",
                       help="also refuse a persistent trigger on the final receipt-side insert")
    extra.add_argument("--sensor-paged", action="store_true",
                       help="also continue past 32 accepted revisions without skipping backlog")
    extra.add_argument("--restart-held", action="store_true",
                       help="restart PostgreSQL and refuse unavailable lookup before resolving the original hold")
    extra.add_argument("--paused-held", action="store_true",
                       help="pause the original delivery past lease expiry, let it continue and refuse it, "
                            "then exercise --restart-held")
    extra.add_argument("--once-cases", action="store_true",
                       help="as --restart-held, and refuse repeat of held and settled once-only deliveries")
    parser.add_argument("--scheduled", action="store_true",
                        help="capture the stock windows through explicit retained PostgreSQL wakes")
    extra.add_argument("--sensor-race", action="store_true",
                       help="race two different sensor wakes of one revision behind a held row and stop")
    parser.add_argument("--sensor", action="store_true",
                        help="join scheduled capture to the same protected merge through sensor requests")
    options = parser.parse_args()
    wheel = options.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-pg-orders-merge-") as temp:
            root = Path(temp).resolve()
            docker = shutil.which("docker")
            require(docker, "Docker with a cached PostgreSQL image is required")
            pg = Journey(root, docker)
            restart_held = options.restart_held or options.paused_held or options.once_cases
            with pg.server(options.image, persistent=restart_held):
                sensor = options.sensor or options.sensor_paged or options.sensor_race
                journey(root, wheel, pg, late_trigger=options.late_receipt_trigger,
                        scheduled=options.scheduled or sensor, sensor=sensor, sensor_paged=options.sensor_paged,
                        restart_held=restart_held, paused_held=options.paused_held,
                        once_cases=options.once_cases, sensor_race=options.sensor_race)
    except (AssertionError, KeyError, OSError, ValueError, sqlite3.Error, subprocess.TimeoutExpired) as error:
        print(f"FAIL installed ordered PostgreSQL orders merge: {error}", file=sys.stderr)
        return 1
    variant = " with late receipt-trigger refusal" if options.late_receipt_trigger else ""
    if options.sensor_race:
        variant += " racing two sensor wakes of one revision"
    elif options.sensor_paged:
        variant += " through retained paged sensor handoff"
    elif options.sensor:
        variant += " from scheduled capture through retained sensor handoff"
    elif options.scheduled:
        variant += " from scheduled capture"
    if options.paused_held:
        variant += " after a paused original outlived its claim"
    if options.restart_held or options.paused_held or options.once_cases:
        variant += " across a database restart while held"
    if options.once_cases:
        variant += " with once-only repeat refusal"
    print(f"PASS installed ordered PostgreSQL orders merge{variant}: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
