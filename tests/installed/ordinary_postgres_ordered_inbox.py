"""Exercise exact stock capture to a fixed local inbox through PostgreSQL order."""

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
from ordinary_capture_declaration import COLUMNS, ROW, SCHEMA, STREAM, private_file
from postgres_preview import Journey

DATABASE = "ordered_owner_orders"
COLUMNS_V2 = [*COLUMNS, ["currency", "nullable-string"]]


def wait_for(probe, message, *, seconds=5):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if probe():
            return
        time.sleep(0.04)
    require(False, message)


def journey(root, wheel, pg, *, reconcile=False, mixed=False):
    pg.install(wheel)
    pg.sql("postgres", f"CREATE DATABASE {DATABASE}")
    workspace = root / "capture"
    env = pg.flow_env(DATABASE)
    destination_dir = root / "destination"
    destination_dir.mkdir(mode=0o700)
    destination = destination_dir / "inbox.sqlite"

    def args(operation, *operands):
        return [pg.flow, "capture", operation, workspace, *operands]

    def run(operation, *operands, code=0, database=DATABASE):
        output = pg.command(operation, args(operation, *operands), env=pg.flow_env(database), code=code)
        require(code == 0 or not output, "refused operation reported accepted output")
        return json.loads(output) if code == 0 else None

    initialized = run("init", "--postgres")
    deployment = {name: initialized[name] for name in ("namespace", "incarnation")}

    def poll(revision, coverage, *, version=1):
        seq = revision + 1
        columns = COLUMNS if version == 1 else COLUMNS_V2
        change = {**ROW, "seq": seq}
        if version == 2:
            change["currency"] = "EUR" if seq == 3 else "JPY"
        raw = canonical({
            "stream": STREAM, "sealed_through": seq, "columns": columns,
            "changes": [] if coverage == "empty" else [change],
        })
        snapshot = private_file(root / f"source-{seq}.json", raw)
        plan = private_file(root / f"plan-{seq}.json", canonical({
            "version": 1, "deployment": deployment, "expected_revision": revision,
            "after": revision, "through": seq, "snapshot_sha256": digest(raw),
            "schema": digest(canonical(["fixture-order-columns-v1", columns])), "coverage": coverage,
        }))
        receipt = run("ordinary-poll", "--postgres", "--plan", plan, "--snapshot", snapshot)
        require(receipt["status"] == "accepted", "owner capture was not accepted")
        snapshot.unlink()
        return plan, receipt

    first, original_first = poll(0, "batch")
    later_version = 2 if mixed else 1
    empty, original_empty = poll(1, "empty", version=later_version)
    third, original_third = poll(2, "batch", version=later_version)
    fourth, _ = poll(3, "batch", version=later_version)
    normalize = ("--normalize-orders",) if mixed else ()
    bound = run("ordered-init", "--plan", first, "--destination", destination, *normalize)
    require(bound["capture_receipt"] == original_first["receipt"], "bound a different origin receipt")
    target = bound["target_incarnation"]
    decoy = destination_dir / "decoy.sqlite"
    other = run("ordered-init", "--plan", first, "--destination", decoy, *normalize)
    require(other["target_incarnation"] != target, "destination incarnations were reused")

    def pins(plan, cut, prior=None, reader=None):
        selected_reader = reader or ("orders-v1" if plan == first else "orders-v2")
        return ("--plan", plan, "--cut", str(cut), "--target-incarnation", target,
                *(("--prior-plan", prior) if prior else ()),
                *(("--normalize-orders", "--reader", selected_reader) if mixed else ()))

    def delivered():
        with closing(sqlite3.connect(f"{destination.as_uri()}?mode=ro", uri=True)) as inbox:
            return inbox.execute("""
                SELECT d.materialization, t.confirmation FROM inbox_delivery d
                JOIN inbox_terminal t USING (operation) ORDER BY d.materialization
            """).fetchall()

    def native(statement):
        return pg.sql(DATABASE, statement).strip()

    first_pins = pins(first, 2)
    third_pins = pins(third, 3, prior=first)
    inbox_option = ("--destination", destination)
    if mixed:
        require(original_first["schema"] == SCHEMA
                and original_empty["schema"] == original_third["schema"] != SCHEMA
                and not original_empty["materializations"], "the captures did not retain two real schemas")
        run("ordered-deliver", *pins(first, 2, reader="unsupported"), *inbox_option, code=2)
        run("ordered-deliver", *pins(third, 3, prior=first, reader="orders-v1"), *inbox_option, code=2)
        crossed = copy_inbox(destination, root / "crossed-target.sqlite",
                             "ALTER TABLE inbox_orders RENAME COLUMN units TO crossed_units")
        run("ordered-deliver", *first_pins, "--destination", crossed, code=2)
        require(not delivered()
                and native("SELECT count(*) FROM flow_native_v1.invocation WHERE task LIKE 'orders-%'") == "0",
                "refused reader or target observation advanced delivery")
    run("ordered-deliver", *first_pins, "--destination", decoy, code=2)
    require(native("SELECT count(*) FROM flow_native_v1.invocation WHERE task = 'orders-1'") == "0",
            "a crossed destination submitted an invocation")
    run("ordered-deliver", *pins(third, 3, prior=empty), *inbox_option, code=2)
    blocked = run("ordered-deliver", *third_pins, *inbox_option)
    require(blocked["status"] == "not_admitted" and not delivered()
            and native("SELECT epoch FROM flow_native_v1.invocation WHERE task = 'orders-3'") == "0",
            "successor passed the unconfirmed predecessor")
    run("ordered-deliver", *pins(empty, 2), *inbox_option, code=2)
    first_delivery = run("ordered-deliver", *first_pins, *inbox_option)
    [entry] = delivered()
    require(first_delivery["status"] == "accepted"
            and first_delivery["capture_receipt"] == original_first["receipt"]
            and entry[0] == original_first["materializations"][0]
            and entry[1] is not None, "empty capture discarded backlog or the exact effect was not confirmed")
    require(native("SELECT count(*) FROM flow_native_v1.consumed_input") == "1",
            "expected one destination-confirmed input")
    require(run("ordered-deliver", *first_pins, *inbox_option) == first_delivery,
            "exact retry changed the original delivery receipt")
    # Other pins than the retained declaration's are a definite refusal (exit 7).
    run("ordered-status", *pins(first, 3), code=7)

    # Hold only PostgreSQL acceptance inserts. The destination's separate
    # local transaction can commit and the stock CLI is terminated while its
    # native confirmation is blocked.
    psql = [*pg.docker, "exec", pg.name, "psql", "-h", "/run/rustflow", "-U", "postgres",
            "-d", DATABASE, "-XAt", "-v", "ON_ERROR_STOP=1", "-c"]
    lock = subprocess.Popen(
        [*psql, "BEGIN; LOCK TABLE flow_native_v1.acceptance IN SHARE MODE; SELECT pg_sleep(15)"],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
    )
    delivery = None
    try:
        wait_for(
            lambda: native("""
                SELECT EXISTS (SELECT 1 FROM pg_locks WHERE relation = 'flow_native_v1.acceptance'::regclass
                               AND mode = 'ShareLock' AND granted)
            """) == "t", "acceptance blockade was not installed",
        )
        delivery = subprocess.Popen(
            args("ordered-deliver", *third_pins, *inbox_option), env=env, cwd=root,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True,
        )
        wait_for(lambda: len(delivered()) == 2, "successor did not commit its destination effect")
        attempt = native("""
            SELECT a.id FROM flow_native_v1.attempt a WHERE a.task = 'orders-3'
              AND a.epoch = 1 AND a.dispatch_gate = 'authorized'
        """)
        require(attempt and delivery.poll() is None, "lost the original authorized attempt")
        os.killpg(delivery.pid, signal.SIGKILL)
        stdout, _ = delivery.communicate(timeout=5)
        require(not stdout, "interrupted delivery returned a native acceptance")
    finally:
        if delivery is not None and delivery.poll() is None:
            os.killpg(delivery.pid, signal.SIGKILL)
            delivery.communicate(timeout=5)
        native("""
            SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE pid <> pg_backend_pid()
              AND query LIKE 'BEGIN; LOCK TABLE flow_native_v1.acceptance IN SHARE MODE;%'
        """)
        lock.communicate(timeout=5)

    rows = delivered()
    require({row[0] for row in rows} == {entry[0], original_third["materializations"][0]}
            and native("SELECT count(*) FROM flow_native_v1.consumed_input") == "1",
            "interruption changed native progress or duplicated the destination effect")
    recovered = None

    def recover():
        nonlocal recovered
        recovered = run("ordered-recover", *third_pins)
        return recovered["status"] == "held"

    wait_for(recover, "expired dispatch did not retain its original hold", seconds=15)
    require(recovered["fence"]["attempt"] == attempt and recovered["fence"]["epoch"] == 1
            and recovered["capture_receipt"] == original_third["receipt"], "hold replaced the original fence")
    waiting = run("ordered-deliver", *pins(fourth, 4, prior=third), *inbox_option)
    require(waiting["status"] == "not_admitted" and delivered() == rows
            and native("SELECT epoch FROM flow_native_v1.invocation WHERE task = 'orders-4'") == "0",
            "a held predecessor's destination effect authorized its successor")
    if reconcile:
        reconcile_original(
            root, pg, run, workspace, destination, decoy, third, third_pins,
            pins(fourth, 4, prior=third), recovered, original_third, delivered, mixed=mixed,
        )
        return
    (workspace / "cas").rename(root / "offline-cas")
    offline_destination = destination_dir.rename(root / "offline-destination")
    pg.sql("postgres", f"ALTER DATABASE {DATABASE} SET default_transaction_read_only = on")
    require(run("ordered-status", *first_pins) == first_delivery
            and run("ordered-status", *third_pins) == recovered
            and run("ordered-deliver", *third_pins, *inbox_option) == recovered,
            "source-free readback changed the receipt or reauthorized a hold")
    require(run("ordinary-receipt", "--postgres", "--plan", empty) == original_empty,
            "the explicit empty capture receipt changed")
    destination = offline_destination / destination.name
    require(delivered() == rows, "readback repeated the destination effect")


def copy_inbox(destination, path, statement):
    with closing(sqlite3.connect(f"{destination.as_uri()}?mode=ro", uri=True)) as original:
        with closing(sqlite3.connect(path)) as copy:
            original.backup(copy)
            copy.execute(statement)
            copy.commit()
    path.chmod(0o600)
    return path


def effect_version(operation, source, reader, target, sequence, order, units, currency):
    row = {"sequence": int(sequence), "order": order, "units": units, "currency": currency}
    return digest(json.dumps(
        ["rustflow/inbox-orders-effect/v1", operation, source, reader, target, [row]],
        separators=(",", ":"), ensure_ascii=False,
    ).encode())


def orders_receipt(scope, writes, intent, version):
    return digest(canonical(["rustflow/destination-inbox/orders-receipt/v1", scope, writes, intent, version]))


def crossed_order_pins(destination, path, original, *, source=None, reader=None):
    operation, sequence, order, units, currency, original_source, original_reader, target, _, intent, receipt = original
    source = source or original_source
    reader = reader or original_reader
    version = effect_version(operation, source, reader, target, sequence, order, units, currency)
    with closing(sqlite3.connect(f"{destination.as_uri()}?mode=ro", uri=True)) as inbox:
        with closing(sqlite3.connect(path)) as copy:
            inbox.backup(copy)
            scope, writes = copy.execute("SELECT scope_digest, writes FROM inbox_config").fetchone()
            # Rebuild both digests while leaving the original intent, scope
            # and delivery untouched. Only the independently pinned reader
            # or source schema can distinguish this self-consistent effect.
            confirmation = json.loads(receipt)
            confirmation["receipt_digest"] = orders_receipt(scope, writes, intent, version)
            copy.execute("""
                UPDATE inbox_order_effect SET source_schema = ?, reader = ?, effect_version = ?
                WHERE operation = ?
            """, (source, reader, version, operation))
            copy.execute("UPDATE inbox_terminal SET confirmation = ? WHERE operation = ?",
                         (json.dumps(confirmation, separators=(",", ":")), operation))
            copy.commit()
            require(copy.execute("PRAGMA journal_mode").fetchone() == ("wal",),
                    "crossed pin copy did not preserve the inbox format")
    path.chmod(0o600)
    return path


def verify_normalized(destination, pg):
    with closing(sqlite3.connect(f"{destination.as_uri()}?mode=ro", uri=True)) as inbox:
        columns = inbox.execute("""
            SELECT name, type, "notnull", pk FROM pragma_table_xinfo('inbox_orders') ORDER BY cid
        """).fetchall()
        observed = digest(canonical([
            "rustflow/inbox-orders-target-schema/v1",
            [[name, kind, bool(required), index] for name, kind, required, index in columns],
        ]))
        retained = inbox.execute("""
            SELECT r.operation, r.source_sequence, r.order_id, r.units, r.currency,
                   e.source_schema, e.reader, e.target_schema, e.effect_version,
                   t.intent, t.confirmation
            FROM inbox_orders r JOIN inbox_order_effect e USING (operation)
            JOIN inbox_terminal t USING (operation)
            ORDER BY r.source_sequence
        """).fetchall()
        scope, writes = inbox.execute("SELECT scope_digest, writes FROM inbox_config").fetchone()
    v2 = digest(canonical(["fixture-order-columns-v1", COLUMNS_V2]))
    expected = [("1", "A-17", 2, None, SCHEMA), ("3", "A-17", 2, "EUR", v2)]
    require([row[1:6] for row in retained] == expected, "the destination did not normalize both historical schemas")
    recipes = pg.sql(DATABASE, """
        SELECT recipe FROM flow_native_v1.ordered_capture_recipe WHERE task IN ('orders-1','orders-3')
        ORDER BY task
    """).splitlines()
    require(len(recipes) == len(retained), "missing original exact reader pins")
    for row, recipe in zip(retained, recipes, strict=True):
        operation, sequence, order, units, currency, source, reader, target, version, intent, confirmation = row
        [_, exact] = json.loads(json.loads(recipe)[1]["exact"])
        require(exact["readers"] == {source: reader} and target == observed != source
                and version == effect_version(operation, source, reader, observed, sequence, order, units, currency),
                "the reader, observation or target effect version was fabricated")
        confirmed = json.loads(confirmation)
        require(confirmed["changed_rows"] == 1
                and confirmed["receipt_digest"] == orders_receipt(scope, writes, intent, version),
                "the terminal receipt does not bind the original target observation and effect")
    require(retained[0][6] != retained[1][6], "schema evolution reused a reader pin")
    return retained


def reconcile_original(
    root, pg, run, workspace, destination, decoy, plan, pins, successor,
    held, capture, delivered, *, mixed,
):
    fence = held["fence"]
    attempt, generation = fence["attempt"], held["hold_generation"]
    selector = ("--attempt", attempt, "--hold-generation", str(generation))
    effects = delivered()
    normalized = verify_normalized(destination, pg) if mixed else None
    cas = (workspace / "cas").rename(root / "offline-cas")

    def reconcile(path, *, delivery_pins=pins, hold_pins=selector, code=0, database=DATABASE):
        return run("ordered-reconcile", *delivery_pins, *hold_pins, "--destination", path,
                   code=code, database=database)

    reconcile(destination, hold_pins=("--attempt", "wrong-attempt", "--hold-generation", str(generation)), code=2)
    reconcile(destination, hold_pins=("--attempt", attempt, "--hold-generation", str(generation + 1)), code=2)
    stale = json.loads(plan.read_bytes())
    stale["deployment"]["incarnation"] = "stale-owner"
    stale_plan = private_file(root / "stale-plan.json", canonical(stale))
    reconcile(destination, delivery_pins=(pins[0], stale_plan, *pins[2:]), code=2)
    passive = "passive_ordered"
    pg.sql("postgres", f"CREATE DATABASE {passive} TEMPLATE {DATABASE}")
    pg.sql(passive, "UPDATE flow_native_v1.deployment SET active = false")
    reconcile(destination, code=2, database=passive)
    require(pg.sql(passive, "SELECT count(*) FROM flow_native_v1.consumption_reconciliation").strip() == "0",
            "a passive copy accepted an operator decision")

    reconcile(decoy, code=2)
    missing = root / "missing.sqlite"
    reconcile(missing, code=2)
    require(not missing.exists(), "readback created a missing destination")
    [input_id] = capture["materializations"]
    operations = (
        ("absent", "DELETE FROM inbox_delivery WHERE materialization = ?", (input_id,)),
        ("wrong-version", "UPDATE inbox_delivery SET materialization = ? WHERE materialization = ?",
         ("materialization:sha256:" + "0" * 64, input_id)),
        ("damaged", "UPDATE inbox_terminal SET confirmation = 'damaged'", ()),
    )
    for name, statement, parameters in operations:
        path = root / f"{name}.sqlite"
        with closing(sqlite3.connect(f"{destination.as_uri()}?mode=ro", uri=True)) as original:
            with closing(sqlite3.connect(path)) as copy:
                original.backup(copy)
                if name == "absent":
                    [operation] = copy.execute(
                        "SELECT operation FROM inbox_delivery WHERE materialization = ?", (input_id,),
                    ).fetchone()
                    copy.execute(statement, parameters)
                    copy.execute("DELETE FROM inbox_terminal WHERE operation = ?", (operation,))
                else:
                    copy.execute(statement, parameters)
                copy.commit()
        path.chmod(0o600)
        reconcile(path, code=2)
        require(run("ordered-status", *pins) == held,
                f"{name} readback changed the original hold")
    require(delivered() == effects and run("ordered-status", *pins) == held, "refused evidence changed the original delivery")
    require(pg.sql(DATABASE, "SELECT count(*) FROM flow_native_v1.consumption_reconciliation").strip() == "0",
            "refused evidence created an audit")
    if mixed:
        damaged = copy_inbox(destination, root / "crossed-normalized.sqlite",
                             "UPDATE inbox_orders SET currency = 'GBP' WHERE source_sequence = '3'")
        reconcile(damaged, code=2)
        require(run("ordered-status", *pins) == held, "modified normalized rows settled the hold")
        v1, v2 = normalized
        crossed_schema = crossed_order_pins(destination, root / "crossed-schema.sqlite", v2, source=v1[5])
        crossed_reader = crossed_order_pins(destination, root / "crossed-reader.sqlite", v2, reader=v1[6])
        for crossed in (crossed_schema, crossed_reader):
            reconcile(crossed, code=2)
            require(run("ordered-status", *pins) == held,
                    "a self-consistent effect settled a hold with crossed native pins")
        require(pg.sql(DATABASE, "SELECT count(*) FROM flow_native_v1.consumption_reconciliation").strip() == "0",
                "a crossed effect created a native reconciliation")

    result = reconcile(destination)
    require(result["status"] == "accepted" and result["capture_receipt"] == capture["receipt"]
            and result["receipt"]["completion"]["fence"] == fence,
            "reconciliation replaced the original capture or delivery fence")
    expected_commit = digest(
        f"rustflow/protected-consumption-commit/v1\0{fence['deployment']['namespace']}"
        f"\0{fence['deployment']['incarnation']}\0{attempt}".encode()
    )
    require(result["receipt"]["completion"]["commit"] == expected_commit
            and delivered() == effects and run("ordered-status", *pins) == result,
            "reconciliation changed the original operation key or repeated the effect")
    if mixed:
        require(verify_normalized(destination, pg) == normalized, "reconciliation changed original target evidence")
    audit = pg.sql(DATABASE, """
        SELECT a.attempt, x.hold_generation, x.prior_state
        FROM flow_native_v1.consumption_reconciliation x
        JOIN flow_native_v1.acceptance a USING (commit_id)
    """).strip()
    require(audit == f"{attempt}|{generation}|held", "reconciliation did not audit the original hold")
    require(pg.sql(DATABASE, "SELECT count(*) FROM flow_native_v1.attempt WHERE task = 'orders-3'").strip() == "1",
            "reconciliation admitted another attempt for the held delivery")

    cas.rename(workspace / "cas")
    resumed = run("ordered-deliver", *successor, "--destination", destination)
    require(resumed["status"] == "accepted" and len(delivered()) == len(effects) + 1,
            "the exact confirmation did not release the dependent successor")
    (workspace / "cas").rename(cas)
    destination.parent.rename(root / "offline-destination")
    pg.sql("postgres", f"ALTER DATABASE {DATABASE} SET default_transaction_read_only = on")
    require(run("ordered-status", *pins) == result and reconcile(destination) == result,
            "source-free reconciliation replay required another effect or changed the receipt")
    reconcile(destination, hold_pins=("--attempt", attempt, "--hold-generation", str(generation + 1)), code=2)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default="postgres:16.4")
    parser.add_argument("--reconcile", action="store_true", help="verify original-operation reconciliation")
    parser.add_argument("--mixed-schemas", action="store_true", help="verify normalized historical readers")
    options = parser.parse_args()
    wheel = options.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-pg-ordered-inbox-") as temp:
            root = Path(temp).resolve()
            docker = shutil.which("docker")
            require(docker, "Docker with a cached PostgreSQL image is required")
            pg = Journey(root, docker)
            with pg.server(options.image):
                journey(root, wheel, pg, reconcile=options.reconcile or options.mixed_schemas,
                        mixed=options.mixed_schemas)
    except (AssertionError, KeyError, OSError, ValueError, sqlite3.Error, subprocess.TimeoutExpired) as error:
        print(f"FAIL installed ordered PostgreSQL inbox: {error}", file=sys.stderr)
        return 1
    operation = "mixed schemas" if options.mixed_schemas else ("reconciliation" if options.reconcile else "delivery")
    print(f"PASS installed ordered PostgreSQL inbox {operation}: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
