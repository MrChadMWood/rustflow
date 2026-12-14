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
    destination_dir = root / "destination"
    destination_dir.mkdir(mode=0o700)
    destination = destination_dir / "inbox.sqlite"

    def args(operation, *operands):
        return [pg.flow, "capture", operation, workspace, *operands]

    def run(operation, *operands, code=0):
        output = pg.command(operation, args(operation, *operands), env=env, code=code)
        require(code == 0 or not output, "refused operation reported accepted output")
        return json.loads(output) if code == 0 else None

    initialized = run("init", "--postgres")
    deployment = {name: initialized[name] for name in ("namespace", "incarnation")}

    def poll(revision, coverage):
        seq = revision + 1
        raw = canonical({
            "stream": STREAM, "sealed_through": seq, "columns": COLUMNS,
            "changes": [] if coverage == "empty" else [{**ROW, "seq": seq}],
        })
        snapshot = private_file(root / f"source-{seq}.json", raw)
        plan = private_file(root / f"plan-{seq}.json", canonical({
            "version": 1, "deployment": deployment, "expected_revision": revision,
            "after": revision, "through": seq, "snapshot_sha256": digest(raw),
            "schema": SCHEMA, "coverage": coverage,
        }))
        receipt = run("ordinary-poll", "--postgres", "--plan", plan, "--snapshot", snapshot)
        require(receipt["status"] == "accepted", "owner capture was not accepted")
        snapshot.unlink()
        return plan, receipt

    first, original_first = poll(0, "batch")
    empty, original_empty = poll(1, "empty")
    third, original_third = poll(2, "batch")
    fourth, _ = poll(3, "batch")
    bound = run("ordered-init", "--plan", first, "--destination", destination)
    require(bound["capture_receipt"] == original_first["receipt"], "bound a different origin receipt")
    target = bound["target_incarnation"]
    decoy = destination_dir / "decoy.sqlite"
    other = run("ordered-init", "--plan", first, "--destination", decoy)
    require(other["target_incarnation"] != target, "destination incarnations were reused")

    def pins(plan, cut, prior=None):
        return ("--plan", plan, "--cut", str(cut), "--target-incarnation", target,
                *(("--prior-plan", prior) if prior else ()))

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
    run("ordered-status", *pins(first, 3), code=2)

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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default="postgres:16.4")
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
                journey(root, wheel, pg)
    except (AssertionError, KeyError, OSError, ValueError, sqlite3.Error, subprocess.TimeoutExpired) as error:
        print(f"FAIL installed ordered PostgreSQL inbox: {error}", file=sys.stderr)
        return 1
    print(f"PASS installed ordered PostgreSQL inbox: {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
