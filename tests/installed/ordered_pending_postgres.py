"""Installed PostgreSQL 16.4 ordered inbox: predicates, failed loads and corrections.

* ``empty-predicate`` (R32-W02): one accepted explicitly empty poll roots two
  strict targets. Under ``task-success`` its successor is admitted; under
  ``materialization`` the same successor stays not admitted at epoch zero.
* ``load-failure`` (R32-W09): the inbox write lock makes an authorized load
  abort with nothing applied. Both captured batches stay pending and retained
  while the source checkpoint advances; the expired attempt becomes a hold.
* ``correction`` (R32-W12): a correction of an already applied order, captured
  after an empty poll, is found by identity at the new cut. It is applied only
  after its previous accepted nonempty batch, a declaration naming any other
  position is refused, and replay never reapplies a confirmed batch.
"""

import argparse
import json
import shutil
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

CASES = ("empty-predicate", "load-failure", "correction")
REFUSED = "ORDERED_DECLARATION_REFUSED"
LEASE_SECONDS = 10


class Workspace:
    def __init__(self, root, pg, name):
        self.root = root / name
        self.root.mkdir(mode=0o700)
        self.pg = pg
        self.database = name.replace("-", "_")
        pg.sql("postgres", f"CREATE DATABASE {self.database}")
        self.workspace = self.root / "capture"
        self.env = pg.flow_env(self.database)
        self.deployment = None
        initialized = self.run("init", "--postgres")
        self.deployment = {key: initialized[key] for key in ("namespace", "incarnation")}
        self.plans = {}

    def run(self, operation, *operands, code=0, error=None):
        output = self.pg.command(
            f"capture {operation}", [self.pg.flow, "capture", operation, self.workspace, *operands],
            env=self.env, code=code, error=error,
        )
        require(code == 0 or not output, f"refused {operation} reported output")
        return json.loads(output) if code == 0 else None

    def poll(self, revision, coverage, *, order="A-17", quantity=2):
        seq = revision + 1
        change = {**ROW, "seq": seq, "order": order, "quantity": quantity}
        raw = canonical({
            "stream": STREAM, "sealed_through": seq, "columns": COLUMNS,
            "changes": [] if coverage == "empty" else [change],
        })
        snapshot = private_file(self.root / f"source-{seq}.json", raw)
        plan = private_file(self.root / f"plan-{seq}.json", canonical({
            "version": 1, "deployment": self.deployment, "expected_revision": revision,
            "after": revision, "through": seq, "snapshot_sha256": digest(raw),
            "schema": digest(canonical(["fixture-order-columns-v1", COLUMNS])), "coverage": coverage,
        }))
        receipt = self.run("ordinary-poll", "--postgres", "--plan", plan, "--snapshot", snapshot)
        require(receipt["status"] == "accepted" and receipt["revision"] == seq,
                "owner capture was not accepted at the next revision")
        require(len(receipt["materializations"]) == (coverage == "batch"), "wrong landing count")
        snapshot.unlink()
        return plan, receipt

    def native(self, statement):
        return self.pg.sql(self.database, statement).strip()

    def checkpoint(self, plan, revision):
        head = self.run("checkpoint", STREAM, "--postgres", "--plan", plan)
        require(head["source"] == STREAM and head["revision"] == revision,
                f"source checkpoint is not at revision {revision}: {head}")
        return head

    def epoch(self, incarnation, task):
        return self.native(
            f"SELECT epoch FROM flow_native_v1.invocation WHERE task = '{task}' "
            f"AND revision = '{digest(incarnation.encode())}'"
        )


class Target:
    def __init__(self, ws, plan, name, *extra):
        self.ws = ws
        self.destination = ws.root / f"{name}.sqlite"
        self.extra = extra
        self.bound = ws.run("ordered-init", "--plan", plan, "--destination", self.destination, *extra)
        require(self.bound["status"] == "bound"
                and self.bound["acceptance"] == "strict-per-batch"
                and self.bound["order"] == "previous-nonempty-source-acceptance",
                "the target did not report its explicit ordering contract")
        self.incarnation = self.bound["target_incarnation"]

    def pins(self, plan, cut, prior=None, *, extra=None):
        return ("--plan", plan, "--cut", str(cut), "--target-incarnation", self.incarnation,
                *(("--prior-plan", prior) if prior else ()), *(self.extra if extra is None else extra))

    def deliver(self, *pins, code=0, error=None):
        return self.ws.run("ordered-deliver", *pins, "--destination", self.destination,
                           code=code, error=error)

    def pending(self, plan, cut, schema):
        page = self.ws.run(
            "pending", STREAM, "--postgres", "--plan", plan, "--cut", str(cut),
            "--consumer", self.bound["consumer"], "--target", self.bound["target"],
            "--target-incarnation", self.incarnation, "--policy", self.bound["policy"],
            "--reader", f"{schema}={self.bound['reader']}",
        )
        require(page["status"] == "pending_page" and page["cut"] == cut, "wrong pending page")
        return [(batch["revision"], batch["commit"], batch["materializations"]) for batch in page["batches"]]

    def rows(self):
        if not self.destination.exists():
            return []
        with closing(sqlite3.connect(f"{self.destination.as_uri()}?mode=ro", uri=True)) as inbox:
            return inbox.execute("""
                SELECT d.materialization, t.confirmation FROM inbox_delivery d
                JOIN inbox_terminal t USING (operation) ORDER BY d.materialization
            """).fetchall()


def pin(receipt):
    return (receipt["revision"], receipt["commit"], receipt["materializations"])


def empty_predicate(root, pg):
    ws = Workspace(root, pg, "empty-predicate")
    monday, mon = ws.poll(0, "empty")
    tuesday, tue = ws.poll(1, "batch")
    wednesday, _ = ws.poll(2, "batch", quantity=3)

    def origin(predicate):
        return ("--after-empty", monday, "--predicate", predicate, "--successor-plan", tuesday)

    # A nonempty batch is not completed-empty evidence, and the flags pair.
    ws.run("ordered-init", "--plan", tuesday, "--destination", ws.root / "x.sqlite",
           "--after-empty", tuesday, "--predicate", "task-success", code=2)
    ws.run("ordered-init", "--plan", tuesday, "--destination", ws.root / "y.sqlite",
           "--after-empty", monday, code=2)
    task = Target(ws, tuesday, "task", *origin("task-success"))
    data = Target(ws, tuesday, "data", *origin("materialization"))
    for target, predicate in ((task, "task-success"), (data, "materialization")):
        require(target.bound["empty_origin"] == {"receipt": mon["receipt"], "predicate": predicate},
                "the bound target did not retain the exact empty origin and predicate")
    require(task.bound["policy"] != data.bound["policy"], "two predicates share one scope policy")

    # Same history, different predicate.
    accepted = task.deliver(*task.pins(tuesday, 3))
    require(accepted["status"] == "accepted" and accepted["capture_receipt"] == tue["receipt"],
            "task-success over the empty poll did not admit its successor")
    for _ in range(2):
        waiting = data.deliver(*data.pins(tuesday, 3))
        require(waiting["status"] == "not_admitted" and data.epoch_zero("orders-2"),
                "materialization over the empty poll admitted its successor")
    require(ws.run("ordered-status", *data.pins(tuesday, 3))["status"] == "unconfirmed",
            "a waiting successor reported a settled delivery")
    # A declaration cannot swap its scope's predicate.
    data.deliver(*data.pins(tuesday, 3, extra=origin("task-success")), code=7, error=REFUSED)
    require(data.epoch_zero("orders-2") and not data.rows(), "a swapped predicate changed the data target")

    later = task.deliver(*task.pins(wednesday, 3, prior=tuesday))
    require(later["status"] == "accepted", "the next strict unit did not follow its predecessor")
    require(data.deliver(*data.pins(wednesday, 3, prior=tuesday))["status"] == "not_admitted"
            and data.epoch_zero("orders-3"), "an unconfirmed predecessor admitted the next unit")
    require(task.deliver(*task.pins(tuesday, 3)) == accepted, "exact replay changed the receipt")
    require(len(task.rows()) == 2 and not data.rows(), "destination effects do not match the predicates")
    require(ws.native("SELECT count(*) FROM flow_native_v1.consumed_input") == "2",
            "consumption was recorded outside the task-success target")
    require(ws.run("ordinary-receipt", "--postgres", "--plan", monday) == mon,
            "the empty poll receipt changed")


def _epoch_zero(target, task):
    return target.ws.epoch(target.incarnation, task) == "0"


Target.epoch_zero = _epoch_zero


def load_failure(root, pg):
    ws = Workspace(root, pg, "load-failure")
    first, b1 = ws.poll(0, "batch")
    inbox = Target(ws, first, "inbox")
    schema = b1["schema"]
    require(inbox.pending(first, 1, schema) == [pin(b1)], "the accepted batch is not pending")
    blocker = sqlite3.connect(inbox.destination, timeout=0, isolation_level=None)
    try:
        blocker.execute("BEGIN IMMEDIATE")
        failed = inbox.deliver(*inbox.pins(first, 1))
    finally:
        blocker.execute("ROLLBACK")
        blocker.close()
    require(failed["status"] == "unconfirmed" and failed["capture_receipt"] == b1["receipt"],
            "a failed load was not reported as unconfirmed")
    require(not inbox.rows() and ws.native("SELECT count(*) FROM flow_native_v1.consumed_input") == "0",
            "the aborted load left a destination effect or consumption")
    ws.checkpoint(first, 1)

    # Source progress continues while the load is unresolved.
    second, b2 = ws.poll(1, "batch", quantity=4)
    ws.checkpoint(first, 2)
    require(inbox.pending(first, 2, schema) == [pin(b1), pin(b2)],
            "target progress was confused with source progress")
    require(inbox.pending(first, 1, schema) == [pin(b1)], "a fixed cut changed after the failed load")
    for plan, receipt in ((first, b1), (second, b2)):
        landing = ws.run("ordinary-receipt", "--postgres", "--plan", plan, "--landing-schema",
                         "--commit", receipt["commit"], "--materialization", receipt["materializations"][0])
        require(landing["status"] == "accepted", "retained landing bytes did not verify")

    deadline = time.monotonic() + LEASE_SECONDS + 20
    while (held := ws.run("ordered-recover", *inbox.pins(first, 1)))["status"] != "held":
        require(time.monotonic() < deadline, "the expired failed load did not retain a hold")
        time.sleep(1)
    require(held["fence"]["epoch"] == 1 and held["capture_receipt"] == b1["receipt"],
            "the hold replaced the original attempt")
    require(inbox.deliver(*inbox.pins(first, 1)) == held, "a held failed load was repeated")
    require(inbox.deliver(*inbox.pins(second, 2, prior=first))["status"] == "not_admitted",
            "a held predecessor admitted its successor")
    require(not inbox.rows() and inbox.pending(first, 2, schema) == [pin(b1), pin(b2)],
            "held work changed destination effects or pending inputs")
    require(ws.native("SELECT count(*) FROM flow_native_v1.consumed_input") == "0",
            "a failed load recorded consumption")
    ws.checkpoint(first, 2)


def correction(root, pg):
    ws = Workspace(root, pg, "correction")
    first, b1 = ws.poll(0, "batch", quantity=2)
    inbox = Target(ws, first, "inbox")
    schema = b1["schema"]
    require(inbox.deliver(*inbox.pins(first, 1))["status"] == "accepted", "first batch was not applied")
    ws.poll(1, "empty")
    # A corrected version of the already applied order arrives after an
    # empty poll, followed by another batch.
    corrected, b3 = ws.poll(2, "batch", quantity=5)
    fourth, b4 = ws.poll(3, "batch", order="B-3", quantity=1)
    require(inbox.pending(first, 4, schema) == [pin(b3), pin(b4)],
            "identity-based selection did not discover the correction after the empty poll")
    require(inbox.pending(first, 2, schema) == [], "an older cut gained the correction")

    require(inbox.deliver(*inbox.pins(fourth, 4, prior=corrected))["status"] == "not_admitted",
            "a later batch passed the unapplied correction")
    # The correction cannot be placed before or beside the applied batch,
    # and the later batch cannot skip it.
    # Definite refusals decided before any dispatch exit 7 (CONFLICT): the
    # correction cannot restart the scope, and the already declared later
    # batch cannot be redeclared after another predecessor.
    inbox.deliver(*inbox.pins(corrected, 4), code=7, error="ORDERED_SCOPE_ALREADY_INITIAL")
    inbox.deliver(*inbox.pins(fourth, 4, prior=first), code=7, error=REFUSED)
    require(len(inbox.rows()) == 1, "a refused declaration changed the destination")
    applied = inbox.deliver(*inbox.pins(corrected, 4, prior=first))
    require(applied["status"] == "accepted", "the correction was not applied after its predecessor")
    require(inbox.deliver(*inbox.pins(fourth, 4, prior=corrected))["status"] == "accepted",
            "the next batch did not follow the correction")
    rows = inbox.rows()
    require({row[0] for row in rows} == {b["materializations"][0] for b in (b1, b3, b4)},
            "each exact version was not applied once")
    original = inbox.deliver(*inbox.pins(first, 1))
    require(original["status"] == "accepted" and inbox.deliver(*inbox.pins(corrected, 4, prior=first)) == applied
            and inbox.rows() == rows, "replay reprocessed a confirmed batch")
    require(inbox.pending(first, 4, schema) == [], "a confirmed correction is still pending")
    require(ws.native("SELECT count(*) FROM flow_native_v1.consumed_input") == "3",
            "unexpected confirmed consumption")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--image", default="postgres:16.4")
    parser.add_argument("--case", choices=CASES, action="append")
    options = parser.parse_args()
    wheel = options.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside this checkout")
    cases = options.case or list(CASES)
    try:
        with tempfile.TemporaryDirectory(prefix="rf-pg-ordered-pending-") as temp:
            root = Path(temp).resolve()
            docker = shutil.which("docker")
            require(docker, "Docker with a cached PostgreSQL image is required")
            pg = Journey(root, docker)
            with pg.server(options.image):
                pg.install(wheel)
                require(pg.sql("postgres", "SHOW server_version_num").strip() == "160004",
                        "expected PostgreSQL 16.4")
                for case in cases:
                    {"empty-predicate": empty_predicate, "load-failure": load_failure,
                     "correction": correction}[case](root, pg)
                    print(f"PASS {case}", flush=True)
    except (AssertionError, KeyError, OSError, ValueError, sqlite3.Error, subprocess.TimeoutExpired) as error:
        print(f"FAIL installed ordered PostgreSQL pending: {error}", file=sys.stderr)
        return 1
    print(f"PASS installed ordered PostgreSQL pending ({', '.join(cases)}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
