"""Retained once-only admission through the stock SQLite sealed-JSON append inbox.

Covers the installed part of R32-P29, R32-P30, R32-P31 and R32-W19 on Linux
SQLite. Each delivery is the public `flow capture append-inbox-record` command,
and a lost delivery is held through `flow capture append-inbox-recover`;
the append-once-per-materialization policy derives the protected operation from
the destination scope and the exact accepted materialization. Native state is
read only, through a separate read-only SQLite connection.

It then settles held deliveries with the installed operator resolution
(`flow recovery serve-inbox-once` / `reconcile-inbox`, `serve-seal-once` /
`seal-non-start`, and the matching `flow_sdk` calls): a SIGKILLed delivery
whose inbox application committed reconciles to its original receipt, after
which distinct work is admitted on that scope and repeats stay refused.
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

INBOX_RUN = "sealed-json-append-inbox-v1"


class Inbox:
    def __init__(self, capture, name):
        self.capture = capture
        self.destination = capture.root / f"{name}.sqlite"
        self.binding = capture.invoke("append-inbox-init", "--destination", self.destination)
        require(self.binding["status"] == "initialized", f"{name}: inbox was not initialized")

    def argv(self, plan, report):
        [materialization] = report["materializations"]
        return [
            self.capture.flow, "capture", "append-inbox-record", self.capture.workspace,
            "--destination", self.destination, "--plan", plan,
            "--target-incarnation", self.binding["target_incarnation"],
            "--commit", report["commit"], "--materialization", materialization,
        ]

    def recover(self, plan, report):
        [materialization] = report["materializations"]
        return self.capture.invoke(
            "append-inbox-recover", "--plan", plan, "--commit", report["commit"],
            "--materialization", materialization,
            "--target-incarnation", self.binding["target_incarnation"])

    def record(self, plan, report, *, code=0):
        _, _, verb, _, *operands = self.argv(plan, report)
        delivery = self.capture.invoke(verb, *operands, code=code)
        if code == 0:
            require(
                delivery["status"] == "accepted"
                and delivery["materialization"] == report["materializations"][0]
                and delivery["confirmation"]["applied"] == report["materializations"]
                and delivery["receipt"]["completion"]["fence"]["epoch"] == 1,
                "delivery did not confirm a single append of the exact version",
            )
        return delivery

    def rows(self):
        with closing(sqlite3.connect(f"{self.destination.as_uri()}?mode=ro", uri=True)) as db:
            return sorted(db.execute(
                """SELECT materialization, intent, confirmation
                     FROM inbox_delivery JOIN inbox_terminal USING (operation)"""
            ))


def journey(root, flow, env):
    capture = Capture(root, flow, env, "capture", SOURCE)
    workspace = capture.invoke("init")
    deployment = {key: workspace[key] for key in ("namespace", "incarnation")}
    declaration = private_file(root / "capture_rows.py", DECLARATION)
    native_db = capture.workspace / "native.sqlite"

    def native(statement):
        with closing(sqlite3.connect(f"{native_db.as_uri()}?mode=ro", uri=True)) as db:
            return db.execute(statement).fetchall()

    def attempts():
        return native("""SELECT a.revision, a.epoch, a.state, a.dispatch_gate, i.state
                           FROM attempt a JOIN invocation i USING (run, revision, task)
                          WHERE a.run = 'sealed-json-append-inbox-v1'
                          ORDER BY a.revision, a.epoch""")

    def reservations():
        return native("""SELECT generation, revision, epoch, released FROM write_reservation
                          WHERE run = 'sealed-json-append-inbox-v1' ORDER BY generation""")

    def invocation_id(revision):
        return {"run": INBOX_RUN, "revision": revision, "task": "record"}

    def invocations():
        return native("""SELECT revision, state, epoch FROM invocation
                          WHERE run = 'sealed-json-append-inbox-v1' ORDER BY revision""")

    def recovery(*args, refused=None):
        result = subprocess.run([flow, "recovery", *args, "--json"], cwd=root, env=env,
                                capture_output=True, timeout=120, check=False)
        if refused is not None:
            envelope = json.loads(result.stdout) if result.stdout else {}
            require(result.returncode != 0
                    and (envelope.get("error") or {}).get("code") == refused,
                    f"flow recovery {args[0]} was not refused with {refused}: {result.stdout!r}")
            return None
        require(result.returncode == 0 and not result.stderr,
                f"flow recovery {args[0]} failed: {result.stdout!r} {result.stderr!r}")
        envelope = json.loads(result.stdout)
        require(envelope["operation_status"] == "OK", f"flow recovery {args[0]}: {envelope}")
        return envelope["data"]

    # Public hold discovery works on a store without holds.
    require(recovery("list", native_db, "--limit", "8") == {"holds": [], "scanned": 0, "next": None},
            "flow recovery list did not report an empty page")

    cursor = None
    revision = 0

    def poll(name, day, available):
        nonlocal cursor, revision
        batch = canonical([{"available": available, "business_day": day, "sku": "A-17"}])
        snapshot = private_file(root / f"{name}.rows.json", batch)
        following = digest(f"once inbox feed position {revision + 1}".encode())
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

    b1 = poll("b1", "2026-11-01", 2)
    b2 = poll("b2", "2026-11-02", 5)
    b3 = poll("b3", "2026-11-03", 7)
    b4 = poll("b4", "2026-11-04", 11)
    b5 = poll("b5", "2026-11-05", 13)
    b6 = poll("b6", "2026-11-06", 17)
    b7 = poll("b7", "2026-11-07", 19)

    # R32-P31 / R32-W19: a completed once-only operation is requested again.
    production = Inbox(capture, "production")
    first = production.record(*b1)
    completed = (attempts(), reservations(), production.rows())
    [(_, epoch, state, gate, invocation_state)] = completed[0]
    require((epoch, state, gate, invocation_state) == (1, "accepted", "authorized", "accepted")
            and [released for *_, released in completed[1]] == [1],
            f"original delivery did not complete once and release exclusion: {completed[:2]}")
    for label in ("same command", "fresh process after completion"):
        require(production.record(*b1) == first, f"{label}: requested-again receipt changed")
        require((attempts(), reservations(), production.rows()) == completed,
                f"{label}: the completed operation was dispatched or applied again")
    (capture.workspace / "cas").rename(root / "offline-cas")
    offline_inbox = production.destination.rename(root / "offline-production.sqlite")
    require(production.record(*b1) == first,
            "requested-again replay needed the inbox or CAS or changed the receipt")
    offline_inbox.rename(production.destination)
    (root / "offline-cas").rename(capture.workspace / "cas")
    require((attempts(), reservations(), production.rows()) == completed,
            "offline replay dispatched or applied the completed operation")
    print("P31 completed B1 requested again: original receipt, one attempt, one append")

    # W19: a new logical operation (a distinct accepted landing) remains
    # possible on the same scope under the append-once-per-materialization policy.
    second = production.record(*b2)
    require(second["receipt"] != first["receipt"]
            and production.rows() == sorted([*completed[2], *[
                row for row in production.rows() if row[0] == b2[1]["materializations"][0]]]),
            "the new logical operation changed the completed B1 application")
    require(production.record(*b1) == first and len(attempts()) == 2,
            "B1 became repeatable after another operation completed")
    # A new run cannot reuse B1 through a freshly provisioned target
    # incarnation: target incarnation never resets the application key.
    rebound = Inbox(capture, "rebound")
    settled = (attempts(), reservations(), production.rows())
    rebound.record(*b1, code=2)
    require((attempts(), reservations(), production.rows()) == settled and rebound.rows() == [],
            "a fresh target incarnation repeated completed B1")
    print("W19 completed B1 refuses repeat, also through a fresh target incarnation;"
          " distinct B2 operation admitted once")

    # R32-P29: lose the worker of an admitted protected delivery. Keep the
    # destination write blocked so the attempt is admitted but unresolved, then
    # SIGKILL its process group. After the lease expires, the public
    # `append-inbox-recover` converts the original attempt to its durable
    # PriorDispatchUnresolved hold, which `flow recovery` can inspect and list.
    held = Inbox(capture, "held")
    before = attempts()
    blocker = sqlite3.connect(held.destination, isolation_level=None, timeout=0)
    blocker.execute("BEGIN EXCLUSIVE")
    lost = subprocess.Popen(held.argv(*b3), cwd=root, env=env, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, start_new_session=True)
    try:
        deadline = time.monotonic() + 30
        while len(attempts()) == len(before) and time.monotonic() < deadline:
            require(lost.poll() is None, "delivery exited before it was admitted")
            time.sleep(0.02)
        require(len(attempts()) == len(before) + 1, "the delivery was never admitted")
        os.killpg(lost.pid, signal.SIGKILL)
        stdout, _ = lost.communicate(timeout=10)
        require(not stdout, "the lost delivery reported a receipt")
    finally:
        if lost.poll() is None:
            os.killpg(lost.pid, signal.SIGKILL)
            lost.communicate(timeout=10)
        blocker.execute("ROLLBACK")
        blocker.close()
    [original] = [row for row in attempts() if row not in before]
    require(original[1:4] == (1, "dispatch", "authorized") and held.rows() == [],
            f"the lost attempt was not left admitted without an application: {original}")
    lost_state = (attempts(), reservations(), invocations())
    require([row for row in lost_state[1] if row[1] == original[0]][0][3] == 0,
            "lease loss released the original write reservation")

    sibling = Inbox(capture, "sibling")

    def refuse_held(label):
        # The same request, a new operation for never-consumed B4 on the held
        # write scope, and B3 through another target incarnation.
        held.record(*b3, code=2)
        held.record(*b4, code=2)
        sibling.record(*b3, code=2)
        require((attempts(), reservations()) == lost_state[:2]
                and held.rows() == [] and sibling.rows() == [],
                f"{label}: a held-scope request dispatched, applied, or released exclusion")

    refuse_held("before lease expiry")
    require(held.recover(*b3) == {"version": 1, "status": "unconfirmed",
                                  "invocation": invocation_id(original[0])}
            and (attempts(), reservations()) == lost_state[:2],
            "recovery before lease expiry converted or released the lost attempt")
    require(recovery("hold", native_db, INBOX_RUN, original[0], "record")["found"] is False,
            "a live lease was reported as a recovery hold")
    # Independent B5 progresses on a nonoverlapping target while B3 is unresolved.
    independent = Inbox(capture, "independent")
    independent.record(*b5)

    # A second lost delivery whose inbox application commits before its
    # worker is SIGKILLed, i.e. before native completion. The test takes the
    # native write lock while the delivery waits on the inbox, so the kill
    # lands deterministically between the destination commit and completion.
    applied = Inbox(capture, "applied")
    before = attempts()
    blocker = sqlite3.connect(applied.destination, isolation_level=None, timeout=0)
    blocker.execute("BEGIN EXCLUSIVE")
    native_lock = None
    lost6 = subprocess.Popen(applied.argv(*b6), cwd=root, env=env, stdout=subprocess.PIPE,
                             stderr=subprocess.PIPE, start_new_session=True)
    try:
        deadline = time.monotonic() + 30
        while (not [row for row in attempts() if row not in before and row[3] == "authorized"]
               and time.monotonic() < deadline):
            require(lost6.poll() is None, "applied delivery exited before it was authorized")
            time.sleep(0.01)
        native_lock = sqlite3.connect(native_db, isolation_level=None, timeout=10)
        native_lock.execute("BEGIN IMMEDIATE")
        blocker.execute("ROLLBACK")
        while not applied.rows() and time.monotonic() < deadline:
            require(lost6.poll() is None, "applied delivery exited before its inbox commit")
            time.sleep(0.01)
        require(len(applied.rows()) == 1, "the inbox application never committed")
        require(lost6.poll() is None, "the applied delivery finished before the kill")
        os.killpg(lost6.pid, signal.SIGKILL)
        stdout, _ = lost6.communicate(timeout=10)
        require(not stdout, "the applied lost delivery reported a receipt")
    finally:
        if lost6.poll() is None:
            os.killpg(lost6.pid, signal.SIGKILL)
            lost6.communicate(timeout=10)
        if native_lock is not None:
            if native_lock.in_transaction:
                native_lock.execute("ROLLBACK")
            native_lock.close()
        if blocker.in_transaction:
            blocker.execute("ROLLBACK")
        blocker.close()
    [applied_attempt] = [row for row in attempts() if row not in before]
    require(applied_attempt[1:4] == (1, "dispatch", "authorized")
            and [row[0] for row in applied.rows()] == b6[1]["materializations"],
            f"the applied delivery was not left admitted with one inbox append: {applied_attempt}")
    applied.record(*b6, code=2)
    applied.record(*b7, code=2)

    lost_state = (attempts(), reservations(), invocations())

    def expire(revision):
        while time.time() * 1000 <= native(
            f"SELECT deadline FROM attempt WHERE revision = '{revision}' AND epoch = 1"
        )[0][0] + 200:
            time.sleep(0.5)

    expire(original[0])
    refuse_held("after lease expiry")
    [still] = [row for row in attempts() if row[0] == original[0]]
    require(still == original, "lease expiry changed the original attempt or added an epoch")

    # Public lease-expiry recovery: the original attempt becomes its durable
    # hold with the original fence epoch and reservation. Repeating recovery,
    # also in a fresh process, returns the same hold and changes nothing.
    hold = held.recover(*b3)
    require(hold["status"] == "held" and hold["invocation"] == invocation_id(original[0])
            and hold["hold"]["epoch"] == 1 and hold["hold"]["reason"] == "prior_dispatch_unresolved"
            and hold["hold"]["generation"] == hold["hold_generation"],
            f"lease-expiry recovery did not report the original hold: {hold}")
    [recovered] = [row for row in attempts() if row[0] == original[0]]
    require(recovered == (original[0], 1, "held", "authorized", "held"),
            f"recovery did not hold the original attempt: {recovered}")
    require([row for row in reservations() if row[1] == original[0]] == [
        row for row in lost_state[1] if row[1] == original[0]],
        "recovery released or replaced the original write reservation")
    held_state = (attempts(), reservations(), invocations())
    require(held.recover(*b3) == hold and (attempts(), reservations(), invocations()) == held_state,
            "repeated recovery changed the hold")
    inspected = recovery("hold", native_db, INBOX_RUN, original[0], "record")
    summary = inspected["record"]["summary"] if inspected["found"] else {}
    require(inspected["found"] is True and summary["attempt"] == hold["hold"]["attempt"]
            and summary["epoch"] == 1 and summary["generation"] == str(hold["hold_generation"])
            and summary["reason"] == {"kind": "prior_dispatch_unresolved"}
            and inspected["record"]["scopes"] == [
                {"kind": "resource", "name": held.binding["target_incarnation"]}],
            f"flow recovery hold did not report the PriorDispatchUnresolved hold: {inspected}")
    listed = recovery("list", native_db, "--limit", "64")
    require([entry for entry in listed["holds"] if entry["invocation"]["revision"] == original[0]]
            == [summary], f"flow recovery list did not list the hold exactly once: {listed}")
    lost_state = held_state
    refuse_held("after recovery")
    require(held.recover(*b3) == hold, "a refused request changed the recovered hold")
    print("P29 lost B3 lease: one admitted attempt held as PriorDispatchUnresolved after expiry"
          " (epoch 1, reservation retained, listed), recovery idempotent, no second dispatch")
    print("P30 held scope: repeat, new B4 operation and B3 via a fresh target refused before and"
          " after expiry and after recovery; independent B5 admitted")

    resolve_held(root, flow, env, capture, deployment, native_db, recovery, attempts,
                 held, hold, (b3, b4), applied, (b6, b7), lambda: expire(applied_attempt[0]))


def resolve_held(root, flow, env, capture, deployment, native_db, recovery, attempts,
                 held, hold, b34, applied, b67, expire_applied):
    """Installed operator resolution of held append-inbox deliveries."""
    b3, b4 = b34
    b6, b7 = b67
    python = flow.parent / "python"
    uid = os.geteuid()
    operator = root / "operator"
    operator.mkdir(mode=0o700)
    socket = operator / "recovery.sock"

    def grant(inbox, held_report, name, extra=None):
        document = {
            "version": 1, "socket": str(socket), "native_db": str(native_db), "peer_uid": uid,
            "actor": "inbox-operator", "reason": name, **deployment,
            **held_report["invocation"],
            "writes": [{"kind": "resource", "name": inbox.binding["target_incarnation"]}],
        }
        if extra is None:
            document["inbox_db"] = str(inbox.destination)
            document["destination_scope"] = held_report["destination_scope"]
        else:
            document.update(extra)
        config = operator / f"{name}.json"
        config.unlink(missing_ok=True)
        return private_file(config, canonical(document))

    def serve(service, config):
        listener = subprocess.Popen([flow, "recovery", service, config, "--json"], cwd=root,
                                    env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        deadline = time.monotonic() + 30
        while not socket.is_socket() and time.monotonic() < deadline:
            if listener.poll() is not None:
                require(False, f"{service} exited before listening: {listener.communicate()}")
            time.sleep(0.02)
        require(socket.is_socket(), f"{service} did not listen")
        return listener

    def served(listener):
        stdout, _ = listener.communicate(timeout=60)
        require(listener.returncode == 0 and json.loads(stdout)["data"] == {"served": True},
                f"operator service did not report a served request: {stdout!r}")
        require(not socket.exists(), "the operator service left its socket behind")

    def selector(held_report, generation=None):
        invocation = held_report["invocation"]
        return [str(socket), str(uid), deployment["namespace"], deployment["incarnation"],
                invocation["run"], invocation["revision"], invocation["task"],
                held_report["hold"]["attempt"],
                str(generation or held_report["hold_generation"])]

    def sdk(call, held_report, history):
        invocation = held_report["invocation"]
        script = """
import json, sys
from flow_sdk import (DispatchSealUnknown, InboxHoldSelector, NativeCommandError,
                      ReconciliationUnknown, inbox_reconciliation_history, dispatch_seal_history,
                      reconcile_inbox, seal_non_start)
call, history, flow, socket, uid, db, *keys, generation = sys.argv[1:]
selector = InboxHoldSelector(*keys, int(generation))
operation = {"reconcile": reconcile_inbox, "seal": seal_non_start}[call]
try:
    operation(socket, int(uid), selector, native_executable=flow)
    outcome = "ok"
except (ReconciliationUnknown, DispatchSealUnknown):
    outcome = "unknown"
except NativeCommandError as error:
    outcome = str(error)
read = {"reconciliation": inbox_reconciliation_history, "seal": dispatch_seal_history}[history]
print(json.dumps({"outcome": outcome,
                  "history": read(db, *keys[2:5], native_executable=flow)}))
"""
        result = subprocess.run(
            [python, "-I", "-B", "-c", script, call, history, flow, socket, str(uid), native_db,
             deployment["namespace"], deployment["incarnation"], invocation["run"],
             invocation["revision"], invocation["task"], held_report["hold"]["attempt"],
             str(held_report["hold_generation"])],
            cwd=root, env=env, capture_output=True, timeout=120, check=False)
        require(result.returncode == 0, f"SDK {call} failed: {result.stdout!r} {result.stderr!r}")
        return json.loads(result.stdout)

    def ids(held_report):
        return [held_report["invocation"][key] for key in ("run", "revision", "task")]

    def held_unchanged(label, inbox, plan_report_hold, rows):
        plan, report, held_report = plan_report_hold
        require(inbox.recover(plan, report) == held_report, f"{label}: the hold changed")
        require(inbox.rows() == rows, f"{label}: the inbox changed")

    # The authorized, undelivered B3 cannot be sealed as non-start (its gate
    # was authorized) and cannot be reconciled (the inbox holds no delivery).
    # The native seal refuses an authorized gate before any write, so both
    # the console and the SDK report the definite refusal, and the passive
    # seal read shows no seal.
    held_report = held.recover(*b3)
    require(held_report == hold and "destination_scope" in held_report,
            f"held B3 did not report its hold and destination scope: {held_report}")
    seal = {"seal": {"attempt": held_report["hold"]["attempt"],
                     "hold_generation": held_report["hold_generation"], "epoch": 1,
                     "hold_reason": "prior_dispatch_unresolved"}}
    listener = serve("serve-seal-once", grant(held, held_report, "seal-b3", seal))
    recovery("seal-non-start", *selector(held_report),
             refused="DISPATCH_SEAL_REFUSED_GATE_AUTHORIZED")
    served(listener)
    listener = serve("serve-seal-once", grant(held, held_report, "seal-b3", seal))
    result = sdk("seal", held_report, "seal")
    require(result == {"outcome": "DISPATCH_SEAL_REFUSED_GATE_AUTHORIZED", "history": None},
            f"SDK did not report the definite authorized-gate refusal: {result}")
    served(listener)
    listener = serve("serve-inbox-once", grant(held, held_report, "reconcile-b3"))
    recovery("reconcile-inbox", *selector(held_report), refused="UNRESOLVED_DESTINATION")
    served(listener)
    held_unchanged("refused B3 resolution", held, (*b3, held_report), [])
    identity = ids(held_report)
    require(recovery("seal", native_db, *identity)["found"] is False
            and recovery("reconciliation", native_db, *identity)["found"] is False,
            "a refused resolution left a seal or reconciliation record")
    held.record(*b3, code=2)
    held.record(*b4, code=2)
    print("Installed resolution: authorized undelivered B3: seal-non-start (CLI and SDK) refused"
          " DISPATCH_SEAL_REFUSED_GATE_AUTHORIZED with no seal, reconcile-inbox refused UNRESOLVED_DESTINATION; hold, scope, inbox unchanged")

    # The SIGKILLed B6 whose inbox application committed: after lease expiry
    # it is held, then reconciliation proves the original application and
    # settles the hold with the original attempt's receipt.
    expire_applied()
    applied_hold = applied.recover(*b6)
    require(applied_hold["status"] == "held" and applied_hold["hold"]["epoch"] == 1
            and applied_hold["hold"]["reason"] == "prior_dispatch_unresolved",
            f"the applied lost delivery was not held: {applied_hold}")
    rows = applied.rows()
    applied.record(*b6, code=2)
    applied.record(*b7, code=2)
    listener = serve("serve-inbox-once", grant(applied, applied_hold, "reconcile-b6"))
    recovery("reconcile-inbox", *selector(applied_hold, applied_hold["hold_generation"] + 1),
             refused="STALE_RECOVERY_SELECTION")
    served(listener)
    held_unchanged("stale reconciliation selector", applied, (*b6, applied_hold), rows)
    listener = serve("serve-inbox-once", grant(applied, applied_hold, "reconcile-b6"))
    result = sdk("reconcile", applied_hold, "reconciliation")
    served(listener)
    audit = result["history"]
    require(result["outcome"] == "ok" and audit is not None
            and audit["original"]["summary"]["attempt"] == applied_hold["hold"]["attempt"]
            and audit["actor"] == "inbox-operator" and audit["reason"] == "reconcile-b6",
            f"SDK reconciliation did not settle the original attempt: {result}")
    read = recovery("reconciliation", native_db, *ids(applied_hold))
    require(read == {"invocation": applied_hold["invocation"], "found": True, "record": audit},
            f"flow recovery reconciliation did not read the SDK-recorded audit: {read} {audit}")
    receipt = applied.record(*b6)
    fence = receipt["receipt"]["completion"]["fence"]
    require(fence["attempt"] == applied_hold["hold"]["attempt"] and fence["epoch"] == 1
            and receipt["receipt"] == audit["receipt"] and applied.rows() == rows,
            f"B6 did not replay the original attempt's receipt: {receipt}")
    require(applied.recover(*b6) == receipt and applied.record(*b6) == receipt,
            "recovery or a repeated record did not return the original receipt")
    require(recovery("hold", native_db, *ids(applied_hold))["found"] is False,
            "the reconciled hold is still reported")
    # The scope now admits distinct work; the reconciled operation stays once-only.
    distinct = applied.record(*b7)
    require(distinct["receipt"] != receipt["receipt"] and len(applied.rows()) == 2,
            "distinct B7 was not admitted once after reconciliation")
    require(applied.record(*b6) == receipt and len(applied.rows()) == 2,
            "B6 became repeatable after distinct work completed")
    elsewhere = Inbox(capture, "applied-rebound")
    settled = attempts()
    elsewhere.record(*b6, code=2)
    require(attempts() == settled and elsewhere.rows() == [],
            "a fresh target incarnation repeated reconciled B6")
    held.record(*b3, code=2)
    print("Installed resolution: SIGKILLed lease-expired B6 with a committed inbox append"
          " reconciled (SDK, read by CLI) to the original receipt; distinct B7 admitted;"
          " B6 repeats replay or are refused; B3 stays held")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    options = parser.parse_args()
    wheel = options.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-once-inbox-") as temp:
            root = Path(temp).resolve()
            flow, env = install_sqlite_venv(root, wheel)
            journey(root, flow, env)
    except (AssertionError, KeyError, OSError, sqlite3.Error, subprocess.SubprocessError,
            ValueError) as error:
        print(f"FAIL installed once-only inbox (SQLite): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed once-only inbox (SQLite): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
