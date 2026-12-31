"""Protected consumption on the execution engine (CAP-04), from an exact
installed wheel.

    python3 -B tests/installed/engine_protected_consumers.py WHEEL [--postgres]

A fresh venv installs only the wheel; the deployment is SQLite or
(``--postgres``) a disposable socket-only PostgreSQL 16.4 deployment, reached
through a profile. One project has the flow ``landing``, which records the
partitioned asset ``raw:orders`` (static batches ``p1`` to ``p4``), and the
flow ``load``, whose task ``apply`` reads it through a consumer port,
``batches=landing.unconsumed(versions="all", order="independent", limit=1)``,
records ``dest:orders`` and is declared ``once=True``: the versions it is
given are its once targets. ``apply`` writes each batch to a destination
SQLite database in one transaction with an ``operations`` row keyed by the
delivery's operation identity, and only then (while a stall file exists)
waits, so a lost worker is a lost acknowledgement of a committed operation.
Everything goes through the installed ``rflow``:

1. (W14, P16, R32-F) ``b1`` is given ``p1``; its tasks worker is stopped
   (SIGSTOP) after the destination committed, its 1s lease expires and
   recovery workers hold the task (``prior_dispatch_unresolved``): ``p1``
   stays ``admitted`` to ``b1``, the whole ``dest:orders`` stays reserved
   by the hold, and ``rflow workers list`` does not claim the stopped
   worker exited. Continued, the stopped worker's completion is stale: the
   hold, the application and the destination are unchanged.
2. (W13, P29, P30, P39, WP11, W25, P33, R32-F) While ``b1`` is held: a
   new run ``b2`` (a new run id) is never given ``p1`` and waits for the
   target, though it is given another partition; an unrelated landing run
   with its own resources succeeds; the project is applied again with
   ``limit=2`` (regrouping, a new revision), a run ``b2r`` of it is
   submitted and a worker of another logical id and slot count runs: the
   hold, the reservation and ``p1``'s admission are unchanged and nothing
   dispatches ``b1``, ``b2`` or ``b2r``.
3. (W20, P32, W25, P33, W19) ``release-exclusion`` (with evidence) lets
   the others write the target: ``b2`` (limit 1) and the regrouped ``b2r``
   (limit 2) take ``p2`` to ``p4`` under two new operation identities,
   never ``p1``; ``b1`` is not dispatched and stays held.
4. (W10, P05, P31, R32-F) The operator looks the held operation up in the
   destination and reconciles ``b1`` from it: ``rflow recovery resolve
   --action reconcile-completion --consumed OPERATION --changed-rows N``.
   ``p1`` is ``confirmed`` with that receipt, ``b1`` succeeded, the
   identical request replays, and the destination still holds exactly one
   row for the operation: nothing was submitted again. A further load
   ``b3`` is skipped with nothing pending (P31).
5. (R32-F, W10) The recovery evaluator ``fix.reconcile``, allowed
   ``reconcile_completion``, looks up each hold's operation identity
   (``Hold.consumption``) in the destination. ``b4`` is lost while the
   destination is unreadable to it: it takes no action and the hold stays
   (uncertainty is retained); the operator abandons it, so ``p4`` is
   recorded ``skipped`` (``abandoned``) rather than given to another run,
   and releases its exclusion. ``b5``, given a corrected ``p1``, is lost
   after its operation committed: the evaluator reconciles it with the
   destination's receipt and changed-row count, as ``evaluator:fix.reconcile``.
"""

import argparse
import hashlib
import json
import os
import signal
import sqlite3
import sys
from contextlib import closing
from pathlib import Path

from engine_backfill import Case, Worker, execute
from local_preview import ROOT, require

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
GATE_LANES = {
    "family": "protected consumers",
    "interpreters": "3.14",
    "summary": (
        "a once-only consumer task (`once=True` on an `ASSET.unconsumed()` port) is held "
        "when its worker is lost, keeping its versions admitted and its target reserved "
        "across new runs, a new revision and other workers; `release-exclusion` lets other "
        "writers run without repeating it, and the target's own record of the operation "
        "reconciles it (`--consumed`, or a recovery evaluator's `reconcile_completion`), "
        "natively on SQLite and PostgreSQL through the installed `rflow`."
    ),
    "lanes": {
        "engine_protected_consumers": (),
        "postgres-engine_protected_consumers": ("--postgres",),
    },
}

CONSUMER = "load.apply.batches"
DECLARATION = ('landing = asset("raw:orders", partitions=static(["p1", "p2", "p3", "p4"], '
               'name="batches"))')
LANDING = f"""\
import json
from pathlib import Path

from rflow.local import asset, partition_keys, static, task

{DECLARATION}
SOURCE = Path({{source!r}})


@task(assets=["raw:orders"], record_assets=True)
def land():
    return {{{{"raw:orders": {{{{
        key: json.loads((SOURCE / f"{{{{key}}}}.json").read_text()) for key in partition_keys(landing)
    }}}}}}}}
"""
LOAD = f"""\
import sqlite3
import time
from contextlib import closing
from pathlib import Path

from rflow.local import UNCHANGED, asset, run_context, static, task

{DECLARATION}
ROOT = Path({{root!r}})


@task(assets=["dest:orders"], record_assets=True, once=True)
def apply(batches=landing.unconsumed(versions="all", order="independent", limit={{limit}})):
    name = run_context().params["name"]
    with open(ROOT / "ran.log", "a") as ran:
        ran.write(name + "\\n")
    with closing(sqlite3.connect(ROOT / "dest.db")) as db, db:
        db.execute("CREATE TABLE IF NOT EXISTS orders (id TEXT PRIMARY KEY, amount INTEGER)")
        db.execute("CREATE TABLE IF NOT EXISTS operations "
                   "(operation TEXT PRIMARY KEY, run TEXT, batches INTEGER, changed INTEGER)")
        changed = 0
        for batch in batches:
            for row in batch.value:
                changed += db.execute(
                    "INSERT INTO orders VALUES (?, ?) ON CONFLICT(id) DO UPDATE "
                    "SET amount = excluded.amount WHERE amount != excluded.amount",
                    (row["id"], row["amount"])).rowcount
        db.execute("INSERT INTO operations VALUES (?, ?, ?, ?)",
                   (batches.operation_id, name, len(batches), changed))
    # The operation is committed; a lost worker from here on is a lost
    # acknowledgement.
    if (ROOT / "stall" / name).exists():
        (ROOT / "started" / name).write_text("")
        while (ROOT / "stall" / name).exists():
            time.sleep(0.05)
    batches.confirm(changed_rows=changed, receipt=batches.operation_id)
    return UNCHANGED if changed == 0 else changed
"""
FIX = """\
import sqlite3
from contextlib import closing
from pathlib import Path

from rflow.local import Recovery, recovery

ROOT = Path({root!r})


@recovery(flow="load", task="apply")
def reconcile(hold):
    with open(ROOT / "evaluations.log", "a") as log:
        log.write(hold.run + "\\n")
    operations = [entry["operation"] for entry in hold.consumption]
    if len(operations) != 1:
        return Recovery.no_action("the hold names no single consumer operation")
    if (ROOT / "unreadable").exists():
        return Recovery.no_action("the destination cannot be read; whether it applied "
                                  "the operation is unknown")
    with closing(sqlite3.connect((ROOT / "dest.db").as_uri() + "?mode=ro", uri=True)) as db:
        found = db.execute("SELECT changed FROM operations WHERE operation = ?",
                           operations).fetchone()
    if found is None:
        return Recovery.no_action("the destination has no record of the operation")
    return Recovery.reconcile_completion(
        "the destination recorded the held operation", receipt=operations[0],
        changed_rows=found[0], evidence=f"operations row {{operations[0]}}")
"""
SETTINGS = """\
recovery:
  settings:
    fix.reconcile:
      allow: [reconcile_completion]
      every: 1s
"""


def digest(text):
    return "sha256:" + hashlib.sha256(text.encode()).hexdigest()


def freeze(process):
    """SIGSTOP ``process`` and every process under it, by parent pid; each
    process found is stopped first, so none forks away. Returns the pids."""
    found = {process.pid}
    while True:
        signal_tree(found, signal.SIGSTOP)
        more = set(found)
        for entry in Path("/proc").iterdir():
            if not entry.name.isdigit():
                continue
            try:
                stat = (entry / "stat").read_text()
            except OSError:
                continue
            if int(stat.rpartition(")")[2].split()[1]) in found:
                more.add(int(entry.name))
        if more == found:
            return found
        found = more


def signal_tree(pids, number):
    for pid in pids:
        try:
            os.kill(pid, number)
        except ProcessLookupError:
            pass


class Journey:
    def __init__(self, case):
        self.case = case
        self.files = case.root / "files"
        self.source = case.root / "source"
        for path in (self.files / "stall", self.files / "started", self.source):
            path.mkdir(parents=True)
        case.flow_file("landing", LANDING.format(source=str(self.source)))
        self.write_load(1)
        self.project = case.project / "rflow_project.yml"
        self.base = self.project.read_text()
        self.lands = 0

    def write_load(self, limit):
        self.case.flow_file("load", LOAD.format(root=str(self.files), limit=limit))

    def target(self, label, *args, code=0, error=None):
        return self.case.journey.command(label, [self.case.journey.flow, *args],
                                         cwd=self.case.project, env=self.case.env, code=code,
                                         error=error)

    def scheduled(self, label, *args):
        """``rflow run --target``: while any run of the deployment is held
        it exits 4 with RUN_BLOCKED, also when the run it starts succeeds."""
        if self.holds():
            return self.target(label, *args, code=4, error="RUN_BLOCKED")
        return self.target(label, *args)

    def land(self, key, rows):
        (self.source / f"{key}.json").write_text(json.dumps(rows))
        self.lands += 1
        run = f"land-{self.lands}"
        self.scheduled(f"land {run}", "run", "--target", "shared", "landing", "--run-id", run,
                    "--partition", key)
        require(self.state(run) == "succeeded", f"landing {run} did not succeed")
        return run

    def state(self, run):
        return json.loads(self.target(f"inspect {run}", "deploy", "inspect", "--run-id", run,
                                      "--target", "shared"))["state"]

    def submit(self, run):
        # A once worker of the automation role submits the run and starts
        # nothing.
        self.scheduled(f"submit {run}", "run", "--target", "shared", "load", "--run-id", run,
                    "--param", f"name={run}", "--role", "automation")

    def holds(self):
        return {h["run"]: h for h in self.case.flow("recovery", "list")["holds"]}

    def inspect(self, run):
        return self.case.flow("recovery", "inspect", "--run", run, "--task", "apply")

    def applications(self):
        shown = self.case.flow("consumers", "show", CONSUMER, "--limit", "100")
        return sorted((a["partition"], a["state"], a.get("run"), a.get("reason"),
                       a.get("operation"), a.get("receipt"), a.get("changed_rows"))
                      for a in shown["applications"])

    def pending(self):
        return [v["partition"] for v in
                self.case.flow("consumers", "pending", CONSUMER)["pending"]]

    def destination(self):
        with closing(sqlite3.connect((self.files / "dest.db").as_uri() + "?mode=ro",
                                     uri=True)) as db:
            return db.execute("SELECT operation, run, batches, changed FROM operations "
                              "ORDER BY rowid").fetchall()

    def ran(self):
        path = self.files / "ran.log"
        return path.read_text().split() if path.exists() else []

    def recover(self, label, run):
        """Live workers hold ``run``'s lost dispatch."""
        workers = []

        def held():
            found = self.holds()
            if run in found:
                return found[run]
            workers.append(Worker(self.case, f"{label}-recover{len(workers)}", "--role",
                                  "tasks", "--idle-exit", "1"))
            workers[-1].exited()
            return None

        return self.case.wait(f"the {run} hold", held)

    def lose(self, run, label, stop=False):
        """Submit ``run`` and lose its tasks worker after its operation
        committed: SIGSTOPped (``stop``, returned to be continued) or
        SIGKILLed. Returns (hold, the stopped tree or None, the worker)."""
        (self.files / "stall" / run).write_text("")
        self.submit(run)
        doomed = Worker(self.case, f"{label}-doomed", "--role", "tasks", "--lease-ms", "1000",
                        "--idle-exit", "2")
        # Wait for the body itself: it has committed the operation once it
        # writes the started marker. A hold alone is not enough, because on a
        # loaded host the short lease can expire before the body commits.
        self.case.wait(f"{run}'s body", lambda: (self.files / "started" / run).exists(), doomed)
        pids = freeze(doomed.process)
        if not stop:
            signal_tree(pids, signal.SIGKILL)
            doomed.process.wait()
            (self.files / "stall" / run).unlink()
            pids = None
        return self.recover(label, run), pids, doomed

    def resolve(self, run, epoch, action, *extra, code=0, error=None):
        return self.case.flow("recovery", "resolve", "--run", run, "--task", "apply",
                              "--epoch", str(epoch), "--action", action, "--actor", "operator",
                              "--explanation", f"the operator assessed {run}", *extra,
                              code=code, error=error)

    def evaluate(self, label):
        """Workers that run the recovery evaluator (until killed)."""
        return (Worker(self.case, f"{label}-automation", "--role", "automation"),
                Worker(self.case, f"{label}-evaluating", "--role", "tasks"))

    def decisions(self, run):
        shown = self.case.flow("recovery", "evaluators", "--evaluator", "fix.reconcile",
                               "--limit", "256")
        return [e["result"] for e in shown["evaluations"]
                if isinstance((e["explanation"] or {}).get("hold"), dict)
                and e["explanation"]["hold"].get("run") == run]

    def run_workers(self, label, *extra):
        Worker(self.case, label, "--idle-exit", "2", *extra).exited()


def held(journey):
    # 1. b1 is lost after its operation committed and held.
    case = journey.case
    case.flow("deploy", "init")
    case.apply()
    for key in ("p1", "p2", "p3"):
        journey.land(key, [{"id": f"{key}-a", "amount": 1}, {"id": f"{key}-b", "amount": 2}])
    hold, stopped, doomed = journey.lose("b1", "b1", stop=True)
    require(hold["reason"] == "prior_dispatch_unresolved" and hold["state"] == "open",
            f"b1 hold: {hold}")
    applications = journey.applications()
    require([(a[0], a[1], a[2]) for a in applications] == [("p1", "admitted", "b1")],
            f"b1 applications: {applications}")
    operation = applications[0][4]
    destination = journey.destination()
    require(destination == [(operation, "b1", 1, 2)], f"destination: {destination}")
    view = journey.inspect("b1")
    reserved = [(r["kind"], r["name"], r["slice"] or "", r["state"])
                for r in view["reservations"]]
    require(("asset", "dest:orders", "", "held") in reserved, f"b1 reservations: {reserved}")
    workers = {w["logical_id"]: w for w in case.flow("workers", "list")["workers"]}
    require(not workers["b1-doomed"]["exited"], f"the lost worker was claimed exited: {workers}")
    # Continued, the stopped worker's completion is stale.
    (journey.files / "stall" / "b1").unlink()
    signal_tree(stopped, signal.SIGCONT)
    doomed.process.wait()  # bounded by --idle-exit
    require(journey.holds().get("b1", {}).get("epoch") == hold["epoch"],
            "the stale completion moved b1's hold")
    require(journey.applications() == applications and journey.destination() == destination,
            "the stale completion changed b1's applications or the destination")
    print("held: b1 is held with p1 admitted and dest:orders reserved; the lost worker is not "
          "claimed exited and its late completion was stale")
    return hold, operation


def blocked(journey, hold):
    # 2. New runs, an unrelated run, a new revision and other workers.
    case = journey.case
    journey.submit("b2")
    journey.run_workers("b2-waits")
    require(journey.state("b2") != "succeeded" and journey.ran() == ["b1"],
            f"b2 ran while b1 held the target: {journey.ran()}")
    require(journey.pending() == ["p2", "p3"], f"pending: {journey.pending()}")
    unrelated = journey.land("p4", [{"id": "p4-a", "amount": 4}])
    require(journey.state(unrelated) == "succeeded", "unrelated work did not continue")
    journey.write_load(2)
    case.apply()
    # A run of the new revision regroups what is pending (limit 2) under a
    # fresh operation identity; it waits for the target too.
    journey.submit("b2r")
    journey.run_workers("other-pool", "--slots", "4")
    require(journey.state("b2r") != "succeeded", "b2r ran while b1 held the target")
    holds = journey.holds()
    require(holds.get("b1", {}).get("epoch") == hold["epoch"], f"b1's hold moved: {holds}")
    applications = journey.applications()
    require([(a[0], a[1], a[2]) for a in applications] == [("p1", "admitted", "b1")],
            f"the new revision moved b1's admission: {applications}")
    reserved = [(r["name"], r["state"]) for r in journey.inspect("b1")["reservations"]]
    require(("dest:orders", "held") in reserved, f"b1 reservations: {reserved}")
    require(journey.ran() == ["b1"], f"something repeated b1: {journey.ran()}")
    print("blocked: b2 waits for the target and is never given p1; unrelated work, a new "
          "revision with limit=2 and another worker pool left b1's hold and admission as they "
          "were")


def released(journey, hold, operation):
    # 3. release-exclusion lets b2 write without dispatching b1.
    journey.resolve("b1", hold["epoch"], "release-exclusion",
                    "--evidence", digest("b1 is stopped and assessed"))
    journey.run_workers("after-release")
    for run in ("b2", "b2r"):
        require(journey.state(run) == "succeeded", f"{run} after the release: "
                f"{journey.state(run)}")
    applications = journey.applications()
    # b2 keeps the port of the revision it was submitted under (limit 1),
    # b2r the regrouped one (limit 2); neither is given p1.
    b2 = [a for a in applications if a[2] == "b2"]
    b2r = [a for a in applications if a[2] == "b2r"]
    require(len(b2) == 1 and 1 <= len(b2r) <= 2
            and sorted(a[0] for a in b2 + b2r) == ["p2", "p3", "p4"]
            and {a[1] for a in b2 + b2r} == {"confirmed"}, f"applications: {applications}")
    operations = {a[4] for a in b2 + b2r}
    require(len(operations) == 2 and operation not in operations,
            f"the new groups reused an operation identity: {operations}")
    require(("p1", "admitted", "b1") in [(a[0], a[1], a[2]) for a in applications],
            f"b1 lost its admission: {applications}")
    require(sorted(journey.ran()) == ["b1", "b2", "b2r"],
            f"b1 was dispatched again: {journey.ran()}")
    require("b1" in journey.holds(), "the release closed b1's hold")
    print("released: b2 and the regrouped b2r wrote p2 to p4 under new operations, never p1; "
          "b1 stayed held and was not dispatched")


def reconciled(journey, hold, operation):
    # 4. The operator reconciles b1 from the destination's record.
    (_, _, _, changed), = [row for row in journey.destination() if row[0] == operation]
    request = ("--consumed", operation, "--changed-rows", str(changed),
               "--evidence", digest(f"operations row {operation}"))
    first = journey.resolve("b1", hold["epoch"], "reconcile-completion", *request)
    require(not first["replayed"] and first["resolution"]["action"] == "reconcile_completion",
            f"reconcile: {first}")
    require(journey.resolve("b1", hold["epoch"], "reconcile-completion", *request)["replayed"],
            "the identical reconciliation did not replay")
    require(journey.state("b1") == "succeeded", f"b1: {journey.state('b1')}")
    p1 = [a for a in journey.applications() if a[0] == "p1"]
    require(p1 == [("p1", "confirmed", "b1", None, operation, operation, changed)],
            f"p1 after the reconciliation: {p1}")
    require([row[0] for row in journey.destination()].count(operation) == 1,
            "the reconciled operation was submitted again")
    require(journey.pending() == [], f"pending: {journey.pending()}")
    # Requested again, the completed operation is not repeated: nothing is
    # pending, so a further load is skipped without running its body.
    journey.submit("b3")
    journey.run_workers("b3")
    require(journey.state("b3") == "succeeded" and "b3" not in journey.ran()
            and not [a for a in journey.applications() if a[2] == "b3"],
            f"a load with nothing pending ran: {journey.ran()}")
    print("reconciled: --consumed confirmed p1 with the destination's receipt, replayed, and "
          "nothing was submitted again; confirmed versions were never selected again")


def evaluated(journey):
    # 5. The recovery evaluator reconciles from the destination, or not.
    case = journey.case
    case.flow_file("fix", FIX.format(root=str(journey.files)))
    journey.project.write_text(journey.base + SETTINGS)
    journey.write_load(1)
    case.apply()
    (journey.files / "unreadable").write_text("")
    journey.land("p4", [{"id": "p4-a", "amount": 40}])
    hold4, _, _ = journey.lose("b4", "b4")
    evaluators = journey.evaluate("b4")
    case.wait("the b4 evaluation", lambda: "no_action" in journey.decisions("b4"), *evaluators)
    for worker in evaluators:
        worker.kill()
    require("b4" in journey.holds(), "b4's hold closed without the destination")
    p4 = [a for a in journey.applications() if a[2] == "b4"]
    require([(a[0], a[1]) for a in p4] == [("p4", "admitted")], f"b4: {p4}")
    journey.resolve("b4", hold4["epoch"], "abandon")
    journey.resolve("b4", hold4["epoch"], "release-exclusion",
                    "--evidence", digest("b4 is abandoned"))
    p4 = [a for a in journey.applications() if a[2] == "b4"]
    require([(a[1], a[3]) for a in p4] == [("skipped", "abandoned")], f"abandoned p4: {p4}")
    require("p4" not in journey.pending(), "an abandoned version is pending again")
    (journey.files / "unreadable").unlink()
    journey.land("p1", [{"id": "p1-a", "amount": 10}, {"id": "p1-b", "amount": 2}])
    hold5, _, _ = journey.lose("b5", "b5")
    evaluators = journey.evaluate("b5")
    case.wait("the b5 reconciliation", lambda: journey.state("b5") == "succeeded", *evaluators)
    for worker in evaluators:
        worker.kill()
    (operation, _, _, changed), = [row for row in journey.destination() if row[1] == "b5"]
    b5 = [a for a in journey.applications() if a[2] == "b5"]
    require([(a[1], a[5], a[6]) for a in b5] == [("confirmed", operation, changed)],
            f"b5's applications: {b5}")
    resolutions = journey.inspect("b5")["resolutions"]
    require([(r["action"], r["actor"], r["automatic"]) for r in resolutions]
            == [("reconcile_completion", "evaluator:fix.reconcile", True)],
            f"b5's resolutions: {resolutions}")
    require(journey.ran().count("b5") == 1 and journey.ran().count("b4") == 1,
            f"a held dispatch ran again: {journey.ran()}")
    require(hold5["reason"] == "prior_dispatch_unresolved", f"b5 hold: {hold5}")
    print("evaluated: without the destination the evaluator took no action and the hold "
          "stayed; abandoned, p4 is skipped; with it, the evaluator reconciled b5 from the "
          "destination's receipt")


def run(case_journey, postgres):
    case = Case(case_journey, postgres, "protected")
    try:
        journey = Journey(case)
        hold, operation = held(journey)
        blocked(journey, hold)
        released(journey, hold, operation)
        reconciled(journey, hold, operation)
        evaluated(journey)
    finally:
        case.stop_all()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true",
                        help="use the socket-only PostgreSQL fixture")
    parser.add_argument("--image", default="postgres:16.4",
                        help="cached image for the PostgreSQL fixture")
    args = parser.parse_args()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    args.wheel = args.wheel.resolve()
    if args.wheel.suffix != ".whl" or not args.wheel.is_file() or args.wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    return execute(args, "protected consumers", run)


if __name__ == "__main__":
    raise SystemExit(main())
