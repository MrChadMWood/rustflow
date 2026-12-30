"""Recovery evaluators (AU-11), from an exact installed wheel.

    python3 -B tests/installed/engine_recovery_evaluator.py WHEEL [--postgres]

A fresh venv installs only the wheel; the deployment is SQLite or
(``--postgres``) a disposable socket-only PostgreSQL 16.4 one. The flow
``orders`` has one task ``load`` with the default loss policy (hold); the
``@recovery(flow="orders", task="load")`` function ``fix.unlock`` reads a
decision for each held run from a file the journey writes, and the project
file grants it ``allow: [established_non_start, abandon]``. Through the
installed ``rflow`` and ``rflow worker`` processes with separate roles:

1. (R32-AU11-1) six runs are held: a tasks worker is SIGKILLed (its process
   tree frozen by parent first) inside every ``load`` body, and a live
   worker holds the lost attempts. ``rflow recovery evaluate fix.unlock
   --dry-run`` prints the body's decision for one hold and writes nothing;
   ``rflow run --target shared fix.unlock`` is refused with
   ``FLOW_IS_EVALUATOR``.
2. (R32-AU11-1, R32-AU11-2) a long-running automation-role worker asks the
   evaluator once per hold. The evaluator resolves ``r1``
   (``established_non_start``, actor ``evaluator:fix.unlock``) and its
   ``load`` runs again once; it declines ``r2`` (``no_action``) and returns
   ``authorise_repeat`` for ``r3``, outside ``allow``
   (``resolution_refused: not_allowed``): both holds stay for the operator
   and their tasks are never run while held.
3. (R32-AU11-3) operator first: while the evaluator for ``r4`` is stalled
   on a gate file the operator abandons ``r4``; the evaluator's later
   action is refused (``superseded``) and the hold keeps only the
   operator's record. Evaluator first: after the evaluator resolved ``r5``
   the operator's ``resolve`` is refused ``Stale``.
4. (R32-AU11-4) the tasks worker is SIGKILLed while the evaluators of
   ``r4`` and ``r6`` are inside their bodies. A new worker runs the
   retry_safe evaluator again after the lease: each killed evaluator runs
   exactly once more, ``r6`` gets exactly one action, recorded once, and
   its ``load`` runs once; no hold is asked about twice.

The kill, not a lapsed lease, is the event under test: the evaluating worker
keeps the default lease, and the re-evaluations are counted from what the
evaluators had logged once the killed worker's frozen tree is gone. A lease
that still lapsed on a loaded host before the kill re-runs a retry_safe
evaluator legitimately; that run is before the kill and is not counted as one
of its re-evaluations.
"""

import argparse
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

from engine_backfill import Case, Worker, execute
from local_preview import ROOT, require

EVALUATOR = "fix.unlock"
RUNS = ("r1", "r2", "r3", "r4", "r5", "r6")
SETTINGS = """\
recovery:
  settings:
    fix.unlock:
      allow: [established_non_start, abandon]
      every: 1s
"""
ORDERS = """\
import time
from pathlib import Path

from rflow.local import run_context, task

ROOT = Path({root!r})


@task
def load():
    name = run_context().params["name"]
    if (ROOT / "stall" / name).exists():
        (ROOT / "started" / name).write_text("")
        while True:
            time.sleep(1)
    with open(ROOT / "loads.log", "a") as log:
        log.write(name + "\\n")
    return 1
"""
FIX = """\
import time
from pathlib import Path

from rflow.local import REPEAT_RISK, Recovery, recovery

ROOT = Path({root!r})


@recovery(flow="orders", task="load")
def unlock(hold):
    name = hold.run
    with open(ROOT / "evaluations.log", "a") as log:
        log.write(name + "\\n")
    gate = ROOT / "gate" / name
    if gate.exists():
        (ROOT / "evaluating" / name).write_text("")
        while gate.exists():
            time.sleep(0.01)
    decision = ROOT / "decide" / name
    word = decision.read_text().strip() if decision.exists() else "none"
    if word == "non_start":
        return Recovery.established_non_start(
            f"the journey recorded that {{name}} never started its body",
            evidence=f"journey record {{name}} epoch {{hold.epoch}}")
    if word == "repeat":
        return Recovery.authorise_repeat("the journey asks for a repeat", risk=REPEAT_RISK)
    return Recovery.no_action("the journey leaves this hold to the operator")
"""


def freeze_kill(process):
    """SIGKILL ``process`` and every process under it, as a host that is
    lost. The tree is followed by parent pid and each process found is
    stopped first, so none forks or is reparented away before the whole
    tree is killed (AU-05's ``Case.kill``)."""
    tree = {process.pid}
    while True:
        for pid in tree:
            try:
                os.kill(pid, signal.SIGSTOP)
            except ProcessLookupError:
                pass
        found = set(tree)
        for entry in Path("/proc").iterdir():
            if not entry.name.isdigit():
                continue
            try:
                stat = (entry / "stat").read_text()
            except OSError:
                continue
            if int(stat.rpartition(")")[2].split()[1]) in tree:
                found.add(int(entry.name))
        if found == tree:
            break
        tree = found
    for pid in tree:
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    process.wait()


class Journey:
    def __init__(self, case):
        self.case = case
        self.files = case.root / "files"
        for name in ("stall", "started", "gate", "evaluating", "decide"):
            (self.files / name).mkdir(parents=True)
        case.flow_file("orders", ORDERS.format(root=str(self.files)))
        case.flow_file("fix", FIX.format(root=str(self.files)))
        project = case.project / "rflow_project.yml"
        project.write_text(project.read_text() + SETTINGS)

    def lines(self, name):
        path = self.files / name
        return path.read_text().split() if path.exists() else []

    def target(self, label, *args, code=0, error=None):
        return self.case.journey.command(label, [self.case.journey.flow, *args],
                                         cwd=self.case.project, env=self.case.env, code=code,
                                         error=error)

    def holds(self):
        return {h["run"]: h for h in self.case.flow("recovery", "list")["holds"]}

    def inspect(self, run, epoch):
        return self.case.flow("recovery", "inspect", "--run", run, "--task", "load",
                              "--epoch", str(epoch))

    def evaluator(self):
        return self.case.flow("recovery", "evaluators", "--evaluator", EVALUATOR,
                              "--limit", "256")

    def decisions(self, run):
        """The recorded decisions about the hold of ``run``: (result, refused)."""
        return [(e["result"], e["explanation"].get("refused"))
                for e in self.evaluator()["evaluations"]
                if (e["explanation"] or {}).get("hold", {}).get("run") == run
                and e["result"] != "requested"]

    def resolve(self, run, epoch, code=0, error=None):
        return self.case.flow("recovery", "resolve", "--run", run, "--task", "load",
                              "--epoch", str(epoch), "--action", "abandon", "--actor",
                              "operator", "--explanation", f"the operator abandons {run}",
                              code=code, error=error)

    def dump(self):
        """Row counts of what an evaluation or a submission would write."""
        return [self.case.count(table, "1=1") for table in
                ("automation_evaluation", "automation_request", "resolution", "run")]


def held(journey):
    # 1. Six held runs, a dry run that writes nothing and a refused hand run.
    case = journey.case
    case.flow("deploy", "init")
    case.apply()
    for run in RUNS:
        (journey.files / "stall" / run).write_text("")
        # A once worker of the automation role submits the run and starts
        # nothing: no hold exists yet.
        journey.target(f"submit {run}", "run", "--target", "shared", "orders", "--run-id", run,
                       "--param", f"name={run}", "--role", "automation")
    doomed = Worker(case, "doomed", "--role", "tasks", "--lease-ms", "1000", "--slots", "6")
    # Under load the short lease may lapse before a body starts; that
    # attempt is then held just as if it had been killed inside its body.
    case.wait("every load body", lambda: sum(
        (journey.files / "started" / run).exists() or run in journey.holds()
        for run in RUNS) == len(RUNS), doomed)
    freeze_kill(doomed.process)
    for run in RUNS:
        (journey.files / "stall" / run).unlink()
    recovered = []

    def recover():
        found = journey.holds()
        if len(found) == len(RUNS):
            return found
        recovered.append(Worker(case, f"recover{len(recovered)}", "--role", "tasks",
                                "--idle-exit", "1"))
        recovered[-1].exited()
        return None

    holds = case.wait("the holds", recover)
    require(sorted(holds) == list(RUNS) and all(h["task"] == "load" for h in holds.values()),
            f"holds: {holds}")
    require(journey.lines("loads.log") == [], "a held load ran")
    for run, word in (("r1", "non_start"), ("r2", "none"), ("r3", "repeat"),
                      ("r4", "non_start"), ("r5", "non_start"), ("r6", "non_start")):
        (journey.files / "decide" / run).write_text(word)
    for run in ("r4", "r6"):
        (journey.files / "gate" / run).write_text("")
    before = journey.dump()
    dry = json.loads(journey.target(
        "dry run", "recovery", "evaluate", EVALUATOR, "--dry-run", "--target", "shared",
        "--run", "r1", "--task", "load", "--epoch", str(holds["r1"]["epoch"])))
    require((dry["decision"]["action"], dry["outcome"], dry["selected"], dry["requested"])
            == ("established_non_start", "would_resolve", True, False), f"dry run: {dry}")
    journey.target("by hand", "run", "--target", "shared", EVALUATOR, "--role", "automation",
                   code=2, error="FLOW_IS_EVALUATOR")
    require(journey.dump() == before, "a dry run or a refused run wrote rows")
    require(journey.lines("evaluations.log") == ["r1"], "the dry run did not run the body once")
    (journey.files / "evaluations.log").unlink()
    listed = journey.case.flow("recovery", "evaluators")["evaluators"]
    require([(e["name"], e["state"], e["flow"]) for e in listed]
            == [(EVALUATOR, "active", EVALUATOR)], f"evaluators: {listed}")
    return holds


def decided(journey, holds):
    # 2 and 3. One request per hold; resolve, decline, refuse; operator
    # first while the evaluator of r4 is stalled.
    case = journey.case
    automation = Worker(case, "automation", "--role", "automation")
    case.wait("one request per hold",
              lambda: len(journey.evaluator()["requests"]) == len(RUNS), automation)
    # The default lease: a short one lets a late renewal on a loaded host
    # lose the stalled evaluators (or a load, which would then be held)
    # before the kill that step 4 is about.
    worker = Worker(case, "evaluating", "--role", "tasks", "--slots", "6")

    def settled():
        done = all(journey.decisions(run) for run in ("r1", "r2", "r3", "r5"))
        return (done and (journey.files / "evaluating" / "r4").exists()
                and (journey.files / "evaluating" / "r6").exists()
                and sorted(journey.lines("loads.log")) == ["r1", "r5"])

    case.wait("the ungated evaluations and their loads", settled, worker)
    first = journey.inspect("r1", holds["r1"]["epoch"])
    require([(r["action"], r["actor"], r["automatic"]) for r in first["resolutions"]]
            == [("established_non_start", f"evaluator:{EVALUATOR}", True)], f"r1: {first}")
    require(first["hold"]["state"] == "closed", f"r1 hold: {first['hold']}")
    require(journey.decisions("r2") == [("no_action", None)], f"r2: {journey.decisions('r2')}")
    require(journey.decisions("r3") == [("resolution_refused", "not_allowed")],
            f"r3: {journey.decisions('r3')}")
    for run in ("r2", "r3"):
        shown = journey.inspect(run, holds[run]["epoch"])
        require(shown["hold"]["state"] == "open" and shown["resolutions"] == []
                and shown["invocation"]["state"] == "held", f"{run}: {shown}")
    # Operator first: r4's evaluator is inside its body.
    journey.resolve("r4", holds["r4"]["epoch"])
    # Evaluator first: r5 was resolved by the evaluator; the operator is Stale.
    journey.resolve("r5", holds["r5"]["epoch"], code=2, error="Stale")
    fifth = journey.inspect("r5", holds["r5"]["epoch"])
    require([r["actor"] for r in fifth["resolutions"]] == [f"evaluator:{EVALUATOR}"],
            f"r5: {fifth}")
    return automation, worker


def killed(journey, holds, automation, worker):
    # 4. The worker dies inside the evaluators of r4 and r6; a new one runs
    # them again: r4 is superseded, r6 gets exactly one action.
    case = journey.case
    freeze_kill(worker.process)
    # The killed tree is gone: every evaluation it ran is logged by now.
    before = journey.lines("evaluations.log")
    require(before.count("r4") >= 1 and before.count("r6") >= 1,
            f"the killed evaluators never ran: {before}")
    for run in ("r4", "r6"):
        (journey.files / "gate" / run).unlink()
    again = Worker(case, "again", "--role", "tasks")

    def finished():
        return (journey.decisions("r4") and journey.decisions("r6")
                and sorted(journey.lines("loads.log")) == ["r1", "r5", "r6"])

    case.wait("the evaluations after the kill", finished, again, automation)
    require(journey.decisions("r4") == [("resolution_refused", "superseded")],
            f"r4: {journey.decisions('r4')}")
    fourth = journey.inspect("r4", holds["r4"]["epoch"])
    require([(r["action"], r["actor"]) for r in fourth["resolutions"]]
            == [("abandon", "operator")], f"r4: {fourth}")
    require(journey.decisions("r6") == [("resolved", None)], f"r6: {journey.decisions('r6')}")
    sixth = journey.inspect("r6", holds["r6"]["epoch"])
    require([r["actor"] for r in sixth["resolutions"]] == [f"evaluator:{EVALUATOR}"],
            f"r6: {sixth}")
    evaluated = journey.lines("evaluations.log")
    require(evaluated[:len(before)] == before and sorted(evaluated[len(before):]) == ["r4", "r6"],
            f"the killed evaluators ran other than once each after the kill: {before} then "
            f"{evaluated[len(before):]}")
    require(sorted(journey.lines("loads.log")) == ["r1", "r5", "r6"],
            f"a load ran other than once: {journey.lines('loads.log')}")
    require(len(journey.evaluator()["requests"]) == len(RUNS), "a hold was asked about twice")
    require(sorted(journey.holds()) == ["r2", "r3"], f"open holds: {journey.holds()}")
    # The operator still decides the holds the evaluator left.
    journey.resolve("r2", holds["r2"]["epoch"])
    journey.resolve("r3", holds["r3"]["epoch"])
    require(journey.holds() == {}, f"holds left: {journey.holds()}")
    print("recovery: one request per hold; the evaluator resolved, declined and was refused "
          "outside allow; the first writer won in both orders; a killed evaluator took one "
          "action")


def run(case_journey, postgres):
    case = Case(case_journey, postgres, "recovery")
    try:
        journey = Journey(case)
        holds = held(journey)
        automation, worker = decided(journey, holds)
        killed(journey, holds, automation, worker)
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
    return execute(args, "recovery evaluators", run)


if __name__ == "__main__":
    raise SystemExit(main())
