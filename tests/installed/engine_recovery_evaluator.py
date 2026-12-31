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

0. (R32-AU11-1, R32-AU11-5) before anything is applied, ``rflow project
   plan`` refuses, with the file and line, an evaluator without ``allow``,
   an unknown action, ``reconcile_completion``, settings that name no
   ``@recovery`` function, and an evaluator selecting another evaluator's
   flow (``RECOVERY_INVALID``: holds of evaluator runs are never evaluated).
5. (R32-AU11-4) ``max-actions`` (default 1): ``r7``'s evaluator resolves
   its hold, the released ``load`` is lost again (its worker SIGKILLed in
   the body) and the new hold, at a later epoch, is refused ``max_actions``.
6. (R32-AU11-2, R32-AU11-3, R32-AU11-5) the flow ``audit`` and a second
   evaluator ``wide.unlock`` allowed every offered action, whose flow admits
   one active run (``max-active-runs: 1``, ``on-limit: skip``), so its
   evaluations are dispatched one at a time. An operator actor
   ``evaluator:...`` is refused ``RESOLUTION_ACTOR_RESERVED``. Every
   ``decide_resolve`` refusal is the operator's word: the operator is first
   refused ``release_exclusion`` with no reservation, ``established_non_
   start`` without evidence and ``authorise_repeat`` of a cancelled run,
   then the evaluator's same actions are refused with the same words. A
   raising body and a body returning sensor requests fail: the hold stays
   and is never asked about again. While the first evaluation holds the
   flow's one active run, the operator closes another hold whose request
   waits for dispatch: it is skipped ``hold_closed`` and its body never
   runs. The context is bounded: ``w1``'s held run has a 3500-byte
   parameter, which the evaluator's context (at most 4096 bytes) drops,
   and the body read exactly what ``rflow recovery context`` prints. Every
   hold the evaluator left stays held (no ``audit`` load runs, no hold is
   asked about twice) until the operator resolves it.
7. (R32-AU11-2, R32-AU11-4) ``w6`` and ``w7`` are resolved by the
   evaluator: one resolution each, actor ``evaluator:wide.unlock``, with
   its reason and evidence digest, and their loads run once. With
   ``--postgres`` a database-side gate at COMMIT on the ``resolution``
   table (``engine_commit_gate.py``) holds each completion: the tasks
   worker is SIGKILLed while it waits; ``w6``'s transaction is ended (lost
   commit): nothing is recorded and a later worker runs the retry_safe
   evaluator exactly once more; ``w7``'s commits after the kill (lost
   acknowledgement): one resolution, and the evaluator never runs again.
8. (R32-AU11-5) paused through the project file while ``w8``'s body runs,
   the evaluator's later ``abandon`` is refused ``paused`` and applies
   nothing; the hold stays for the operator.
9. (R32-AU08-4) with ``retention.runs.keep-last: 1`` and
   ``retention.automation.requests.keep-for: 30d`` applied, ``rflow
   retention explain-automation wide.unlock`` keeps each request while its
   evaluator run exists (``run_exists``); once ``rflow maintenance run --job
   retention.runs`` removed all but the newest evaluator run, the request
   for ``k1``, which the evaluator declined and is still held, stays while
   that held run exists (``upstream_exists``), ``k2``'s while its run exists
   and the others for the keep-for (``keep_for``); ``--job
   retention.automation`` removes none of them; applied with ``keep-for:
   1s``, it removes exactly the requests kept for the keep-for once they
   are due, and the others stay.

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

from engine_backfill import DATABASE, SCHEMA, Case, Worker, execute
from engine_commit_gate import CommitGate
from local_preview import ROOT, require

EVALUATOR = "fix.unlock"
RUNS = ("r1", "r2", "r3", "r4", "r5", "r6")
WIDE = "wide.unlock"
SETTINGS = """\
recovery:
  settings:
    fix.unlock:
      allow: [established_non_start, abandon]
      every: 1s
"""
WIDE_SETTINGS = """\
    wide.unlock:
      allow: [established_non_start, release_exclusion, authorise_repeat, abandon]
      max-actions: 100
      every: 1s
{paused}flows:
  settings:
    wide.unlock:
      max-active-runs: 1
      on-limit: skip
"""
# Plan refusals: (settings, extra flow file, the line's file, its message).
REFUSED = (
    ("", None, "flows/fix.py:", "needs recovery.settings.fix.unlock.allow"),
    ("recovery:\n  settings:\n    fix.unlock:\n      allow: [repeat]\n", None,
     "rflow_project.yml:", "allow accepts established_non_start"),
    ("recovery:\n  settings:\n    fix.unlock:\n      allow: [reconcile_completion]\n", None,
     "rflow_project.yml:", "may not list reconcile_completion"),
    (SETTINGS + "    fix.absent:\n      allow: [abandon]\n", None, "rflow_project.yml:",
     "fix.absent names no @recovery function"),
    (SETTINGS + "    guard.watch:\n      allow: [abandon]\n", "guard", None,
     "RECOVERY_INVALID"),
)
GUARD = """\
from rflow.local import Recovery, recovery


@recovery(flow="fix.unlock")
def watch(hold):
    return Recovery.no_action("never asked")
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


AUDIT = ORDERS.replace('"loads.log"', '"audits.log"')
WIDE_BODY = """\
import json
import time
from pathlib import Path

from rflow.local import REPEAT_RISK, Evaluation, Recovery, RunRequest, recovery

ROOT = Path({root!r})


@recovery(flow="audit", task="load")
def unlock(hold):
    name = hold.run
    with open(ROOT / "wide.log", "a") as log:
        log.write(name + "\\n")
    (ROOT / "contexts" / name).write_text(json.dumps(hold.context, sort_keys=True))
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
    if word == "release":
        return Recovery.release_exclusion("no exclusion is held", evidence="journey")
    if word == "bare_non_start":
        return Recovery("established_non_start", "asserted without evidence")
    if word == "repeat":
        return Recovery.authorise_repeat("the journey asks for a repeat", risk=REPEAT_RISK)
    if word == "abandon":
        return Recovery.abandon("the journey abandons it")
    if word == "raise":
        raise RuntimeError("the evaluator body fails on purpose")
    if word == "requests":
        return Evaluation([RunRequest("audit", key="again")])
    return Recovery.no_action("the journey leaves this hold to the operator")
"""


def held_run(request):
    """The run of the hold a recovery evaluator's request names."""
    context = request["context"]
    if isinstance(context, str):
        context = json.loads(context)
    return context["hold"]["run"]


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
        for name in ("stall", "started", "gate", "evaluating", "decide", "contexts"):
            (self.files / name).mkdir(parents=True)
        case.flow_file("orders", ORDERS.format(root=str(self.files)))
        case.flow_file("fix", FIX.format(root=str(self.files)))
        self.project = case.project / "rflow_project.yml"
        self.base = self.project.read_text()
        self.project.write_text(self.base + SETTINGS)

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

    def resolve(self, run, epoch, code=0, error=None, action="abandon", actor="operator",
                extra=()):
        return self.case.flow("recovery", "resolve", "--run", run, "--task", "load",
                              "--epoch", str(epoch), "--action", action, "--actor",
                              actor, "--explanation", f"the operator decides {run}",
                              *extra, code=code, error=error)

    def refusal(self, run, epoch, action, extra=()):
        """The operator's refused resolve: its stderr."""
        command = [self.case.journey.flow, "recovery", "resolve", "--run", run, "--task", "load",
                   "--epoch", str(epoch), "--action", action, "--actor", "operator",
                   "--explanation", f"the operator decides {run}", *extra,
                   "--profile", str(self.case.profile)]
        done = subprocess.run(command, cwd=self.case.empty, env=self.case.env,
                              capture_output=True, text=True, check=False)
        require(done.returncode != 0, f"the operator's {action} of {run} was accepted")
        if "ENGINE_RESOLUTION_INVALID: " in done.stderr:
            return "invalid"
        require("ENGINE_RESOLUTION_REFUSED: " in done.stderr,
                f"the operator's {action} of {run} was not refused: {done.stderr}")
        word = done.stderr.split("ENGINE_RESOLUTION_REFUSED: ", 1)[1].split(";", 1)[0]
        return word.strip().lower()

    def wide(self):
        return self.case.flow("recovery", "evaluators", "--evaluator", WIDE, "--limit", "256")

    def wide_decisions(self, run):
        """The wide evaluator's decisions about the hold of ``run``; a failed
        evaluator run is recorded by its request key."""
        shown = self.wide()
        keys = {r["key"] for r in shown["requests"] if held_run(r) == run}
        found = []
        for e in shown["evaluations"]:
            explanation = e["explanation"] or {}
            hold = explanation.get("hold")
            ours = (hold.get("run") == run if isinstance(hold, dict)
                    else explanation.get("evaluator") in keys)
            if ours and e["result"] != "requested":
                found.append((e["result"], explanation.get("refused")))
        return found

    def wide_requests(self):
        """Each request of the wide evaluator by its hold's run."""
        return {held_run(r): r for r in self.wide()["requests"]}

    def make_holds(self, flow, runs, label, params=None):
        """Hold ``runs`` of ``flow``: a tasks worker is SIGKILLed inside every
        ``load`` body and live workers hold the lost attempts."""
        case = self.case
        for run in runs:
            (self.files / "stall" / run).write_text("")
            (self.files / "started" / run).unlink(missing_ok=True)
            self.target(f"submit {run}", "run", "--target", "shared", flow, "--run-id", run,
                        "--param", f"name={run}", *(params or {}).get(run, ()),
                        "--role", "automation")
        doomed = Worker(case, f"{label}-doomed", "--role", "tasks", "--lease-ms", "1000",
                        "--slots", str(len(runs)))
        case.wait(f"every {label} body", lambda: all(
            (self.files / "started" / run).exists() or self.held_at(run) for run in runs),
            doomed)
        freeze_kill(doomed.process)
        for run in runs:
            (self.files / "stall" / run).unlink()
        recovered = []

        def recover():
            found = self.holds()
            if all(run in found for run in runs):
                return found
            recovered.append(Worker(case, f"{label}-recover{len(recovered)}", "--role",
                                    "tasks", "--idle-exit", "1"))
            recovered[-1].exited()
            return None

        found = case.wait(f"the {label} holds", recover)
        return {run: found[run] for run in runs}

    def state(self, run):
        return json.loads(self.target(f"inspect {run}", "deploy", "inspect", "--run-id", run,
                                      "--target", "shared"))["state"]

    def held_at(self, run):
        return run in self.holds()

    def dump(self):
        """Row counts of what an evaluation or a submission would write."""
        return [self.case.count(table, "1=1") for table in
                ("automation_evaluation", "automation_request", "resolution", "run")]


def refusals(journey):
    # 0. Plans the project file refuses, with the file and line; nothing is
    # applied, and the valid project is planned after them.
    case = journey.case
    case.flow("deploy", "init")
    out = case.root / "refused-plan.json"
    for settings, extra, where, message in REFUSED:
        journey.project.write_text(journey.base + settings)
        if extra:
            case.flow_file(extra, GUARD)
        done = subprocess.run([case.journey.flow, "project", "plan", "--out", str(out)],
                              cwd=case.project, env=case.env, capture_output=True, text=True,
                              check=False)
        stderr = done.stderr
        require(done.returncode == 2 and message in stderr,
                f"refused plan {message}: exit {done.returncode}: {stderr}")
        require(where is None or where in stderr, f"{message}: no {where}LINE in {stderr}")
        if where is not None:
            line = stderr.split(where, 1)[1].split(":", 1)[0]
            require(line.isdigit(), f"{message}: no line number in {stderr}")
        if extra:
            (case.project / "flows" / f"{extra}.py").unlink()
        require(not out.exists(), f"a refused plan was written: {message}")
    journey.project.write_text(journey.base + SETTINGS)
    print("refusals: a missing allow, an unknown action, reconcile_completion, settings for "
          "no evaluator and an evaluator of an evaluator flow were refused at plan")


def held(journey):
    # 1. Six held runs, a dry run that writes nothing and a refused hand run.
    case = journey.case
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
                and sorted(journey.lines("loads.log")) == ["r1", "r5"]
                and all(journey.state(run) == "succeeded" for run in ("r1", "r5")))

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
                and sorted(journey.lines("loads.log")) == ["r1", "r5", "r6"]
                and journey.state("r6") == "succeeded")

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


def stop(*workers):
    for worker in workers:
        if worker.process.poll() is None:
            worker.kill()


def max_actions(journey):
    # 5. max-actions (default 1) refuses a second automatic action on the
    # task once its released load was lost again.
    case = journey.case
    (journey.files / "decide" / "r7").write_text("non_start")
    first = journey.make_holds("orders", ["r7"], "r7")["r7"]
    # The stall stays: the released load stalls again and its worker is lost.
    (journey.files / "stall" / "r7").write_text("")
    (journey.files / "started" / "r7").unlink(missing_ok=True)
    automation = Worker(case, "r7-automation", "--role", "automation")
    doomed = Worker(case, "r7-lost", "--role", "tasks", "--lease-ms", "1000")
    case.wait("r7 resolved and its load stalled again", lambda: (
        journey.decisions("r7") == [("resolved", None)]
        and (journey.files / "started" / "r7").exists()), doomed, automation)
    freeze_kill(doomed.process)
    (journey.files / "stall" / "r7").unlink()
    recovered = []

    def again():
        found = journey.holds().get("r7")
        if found and found["epoch"] > first["epoch"]:
            return found
        recovered.append(Worker(case, f"r7-again{len(recovered)}", "--role", "tasks",
                                "--idle-exit", "1"))
        recovered[-1].exited()
        return None

    later = case.wait("the second hold of r7", again)
    worker = Worker(case, "r7-evaluating", "--role", "tasks")
    case.wait("the evaluation of the second hold", lambda: len(journey.decisions("r7")) == 2,
              worker, automation)
    require(journey.decisions("r7") == [("resolved", None), ("resolution_refused", "max_actions")],
            f"r7: {journey.decisions('r7')}")
    shown = journey.inspect("r7", later["epoch"])
    require(shown["hold"]["state"] == "open" and shown["resolutions"] == []
            and shown["invocation"]["state"] == "held", f"r7 again: {shown}")
    require("r7" not in journey.lines("loads.log"), "a lost load of r7 finished")
    journey.resolve("r7", later["epoch"])
    stop(automation, worker)
    print("max-actions: the second automatic action on r7's load was refused max_actions")


def audited(journey):
    # 6. A second evaluator allowed every offered action, one evaluation at a
    # time: bounded context, the operator's refusals, failed bodies,
    # hold_closed.
    case = journey.case
    case.flow_file("audit", AUDIT.format(root=str(journey.files)))
    case.flow_file("wide", WIDE_BODY.format(root=str(journey.files)))
    journey.project.write_text(journey.base + SETTINGS + WIDE_SETTINGS.format(paused=""))
    case.apply()
    runs = ["w0", "w1", "w2", "w3", "w4", "w5", "w9"]
    words = {"w1": "release", "w2": "bare_non_start", "w3": "repeat", "w4": "raise",
             "w5": "requests"}
    for run, word in words.items():
        (journey.files / "decide" / run).write_text(word)
    pad = "x" * 3500
    holds = journey.make_holds("audit", runs, "audit", {"w1": ("--param", f"pad={pad}")})
    # The run of w3 is cancelled: no repeat of it may be authorised.
    journey.target("cancel w3", "cancel", "--run-id", "w3", "--target", "shared")
    # Operator first, for the refusals the evaluator must mirror: the
    # operator's refused word (conflict, invalid, stale) for each.
    told = {}
    for run, action, extra in (("w1", "release-exclusion", ("--evidence", "sha256:" + "0" * 64)),
                               ("w2", "established-non-start", ()),
                               ("w3", "authorise-repeat",
                                ("--risk", "possible_overlap_and_duplicate_effects"))):
        told[run] = journey.refusal(run, holds[run]["epoch"], action, extra)
    # An operator may not act as an evaluator.
    journey.resolve("w0", holds["w0"]["epoch"], code=2, error="RESOLUTION_ACTOR_RESERVED",
                    actor=f"evaluator:{WIDE}")
    require(journey.inspect("w0", holds["w0"]["epoch"])["resolutions"] == [],
            "the refused evaluator actor recorded a resolution")
    # Every body waits at its gate, so the first dispatched evaluation holds
    # the flow's one active run and every other request waits for dispatch.
    for run in runs:
        (journey.files / "gate" / run).write_text("")
    automation = Worker(case, "wide-automation", "--role", "automation")
    worker = Worker(case, "wide-tasks", "--role", "tasks")
    case.wait("one request per audit hold", lambda: len(journey.wide()["requests"]) == len(runs),
              automation)
    first = case.wait("the first audit evaluation", lambda: [
        run for run in runs if (journey.files / "evaluating" / run).exists()], worker)
    require(len(first) == 1, f"more than one evaluator ran at once: {first}")
    closed = "w9" if first != ["w9"] else "w0"
    # The hold is closed while its request waits: it is never evaluated.
    journey.resolve(closed, holds[closed]["epoch"])
    for run in runs:
        (journey.files / "gate" / run).unlink()
    done = [run for run in runs if run != closed]
    case.wait("the audit evaluations",
              lambda: all(journey.wide_decisions(run) for run in done)
              and journey.wide_requests()[closed]["state"] == "skipped",
              worker, automation)
    request = journey.wide_requests()[closed]
    require((request["reason"], request["run"]) == ("hold_closed", None),
            f"the closed hold's request: {request}")
    require(closed not in journey.lines("wide.log"), f"{closed} was evaluated after it closed")
    expected = {"w0": ("no_action", None), "w9": ("no_action", None),
                "w1": ("resolution_refused", None),
                "w2": ("resolution_refused", None),
                "w3": ("resolution_refused", None),
                "w4": ("failed", None), "w5": ("failed", None)}
    for run in done:
        result, word = expected[run]
        found = journey.wide_decisions(run)
        require(len(found) == 1 and found[0][0] == result, f"{run}: {found}")
        if result == "resolution_refused":
            # The evaluator's word is the one the operator was refused with.
            said = found[0][1]
            require(said == told[run] and word in (None, said),
                    f"{run}: the evaluator was refused {said}, the operator: {told[run]}")
        shown = journey.inspect(run, holds[run]["epoch"])
        require(shown["hold"]["state"] == "open" and shown["resolutions"] == []
                and shown["invocation"]["state"] == "held", f"{run}: {shown}")
    # The bounded context: w1's 3500-byte parameter is dropped, and the
    # context the body read is the one rflow recovery context prints.
    read = json.loads((journey.files / "contexts" / "w1").read_text())
    shown = case.flow("recovery", "context", "--run", "w1", "--task", "load", "--epoch",
                      str(holds["w1"]["epoch"]), "--evaluator", WIDE)
    printed = shown.get("context", shown)
    require(read == printed, f"the body read {read}, context printed {printed}")
    require(len(json.dumps(read, separators=(",", ":")).encode()) <= 4096
            and pad not in json.dumps(read) and read["hold"]["run"] == "w1",
            f"the context is not bounded: {len(json.dumps(read))} bytes")
    small = json.loads((journey.files / "contexts" / "w4").read_text())
    require(small["run_context"]["params"]["name"] == "w4", f"context: {small}")
    # The holds the evaluator left stay held until the operator decides:
    # more passes run no load of them and ask about none of them again.
    stop(worker)
    Worker(case, "wide-idle", "--role", "tasks", "--idle-exit", "3").exited()
    left = sorted(done)
    require(sorted(r for r in journey.holds() if r.startswith("w")) == left,
            f"open audit holds: {journey.holds()}")
    require(journey.lines("audits.log") == [], f"a held load ran: {journey.lines('audits.log')}")
    require(len(journey.wide()["requests"]) == len(runs), "an audit hold was asked about twice")
    stop(automation)
    for run in left:
        journey.resolve(run, holds[run]["epoch"])
    print(f"audit: the operator's and the evaluator's refusals: {told}")
    print("audit: bounded context; the evaluator was refused with the operator's word; failed "
          "and sensor-shaped bodies left the hold; a hold closed before dispatch was skipped; "
          "held loads never ran before a resolution")


def evaluation_reason(run):
    return f"the journey recorded that {run} never started its body"


def resolved(journey):
    """R32-AU11-2 and, on PostgreSQL, step 7: w6 and w7 are resolved by the
    evaluator with their reason and evidence digest; on PostgreSQL their
    completions are lost before and after COMMIT."""
    case = journey.case
    for run, how in (("w6", "commit"), ("w7", "acknowledgement")):
        (journey.files / "decide" / run).write_text("non_start")
        hold = journey.make_holds("audit", [run], run)[run]
        gate = CommitGate(case.journey, DATABASE, SCHEMA, "resolution") if case.postgres else None
        try:
            automation = Worker(case, f"{run}-automation", "--role", "automation")
            # A short lease only for the worker that is killed, so its lost
            # attempt lapses soon; a short lease on a surviving worker can
            # lapse on a loaded host and re-run the evaluator legitimately.
            lease = ("--lease-ms", "1000") if gate is not None else ()
            worker = Worker(case, f"{run}-tasks", "--role", "tasks", *lease)
            if gate is not None:
                pid = gate.waiting(f"{run} at COMMIT", worker.process)
                freeze_kill(worker.process)
                if how == "commit":
                    gate.lose_commit(pid)
                else:
                    gate.lose_acknowledgement(pid)
        finally:
            if gate is not None:
                gate.close()
        if gate is not None:
            record = journey.inspect(run, hold["epoch"])["resolutions"]
            require(len(record) == (1 if how == "acknowledgement" else 0),
                    f"{run}: after the lost {how}: {record}")
            before = journey.lines("wide.log").count(run)
            worker = Worker(case, f"{run}-after", "--role", "tasks")
        # The load's log line is written inside its body: the run is
        # finished only once its completion committed. Stopping the worker
        # before then would lose that attempt and hold the run again.
        case.wait(f"{run} resolved and its load run",
                  lambda: journey.wide_decisions(run) and run in journey.lines("audits.log")
                  and journey.state(run) == "succeeded", worker, automation)
        if gate is not None:
            again = journey.lines("wide.log").count(run) - before
            require(again == (1 if how == "commit" else 0),
                    f"{run}: after the lost {how} the evaluator ran {again} more times")
        stop(worker)
        Worker(case, f"{run}-idle", "--role", "tasks", "--idle-exit", "3").exited()
        stop(automation)
        require(journey.wide_decisions(run) == [("resolved", None)],
                f"{run}: {journey.wide_decisions(run)}")
        record = journey.inspect(run, hold["epoch"])["resolutions"]
        require(len(record) == 1 and record[0]["actor"] == f"evaluator:{WIDE}"
                and record[0]["action"] == "established_non_start"
                and str(record[0].get("evidence")).startswith("sha256:")
                and record[0].get("explanation") == evaluation_reason(run), f"{run}: {record}")
        require(journey.lines("audits.log").count(run) == 1, f"{run}'s load ran other than once")
        evaluation = next(e for e in journey.wide()["evaluations"]
                          if e["result"] == "resolved"
                          and e["explanation"]["hold"]["run"] == run)["explanation"]
        require(evaluation["reason"] == evaluation_reason(run)
                and evaluation["actor"] == f"evaluator:{WIDE}"
                and str(evaluation["digest"]).startswith("sha256:"),
                f"{run}: the recorded resolution: {evaluation}")
    print("resolved: the evaluator's resolutions carry their reason and evidence digest"
          + ("; a lost commit recorded nothing and the evaluator ran once more; a lost "
             "acknowledgement recorded one resolution and nothing ran again"
             if case.postgres else ""))


def paused(journey):
    """Paused through the project file while its body runs: the action is
    refused ``paused`` and applies nothing."""
    case = journey.case
    (journey.files / "decide" / "w8").write_text("abandon")
    (journey.files / "gate" / "w8").write_text("")
    hold = journey.make_holds("audit", ["w8"], "w8")["w8"]
    automation = Worker(case, "w8-automation", "--role", "automation")
    worker = Worker(case, "w8-tasks", "--role", "tasks")
    case.wait("the w8 evaluation", lambda: (journey.files / "evaluating" / "w8").exists(),
              worker, automation)
    journey.project.write_text(journey.base + SETTINGS
                               + WIDE_SETTINGS.format(paused="      paused: true\n"))
    case.apply()
    listed = {e["name"]: e["state"] for e in case.flow("recovery", "evaluators")["evaluators"]}
    require(listed[WIDE] == "paused", f"evaluators: {listed}")
    (journey.files / "gate" / "w8").unlink()
    case.wait("the paused evaluation", lambda: journey.wide_decisions("w8"), worker)
    require(journey.wide_decisions("w8") == [("resolution_refused", "paused")],
            f"w8: {journey.wide_decisions('w8')}")
    shown = journey.inspect("w8", hold["epoch"])
    require(shown["hold"]["state"] == "open" and shown["resolutions"] == []
            and shown["invocation"]["state"] == "held", f"w8: {shown}")
    stop(worker, automation)
    journey.resolve("w8", hold["epoch"])
    print("paused: an evaluator paused while its body ran applied nothing")


RETENTION = """\
retention:
  runs: {keep-last: 1}
  automation:
    requests: {keep-for: 30d}
"""


def retained(journey):
    """Step 9 (R32-AU08-4): an evaluator's request is its deduplication
    record: it stays while its evaluator run exists, while the held run it
    names exists, and for requests.keep-for once both are gone."""
    case = journey.case
    # Resumed through the project file (paused: false; dropping the key
    # leaves the evaluator as it is).
    journey.project.write_text(journey.base + SETTINGS
                               + WIDE_SETTINGS.format(paused="      paused: false\n")
                               + RETENTION)
    case.apply()
    listed = {e["name"]: e["state"] for e in case.flow("recovery", "evaluators")["evaluators"]}
    require(listed[WIDE] == "active", f"evaluators: {listed}")
    # Two more holds the evaluator declines: they stay held (a held run is
    # not terminal, so run retention keeps it), and only the newer one's
    # evaluator run is the flow's newest.
    journey.make_holds("audit", ["k1", "k2"], "k")
    automation = Worker(case, "k-automation", "--role", "automation")
    worker = Worker(case, "k-tasks", "--role", "tasks")
    case.wait("the k evaluations", lambda: all(
        ("no_action", None) in journey.wide_decisions(run) for run in ("k1", "k2")),
        worker, automation)
    stop(worker, automation)
    requests = journey.wide()["requests"]

    def exists(run):
        return case.count("run", f"run = '{run}'") == 1

    def expected():
        return {r["key"]: ("kept", "run_exists" if r["run"] and exists(r["run"])
                           else "upstream_exists" if exists(held_run(r)) else "keep_for")
                for r in requests}

    def explained():
        report = case.flow("retention", "explain-automation", WIDE, "--json")
        return {r["key"]: (r["state"], r["reason"]) for r in report["requests"]}

    before = expected()
    require(explained() == before and ("kept", "run_exists") in before.values(),
            f"before run retention: {explained()} != {before}")
    removed = case.flow("maintenance", "run", "--job", "retention.runs", "--json")
    [job] = removed["jobs"]
    require(job["removed"], f"retention.runs removed nothing: {job}")
    want = expected()
    require(explained() == want, f"after run retention: {explained()} != {want}")
    require({("kept", "upstream_exists"), ("kept", "keep_for")} <= set(want.values()),
            f"not every reason is shown: {want}")
    removed = case.flow("maintenance", "run", "--job", "retention.automation", "--json")
    [job] = removed["jobs"]
    require(not any(item.startswith(f"request:{WIDE}:") for item in job["removed"])
            and len(journey.wide()["requests"]) == len(requests),
            f"retention.automation removed an evaluator request: {job}")
    # With requests.keep-for: 1s each request kept only for the keep-for is
    # due once it finished more than a second ago, and goes; those whose
    # evaluator run or held run exists stay.
    journey.project.write_text(journey.project.read_text().replace("{keep-for: 30d}",
                                                                   "{keep-for: 1s}"))
    case.apply()
    lapsed = sorted(k for k, why in want.items() if why == ("kept", "keep_for"))
    case.wait("the keep-for passed",
              lambda: all(explained().get(k, ("",))[0] == "due" for k in lapsed))
    removed = case.flow("maintenance", "run", "--job", "retention.automation", "--json")
    [job] = removed["jobs"]
    gone = sorted(item.split(":", 2)[2] for item in job["removed"]
                  if item.startswith(f"request:{WIDE}:"))
    left = {k: why for k, why in want.items() if k not in lapsed}
    require(gone == lapsed and explained() == left,
            f"keep-for 1s: removed {gone}, kept {explained()}, expected {lapsed} then {left}")
    print("retained: the evaluator's requests stay while their run exists, while the held "
          "run exists (upstream_exists) and for requests.keep-for (keep_for), and go once the "
          "keep-for passed")


def run(case_journey, postgres):
    case = Case(case_journey, postgres, "recovery")
    try:
        journey = Journey(case)
        refusals(journey)
        holds = held(journey)
        automation, worker = decided(journey, holds)
        killed(journey, holds, automation, worker)
        stop(*case.started)
        max_actions(journey)
        audited(journey)
        resolved(journey)
        paused(journey)
        retained(journey)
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
