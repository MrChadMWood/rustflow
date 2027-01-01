"""Concurrent runs of one flow, and the opt-in active-run limit, from an exact
installed wheel.

    python3 -B tests/installed/run_concurrency.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey writes a project whose
target is a SQLite deployment or (``--postgres``) a disposable socket-only
PostgreSQL 16.4 deployment, with three flows: ``free`` (no limit),
``guarded`` (``max-active-runs: 1``, ``on-limit: skip``) and ``serial``
(``max-active-runs: 1``, ``on-limit`` defaulted to ``wait``). Through the
installed ``rflow``:

1. (R32-PC04-7) ``rflow project show`` reports ``max-active-runs`` as
   ``null`` and ``on-limit`` as ``wait`` (default) for ``free``, and the
   explicit values for the others; ``rflow project plan`` carries them.
   With ``on-limit: skip`` set on ``free`` without ``max-active-runs``,
   ``rflow project show`` and ``rflow project plan`` are refused (exit 2,
   naming the line and ``flows.settings.free.on-limit``), the plan writes no
   file and the deployment is unchanged;
2. (R32-PC04-9) before the project and its limit are applied, ``rflow run
   --target T guarded`` is refused with ``PROJECT_NOT_APPLIED`` and writes
   nothing; then ``rflow project apply``;
3. (R32-PC04-8) two ``rflow run --target T free`` processes started at
   once both start a run, with distinct generated run ids, and both finish;
   the two runs' tasks run at the same time (each waits for the other to
   start);
4. (R32-PC04-9) with one unfinished run of
   ``guarded`` (``deploy submit --flow``), ``rflow run --target T guarded``
   prints ``RUN_LIMIT_REACHED``, exits 3 and writes nothing (the full
   deployment dump is unchanged); once that run finished, it starts a run;
5. (R32-PC04-10) while the first ``rflow run --target T serial`` process
   runs its task, a second process creates its run, reports it waiting
   (``run_limit.waiting``; ``tasks explain`` gives the wait ``run_limit``)
   and starts none of its tasks; once the first finishes the second run
   runs to completion, never overlapping the first;
6. (R32-PC04-9) on the applied target, a changed ``max-active-runs`` of
   ``queue`` refuses ``rflow run --target T queue`` with
   ``PROJECT_NOT_APPLIED`` naming ``update flow queue``, writing nothing;
   with the limit restored the plan has no change;
7. (R32-PC04-11) ``queue`` (``max-active-runs: 2``, ``wait``, per run one
   task ``step`` held on a gate and ``report``, which reads its value): of
   four runs submitted in order the first two are
   admitted and the others wait (``ahead`` 2 and 3); a worker starts q1 and
   q2 and none of the others; the limit lowered to one and applied stops
   neither started task; with q2 finished, q1 alone still holds the limit.
   The worker is SIGKILLed inside q1's body (as a lost host); a later
   worker holds the lost attempt (``rflow recovery list``; ``rflow deploy
   status`` counts one held task and one blocked run; two ``rflow run
   --target T`` without FLOW, which touch none of q1's tasks, each exit 4
   with ``RUN_BLOCKED``, and once the hold is resolved one exits 0), and
   the held run still counts: q3 waits and starts nothing. Raised to two, q3 (first
   by creation), never q4, is admitted beside the held q1; q4 starts only
   after q3 ended. The operator then reconciles the held attempt on the
   project target (``rflow recovery resolve --target T --action
   reconcile-completion --value 7`` with evidence): q1's ``step`` succeeds
   with that value without its body running again, ``report`` receives it,
   and q1 finishes;
8. (R32-PC04-11) ``wide`` (``max-active-runs: 1``, forty roots and ``z``
   after the first): with w1 admitted and w2 waiting, one worker with a
   one-second idle exit finds w1's ``z`` behind w2's forty ready roots and
   runs w1 to the end, then w2; the runs never overlap.

On the PostgreSQL lane every worker and invocation is a separate process of
one deployment.

Every wait polls a condition, bounded by the processes that can make it
true.
"""

import argparse
import hashlib
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import time
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

SCHEMA = "rf_many"
DATABASE = "concurrency"
PROJECT = """\
version: 1
name: many
default-target: shared
targets:
  shared:
    backend: {backend}
flows:
  settings:
    guarded:
      max-active-runs: 1
      on-limit: skip
    serial:
      max-active-runs: 1
{queue}    wide:
      max-active-runs: 1
"""
# `free` with on-limit and no max-active-runs, appended under flows.settings.
ALONE = """\
    free:
      on-limit: skip
"""
QUEUE = """\
    queue:
      max-active-runs: {limit}
"""
# Each run's task marks its start and end, and holds until its run's gate
# file exists; the run is named by its `n` parameter.
QUEUED = """\
import time
from pathlib import Path

from rflow.local import run_context, task

MARKS = Path({marks!r})
GATES = Path({gates!r})


@task
def step():
    n = run_context().params["n"]
    with MARKS.open("a") as marks:
        marks.write(f"start {{n}}\\n")
    while not (GATES / n).exists():
        time.sleep(0.05)
    with MARKS.open("a") as marks:
        marks.write(f"end {{n}}\\n")
    return 1


@task(inputs={{"step": "step"}})
def report(step):
    return step * 10
"""
# Forty roots and `z` after the first: once the first run's roots finished,
# a second run's forty roots are ready before its `z`.
WIDE_HEAD = """\
from pathlib import Path

from rflow.local import run_context, task

MARKS = Path({marks!r})


def mark(name):
    with MARKS.open("a") as marks:
        marks.write(f"{{run_context().params['n']}} {{name}}\\n")
"""
WIDE_ROOT = """

@task
def r{n:02}():
    mark("r{n:02}")
    return {n}
"""
WIDE_Z = """

@task(after=["r00"])
def z():
    mark("z")
    return 0
"""
# Each run's task waits until the other run's task has started.
FREE = """\
import time
from pathlib import Path

from rflow.local import task

MARKS = Path({marks!r})


@task
def meet():
    with MARKS.open("a") as marks:
        marks.write("start\\n")
    while MARKS.read_text().count("start") < 2:
        time.sleep(0.05)
    return 1
"""
GUARDED = """\
from rflow.local import task


@task
def once():
    return 1
"""
# The first run's task holds until the gate file exists.
SERIAL = """\
import time
from pathlib import Path

from rflow.local import task

MARKS = Path({marks!r})
GATE = Path({gate!r})


@task
def step():
    with MARKS.open("a") as marks:
        marks.write("start\\n")
    while not GATE.exists():
        time.sleep(0.05)
    with MARKS.open("a") as marks:
        marks.write("end\\n")
    return 1
"""


class Invocation:
    """One ``rflow run --target`` process; its output goes to its own file."""

    def __init__(self, case, name, *args):
        directory = case.root / "invocations" / name
        directory.mkdir(parents=True)
        self.name = name
        self.output = (directory / "stdout").open("w+b")
        self.errors = (directory / "stderr").open("w+b")
        self.process = subprocess.Popen(
            [case.journey.flow, "run", "--target", "shared", *args],
            cwd=case.project, env=case.journey.env, stdin=subprocess.DEVNULL,
            stdout=self.output, stderr=self.errors, start_new_session=True,
        )
        case.started.append(self)

    def finish(self, code=0):
        """The JSON lines of the process, once it exited with `code`."""
        returned = self.process.wait()
        self.output.seek(0)
        self.errors.seek(0)
        stdout = self.output.read().decode("utf-8", errors="replace")
        stderr = self.errors.read().decode("utf-8", errors="replace")
        require(returned == code,
                f"{self.name}: expected exit {code}, got {returned}\n{stdout}\n{stderr}")
        return [json.loads(line) for line in stdout.splitlines() if line.startswith("{")], stderr


def submitted(lines):
    return next(line for line in lines if "action" in line)


def exited(lines):
    return next(line for line in lines if line.get("event") == "exited")


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "many"
        self.project = self.root / "project"
        (self.project / "flows").mkdir(parents=True)
        self.empty = self.root / "empty"
        self.empty.mkdir()
        self.started = []
        self.profile = self.root / "profile.json"
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            fields = {"backend": "postgres", "url": url, "schema": SCHEMA}
            backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
        else:
            self.database = self.root / "deployment.db"
            fields = {"backend": "sqlite", "path": str(self.database)}
            backend = f"{{sqlite: {json.dumps(str(self.database))}}}"
        self.profile.write_text(json.dumps({"version": 1, "namespace": "many", **fields}))
        self.profile.chmod(0o600)
        self.backend = backend
        self.write()
        self.free_marks = self.root / "free.marks"
        self.serial_marks = self.root / "serial.marks"
        self.gate = self.root / "serial.gate"
        (self.project / "flows" / "free.py").write_text(FREE.format(marks=str(self.free_marks)))
        (self.project / "flows" / "guarded.py").write_text(GUARDED)
        (self.project / "flows" / "serial.py").write_text(
            SERIAL.format(marks=str(self.serial_marks), gate=str(self.gate)))
        self.queue_marks = self.root / "queue.marks"
        self.gates = self.root / "gates"
        self.gates.mkdir()
        (self.project / "flows" / "queue.py").write_text(
            QUEUED.format(marks=str(self.queue_marks), gates=str(self.gates)))
        self.wide_marks = self.root / "wide.marks"
        (self.project / "flows" / "wide.py").write_text(
            WIDE_HEAD.format(marks=str(self.wide_marks))
            + "".join(WIDE_ROOT.format(n=n) for n in range(40)) + WIDE_Z)
        # Initialized once, so the concurrent first invocations find it.
        journey.command("deploy init", [journey.flow, "deploy", "init", "--profile",
                                        self.profile], cwd=self.empty)

    def command(self, label, *args, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=self.project,
                                    code=code, error=error)

    def flow(self, *args, code=0, error=None):
        stdout = self.journey.command(
            f"flow {' '.join(str(a) for a in args[:2])}",
            [self.journey.flow, *args, "--profile", self.profile],
            cwd=self.empty, code=code, error=error)
        return json.loads(stdout) if code == 0 and stdout.strip() else None

    def state(self, run):
        return self.flow("deploy", "inspect", "--run-id", run)["state"]

    def dump(self):
        """Every row of the deployment, in a stable order."""
        if self.postgres:
            return self.journey.command("pg_dump", [
                *self.journey.docker, "exec", self.journey.name, "pg_dump", "-h",
                "/run/rustflow", "-U", "postgres", "-d", DATABASE, "--data-only", "--schema",
                SCHEMA, "--no-owner"])
        connection = sqlite3.connect(self.database)
        try:
            return "\n".join(connection.iterdump())
        finally:
            connection.close()

    def write(self, queue_limit=2, extra=""):
        queue = QUEUE.format(limit=queue_limit) if queue_limit else ""
        (self.project / "rflow_project.yml").write_text(
            PROJECT.format(backend=self.backend, queue=queue) + extra)

    def apply(self, label):
        out = self.root / f"{label}.json"
        self.command(f"{label}: plan", "project", "plan", "--out", out, "--json")
        self.command(f"{label}: apply", "project", "apply", out, "--json")

    def wait(self, what, predicate, *processes):
        """Poll `predicate`; fail once every named process has exited."""
        while True:
            ended = bool(processes) and all(p.process.poll() is not None for p in processes)
            value = predicate()
            if value:
                return value
            require(not ended, f"every process exited before {what}")
            time.sleep(0.05)


def show(case):
    # 1. The setting and its default, in project show and project plan.
    settings = json.loads(case.command("project show", "project", "show", "--json"))
    flows = settings["settings"]["flows"]["settings"]
    found = {name: {field: (flows[name][field]["value"], flows[name][field]["origin"])
                    for field in ("max-active-runs", "on-limit")} for name in flows}
    require(found == {
        "free": {"max-active-runs": (None, "default"), "on-limit": ("wait", "default")},
        "guarded": {"max-active-runs": (1, "explicit"), "on-limit": ("skip", "explicit")},
        "serial": {"max-active-runs": (1, "explicit"), "on-limit": ("wait", "default")},
        "queue": {"max-active-runs": (2, "explicit"), "on-limit": ("wait", "default")},
        "wide": {"max-active-runs": (1, "explicit"), "on-limit": ("wait", "default")},
    }, f"project show: {found}")
    out = case.root / "plan.json"
    case.command("project plan", "project", "plan", "--out", out, "--json")
    plan = json.loads(out.read_text())
    text = json.dumps(plan)
    require('"max-active-runs"' in text and '"on-limit"' in text, "the plan omits the limit")

    # on-limit without max-active-runs is refused, and nothing is written.
    before = case.dump()
    case.write(extra=ALONE)
    # ALONE's on-limit is the file's last line.
    line = len((case.project / "rflow_project.yml").read_text().splitlines())
    refusal = (f"rflow_project.yml:{line}: flows.settings.free.on-limit applies only with "
               "max-active-runs")
    case.command("project show, on-limit alone", "project", "show", "--json",
                 code=2, error=refusal)
    alone = case.root / "alone.json"
    case.command("project plan, on-limit alone", "project", "plan", "--out", alone, "--json",
                 code=2, error=refusal)
    require(not alone.exists(), "a refused plan wrote its file")
    require(case.dump() == before, "a refused project wrote rows")
    case.write()
    return out


def unlimited(case):
    # 3. Two invocations at once: two runs with distinct ids, both finish.
    first = Invocation(case, "free-1", "free")
    second = Invocation(case, "free-2", "free")
    runs = []
    for invocation in (first, second):
        lines, _ = invocation.finish()
        reply = submitted(lines)
        require(reply["action"] == "started" and "run_limit" not in reply,
                f"{invocation.name}: {reply}")
        runs.append(reply["run"])
    require(len(set(runs)) == 2, f"the runs share an id: {runs}")
    for run in runs:
        require(case.state(run) == "succeeded", f"run {run}: {case.state(run)}")
    require(case.free_marks.read_text().count("start") == 2, "the tasks did not both run")


def not_applied(case, plan):
    # 2. A limit the deployment has not applied is refused.
    before = case.dump()
    case.command("run --target before apply", "run", "--target", "shared", "guarded",
                 code=2, error="PROJECT_NOT_APPLIED")
    require(case.dump() == before, "a refused run --target wrote rows")
    applied = json.loads(case.command("project apply", "project", "apply", plan, "--json"))
    require(applied["generation"] >= 1, f"apply: {applied}")


def skip(case):
    # 4. At the limit, skip starts nothing, says so and exits 3.
    held = case.flow("deploy", "submit", "--flow", "guarded", "--run-id", "held")
    require(held["run"] == "held" and held["run_limit"]["ahead"] == 0, f"submit: {held}")
    case.flow("deploy", "submit", "--flow", "guarded", "--run-id", "second", code=3,
              error="RUN_LIMIT_REACHED")
    before = case.dump()
    stdout = case.command("run --target at the limit", "run", "--target", "shared", "guarded",
                          code=3, error="RUN_LIMIT_REACHED")
    reply = json.loads(stdout)
    require(reply["action"] == "skipped" and reply["code"] == "RUN_LIMIT_REACHED"
            and reply["flow"] == "guarded", f"skipped: {reply}")
    require(case.dump() == before, "a skipped run --target wrote rows")
    # Replaying the unfinished run is never refused, and writes nothing.
    replayed = case.flow("deploy", "submit", "--flow", "guarded", "--run-id", "held")
    require(replayed["run"] == "held" and case.dump() == before, f"replay: {replayed}")
    invocation = Invocation(case, "guarded-drain")  # no FLOW: works on `held`
    invocation.finish()
    require(case.state("held") == "succeeded", f"held: {case.state('held')}")
    lines, _ = Invocation(case, "guarded-next", "guarded").finish()
    reply = submitted(lines)
    require(reply["action"] == "started" and reply["run_limit"]["waiting"] is False
            and reply["run_limit"]["on_limit"] == "skip", f"after the limit: {reply}")
    require(case.state(reply["run"]) == "succeeded", "the run after the limit did not finish")


def wait(case):
    # 5. The second run waits for the first, first come by creation.
    first = Invocation(case, "serial-1", "serial")
    case.wait("the first serial task to start",
              lambda: case.serial_marks.exists() and "start" in case.serial_marks.read_text(),
              first)
    lines, _ = Invocation(case, "serial-2", "serial").finish()
    reply = submitted(lines)
    require(reply["action"] == "started" and reply["run_limit"]["waiting"] is True
            and reply["run_limit"]["ahead"] == 1, f"waiting run: {reply}")
    require(exited(lines)["claimed"] == 0, f"the waiting run's worker claimed: {lines}")
    second = reply["run"]
    explained = case.flow("tasks", "explain", "--run-id", second, "--task", "step")
    waits = [guard["verdict"].get("wait", {}) for worker in explained["workers"]
             for guard in worker["guards"]]
    require(any(w.get("reason") == "run_limit" and w.get("flow") == "serial" for w in waits),
            f"tasks explain: {explained}")
    require(case.serial_marks.read_text() == "start\n", "the second run started early")
    case.gate.write_text("open")
    first.finish()
    # Whichever worker is still running takes the second run; a later
    # invocation continues it otherwise.
    if case.state(second) != "succeeded":
        Invocation(case, "serial-drain").finish()
    require(case.state(second) == "succeeded", f"second serial run: {case.state(second)}")
    require(case.serial_marks.read_text() == "start\nend\nstart\nend\n",
            f"the serial runs overlapped: {case.serial_marks.read_text()!r}")


def changed_limit(case):
    # 4b. A changed limit the applied target has not applied is refused,
    # naming the flow's update, and writes nothing.
    case.write(queue_limit=3)
    before = case.dump()
    for expected in ("PROJECT_NOT_APPLIED", "update flow queue"):
        case.command(f"run --target with an unapplied limit ({expected})", "run", "--target",
                     "shared", "queue", code=2, error=expected)
    require(case.dump() == before, "a refused run --target wrote rows")
    case.write()
    out = case.root / "unchanged.json"
    case.command("plan the applied limit", "project", "plan", "--out", out, "--json")
    require(json.loads(out.read_text())["changes"] == 0, "the restored limit is a change")


class Worker:
    """One background ``rflow worker`` on the profile."""

    def __init__(self, case, name, *options):
        directory = case.root / "workers" / name
        directory.mkdir(parents=True)
        self.name = name
        self.output = (directory / "stdout").open("w+b")
        self.errors = (directory / "stderr").open("w+b")
        self.process = subprocess.Popen(
            [case.journey.flow, "worker", "--profile", case.profile, "--logical-id", name,
             "--no-maintenance", *options],
            cwd=case.empty, env=case.journey.env, stdin=subprocess.DEVNULL,
            stdout=self.output, stderr=self.errors, start_new_session=True)
        case.started.append(self)

    def finish(self, code=0):
        returned = self.process.wait()
        self.output.seek(0)
        self.errors.seek(0)
        require(returned == code, f"{self.name}: exit {returned}: "
                f"{self.errors.read().decode('utf-8', errors='replace')}")

    def kill(self):
        """SIGKILL the command and every process under it, as a lost host.
        The native worker runs in its own session and task bodies in their
        own process groups, so the tree is followed by parent; each process
        found is stopped first, so none forks or is reparented away."""
        tree = {self.process.pid}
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
        self.process.wait()


def admission(case):
    # 6. (PC04-11) First come by creation, a lowered limit stops no started
    # run, and a held run counts as active.
    def submit(n):
        return case.flow("deploy", "submit", "--flow", "queue", "--run-id", n, "--param",
                         f"n={n}")

    def marks():
        return case.queue_marks.read_text().splitlines() if case.queue_marks.exists() else []

    replies = [submit(n) for n in ("q1", "q2", "q3", "q4")]
    require([(r["run_limit"]["ahead"], r["run_limit"]["waiting"]) for r in replies]
            == [(0, False), (1, False), (2, True), (3, True)], f"admission: {replies}")
    first = Worker(case, "first", "--slots", "4", "--idle-exit", "600", "--lease-ms", "3000")
    case.wait("q1 and q2 to start", lambda: {"start q1", "start q2"} <= set(marks()), first)
    require(sorted(marks()) == ["start q1", "start q2"], f"a waiting run started: {marks()}")
    # Lowering the limit to one stops neither started run.
    case.write(queue_limit=1)
    case.apply("lower the limit")
    states = [case.flow("deploy", "inspect", "--run-id", n)["tasks"]["step"]["state"]
              for n in ("q1", "q2")]
    require(first.process.poll() is None and states == ["running", "running"],
            f"a lowered limit stopped a started run: {states}")
    (case.gates / "q2").write_text("")
    case.wait("q2 to finish", lambda: case.state("q2") == "succeeded", first)
    require(case.flow("deploy", "submit", "--flow", "queue", "--run-id", "q3", "--param",
                      "n=q3")["run_limit"]["waiting"], "q3 was admitted beside q1")
    # q1's worker is lost inside its body: its attempt is held, and still
    # counts.
    first.kill()

    def holds():
        return [h for h in case.flow("recovery", "list")["holds"] if h["run"] == "q1"]

    recovered = []

    def recover():
        found = holds()
        if found:
            return found
        recovered.append(Worker(case, f"recover{len(recovered)}", "--idle-exit", "1"))
        recovered[-1].finish()
        return None

    (hold,) = case.wait("q1's hold", recover)
    pending = case.flow("deploy", "status")["pending"]
    require(pending["held"] == 1 and pending["blocked_runs"] == 1,
            f"deploy status does not count the hold: {pending}")
    # Every later scheduled-job invocation reports the hold, also one
    # that touches none of q1's tasks, until it is resolved.
    for attempt in ("first", "second"):
        out = case.command(f"run --target with a hold ({attempt})", "run", "--target", "shared",
                           code=4, error="RUN_BLOCKED")
        lines = [json.loads(line) for line in out.splitlines() if line.startswith("{")]
        reported = next(line for line in lines if line.get("event") == "exited")
        require(reported["pending"]["blocked_runs"] == 1 and reported["claimed"] == 0,
                f"run --target with a hold ({attempt}): {reported}")
    held = case.flow("deploy", "inspect", "--run-id", "q1")["tasks"]["step"]["state"]
    require(held.startswith("held") and "start q3" not in marks(),
            f"q3 started beside a held run ({held}): {marks()}")
    replay = case.flow("deploy", "submit", "--flow", "queue", "--run-id", "q3", "--param",
                       "n=q3")["run_limit"]
    require(replay["waiting"] and replay["ahead"] >= 1, f"the held run did not count: {replay}")
    # At two, the earlier waiting run (q3), never q4, is admitted beside q1.
    case.write(queue_limit=2)
    case.apply("raise the limit")
    second = Worker(case, "second", "--slots", "4", "--idle-exit", "600")
    case.wait("q3 to start", lambda: "start q3" in marks(), second)
    q4 = case.flow("deploy", "submit", "--flow", "queue", "--run-id", "q4", "--param",
                   "n=q4")["run_limit"]
    require("start q4" not in marks() and q4["waiting"], f"q4 overtook q3: {marks()} {q4}")
    (case.gates / "q3").write_text("")
    (case.gates / "q4").write_text("")
    case.wait("q4 to finish", lambda: case.state("q4") == "succeeded", second)
    order = marks()
    require(order.index("end q3") < order.index("start q4"), f"q3 and q4 overlapped: {order}")
    second.process.send_signal(signal.SIGTERM)
    second.finish()
    # The operator reconciles the held attempt with its value, on the
    # project target: the run finishes from that value and the body (which
    # the open gate would let through) does not run again.
    (case.gates / "q1").write_text("")
    before = marks()
    evidence = "sha256:" + hashlib.sha256(b"q1's step returned 7").hexdigest()
    resolved = json.loads(case.command(
        "recovery resolve --target", "recovery", "resolve", "--target", "shared", "--run",
        "q1", "--task", "step", "--epoch", str(hold["epoch"]), "--action",
        "reconcile-completion", "--value", "7", "--evidence", evidence, "--actor", "operator",
        "--explanation", "the lost body had returned 7"))
    require(resolved["resolution"]["action"] == "reconcile_completion",
            f"reconcile-completion on the target: {resolved}")
    Worker(case, "after", "--idle-exit", "1").finish()
    report = case.flow("deploy", "inspect", "--run-id", "q1")
    require(report["state"] == "succeeded" and report["tasks"]["step"]["value"] == 7
            and report["tasks"]["report"]["value"] == 70 and marks() == before
            and before.count("start q1") == 1 and "end q1" not in before,
            f"q1 after the reconciliation: {report}; marks {marks()}")
    # Resolved, the scheduled-job command exits 0 again.
    out = case.command("run --target once resolved", "run", "--target", "shared")
    lines = [json.loads(line) for line in out.splitlines() if line.startswith("{")]
    reported = next(line for line in lines if line.get("event") == "exited")
    require(reported["pending"]["blocked_runs"] == 0, f"after the resolution: {reported}")


def wide(case):
    # 7. (PC04-11) A waiting run's ready work never hides an admitted run's.
    first = case.flow("deploy", "submit", "--flow", "wide", "--run-id", "w1", "--param",
                      "n=w1")
    second = case.flow("deploy", "submit", "--flow", "wide", "--run-id", "w2", "--param",
                       "n=w2")
    require(not first["run_limit"]["waiting"] and second["run_limit"]["waiting"],
            f"wide admission: {first} {second}")
    # One worker with a one-second idle exit: if the waiting run's forty
    # ready roots hid w1's `z`, it would exit with w1 unfinished.
    Worker(case, "wide", "--slots", "4", "--idle-exit", "1").finish()
    require(case.state("w1") == "succeeded" and case.state("w2") == "succeeded",
            f"wide: {case.state('w1')} {case.state('w2')}")
    lines = case.wide_marks.read_text().splitlines()
    runs = [line.split()[0] for line in lines]
    require(runs == ["w1"] * 41 + ["w2"] * 41 and "w1 z" in lines,
            f"the runs overlapped: {lines}")


def run(journey, postgres):
    case = Case(journey, postgres)
    try:
        plan = show(case)
        not_applied(case, plan)
        unlimited(case)
        skip(case)
        changed_limit(case)
        wait(case)
        admission(case)
        wide(case)
    finally:
        for invocation in case.started:
            if invocation.process.poll() is None:
                if isinstance(invocation, Worker):
                    invocation.kill()
                else:
                    os.killpg(invocation.process.pid, 9)
                    invocation.process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true",
                        help="use the socket-only PostgreSQL fixture")
    parser.add_argument("--image", default="postgres:16.4",
                        help="cached image for the PostgreSQL fixture")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-many-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker") if args.postgres else None
            if args.postgres:
                require(docker is not None, "the PostgreSQL fixture needs Docker")
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                        "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(wheel)
            with journey.server(args.image) if args.postgres else nullcontext():
                run(journey, args.postgres)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration) as error:
        print(f"FAIL installed run concurrency ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed run concurrency ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
