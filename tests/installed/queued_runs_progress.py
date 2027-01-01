"""Queued runs and restricted workers keep making progress, and concurrent
workers share one deployment's work, from an exact installed wheel.

    python3 -B tests/installed/queued_runs_progress.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey writes a project whose
target is a SQLite deployment or (``--postgres``) a disposable socket-only
PostgreSQL 16.4 deployment, and through the installed ``rflow``:

1. ``queue``, a four-task flow (``start``, then ``left`` and ``right``, then
   ``finish``) with ``max-active-runs: 1`` and ``on-limit: wait``, its tasks
   members of a two-slot named limit ``pool``: 34 runs are submitted
   (``rflow deploy submit --flow``), so 33 wait behind the first, one more
   than the 32 candidates one claim transaction examines. Two ``rflow run
   --target T --slots 4 --max-items 6`` invocations one after the other each
   claim six tasks (the second is not an idle exit with work left; its
   ``exited`` event's ``pending`` counts the waiting runs' ready roots and
   nothing held). A third ``rflow run --target T --slots 4`` drains the
   backlog. The first body it runs tells the journey so through a FIFO and
   blocks on another, so the worker provably holds a claimed attempt while
   the journey submits one more run: the submission is accepted, answers
   that it waits and joins the end of the queue, and only then is the body
   released. The worker loses no attempt, and
   with a last ``rflow run`` every task is claimed exactly once, leaving
   ``pending`` all zero there and in ``rflow deploy status``. Every run
   succeeds, one run after another in creation order, never two at once;
2. ``wide``, one run of 520 ready roots and ``z``, more than the 512 tasks
   one claim transaction passes over as ineligible: ``rflow run --target T
   --allow-task z`` claims ``z`` behind the 520 tasks it may not run, which
   stay ready; two ``rflow run --target T --slots 8`` processes started
   together then share the 520 ready roots, claiming each exactly once
   between them with no attempt lost or recovered.

Each task body appends to a log the journey reads afterwards (one
``O_APPEND`` write per line, so concurrent bodies interleave whole lines in
the order they ran). The log is the journey's own witness of what executed:
a body that ran twice, or two runs whose bodies interleaved, shows there
even if the deployment recorded one attempt. The journey then requires the
deployment's records to tell the same story: ``rflow deploy inspect`` gives
every task ``succeeded`` with the one attempt number its body read from
``run_context()``, and ``rflow runs list --newest`` lists the runs
succeeded in the creation order the bodies ran in.

Every wait is the exit of a process this journey started, or a FIFO a task
body of such a process opens; none is a time.
"""

import argparse
import json
import os
import select
import shutil
import subprocess
import sys
import tempfile
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

SCHEMA = "rf_queued"
DATABASE = "queued"
RUNS = 34
ROOTS = 520
PROJECT = """\
version: 1
name: queued
default-target: shared
targets:
  shared:
    backend: {backend}
flows:
  settings:
    queue:
      max-active-runs: 1
      on-limit: wait
limits:
  pool:
    slots: 2
    tasks: [queue.start, queue.left, queue.right, queue.finish]
"""
# Each body appends a line when it starts (with its attempt number) and one
# when it ends, each in one O_APPEND write, so the order and the overlap of
# runs can be checked across worker processes. The one body that finds and
# removes the ARMED file writes a line to the SIGNAL FIFO and blocks reading
# the GATE FIFO until the journey has opened and closed it.
QUEUE = """\
import os
from pathlib import Path

from rflow.local import run_context, task

MARKS = Path({marks!r})
ARMED = MARKS.with_name("armed")
SIGNAL = MARKS.with_name("signal")
GATE = MARKS.with_name("gate")


def mark(name):
    context = run_context()
    fd = os.open(MARKS, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
    try:
        os.write(fd, f"start {{context.run}} {{name}} {{context.attempt}}\\n".encode())
        try:
            ARMED.unlink()
        except FileNotFoundError:
            pass
        else:
            with open(SIGNAL, "w") as fifo:
                fifo.write("held\\n")
            with open(GATE) as fifo:
                fifo.read()
        os.write(fd, f"end {{context.run}} {{name}} {{context.attempt}}\\n".encode())
    finally:
        os.close(fd)
    return 1


@task
def start():
    return mark("start")


@task(after=["start"])
def left():
    return mark("left")


@task(after=["start"])
def right():
    return mark("right")


@task(after=["left", "right"])
def finish():
    return mark("finish")
"""
WIDE_HEAD = """\
import os

from rflow.local import run_context, task


def mark(value):
    context = run_context()
    fd = os.open({marks!r}, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
    try:
        os.write(fd, f"{{context.task}} {{context.attempt}}\\n".encode())
    finally:
        os.close(fd)
    return value
"""
WIDE_ROOT = """

@task
def m{n:03}():
    return mark({n})
"""
WIDE_Z = """

@task
def z():
    return mark(0)
"""
IDLE = {"ready": 0, "oldest_ready_at_ms": None, "named_limit": 0, "not_before": 0,
        "waiting": 0, "running": 0, "deferred": 0, "held": 0, "blocked_runs": 0}


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "queued"
        self.project = self.root / "project"
        (self.project / "flows").mkdir(parents=True)
        self.empty = self.root / "empty"
        self.empty.mkdir()
        self.profile = self.root / "profile.json"
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            fields = {"backend": "postgres", "url": url, "schema": SCHEMA}
            backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
        else:
            database = self.root / "deployment.db"
            fields = {"backend": "sqlite", "path": str(database)}
            backend = f"{{sqlite: {json.dumps(str(database))}}}"
        self.profile.write_text(json.dumps({"version": 1, "namespace": "queued", **fields}))
        self.profile.chmod(0o600)
        (self.project / "rflow_project.yml").write_text(PROJECT.format(backend=backend))
        self.marks = self.root / "queue.marks"
        (self.project / "flows" / "queue.py").write_text(QUEUE.format(marks=str(self.marks)))
        for fifo in ("signal", "gate"):
            os.mkfifo(self.root / fifo, 0o600)
        self.wide_marks = self.root / "wide.marks"
        (self.project / "flows" / "wide.py").write_text(
            WIDE_HEAD.format(marks=str(self.wide_marks))
            + "".join(WIDE_ROOT.format(n=n) for n in range(ROOTS)) + WIDE_Z)
        journey.command("deploy init", [journey.flow, "deploy", "init", "--profile",
                                        self.profile], cwd=self.empty)
        out = self.root / "plan.json"
        self.command("project plan", "project", "plan", "--out", out, "--json")
        self.command("project apply", "project", "apply", out, "--json")

    def command(self, label, *args, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=self.project,
                                    code=code, error=error)

    def flow(self, *args):
        stdout = self.journey.command(
            f"flow {' '.join(str(a) for a in args[:2])}",
            [self.journey.flow, *args, "--profile", self.profile], cwd=self.empty)
        return json.loads(stdout)

    def run(self, label, *options):
        """One ``rflow run --target shared`` on the deployment's unfinished
        runs; its ``exited`` event."""
        return exited(self.command(label, "run", "--target", "shared", *options))

    def start(self, *options):
        return subprocess.Popen(
            [self.journey.flow, "run", "--target", "shared", *options], cwd=self.project,
            env=self.journey.env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True)

    def holding(self, label, *options, meanwhile):
        """One ``rflow run --target shared OPTIONS`` whose first ``queue``
        body blocks until ``meanwhile()`` has returned: its ``exited``
        event. ``meanwhile`` runs while the worker holds that body's claimed
        attempt. The worker exits 0 having lost no attempt."""
        (self.root / "armed").write_text("")
        # Open for reading before the worker starts, so the body's open to
        # write never waits for the journey.
        signalled = os.open(self.root / "signal", os.O_RDWR | os.O_NONBLOCK)
        worker = self.start(*options)
        ended = os.pidfd_open(worker.pid)
        try:
            ready = select.poll()
            ready.register(signalled, select.POLLIN)
            ready.register(ended, select.POLLIN)
            if signalled not in dict(ready.poll()):
                require(False, f"{label}: the worker exited before a body ran: "
                               f"{worker.communicate()}")
            os.read(signalled, 64)
            try:
                meanwhile()
            finally:
                # Opening to write waits for the blocked body's open to read.
                with open(self.root / "gate", "w"):
                    pass
            out, err = worker.communicate()
        finally:
            os.close(signalled)
            os.close(ended)
            if worker.poll() is None:
                worker.kill()
                worker.communicate()
        require(worker.returncode == 0,
                f"{label}: the worker exited {worker.returncode}\n{out[-2000:]}\n{err[-2000:]}")
        event = exited(out)
        require(not event["lost"] and not event["recovered_held"],
                f"{label}: the worker lost or recovered an attempt: {event}")
        return event

    def together(self, label, count, *options):
        """``count`` ``rflow run --target shared OPTIONS`` started together:
        the ``exited`` event of each. Every one exits 0, and none gave an
        attempt up as lost nor recovered one of another's: a busy worker
        does not starve another writer."""
        workers = [self.start(*options) for _ in range(count)]
        try:
            results = [(worker, *worker.communicate()) for worker in workers]
        finally:
            for worker in workers:
                if worker.poll() is None:
                    worker.kill()
                    worker.communicate()
        events = []
        for worker, out, err in results:
            require(worker.returncode == 0,
                    f"{label}: a worker exited {worker.returncode}\n{out[-2000:]}\n{err[-2000:]}")
            event = exited(out)
            require(not event["lost"] and not event["recovered_held"],
                    f"{label}: a worker lost or recovered an attempt: {event}")
            events.append(event)
        return events

    def inspect(self, run):
        return self.flow("deploy", "inspect", "--run-id", run)

    def listed(self, flow):
        """The runs of ``flow`` newest first, from ``rflow runs list`` page by page."""
        found, after = [], []
        while True:
            page = json.loads(self.command("runs list", "runs", "list", "--target", "shared",
                                           "--flow", flow, "--newest", *after))
            found.extend(page["runs"])
            if not page.get("next"):
                return found
            after = ["--after", page["next"]]


def exited(stdout):
    lines = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
    return next(line for line in lines if line.get("event") == "exited")


def queued(case):
    runs = [f"q{n:03}" for n in range(RUNS)]
    for run in runs:
        reply = case.flow("deploy", "submit", "--flow", "queue", "--run-id", run)
        require(reply["run"] == run, f"submit {run}: {reply}")
        require(reply["run_limit"]["waiting"] == (run != runs[0]), f"submit {run}: {reply}")
    first = case.run("first bounded run", "--slots", "4", "--max-items", "6")
    second = case.run("second bounded run", "--slots", "4", "--max-items", "6")
    require(first["claimed"] == 6 and second["claimed"] == 6,
            f"bounded runs claimed {first['claimed']} and {second['claimed']}: {second}")
    # The second worker leaves 31 runs waiting for the limit: their roots
    # are ready (for a worker once their run may start), the rest wait for
    # predecessors, and nothing is held.
    pending = second["pending"]
    require(pending["ready"] >= RUNS - 3 and pending["waiting"] > 0 and pending["held"] == 0
            and pending["blocked_runs"] == 0 and pending["oldest_ready_at_ms"] is not None,
            f"pending after the second bounded run: {pending}")

    # A worker drains the backlog. While it holds its first body (blocked
    # until this returns) a submission is accepted and waits.
    def late():
        reply = case.flow("deploy", "submit", "--flow", "queue", "--run-id", "q-late")
        require(reply["run"] == "q-late" and reply["run_limit"]["waiting"],
                f"submit q-late beside a worker holding a task: {reply}")
        running = [name for run in runs
                   for name, task in case.inspect(run)["tasks"].items()
                   if task["state"] == "running"]
        require(len(running) >= 1, "no task was running while q-late was submitted")

    drained = [case.holding("drain", "--slots", "4", meanwhile=late)]
    runs.append("q-late")
    # A last run finds nothing pending.
    last = case.run("after the drain", "--slots", "4")
    require(last["pending"] == IDLE, f"pending after the drain: {last}")
    status = case.flow("deploy", "status")
    require(status["pending"] == IDLE, f"deploy status pending: {status['pending']}")
    claims = [first["claimed"], second["claimed"], *(e["claimed"] for e in drained),
              last["claimed"]]
    require(sum(claims) == 4 * len(runs) and all(e["claimed"] for e in drained),
            f"claims {claims} of {4 * len(runs)} tasks")
    # The body log: one run after another, in creation order (each run's
    # first start follows the previous run's last end), each body once.
    lines = [line.split() for line in case.marks.read_text().splitlines()]
    first_start, last_end, attempts = {}, {}, {}
    for index, (what, run, name, attempt) in enumerate(lines):
        if what == "start":
            first_start.setdefault(run, index)
            attempts.setdefault(run, {}).setdefault(name, []).append(int(attempt))
        else:
            last_end[run] = index
    order = sorted(first_start, key=first_start.get)
    require(order == runs, f"runs out of creation order: {order}")
    for earlier, later in zip(runs, runs[1:]):
        require(last_end[earlier] < first_start[later], f"{earlier} overlapped {later}: {lines}")
    require(len(lines) == 2 * 4 * len(runs), f"{len(lines)} marks for {len(runs)} runs")
    # The deployment's records agree with the log: every task succeeded on
    # the one attempt its body saw, and the runs list newest first in the
    # reverse of the order their bodies ran in.
    for run in runs:
        report = case.inspect(run)
        recorded = {name: [task["attempts"]] for name, task in report["tasks"].items()}
        require(report["state"] == "succeeded"
                and all(task["state"] == "succeeded" for task in report["tasks"].values())
                and recorded == attempts[run]
                == {name: [1] for name in ("start", "left", "right", "finish")},
                f"run {run}: {report['state']}, recorded attempts {recorded}, "
                f"bodies saw {attempts[run]}")
    listed = case.listed("queue")
    require([(run["run"], run["state"]) for run in listed]
            == [(run, "succeeded") for run in reversed(order)],
            f"runs list --newest: {[(run['run'], run['state']) for run in listed]}")


def restricted(case):
    reply = case.flow("deploy", "submit", "--flow", "wide", "--run-id", "wide")
    require(reply["run"] == "wide", f"submit wide: {reply}")
    only = case.run("only z", "--allow-task", "z")
    require(only["claimed"] == 1, f"the worker allowed z claimed {only['claimed']}: {only}")
    tasks = case.inspect("wide")["tasks"]
    require(tasks["z"]["state"] == "succeeded", f"z: {tasks['z']}")
    ready = [name for name, task in tasks.items() if task["state"] == "ready"]
    require(len(ready) == ROOTS, f"{len(ready)} of the {ROOTS} roots stayed ready")
    # Two workers share the ready roots: each root is claimed once.
    rest = case.together("the rest", 2, "--slots", "8")
    claims = [event["claimed"] for event in rest]
    require(sum(claims) == ROOTS and all(claims), f"the rest: claims {claims} of {ROOTS}")
    # Each body ran once (the log), and the deployment recorded that one
    # attempt of each task.
    ran = sorted(line.split() for line in case.wide_marks.read_text().splitlines())
    names = sorted(["z", *(f"m{n:03}" for n in range(ROOTS))])
    require(ran == [[name, "1"] for name in names],
            f"{len(ran)} bodies ran for {len(names)} tasks")
    report = case.inspect("wide")
    require(report["state"] == "succeeded" and sorted(report["tasks"]) == names
            and all((task["state"], task["attempts"]) == ("succeeded", 1)
                    for task in report["tasks"].values()),
            f"wide: {report['state']}, "
            f"{[n for n, t in report['tasks'].items() if t['attempts'] != 1][:5]}")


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
        with tempfile.TemporaryDirectory(prefix="rf-queued-") as temp:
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
                case = Case(journey, args.postgres)
                queued(case)
                restricted(case)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration,
            subprocess.SubprocessError) as error:
        print(f"FAIL installed queued runs progress ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed queued runs progress ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
