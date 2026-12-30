"""A one-slot named limit across two concurrent runs, from an exact
installed wheel.

    python3 -B tests/installed/project_limits.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey writes a project whose
target is a SQLite deployment or (``--postgres``) a disposable socket-only
PostgreSQL 16.4 deployment, with two flows ``ingest`` and ``compact``.
Each has one ordinary task ``write`` with no asset, and both tasks are
members of the limit ``journal`` (``slots: 1``): the journal they would
both write is the one resource key they share (acceptance case S24).
Through the installed ``rflow``:

1. ``rflow project show`` reports the limit; ``rflow project plan`` creates
   it and nothing else changes when it is attached to applied flows;
   before the apply ``rflow run --target T ingest`` is refused with
   ``PROJECT_NOT_APPLIED``; ``rflow limits list`` then shows one free slot;
2. two ``rflow run --target T`` processes, one per flow, are started at
   once. One body starts and holds its slot until the journey opens a
   gate; the other run's task is parked: ``rflow limits show journal`` names the
   holder and the waiter, ``rflow explain`` and ``rflow inspect`` of the
   waiting run report ``waiting_on`` with the limit and its holder, and
   only one body has started;
3. once the gate opens the first body ends, its slot is released and the
   waiter is woken and runs. The two bodies never overlap: the marks they
   wrote alternate, and the stored attempt intervals of the two runs are
   disjoint;
4. ``rflow limits show journal`` ends with no holder and no waiter, and ``rflow
   limits native`` prints the size limits without a deployment.

Every wait polls a condition, bounded by the processes that can make it
true.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
GATE_LANES = {
    "family": "named limits",
    "interpreters": "3.14",
    "summary": (
        "a `limits:` entry's plan and apply actions, its slots at claim, the parked waiter "
        "and its wake are native engine behaviour in the claim and completion transactions "
        "on SQLite and PostgreSQL, driven through two installed `rflow run --target` "
        "processes and the `rflow limits` commands; the Python bodies only mark when they run."
    ),
    "lanes": {"project_limits": (), "postgres-project_limits": ("--postgres",)},
}

SCHEMA = "rf_limited"
DATABASE = "limited"
PROJECT = """\
version: 1
name: limited
default-target: shared
targets:
  shared:
    backend: {backend}
"""
LIMITS = """\
limits:
  journal:
    slots: 1
    tasks: [ingest.write, compact.write]
"""
# A body records its start, holds until the gate file exists, and records
# its end.
FLOW = """\
import time
from pathlib import Path

from rflow.local import task

MARKS = Path({marks!r})
GATE = Path({gate!r})


@task
def write():
    with MARKS.open("a") as marks:
        marks.write("start {name}\\n")
    while not GATE.exists():
        time.sleep(0.05)
    with MARKS.open("a") as marks:
        marks.write("end {name}\\n")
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

    def finish(self):
        """The exit code and JSON lines of the process, once it exited."""
        returned = self.process.wait()
        self.output.seek(0)
        self.errors.seek(0)
        stdout = self.output.read().decode("utf-8", errors="replace")
        stderr = self.errors.read().decode("utf-8", errors="replace")
        lines = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
        return returned, lines, stderr


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "limited"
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
            database = self.root / "deployment.db"
            fields = {"backend": "sqlite", "path": str(database)}
            backend = f"{{sqlite: {json.dumps(str(database))}}}"
        self.profile.write_text(json.dumps({"version": 1, "namespace": "limited", **fields}))
        self.profile.chmod(0o600)
        self.config = self.project / "rflow_project.yml"
        self.base = PROJECT.format(backend=backend)
        self.config.write_text(self.base)
        self.marks = self.root / "marks"
        self.gate = self.root / "gate"
        for name in ("ingest", "compact"):
            (self.project / "flows" / f"{name}.py").write_text(
                FLOW.format(marks=str(self.marks), gate=str(self.gate), name=name))
        # Initialized once, so the concurrent invocations find it.
        journey.command("deploy init", [journey.flow, "deploy", "init", "--profile",
                                        self.profile], cwd=self.empty)

    def command(self, label, *args, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=self.project,
                                    code=code, error=error)

    def json(self, *args):
        return json.loads(self.command(" ".join(str(a) for a in args[:2]), *args))

    def wait(self, what, predicate, *processes):
        """Poll `predicate`; fail once every named process has exited."""
        while True:
            ended = bool(processes) and all(p.process.poll() is not None for p in processes)
            value = predicate()
            if value:
                return value
            require(not ended, f"every process exited before {what}")
            time.sleep(0.05)

    def marked(self):
        return self.marks.read_text().splitlines() if self.marks.exists() else []


def define(case):
    # 1. The flows are applied first; attaching the limit changes only it.
    plan = case.root / "plan.json"
    case.command("project plan", "project", "plan", "--out", plan)
    case.command("project apply", "project", "apply", plan)
    require(case.json("limits", "list", "--target", "shared")["limits"] == [],
            "a deployment without limits lists one")
    case.config.write_text(case.base + LIMITS)
    shown = case.json("project", "show", "--json")["settings"]["limits"]["journal"]
    require((shown["slots"]["value"], shown["tasks"]["value"], shown["groups"]["value"])
            == (1, ["compact.write", "ingest.write"], []), f"project show: {shown}")
    case.command("run --target before apply", "run", "--target", "shared", "ingest",
                 code=2, error="PROJECT_NOT_APPLIED")
    text = case.command("project plan", "project", "plan", "--out", plan)
    require("create limit journal" in text and "flow ingest" not in text and "flow compact" not in text,
            f"attaching a limit changed more than the limit: {text}")
    case.command("project apply", "project", "apply", plan)
    (listed,) = case.json("limits", "list", "--target", "shared")["limits"]
    require((listed["name"], listed["state"], listed["slots"], listed["free"],
             listed["tasks"]) == ("journal", "active", 1, 1, ["compact.write", "ingest.write"]),
            f"limits list: {listed}")


def contend(case):
    # 2. Two processes at once: one body runs, the other task is parked.
    first = Invocation(case, "ingest", "ingest")
    second = Invocation(case, "compact", "compact")

    def parked():
        shown = case.json("limits", "show", "journal", "--target", "shared")
        return shown if shown["holders"] and shown["waiters"] and case.marked() else None

    shown = case.wait("one task holds the slot and the other waits", parked, first, second)
    (holder,), (waiter,) = shown["holders"], shown["waiters"]
    require((holder["task"], holder["state"], waiter["task"], shown["holds"])
            == ("write", "reserved", "write", [])
            and holder["run"] != waiter["run"], f"limits show: {shown}")
    require((shown["limit"]["running"], shown["limit"]["free"], shown["limit"]["waiting"])
            == (1, 0, 1), f"limits show counts: {shown['limit']}")
    require(len(case.marked()) == 1 and case.marked()[0].startswith("start "),
            f"two bodies started under one slot: {case.marked()}")
    explained = case.json("explain", "--run-id", waiter["run"], "--task", "write",
                          "--target", "shared")
    waiting_on = explained.get("waiting_on")
    require(waiting_on is not None and waiting_on["limit"] == "journal"
            and waiting_on["slots"] == 1
            and [(h["run"], h["task"], h["state"]) for h in waiting_on["holders"]]
            == [(holder["run"], "write", "reserved")], f"explain: {explained}")
    inspected = case.json("inspect", "--run-id", waiter["run"], "--target", "shared")
    task = inspected["tasks"]["write"]
    require(task["state"] == "ready" and task.get("waiting_on", {}).get("limit") == "journal"
            and task["waiting_on"]["holders"][0]["run"] == holder["run"],
            f"inspect: {task}")
    held = case.json("inspect", "--run-id", holder["run"], "--target", "shared")
    require("waiting_on" not in held["tasks"]["write"], f"the holder waits: {held}")
    return first, second, holder["run"], waiter["run"]


def release(case, first, second, holder, waiter):
    # 3. The gate opens: the holder ends, the waiter is woken and runs.
    case.gate.write_text("open")
    for invocation in (first, second):
        invocation.finish()

    def state(run):
        return case.json("inspect", "--run-id", run, "--target", "shared")["state"]

    # A worker that had exited while its run was parked left it to the
    # next invocation, as a scheduled job does.
    if state(waiter) != "succeeded":
        code, lines, stderr = Invocation(case, "drain").finish()
        require(code == 0, f"drain: exit {code}\n{lines}\n{stderr}")
    require((state(holder), state(waiter)) == ("succeeded", "succeeded"),
            f"runs: {state(holder)}, {state(waiter)}")
    # Both are ordinary tasks under common admission: one attempt each,
    # a plain value, and no materialization made up for the limit.
    for run in (holder, waiter):
        report = case.json("inspect", "--run-id", run, "--target", "shared")
        task = report["tasks"]["write"]
        require((task["attempts"], task.get("value"), "materializations" in task,
                 "assets" in report) == (1, 1, False, False), f"{run}: {report}")
    marks = case.marked()
    names = [mark.split()[1] for mark in marks]
    require([mark.split()[0] for mark in marks] == ["start", "end", "start", "end"]
            and names[0] == names[1] != names[2] == names[3],
            f"the bodies overlapped: {marks}")

    def interval(run):
        report = case.json("inspect", "--run-id", run, "--attempts", "--target", "shared")
        (invocation,) = report["invocations"]
        (attempt,) = invocation["attempts"]
        require(attempt["state"] == "succeeded", f"{run}: {attempt}")
        return attempt["started_at_ms"], attempt["ended_at_ms"]

    (held_from, held_to), (ran_from, ran_to) = interval(holder), interval(waiter)
    require(held_from <= held_to <= ran_from <= ran_to,
            f"attempt intervals overlap: holder {held_from}..{held_to}, "
            f"waiter {ran_from}..{ran_to}")


def after(case):
    # 4. Nothing is left in the limit; the size limits need no deployment.
    shown = case.json("limits", "show", "journal", "--target", "shared")
    require((shown["holders"], shown["holds"], shown["waiters"], shown["limit"]["free"])
            == ([], [], [], 1), f"limits show afterwards: {shown}")
    case.command("limits show absent", "limits", "show", "absent", "--target", "shared",
                 code=2, error="LIMIT_UNKNOWN")
    native = json.loads(case.journey.command(
        "limits native", [case.journey.flow, "limits", "native"], cwd=case.empty))
    require("max_plan_tasks" in native, f"limits native: {native}")


def run(journey, postgres):
    case = Case(journey, postgres)
    try:
        define(case)
        release(case, *contend(case))
        after(case)
    finally:
        for invocation in case.started:
            if invocation.process.poll() is None:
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
        with tempfile.TemporaryDirectory(prefix="rf-lim-") as temp:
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
        print(f"FAIL installed project limits ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed project limits ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
