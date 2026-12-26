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
   explicit values for the others; ``rflow project plan`` carries them;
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
   (``run_limit.waiting``; ``tasks explain`` gives the wait ``RunLimit``)
   and starts none of its tasks; once the first finishes the second run
   runs to completion, never overlapping the first.

Every wait polls a condition, bounded by the processes that can make it
true.
"""

import argparse
import json
import os
import shutil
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
        returned = self.process.wait(timeout=300)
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
        (self.project / "rflow_project.yml").write_text(PROJECT.format(backend=backend))
        self.free_marks = self.root / "free.marks"
        self.serial_marks = self.root / "serial.marks"
        self.gate = self.root / "serial.gate"
        (self.project / "flows" / "free.py").write_text(FREE.format(marks=str(self.free_marks)))
        (self.project / "flows" / "guarded.py").write_text(GUARDED)
        (self.project / "flows" / "serial.py").write_text(
            SERIAL.format(marks=str(self.serial_marks), gate=str(self.gate)))
        # Initialized once, so the concurrent first invocations find it.
        journey.command("deploy init", [journey.flow, "deploy", "init", "--profile",
                                        self.profile], cwd=self.empty)

    def command(self, label, *args, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=self.project,
                                    code=code, error=error, timeout=300)

    def flow(self, *args, code=0, error=None):
        stdout = self.journey.command(
            f"flow {' '.join(str(a) for a in args[:2])}",
            [self.journey.flow, *args, "--profile", self.profile],
            cwd=self.empty, code=code, error=error, timeout=300)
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
    }, f"project show: {found}")
    out = case.root / "plan.json"
    case.command("project plan", "project", "plan", "--out", out, "--json")
    plan = json.loads(out.read_text())
    text = json.dumps(plan)
    require('"max-active-runs"' in text and '"on-limit"' in text, "the plan omits the limit")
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
    waits = [guard["verdict"].get("wait", "") for worker in explained["workers"]
             for guard in worker["guards"]]
    require(any(w.startswith("RunLimit") for w in waits), f"tasks explain: {explained}")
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


def run(journey, postgres):
    case = Case(journey, postgres)
    try:
        plan = show(case)
        not_applied(case, plan)
        unlimited(case)
        skip(case)
        wait(case)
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
    except (AssertionError, KeyError, OSError, ValueError, StopIteration,
            subprocess.TimeoutExpired) as error:
        print(f"FAIL installed run concurrency ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed run concurrency ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
