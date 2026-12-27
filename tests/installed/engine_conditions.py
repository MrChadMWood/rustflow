"""Triggers (AU-06): "run B after A" from an exact installed wheel.

    python3 -B tests/installed/engine_conditions.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey writes a project with the
flows ``extract`` (A) and ``load`` (B) and the trigger ``after-extract``
(``triggers:``, ``when: {run: extract, is: succeeded}``, ``every: 1s``)
whose target ``shared`` is a SQLite deployment or (``--postgres``) a
disposable socket-only PostgreSQL 16.4 deployment. Through the installed
``rflow``:

1. ``rflow project plan`` creates ``condition after-extract`` and ``rflow
   project apply`` applies it; ``rflow triggers list`` shows it ``active``;
2. ``rflow run --target shared extract --run-id a1`` runs A; the worker it
   starts evaluates the trigger, requests B keyed ``a1`` and starts B's run
   ``after-extract:a1``, whose ``retry_safe`` body waits on a gate file. The
   whole worker process group is killed (SIGKILL) while that body runs;
3. after the gate opens, plain ``rflow run --target shared`` jobs (short
   lease) recover the lost attempt and finish B: one request, one run of B,
   succeeded, its body read the trigger's run context; more jobs add none;
4. a failed run of A (``a2``) requests nothing, a later successful one
   (``a3``) requests B once; ``rflow triggers show`` reports the requests
   and the stored explanation tree;
5. ``rflow triggers pause`` stops it: a run of A while paused (``a4``) is
   never requested after ``rflow triggers resume --catch-up none``.

No step sleeps for a time: each waits for a file the body writes or
re-runs a bounded job until the stored state it needs is there.
"""

import argparse
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

SCHEMA = "rf_conditions"
DATABASE = "conditions"
TRIGGER = "after-extract"
PROJECT = """\
version: 1
name: sales
default-target: shared
targets:
  shared:
    backend: {backend}
triggers:
  after-extract:
    flow: load
    when: {{run: extract, is: succeeded}}
    every: 1s
"""
EXTRACT = """\
from pathlib import Path
from rflow.local import task


@task
def pull():
    if Path({fail!r}).exists():
        raise RuntimeError("extract failed on purpose")
    return 1
"""
LOAD = """\
import json
import os
import time
from pathlib import Path
from rflow.local import run_context, task


@task(loss_policy="retry_safe")
def push():
    context = run_context()
    marks = Path({marks!r})
    (marks / f"started-{{os.getpid()}}").write_text(json.dumps(context.as_dict()))
    # A barrier, not a time: the journey opens the gate.
    while not Path({gate!r}).exists():
        time.sleep(0.02)
    return context.automation
"""
# Bounded re-runs of a job that waits for stored state (lease expiry).
ATTEMPTS = 300


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "conditions"
        self.project = self.root / "project"
        self.marks = self.root / "marks"
        self.marks.mkdir(parents=True)
        self.gate = self.root / "gate"
        self.fail = self.root / "fail-extract"
        flows = self.project / "flows"
        flows.mkdir(parents=True)
        (flows / "extract.py").write_text(EXTRACT.format(fail=str(self.fail)))
        (flows / "load.py").write_text(LOAD.format(marks=str(self.marks), gate=str(self.gate)))
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
        else:
            self.db = self.root / "deployment.db"
            backend = f"{{sqlite: {json.dumps(str(self.db))}}}"
        (self.project / "rflow_project.yml").write_text(PROJECT.format(backend=backend))

    def command(self, label, *args, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *map(str, args)],
                                    cwd=self.project, code=code, error=error, timeout=600)

    def rows(self, statement):
        """Every row of one query on the engine's tables; `@` is the schema prefix."""
        if self.postgres:
            out = self.journey.sql(DATABASE, statement.replace("@", f"{SCHEMA}."))
            return [tuple(line.split("|")) for line in out.strip().splitlines() if line]
        with sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True) as conn:
            return [tuple("" if v is None else str(v) for v in row)
                    for row in conn.execute(statement.replace("@", ""))]

    def requests(self):
        return self.rows("SELECT key, state, run, outcome FROM @automation_request "
                         f"WHERE automation = '{TRIGGER}' ORDER BY key")

    def runs_of(self, flow):
        return [row[0] for row in self.rows(f"SELECT run FROM @run WHERE flow = '{flow}' "
                                            "ORDER BY run")]

    def triggers(self, *args):
        return json.loads(self.command(f"triggers {' '.join(args)}", "triggers", *args,
                                       "--target", "shared"))

    def state(self, run):
        return json.loads(self.command(f"inspect {run}", "deploy", "inspect", "--run-id", run,
                                       "--target", "shared"))["state"]

    def until(self, label, done):
        """Re-run one bounded scheduled job until ``done()`` holds."""
        for _ in range(ATTEMPTS):
            if done():
                return
            self.command(label, "run", "--target", "shared", "--lease-ms", "1000")
        require(done(), f"{label}: the stored state never arrived")


def steps(case):
    # 1: planned and applied.
    out = case.root / "plan.json"
    plan = case.command("plan", "project", "plan", "--out", out)
    require("create condition after-extract" in plan, f"plan: {plan}")
    case.command("apply", "project", "apply", out)
    listed = case.triggers("list")["triggers"]
    require([(t["name"], t["state"], t["flow"]) for t in listed]
            == [(TRIGGER, "active", "load")], f"triggers list: {listed}")

    # 2: A, then B starts; the worker is killed while B's body runs.
    job = subprocess.Popen(
        [case.journey.flow, "run", "--target", "shared", "extract", "--run-id", "a1",
         "--lease-ms", "1000"],
        cwd=case.project, env=case.journey.env, stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL, start_new_session=True)
    try:
        while not any(case.marks.iterdir()):
            require(job.poll() is None, f"the job exited ({job.returncode}) before B started")
            try:
                job.wait(timeout=0.05)
            except subprocess.TimeoutExpired:
                pass
    finally:
        if job.poll() is None:
            os.killpg(job.pid, signal.SIGKILL)
        job.wait()
    require(case.requests() == [("a1", "dispatched", f"{TRIGGER}:a1", "")],
            f"after the kill: {case.requests()}")
    require(case.state(f"{TRIGGER}:a1") == "active", "B finished before the kill")

    # 3: recovered and finished exactly once.
    case.gate.write_text("open")
    case.until("recover B", lambda: case.state(f"{TRIGGER}:a1") == "succeeded")
    case.until("record B's outcome",
               lambda: case.requests() == [("a1", "dispatched", f"{TRIGGER}:a1", "succeeded")])
    require(case.runs_of("load") == [f"{TRIGGER}:a1"], f"runs of B: {case.runs_of('load')}")
    started = sorted(case.marks.iterdir())
    require(len(started) >= 2, f"the lost attempt was not run again: {started}")
    context = json.loads(started[0].read_text())
    require(context["automation"] == TRIGGER and context["kind"] == "condition"
            and context["upstream"]["run"] == "a1", f"B's context: {context}")
    case.command("one more job", "run", "--target", "shared")
    require(len(case.requests()) == 1 and case.runs_of("load") == [f"{TRIGGER}:a1"],
            f"a repeated job requested again: {case.requests()}")

    # 4: a failed A requests nothing; a later successful one requests once.
    case.fail.write_text("fail")
    case.command("failed A", "run", "--target", "shared", "extract", "--run-id", "a2")
    require(case.state("a2") == "failed", "a2 did not fail")
    case.fail.unlink()
    case.command("A again", "run", "--target", "shared", "extract", "--run-id", "a3")
    case.until("B after a3", lambda: [row[0] for row in case.requests()] == ["a1", "a3"]
               and case.state(f"{TRIGGER}:a3") == "succeeded")
    shown = case.triggers("show", TRIGGER)
    require(shown["trigger"]["kind"] == "condition", f"show: {shown['trigger']}")
    trees = [e["explanation"].get("tree", {}) for e in shown["evaluations"]]
    require(any(tree.get("candidate") == "a3" and tree.get("value") == "true" for tree in trees),
            f"no evaluation explains a3: {trees}")
    require(case.runs_of("load") == [f"{TRIGGER}:a1", f"{TRIGGER}:a3"],
            f"runs of B: {case.runs_of('load')}")

    # 5: paused, a run of A is never requested after resume --catch-up none.
    paused = case.triggers("pause", TRIGGER)["trigger"]
    require(paused["state"] == "paused", f"pause: {paused}")
    case.command("A while paused", "run", "--target", "shared", "extract", "--run-id", "a4")
    resumed = case.triggers("resume", TRIGGER, "--catch-up", "none")["trigger"]
    require(resumed["state"] == "active", f"resume: {resumed}")
    evaluated = resumed["changed_at_ms"]
    case.until("evaluated after resume", lambda: (
        case.triggers("show", TRIGGER)["trigger"]["last_evaluated_at_ms"] or 0) > evaluated)
    require([row[0] for row in case.requests()] == ["a1", "a3"],
            f"a run of A while paused was requested: {case.requests()}")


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
        with tempfile.TemporaryDirectory(prefix="rf-conditions-") as temp:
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
                case.command("deploy init", "deploy", "init", "--target", "shared")
                steps(case)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration,
            subprocess.SubprocessError) as error:
        print(f"FAIL installed conditions ({backend}): {error!r}", file=sys.stderr)
        return 1
    print(f"PASS installed conditions ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
