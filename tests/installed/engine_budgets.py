"""A plan's budgets on the execution engine, from an exact wheel.

    python3 -B tests/installed/engine_budgets.py WHEEL [--postgres [--image IMAGE]]

A fresh venv installs only the wheel. Each case writes one plan with a
module-level ``budgets`` declaration and runs it with the installed
``rflow run FILE`` on a fresh SQLite database or (``--postgres``) a fresh
database of a disposable socket-only PostgreSQL 16 server, one worker slot:

- ``timeout``: ``task_ms`` is every task's attempt timeout. ``slow`` never
  returns by itself: the worker stops its process group at the timeout and the
  attempt fails with ``failure_class`` ``timeout``, not retried by its
  ``retry`` policy. Its consumer is ``upstream_failed``, an ``all_done`` join
  and an independent task succeed, and the command exits 1. Every task shows
  ``attempt_timeout_ms``; each attempt's lease is the seven exchanges of
  ``exchange_ms``. A settled resume changes nothing; a resume of an edited
  source is another plan revision and is refused unchanged, whether the edit
  changes ``task_ms`` (every task's spec) or only ``exchange_ms``;
- ``storage``: budgets beside an artifact root, named outputs and a JSON codec,
  which the PreviewStore route refused (``BUDGETS_UNSUPPORTED``), run on the engine;
- ``invalid``: budgets outside their bounds are refused with
  ``BUDGETS_INVALID`` before any state is written.

Every wait is bounded by a process that ends: the commands themselves.
"""

import argparse
import json
import os
import shutil
import sys
import tempfile
from contextlib import nullcontext
from pathlib import Path

from local_preview import ROOT, require
from postgres_preview import Journey

# Generous enough for an interpreter start on a loaded host; `slow` waits for
# a file nothing writes, so only the timeout ends it.
TASK_MS = 20_000
# The longest exchange: a 420 s lease no default comes near.
EXCHANGE_MS = 60_000
LEASE_EXCHANGES = 7

TIMEOUT = """\
import os
from pathlib import Path
from time import sleep

from rflow.local import task

budgets = BUDGETS


def mark(name):
    with Path(name + ".effect").open("ab") as effects:
        effects.write(b"once\\n")


@task
def a_quick():
    mark("a_quick")
    return 7


@task(inputs={"value": "a_quick"}, retry={"delay_ms": 10, "max_retries": 1})
def slow(value):
    mark("slow")
    Path("slow.pid").write_text(str(os.getpid()), encoding="utf-8")
    while not Path("never").exists():
        sleep(0.01)
    return value


@task(inputs={"value": "slow"})
def consumer(value):
    mark("consumer")
    return value


@task(after=["slow"], trigger_rule="all_done")
def join():
    mark("join")
    return True


@task(inputs={"value": "a_quick"})
def z_independent(value):
    mark("z_independent")
    return value + 1
"""

STORAGE = """\
from rflow.local import task

budgets = BUDGETS


@task(outputs={"left": "json", "right": "json"})
def split():
    return {"left": [1, 2], "right": {"r": 3}}


@task(inputs={"value": {"task": split, "output": "left"}}, output_codec="json")
def total(value):
    return sum(value)
"""


def budgets(task_ms=TASK_MS, exchange_ms=EXCHANGE_MS, staging_ms=10):
    return {"task_ms": task_ms, "exchange_ms": exchange_ms, "staging_ms": staging_ms}


class Case:
    def __init__(self, journey, postgres, name, template, declared):
        self.journey, self.name, self.postgres = journey, name, postgres
        self.template = template
        self.cwd = journey.root / name
        self.cwd.mkdir()
        self.source = self.cwd / "dag.py"
        self.write(declared)
        if postgres:
            self.database = f"budgets_{name}"
            journey.sql("postgres", f"CREATE DATABASE {self.database}")
            self.target, self.env = ["--postgres"], journey.flow_env(self.database)
        else:
            self.target, self.env = ["--db", self.cwd / "run.sqlite"], journey.env

    def write(self, declared):
        self.source.write_text(self.template.replace("BUDGETS", repr(declared)),
                               encoding="utf-8")

    def args(self, verb, *extra):
        if verb == "inspect":
            return [self.journey.flow, verb, *extra, *self.target]
        return [self.journey.flow, verb, self.source, *self.target, "--workers", "1", *extra]

    def call(self, label, verb, *extra, code=0, error=None):
        return self.journey.command(f"{self.name}: {label}", self.args(verb, *extra),
                                    cwd=self.cwd, env=self.env, code=code, error=error)

    def attempts(self):
        """Each invocation's (attempt_timeout_ms, [(epoch, state, class, lease_ms, id)])."""
        value = json.loads(self.call("inspect attempts", "inspect", "--attempts"))
        return {
            row["task"]: (row["attempt_timeout_ms"], [
                (a["epoch"], a["state"], a["failure_class"],
                 a["lease_until_ms"] - a["started_at_ms"], a["id"])
                for a in sorted(row["attempts"], key=lambda a: a["epoch"])
            ])
            for row in value["invocations"]
        }

    def effects(self):
        return {path.stem: path.read_bytes().count(b"once\n")
                for path in sorted(self.cwd.glob("*.effect"))}

    def untouched(self):
        """No deployment was created."""
        if self.postgres:
            return self.journey.sql(
                self.database,
                "SELECT count(*) FROM pg_namespace WHERE nspname LIKE 'flow_native%'",
            ).strip() == "0"
        return not (self.cwd / "run.sqlite").exists()


def check_timeout(journey, postgres):
    declared = budgets()
    case = Case(journey, postgres, "timeout", TIMEOUT, declared)
    report = json.loads(case.call("run", "run", code=1))
    tasks = report["tasks"]
    require(report["route"] == "engine" and report["state"] == "failed",
            f"timeout: {report}")
    require(tasks["slow"]["state"] == "failed" and tasks["slow"]["failure_class"] == "timeout"
            and tasks["slow"]["attempts"] == 1 and tasks["slow"]["retries_used"] == 0,
            f"timeout: slow {tasks['slow']}")
    require(tasks["consumer"]["state"] == "upstream_failed"
            and tasks["join"]["state"] == "succeeded"
            and tasks["a_quick"]["value"] == 7 and tasks["z_independent"]["value"] == 8,
            f"timeout: {tasks}")
    require(all(task["attempt_timeout_ms"] == TASK_MS for task in tasks.values()),
            f"timeout: attempt timeouts {tasks}")
    # The worker stopped and reaped the body's process group.
    pid = int((case.cwd / "slow.pid").read_text(encoding="utf-8"))
    require(not Path(f"/proc/{pid}").exists(), f"timeout: the body {pid} still runs")
    require(case.effects() == {"a_quick": 1, "join": 1, "slow": 1, "z_independent": 1},
            f"timeout: effects {case.effects()}")
    attempts = case.attempts()
    require({task: (timeout, [row[:3] for row in rows])
             for task, (timeout, rows) in attempts.items()} == {
        "a_quick": (TASK_MS, [(1, "succeeded", None)]),
        "slow": (TASK_MS, [(1, "failed", "timeout")]),
        "consumer": (TASK_MS, []),
        "join": (TASK_MS, [(1, "succeeded", None)]),
        "z_independent": (TASK_MS, [(1, "succeeded", None)]),
    }, f"timeout: attempts {attempts}")
    # The lease the run's worker requested: seven exchanges (renewal only
    # moves it later).
    leases = [row[3] for _, rows in attempts.values() for row in rows]
    require(all(lease >= LEASE_EXCHANGES * EXCHANGE_MS for lease in leases),
            f"timeout: leases {leases}")

    # A settled resume changes nothing.
    require(json.loads(case.call("settled resume", "resume", code=1))["tasks"] == tasks
            and case.attempts() == attempts, "timeout: a settled resume changed the run")
    # An edited source is another plan revision, refused unchanged: another
    # task budget changes every task's spec, another exchange budget only the
    # source text.
    for label, edited in (("task", budgets(task_ms=TASK_MS + 1_000)),
                          ("exchange", budgets(exchange_ms=EXCHANGE_MS // 2))):
        case.write(edited)
        case.call(f"resume another {label} budget", "resume", code=2,
                  error="ENGINE_RESUME_MISMATCH")
        require(case.attempts() == attempts, f"timeout: a refused {label} resume changed the run")
    require(case.effects() == {"a_quick": 1, "join": 1, "slow": 1, "z_independent": 1},
            f"timeout: a resume ran a body {case.effects()}")


def check_storage(journey, postgres):
    case = Case(journey, postgres, "storage", STORAGE, budgets())
    cas = case.cwd / "cas"
    cas.mkdir(mode=0o700)
    report = json.loads(case.call("run", "run", "--artifact-root", cas))
    tasks = report["tasks"]
    require(report["route"] == "engine" and report["state"] == "succeeded"
            and tasks["total"]["value"] == 3
            and all(task["attempt_timeout_ms"] == TASK_MS for task in tasks.values()),
            f"storage: {report}")


def check_invalid(journey, postgres):
    # Staging above six exchanges.
    case = Case(journey, postgres, "invalid", STORAGE, budgets(exchange_ms=1_000,
                                                               staging_ms=7_000))
    out = case.call("run", "run", code=2, error="BUDGETS_INVALID")
    require(not out.strip() and case.untouched(), "invalid: a refused plan wrote state")


CASES = (check_timeout, check_storage, check_invalid)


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
        with tempfile.TemporaryDirectory(prefix="rf-budgets-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker") if args.postgres else None
            if args.postgres:
                require(docker is not None, "the PostgreSQL fixture needs Docker")
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                        "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(wheel)
            server = journey.server(args.image) if args.postgres else nullcontext()
            with server:
                for check in CASES:
                    check(journey, args.postgres)
                    print(f"{backend} {check.__name__[6:]}: ok", flush=True)
    except (AssertionError, KeyError, OSError, ValueError) as error:
        print(f"FAIL installed engine budgets ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed engine budgets ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
