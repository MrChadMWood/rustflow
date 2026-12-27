"""Backfill campaigns (AU-07) from an exact installed wheel.

    python3 -B tests/installed/engine_backfill.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey applies a project with
the flows ``orders``, ``fill`` and ``fragile`` to a SQLite deployment or
(``--postgres``) a disposable socket-only PostgreSQL 16.4 deployment, and
drives backfills only through the installed ``rflow`` and ``rflow worker``:

1. (R32-AU07-1) ``rflow backfills create orders --every 1h --from A --to B``
   creates a campaign that pins the flow's current revision; the same
   command replays, another spec under the name is ``BACKFILL_CONFLICT``
   and an unknown flow ``FLOW_NOT_REGISTERED``; ``rflow backfills list``
   shows it ``active``, ``started_by: operator``. A later apply of a changed
   ``orders`` does not change the pinned revision; a worker runs one run
   per member of the pinned revision (its context names the backfill and
   the member's key) and the campaign ends ``completed`` with every member
   counted ``succeeded``;
2. (R32-AU07-2, the backfill half of R32-E) a 100000-member one-minute
   range: no member row is written; a worker is SIGKILLed inside a member's
   body; another worker re-dispatches only that lost attempt (the task is
   ``retry_safe``) and the campaign continues from its cursor: the admitted
   keys are the first minutes in order, none twice, each kept with its run;
   ``pause`` stops admission and ``cancel --reason`` ends the campaign
   keeping every admitted member;
3. (R32-AU07-3, R32-W21 and R32-W24 inside one campaign) a listed campaign
   ``--keys FILE --order sequential --on-failure wait``: a failed member
   holds the members after it back; ``rflow backfills repair`` reruns only
   that member as a linked rerun of its failed run; the members behind it
   then run and the campaign completes.
"""

import argparse
import calendar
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

SCHEMA = "rf_backfill"
DATABASE = "backfill"
PROJECT = """\
version: 1
name: fills
default-target: shared
targets:
  shared:
    backend: {backend}
"""
ORDERS = """\
from rflow.local import run_context, task


@task
def step():
    context = run_context()
    return {{"key": context.key if context else None, "version": {version}}}
"""
# Retry-safe: a lost attempt is dispatched again, not held. The body of
# minute STALL waits, the first time only, until its worker is killed.
FILL = """\
import time
from pathlib import Path

from rflow.local import run_context, task

STALL = {stall!r}
MARKER = Path({marker!r})


@task(loss_policy="retry_safe")
def minute():
    if run_context().key == STALL and not MARKER.exists():
        MARKER.write_text("started")
        while True:
            time.sleep(1)
    return 1
"""
FRAGILE = """\
from pathlib import Path

from rflow.local import run_context, task

FIXED = Path({fixed!r})


@task
def load():
    if run_context().key == "bad" and not FIXED.exists():
        raise ValueError("the bad day is broken")
    return 1
"""
DAY = "2026-12-01"
DAY_S = calendar.timegm((2026, 12, 1, 0, 0, 0))


def key(at_s):
    return time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(at_s))


class Worker:
    """One ``rflow worker`` process; its JSON events go to its own file."""

    def __init__(self, case, name, *extra):
        self.case, self.name = case, name
        directory = case.root / "workers" / name
        directory.mkdir(parents=True)
        self.output = (directory / "worker.out").open("w+b")
        self.process = subprocess.Popen(
            [case.journey.flow, "worker", "--profile", case.profile, "--logical-id", name,
             "--no-maintenance", *extra],
            cwd=directory, env=case.env, stdin=subprocess.DEVNULL,
            stdout=self.output, stderr=subprocess.STDOUT, start_new_session=True,
        )
        case.started.append(self)

    def exited(self):
        code = self.process.wait()  # bounded by --idle-exit
        self.output.seek(0)
        require(code == 0, f"{self.name}: exit {code}: {self.output.read()[-2000:]!r}")

    def kill(self):
        os.killpg(self.process.pid, signal.SIGKILL)
        self.process.wait()


class Case:
    def __init__(self, journey, postgres, label):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / label
        self.project = self.root / "project"
        (self.project / "flows").mkdir(parents=True)
        self.empty = self.root / "empty"
        self.empty.mkdir()
        self.started = []
        self.profile = self.root / "profile.json"
        self.env = dict(journey.env)
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            fields = {"backend": "postgres", "url": url, "schema": SCHEMA}
            self.backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
        else:
            self.database = self.root / "deployment.db"
            fields = {"backend": "sqlite", "path": str(self.database)}
            self.backend = f"{{sqlite: {json.dumps(str(self.database))}}}"
        self.profile.write_text(json.dumps({"version": 1, "namespace": "fills", **fields}))
        self.profile.chmod(0o600)
        (self.project / "rflow_project.yml").write_text(PROJECT.format(backend=self.backend))
        self.plans = 0

    def flow_file(self, name, text):
        (self.project / "flows" / f"{name}.py").write_text(text)

    def apply(self):
        self.plans += 1
        out = self.root / f"plan-{self.plans}.json"
        self.journey.command("project plan", [self.journey.flow, "project", "plan", "--out",
                                              out, "--json"], cwd=self.project, env=self.env,
                             timeout=600)
        self.journey.command("project apply", [self.journey.flow, "project", "apply", out,
                                               "--json"], cwd=self.project, env=self.env,
                             timeout=600)

    def flow(self, *args, code=0, error=None, cwd=None):
        stdout = self.journey.command(
            f"rflow {' '.join(str(a) for a in args[:3])}",
            [self.journey.flow, *args, "--profile", self.profile],
            cwd=cwd or self.empty, env=self.env, code=code, error=error, timeout=600)
        return json.loads(stdout) if code == 0 and stdout.strip() else None

    def backfills(self, *args, code=0, error=None, cwd=None):
        return self.flow("backfills", *args, "--json", code=code, error=error, cwd=cwd)

    def show(self, name, limit=256):
        return self.backfills("show", name, "--limit", str(limit))

    def wait(self, what, predicate, *processes):
        """Poll `predicate`; fail once every named process has exited."""
        while True:
            ended = bool(processes) and all(p.process.poll() is not None for p in processes)
            value = predicate()
            if value:
                return value
            require(not ended, f"every process exited before {what}")
            time.sleep(0.1)

    def count(self, table, where):
        statement = f"SELECT count(*) FROM {table} WHERE {where}"
        if self.postgres:
            return int(self.journey.sql(
                DATABASE, statement.replace("FROM ", f"FROM {SCHEMA}.")).strip())
        connection = sqlite3.connect(self.database)
        try:
            return connection.execute(statement).fetchone()[0]
        finally:
            connection.close()

    def stop_all(self):
        for worker in self.started:
            if worker.process.poll() is None:
                worker.kill()


def pinned(case):
    # 1. Created, replayed, refused, listed; the revision stays pinned.
    case.flow_file("orders", ORDERS.format(version=1))
    case.flow_file("fill", FILL.format(stall=key(DAY_S + 2 * 60),
                                       marker=str(case.root / "stalled")))
    case.flow_file("fragile", FRAGILE.format(fixed=str(case.root / "fixed")))
    case.flow("deploy", "init")
    case.apply()
    create = ("create", "orders", "--every", "1h", "--from", DAY, "--to",
              f"{DAY}T06:00:00Z", "--max-active", "6", "--name", "dec")
    first = case.backfills(*create)
    row = first["backfill"]
    require(first["created"] and row["state"] == "active" and row["sealed"]
            and row["started_by"] == "operator" and row["revision"], f"create: {first}")
    again = case.backfills(*create)
    require(not again["created"] and again["backfill"]["revision"] == row["revision"],
            f"replay: {again}")
    case.backfills("create", "orders", "--every", "2h", "--from", DAY, "--to", f"{DAY}T06:00:00Z",
                   "--name", "dec", code=2, error="BACKFILL_CONFLICT")
    case.backfills("create", "nonesuch", "--every", "1h", "--from", DAY, "--to",
                   f"{DAY}T06:00:00Z", code=2, error="FLOW_NOT_REGISTERED")
    case.backfills("create", "orders", "--every", "1h", "--from", DAY, code=2)
    listed = case.backfills("list")["backfills"]
    require([(b["name"], b["state"], b["started_by"]) for b in listed]
            == [("dec", "active", "operator")], f"list: {listed}")
    # A changed flow applied after creation: the campaign keeps its revision.
    case.flow_file("orders", ORDERS.format(version=2))
    case.apply()
    require(case.backfills("list")["backfills"][0]["revision"] == row["revision"],
            "an apply changed the pinned revision")
    worker = Worker(case, "dec", "--idle-exit", "15")
    worker.exited()
    shown = case.show("dec")
    coverage = shown["coverage"]
    require(shown["backfill"]["state"] == "completed" and coverage["succeeded"] == 6
            and coverage["requests"] == 6, f"dec: {shown['backfill']} {coverage}")
    keys = [key(DAY_S + hour * 3600) for hour in range(6)]
    require([r["key"] for r in shown["requests"]] == keys, f"keys: {shown['requests']}")
    for request in shown["requests"]:
        require(request["run"] == f"dec:{request['key']}"
                and request["revision"] == row["revision"]
                and request["context"]["automation"] == "dec"
                and request["context"]["kind"] == "backfill", f"request: {request}")
        report = case.flow("deploy", "inspect", "--run-id", request["run"])
        require(report["state"] == "succeeded" and report["revision"] == row["revision"],
                f"pinned run {request['run']}: {report}")
    print("pinned: created, replayed, refused, listed as started by the operator; six runs "
          "of the pinned revision completed the campaign")


def resumed(case):
    # 2. A large range, a killed worker, resumed from the cursor.
    minutes = 100_000
    created = case.backfills("create", "fill", "--every", "1m", "--from", DAY, "--to",
                             time.strftime("%Y-%m-%dT%H:%M:%SZ",
                                           time.gmtime(DAY_S + minutes * 60)),
                             "--max-active", "4", "--order", "any", "--name", "big")
    require(created["members_written"] == 0, f"a range wrote members: {created}")
    require(case.count("automation_member", "automation = 'big'") == 0, "member rows written")
    stalled = case.root / "stalled"
    doomed = Worker(case, "doomed", "--lease-ms", "1000")
    case.wait("the stalled body", stalled.exists, doomed)
    doomed.kill()
    before = case.show("big")["requests"]
    require(len(before) == 4, f"admitted before the kill: {before}")
    survivor = Worker(case, "survivor", "--idle-exit", "15")
    case.wait("eight more members",
              lambda: case.show("big")["backfill"]["consumed"] >= 12, survivor)
    paused = case.backfills("pause", "big")["backfill"]
    require(paused["state"] == "paused" and paused["due_at_ms"] is None, f"pause: {paused}")
    survivor.exited()
    shown = case.show("big")
    requests = shown["requests"]
    admitted = [r["key"] for r in requests]
    require(admitted == [key(DAY_S + n * 60) for n in range(len(admitted))],
            f"not the first minutes in order: {admitted}")
    for old in before:
        now = next(r for r in requests if r["key"] == old["key"])
        require(now["run"] == old["run"], f"{old['key']} changed its run")
    # A paused campaign is not evaluated, so the last outcomes are counted
    # from the runs rather than recorded on the requests.
    require(all(r["state"] == "dispatched" and r["outcome"] in (None, "succeeded")
                for r in requests), f"unfinished members: {requests}")
    require(shown["coverage"]["succeeded"] == len(requests)
            and shown["backfill"]["consumed"] == len(requests), f"coverage: {shown['coverage']}")
    require(case.count("automation_member", "automation = 'big'") == 0, "member rows written")
    case.backfills("cancel", "big", code=2, error="BACKFILL_INVALID")
    cancelled = case.backfills("cancel", "big", "--reason", "enough for the journey")
    require(cancelled["backfill"]["state"] == "cancelled"
            and cancelled["backfill"]["cancel"]["reason"] == "enough for the journey",
            f"cancel: {cancelled}")
    require(case.show("big")["requests"] == requests, "cancel changed the admitted members")
    case.backfills("resume", "big", code=2, error="BACKFILL_ENDED")
    print(f"resumed: a killed worker's member re-ran once and {len(requests)} of 100000 "
          "minutes were admitted in order with no member rows; paused and cancelled")


def repaired(case):
    # 3. Sequential with on-failure wait; a repair reopens only the failed member.
    keys = case.root / "keys.txt"
    keys.write_text("# one key per line\ngood\nbad\nlater\nlast\n")
    case.backfills("create", "fragile", "--keys", keys.name, "--order", "sequential",
                   "--on-failure", "wait", "--reprocess", "all", "--name", "listed",
                   cwd=case.root)
    Worker(case, "listed-1", "--idle-exit", "15").exited()
    shown = case.show("listed")
    # Requests are listed by key.
    require(sorted((r["key"], r["outcome"]) for r in shown["requests"])
            == [("bad", "failed"), ("good", "succeeded")], f"wait: {shown['requests']}")
    case.backfills("repair", "listed", "good", code=2, error="BACKFILL_NOT_REPAIRABLE")
    (case.root / "fixed").touch()
    repair = case.backfills("repair", "listed", "bad")
    require(repair["parent"] == "listed:bad" and repair["run"] == "listed:bad.r1"
            and not repair["replayed"], f"repair: {repair}")
    require(case.backfills("repair", "listed", "bad")["replayed"], "a repeated repair")
    Worker(case, "listed-2", "--idle-exit", "15").exited()
    shown = case.show("listed")
    require(sorted((r["key"], r["run"], r["outcome"]) for r in shown["requests"])
            == [("bad", "listed:bad.r1", "succeeded"), ("good", "listed:good", "succeeded"),
                ("last", "listed:last", "succeeded"), ("later", "listed:later", "succeeded")],
            f"repaired: {shown['requests']}")
    require(shown["backfill"]["state"] == "completed", f"state: {shown['backfill']}")
    failed = case.flow("deploy", "inspect", "--run-id", "listed:bad")
    require(failed["tasks"]["load"]["state"] == "failed", f"the failed run changed: {failed}")
    print("repaired: a failed member held the rest back; the repair re-ran only it and the "
          "campaign completed")


def run(journey, postgres):
    case = Case(journey, postgres, "backfill")
    try:
        pinned(case)
        resumed(case)
        repaired(case)
    finally:
        case.stop_all()


def arguments(doc):
    parser = argparse.ArgumentParser(description=doc)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true",
                        help="use the socket-only PostgreSQL fixture")
    parser.add_argument("--image", default="postgres:16.4",
                        help="cached image for the PostgreSQL fixture")
    args = parser.parse_args()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    wheel = args.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    args.wheel = wheel
    return args


def execute(args, name, body):
    """Install the wheel into a fresh root and run `body` there."""
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-backfill-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker") if args.postgres else None
            if args.postgres:
                require(docker is not None, "the PostgreSQL fixture needs Docker")
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                        "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(args.wheel)
            with journey.server(args.image) if args.postgres else nullcontext():
                body(journey, args.postgres)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration, TypeError,
            subprocess.TimeoutExpired) as error:
        print(f"FAIL installed {name} ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed {name} ({backend}): {args.wheel}")
    return 0


def main():
    return execute(arguments(__doc__), "backfills", run)


if __name__ == "__main__":
    raise SystemExit(main())
