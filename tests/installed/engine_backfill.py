"""Backfill campaigns (AU-07) from an exact installed wheel.

    python3 -B tests/installed/engine_backfill.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey applies a project with
the flows ``orders``, ``fill`` and ``fragile`` (and later others) to a SQLite deployment or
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
   holds the members after it back (``rflow backfills wait`` exits 4,
   ``BACKFILL_BLOCKED``, naming the repair); ``rflow backfills repair``
   reruns only that member as a linked rerun of its failed run; the
   members behind it then run and ``rflow backfills wait`` exits 0 with
   the campaign completed. The same keys with ``--on-failure skip`` go on
   past the failed member: it fails, the three others succeed (step 9
   shows ``--on-failure fail`` skipping the rest ``predecessor_failed``).
4. (PT-09: the S10 and S12 campaign clauses, R32-M4-01 section 6.3)
   partition campaigns: ``rflow backfills create stores --partitions all``
   over a dynamic domain pins its revision; while its first member's body
   is held, ``rflow partitions retire`` and ``add`` retire ``bolt``,
   discover ``dana`` and reintroduce ``bolt``: the campaign still runs
   acme, bolt and cole, each body seeing only its own key, and never dana.
   ``rflow backfills create days --partitions FIRST..LAST --chunk 2`` runs
   five days as three members selecting two, two and one days;
   ``--reprocess missing`` then runs nothing (every day current); after
   ``loads`` alone reruns one day (``rflow run --partition --asset``),
   ``--reprocess stale --asset sales:report`` runs only that day and only
   ``report``. ``rflow backfills show`` reports coverage by slice.
5. (R32-PT09-2, the S12 campaign clause) the flow ``totals``: ``tally``
   writes the dynamic ``customers`` and the daily ``total`` reads every
   customer through an ``all`` mapping. ``rflow run --asset geo:customers``
   writes acme, bolt and cole, and needs no day; cole is retired.
   ``rflow backfills create totals --partitions daily=A..B --asset
   sales:totals`` runs two days, needing no customers selection for the
   unselected ``tally``; while the first day's body is held, cole is added
   again: both days read acme and bolt, the campaign's cut, and a fresh
   ``rflow run --asset sales:totals`` reads cole too.
6. (R32-PT09-6) ``--reprocess failed`` over partitions: ``flaky`` fails
   for the days listed in a file. A first campaign of four days in chunks
   of two fails its second member; a ``failed`` campaign of five days runs
   those two days again and the fifth, which no campaign ran, and passes
   the two that succeeded (``not_run: {succeeded: 2}``); one of the two
   fails again, and a third ``failed`` campaign runs only it. The fifth day
   then fails in a campaign of its own and is written by ``rflow run
   --partition`` outside any campaign (``rflow partitions status``: current):
   a last ``failed`` campaign runs nothing (``not_run: {succeeded: 5}``).
   (R32-PT09-6, every judged asset) ``pair`` writes the daily ``left`` and
   ``right`` in two tasks; ``right`` fails for one day. After a campaign
   failed that day, an ordinary ``rflow run --partition --asset
   sales:left`` writes ``left`` only: a ``failed`` campaign runs the day
   again (``right`` is not written since); once ordinary runs wrote both,
   a last ``failed`` campaign passes it (``not_run: {succeeded: 2}``).
7. (a multi domain) ``captions:raw`` is partitioned by
   ``multi(source=dynamic("sources"), month=monthly())``. A campaign
   accepts the selection a plain run takes: a range varying two
   dimensions is ``PARTITION_RANGE_UNORDERED`` and ``all``
   ``PARTITION_SELECTION_UNBOUNDED``. ``rflow backfills create captions
   --partitions 'source.month=alpha|2026-01..alpha|2026-06' --chunk 2
   --max-active 1`` runs three members of two multi keys each in time
   order; the worker running the first is SIGKILLed inside its body and
   the lost attempt is held: idle workers admit no later member until
   ``rflow recovery resolve --action authorise-repeat``, and the campaign
   then completes with coverage by multi key. ``--reprocess failed`` over
   ``beta`` reruns only the failed multi key; a ``--partition`` list
   runs first dimension, then time, in chunks; ``rflow partitions
   status`` reads each multi key current.
8. (R32-PT09-4) ``rflow backfills create`` refuses, writing no campaign:
   two domains without ``DOMAIN=``, an unknown domain, ``--chunk 0``,
   ``--reprocess stale`` without partitions and an ``--asset`` not
   recorded on the domain with ``BACKFILL_INVALID``; a key that is no day
   of the daily domain and a multi key whose month is no month with
   ``PARTITION_KEY_INVALID``.
9. (F7, F8) ``rflow backfills wait`` on a seven-member ``--order
   sequential`` campaign: one worker drains it with no idle gap: each
   member's end made the campaign due in the same commit, so the worker
   requested the next member in the same pass and never slept to a stored
   time (``awaits: 0``, seven requests, each dispatched after the one
   before it finished); it reports ``succeeded`` and exits 0, and a repeat
   works nothing. A campaign of a failing flow with ``--on-failure fail``
   reports ``failed`` (the rest skipped behind it) and exits 1,
   ``BACKFILL_FAILED``; a cancelled one exits 5.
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
    return {{"key": context.key, "version": {version}}}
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
BROKEN = """\
from rflow.local import task


@task
def load():
    raise ValueError("always broken")
"""
# A dynamic domain; the body of acme waits, the first time only, until
# the journey has changed the membership.
STORES = """\
import time
from pathlib import Path

from rflow.local import asset, dynamic, partition_keys, task

HELD = Path({held!r})
RELEASE = Path({release!r})
SEEN = Path({seen!r})
stores = asset("geo:stores", partitions=dynamic("stores"))


@task(assets=["geo:stores"], record_assets=True)
def per_store():
    keys = partition_keys(stores)
    with SEEN.open("a", encoding="utf-8") as seen:
        seen.write(",".join(keys) + "\\n")
    if "acme" in keys and not HELD.exists():
        HELD.write_text("held")
        while not RELEASE.exists():
            time.sleep(0.05)
    return {{key: key.upper() for key in keys}}
"""
# Two daily assets: ``report`` reads ``orders`` of the same day.
DAYS = """\
from pathlib import Path

from rflow.local import asset, daily, partition_keys, task

SEEN = Path({seen!r})
orders = asset("sales:orders", partitions=daily(), start="2026-11-01")
report = asset("sales:report", partitions=daily(), start="2026-11-01")


def saw(task, keys):
    with SEEN.open("a", encoding="utf-8") as seen:
        seen.write(task + ":" + ",".join(keys) + "\\n")


@task(assets=["sales:orders"], record_assets=True)
def loads():
    keys = partition_keys(orders)
    saw("loads", keys)
    return {{key: 1 for key in keys}}


@task(assets=["sales:report"], record_assets=True)
def build(rows=orders.data()):
    keys = partition_keys(report)
    saw("build", keys)
    return {{key: len(rows) for key in keys}}
"""
# A dynamic upstream and a daily total of every customer (an ``all``
# mapping). The first day's body waits, the first time only, until the
# journey has changed the membership.
TOTALS = """\
import time
from pathlib import Path

from rflow.local import asset, daily, dynamic, partition_keys, task

HELD = Path({held!r})
RELEASE = Path({release!r})
SEEN = Path({seen!r})
FIRST = {first!r}
customers = asset("geo:customers", partitions=dynamic("customers"))
totals = asset("sales:totals", partitions=daily(), start="2026-11-01")


@task(assets=["geo:customers"], record_assets=True)
def tally():
    return {{key: 1 for key in partition_keys(customers)}}


@task(assets=["sales:totals"], record_assets=True)
def total(rows=customers.data(mapping="all")):
    keys = partition_keys(totals)
    with SEEN.open("a", encoding="utf-8") as seen:
        seen.write(",".join(keys) + ":" + ",".join(rows) + "\\n")
    if FIRST in keys and not HELD.exists():
        HELD.write_text("held")
        while not RELEASE.exists():
            time.sleep(0.05)
    return {{key: len(rows) for key in keys}}
"""
# A daily asset whose body fails for the days listed in BROKEN.
FLAKY = """\
from pathlib import Path

from rflow.local import asset, daily, partition_keys, task

BROKEN = Path({broken!r})
SEEN = Path({seen!r})
flaky = asset("sales:flaky", partitions=daily(), start="2026-11-01")


@task(assets=["sales:flaky"], record_assets=True)
def load_flaky():
    keys = partition_keys(flaky)
    with SEEN.open("a", encoding="utf-8") as seen:
        seen.write(",".join(keys) + "\\n")
    if set(keys) & set(BROKEN.read_text().split()):
        raise ValueError("a broken day")
    return {{key: 1 for key in keys}}
"""
# A multi domain of dynamic sources by month. While STALL exists the body
# waits until its worker is killed; it fails for the keys listed in BROKEN.
CAPTIONS = """\
import time
from pathlib import Path

from rflow.local import asset, dynamic, monthly, multi, partition_keys, task

STALL = Path({stall!r})
MARKER = Path({marker!r})
BROKEN = Path({broken!r})
SEEN = Path({seen!r})
raw = asset("captions:raw", partitions=multi(source=dynamic("sources"), month=monthly()))


@task(assets=["captions:raw"], record_assets=True)
def captions():
    keys = partition_keys(raw)
    if STALL.exists():
        MARKER.write_text("started")
        while True:
            time.sleep(1)
    with SEEN.open("a", encoding="utf-8") as seen:
        seen.write(",".join(keys) + "\\n")
    if set(keys) & set(BROKEN.read_text().split()):
        raise ValueError("a broken source month")
    return {{key: 1 for key in keys}}
"""
# Two daily assets written by two tasks; ``right`` fails for the days
# listed in BROKEN.
PAIR = """\
from pathlib import Path

from rflow.local import asset, daily, partition_keys, task

BROKEN = Path({broken!r})
SEEN = Path({seen!r})
left = asset("sales:left", partitions=daily(), start="2026-11-01")
right = asset("sales:right", partitions=daily(), start="2026-11-01")


def saw(task, keys):
    with SEEN.open("a", encoding="utf-8") as seen:
        seen.write(task + ":" + ",".join(keys) + "\\n")


@task(assets=["sales:left"], record_assets=True)
def load_left():
    keys = partition_keys(left)
    saw("left", keys)
    return {{key: 1 for key in keys}}


@task(assets=["sales:right"], record_assets=True)
def load_right():
    keys = partition_keys(right)
    saw("right", keys)
    if set(keys) & set(BROKEN.read_text().split()):
        raise ValueError("a broken day")
    return {{key: 1 for key in keys}}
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

    def tail(self):
        """The end of this worker's output so far."""
        self.output.flush()
        with open(self.output.name, "rb") as output:
            return output.read()[-2000:]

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
                                              out, "--json"], cwd=self.project, env=self.env)
        self.journey.command("project apply", [self.journey.flow, "project", "apply", out,
                                               "--json"], cwd=self.project, env=self.env)

    def flow(self, *args, code=0, error=None, cwd=None):
        stdout = self.journey.command(
            f"rflow {' '.join(str(a) for a in args[:3])}",
            [self.journey.flow, *args, "--profile", self.profile],
            cwd=cwd or self.empty, env=self.env, code=code, error=error)
        return json.loads(stdout) if code == 0 and stdout.strip() else None

    def backfills(self, *args, code=0, error=None, cwd=None):
        return self.flow("backfills", *args, "--json", code=code, error=error, cwd=cwd)

    def show(self, name, limit=256):
        return self.backfills("show", name, "--limit", str(limit))

    def await_campaign(self, name, code=0, error=None):
        """``rflow backfills wait NAME``: its JSON lines."""
        stdout = self.journey.command(
            f"rflow backfills wait {name}",
            [self.journey.flow, "backfills", "wait", name, "--profile", self.profile,
             "--logical-id", f"wait-{name}", "--no-maintenance"],
            cwd=self.empty, env=self.env, code=code, error=error)
        return [json.loads(line) for line in stdout.splitlines() if line.strip()]

    def wait(self, what, predicate, *processes):
        """Poll `predicate`; fail once every named process has exited."""
        while True:
            ended = bool(processes) and all(p.process.poll() is not None for p in processes)
            value = predicate()
            if value:
                return value
            require(not ended, f"every process exited before {what}: " + "; ".join(
                f"{p.name} exit {p.process.returncode}: {p.tail()!r}" for p in processes))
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

    def lose(self, run, task, marker, stall, name):
        """SIGKILL a worker inside `run`'s `task` body, which stalls while
        `stall` exists; return the hold a live worker then records."""
        doomed = Worker(self, name, "--lease-ms", "1000")

        def holds():
            return [h for h in self.flow("recovery", "list")["holds"] if h["run"] == run]

        # Under load the short lease may lapse before the body starts; the
        # attempt is then held just as if it had been killed inside its body.
        self.wait(f"the {run} body", lambda: marker.exists() or holds(), doomed)
        doomed.kill()
        stall.unlink()
        recovered = []

        def recover():
            found = holds()
            if found:
                return found
            recovered.append(Worker(self, f"{name}-recover{len(recovered)}", "--idle-exit", "1"))
            recovered[-1].exited()
            return None

        (hold,) = self.wait(f"the {run} hold", recover)
        require(hold["task"] == task, f"hold: {hold}")
        return hold

    def waits(self, runs, task, name):
        """{run: the waits of `task` in `run`} as ``tasks explain`` gives
        them for one live worker started as `name`."""
        def found(run):
            explained = self.flow("tasks", "explain", "--run-id", run, "--task", task)
            return [w["verdict"]["wait"] for w in explained["workers"]
                    if w["verdict"]["verdict"] == "wait"]

        live = Worker(self, name, "--idle-exit", "15")
        try:
            return {run: self.wait(f"{run} explained", lambda run=run: found(run), live)
                    for run in runs}
        finally:
            live.exited()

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
    # Each finished member woke the campaign at once, so more than the
    # first four may be admitted, but never more than four open.
    open_before = [r for r in before if r["outcome"] is None]
    require(len(before) >= 4 and 1 <= len(open_before) <= 4
            and [r["key"] for r in before] == [key(DAY_S + n * 60) for n in range(len(before))],
            f"admitted before the kill: {before}")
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
    blocked = case.await_campaign("listed", code=4, error="BACKFILL_BLOCKED")[-1]
    require(blocked["outcome"] == {"result": "waiting", "ended": False, "waiting_on": "bad"},
            f"wait: {blocked}")
    shown = case.show("listed")
    # Requests are listed by key.
    require(sorted((r["key"], r["outcome"]) for r in shown["requests"])
            == [("bad", "failed"), ("good", "succeeded")], f"wait: {shown['requests']}")
    case.backfills("repair", "listed", "good", code=2, error="BACKFILL_NOT_REPAIRABLE")
    # With on-failure skip the members behind the failed one go on.
    case.backfills("create", "fragile", "--keys", keys.name, "--order", "sequential",
                   "--on-failure", "skip", "--reprocess", "all", "--name", "skipping",
                   cwd=case.root)
    went_on = case.await_campaign("skipping", code=1, error="BACKFILL_FAILED")[-1]
    require(went_on["state"] == "completed" and went_on["coverage"]["failed"] == 1
            and went_on["coverage"]["succeeded"] == 3, f"skip: {went_on}")
    require(sorted((r["key"], r["outcome"]) for r in case.show("skipping")["requests"])
            == [("bad", "failed"), ("good", "succeeded"), ("last", "succeeded"),
                ("later", "succeeded")], f"skip: {case.show('skipping')['requests']}")
    (case.root / "fixed").touch()
    repair = case.backfills("repair", "listed", "bad")
    require(repair["parent"] == "listed:bad" and repair["run"] == "listed:bad.r1"
            and not repair["replayed"], f"repair: {repair}")
    require(case.backfills("repair", "listed", "bad")["replayed"], "a repeated repair")
    done = case.await_campaign("listed")[-1]
    require(done["outcome"]["result"] == "succeeded" and done["state"] == "completed",
            f"wait after the repair: {done}")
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


def drained(case):
    # 9. A sequential campaign drains with no idle gap; wait reports outcomes.
    case.flow_file("broken", BROKEN)
    case.apply()
    keys = case.root / "seven.txt"
    days = [f"2026-11-{day:02d}" for day in range(1, 8)]
    keys.write_text("\n".join(days) + "\n")
    case.backfills("create", "orders", "--keys", keys.name, "--order", "sequential",
                   "--reprocess", "all", "--name", "seven", cwd=case.root)
    events = case.await_campaign("seven")
    exited = next(e for e in events if e.get("event") == "exited")
    # Each member's end made the campaign due in its own commit: the worker
    # requested the next member at once and never slept to a stored time.
    require(exited["awaits"] == 0 and exited["automation"]["requested"] == 7,
            f"idle gaps: {exited}")
    last = events[-1]
    require(last["event"] == "backfill" and last["state"] == "completed"
            and last["outcome"]["result"] == "succeeded"
            and last["coverage"]["succeeded"] == 7, f"seven: {last}")
    requests = sorted(case.show("seven")["requests"], key=lambda r: r["dispatched_at_ms"])
    require([r["key"] for r in requests] == days, f"order: {requests}")
    for before, after in zip(requests, requests[1:]):
        require(after["dispatched_at_ms"] >= before["finished_at_ms"],
                f"{after['key']} was dispatched before {before['key']} finished")
    again = case.await_campaign("seven")
    require([e["event"] for e in again] == ["backfill"], f"a repeat worked: {again}")
    case.backfills("create", "broken", "--keys", keys.name, "--order", "sequential",
                   "--on-failure", "fail", "--reprocess", "all", "--name", "doomed",
                   cwd=case.root)
    failed = case.await_campaign("doomed", code=1, error="BACKFILL_FAILED")[-1]
    require(failed["outcome"]["result"] == "failed" and failed["coverage"]["failed"] == 1
            and failed["coverage"]["skipped"] == {"predecessor_failed": 6},
            f"doomed: {failed}")
    case.backfills("create", "broken", "--keys", keys.name, "--order", "sequential",
                   "--on-failure", "wait", "--reprocess", "all", "--name", "dropped",
                   cwd=case.root)
    case.backfills("cancel", "dropped", "--reason", "not wanted")
    case.await_campaign("dropped", code=5, error="BACKFILL_CANCELLED")
    print("drained: seven sequential members ran with no idle gap under rflow backfills "
          "wait (exit 0); a failed campaign exited 1 and a cancelled one 5")


def lines(path):
    return path.read_text().splitlines() if path.exists() else []


def partitioned(case):
    # 4. Partition campaigns: a pinned dynamic revision, chunks, status.
    held, release = case.root / "held", case.root / "release"
    stores_seen, days_seen = case.root / "stores.seen", case.root / "days.seen"
    case.flow_file("stores", STORES.format(held=str(held), release=str(release),
                                           seen=str(stores_seen)))
    case.flow_file("days", DAYS.format(seen=str(days_seen)))
    case.apply()

    def project(*args, code=0, error=None):
        return case.journey.command(
            f"rflow {' '.join(str(a) for a in args[:2])}",
            [case.journey.flow, *args, "--target", "shared"],
            cwd=case.project, env=case.env, code=code, error=error)

    project("partitions", "add", "stores", "acme", "bolt", "cole")
    created = case.backfills("create", "stores", "--partitions", "all", "--max-active", "1",
                             "--name", "stores-all")["backfill"]
    pinned_revision = created["values"]["membership.revisions"]["stores"]
    worker = Worker(case, "stores", "--idle-exit", "15")
    case.wait("the held body", held.exists, worker)
    project("partitions", "retire", "stores", "bolt", "--reason", "closed for the journey")
    project("partitions", "add", "stores", "dana")
    project("partitions", "add", "stores", "bolt")
    release.touch()
    worker.exited()
    shown = case.show("stores-all")
    require(shown["backfill"]["state"] == "completed", f"stores-all: {shown['backfill']}")
    require([r["key"] for r in shown["requests"]] == ["acme", "bolt", "cole"],
            f"members: {shown['requests']}")
    for request in shown["requests"]:
        context = request["context"]
        require(context["partitions"] == {"stores": {"keys": [request["key"]]}}
                and context["partition_revisions"]["stores"] == pinned_revision
                and request["outcome"] == "succeeded", f"member: {request}")
    require(sorted(lines(stores_seen)) == ["acme", "bolt", "cole"],
            f"bodies saw: {lines(stores_seen)}")
    slices = shown["slices"]
    require(slices["domain"] == "stores" and slices["revision"] == pinned_revision
            and slices["succeeded"] == 3 and slices["materialized"] == 3, f"slices: {slices}")
    later = case.backfills("create", "stores", "--partitions", "all", "--name", "stores-now")
    require(later["backfill"]["values"]["membership.revisions"]["stores"] > pinned_revision,
            f"a later campaign: {later}")
    case.backfills("cancel", "stores-now", "--reason", "only its revision is checked")

    days = [f"2026-11-0{n}" for n in range(1, 6)]
    span = f"{days[0]}..{days[-1]}"
    case.backfills("create", "days", "--partitions", span, "--chunk", "2", "--name", "chunked")
    Worker(case, "chunked", "--idle-exit", "15").exited()
    shown = case.show("chunked")
    require(shown["backfill"]["state"] == "completed", f"chunked: {shown['backfill']}")
    selections = [(r["key"], next(iter(r["context"]["partitions"].values())))
                  for r in shown["requests"]]
    require(selections == [(days[0], {"range": days[0:2]}), (days[2], {"range": days[2:4]}),
                           (days[4], {"keys": [days[4]]})], f"chunks: {selections}")
    slices = shown["slices"]
    require((slices["chunk"], slices["requested"], slices["succeeded"], slices["materialized"])
            == (2, 5, 5, 5), f"slices: {slices}")
    require(sorted(lines(days_seen)) == sorted(
        [f"{task}:{','.join(days[i:i + 2])}" for task in ("build", "loads") for i in (0, 2)]
        + [f"build:{days[4]}", f"loads:{days[4]}"]), f"bodies saw: {lines(days_seen)}")
    case.backfills("create", "days", "--partitions", span, "--name", "again")
    Worker(case, "again", "--idle-exit", "15").exited()
    shown = case.show("again")
    require(shown["backfill"]["state"] == "completed" and not shown["requests"]
            and shown["slices"]["not_run"] == {"current": 5}, f"again: {shown}")
    project("run", "days", "--run-id", "loads-again", "--partition", days[2],
            "--asset", "sales:orders")
    case.backfills("create", "days", "--partitions", span, "--reprocess", "stale",
                   "--asset", "sales:report", "--chunk", "4", "--name", "stale-report")
    before = len(lines(days_seen))
    Worker(case, "stale-report", "--idle-exit", "15").exited()
    shown = case.show("stale-report")
    require([r["key"] for r in shown["requests"]] == [days[2]]
            and shown["requests"][0]["context"]["select"] == {"assets": ["sales:report"]}
            and shown["slices"]["not_run"] == {"current": 4}
            and shown["slices"]["succeeded"] == 1, f"stale-report: {shown}")
    require(lines(days_seen)[before:] == [f"build:{days[2]}"],
            f"the stale member ran: {lines(days_seen)[before:]}")
    print("partitioned: a campaign kept its pinned dynamic revision through retire, discovery "
          "and reintroduction; five days ran as three chunks; missing ran nothing and stale "
          "only the rerun day's report, with coverage by slice")


def target(case, *args, code=0, error=None):
    return case.journey.command(
        f"rflow {' '.join(str(a) for a in args[:2])}",
        [case.journey.flow, *args, "--target", "shared"],
        cwd=case.project, env=case.env, code=code, error=error)


def mapped(case):
    # 5. S12: a campaign member reads an `all` mapping at the campaign's cut.
    held, release = case.root / "totals.held", case.root / "totals.release"
    seen = case.root / "totals.seen"
    days = ["2026-11-01", "2026-11-02"]
    case.flow_file("totals", TOTALS.format(held=str(held), release=str(release),
                                           seen=str(seen), first=days[0]))
    case.apply()
    target(case, "partitions", "add", "customers", "acme", "bolt", "cole")
    # The tally alone: `total` is not selected, so no day is.
    target(case, "run", "totals", "--run-id", "customers-seed", "--partitions",
           "customers=all", "--asset", "geo:customers")
    target(case, "run", "totals", "--run-id", "unselected", "--partitions", "customers=all",
           code=2, error="PARTITION_SELECTION_REQUIRED")
    target(case, "partitions", "retire", "customers", "cole", "--reason", "before the campaign")
    created = case.backfills("create", "totals", "--partitions", f"daily={days[0]}..{days[1]}",
                             "--asset", "sales:totals", "--max-active", "1",
                             "--name", "totals-days")["backfill"]
    pinned_revision = created["values"]["membership.revisions"]["customers"]
    worker = Worker(case, "totals", "--idle-exit", "15")
    case.wait("the held total", held.exists, worker)
    target(case, "partitions", "add", "customers", "cole")
    release.touch()
    worker.exited()
    shown = case.show("totals-days")
    require(shown["backfill"]["state"] == "completed"
            and [(r["key"], r["outcome"]) for r in shown["requests"]]
            == [(days[0], "succeeded"), (days[1], "succeeded")], f"totals-days: {shown}")
    for request in shown["requests"]:
        context = request["context"]
        require(context["partition_revisions"]["customers"] == pinned_revision
                and context["select"] == {"assets": ["sales:totals"]}, f"member: {request}")
        tasks = case.flow("deploy", "inspect", "--run-id", request["run"])["tasks"]
        require(tasks["tally"]["state"] == "skipped" and tasks["total"]["state"] == "succeeded",
                f"{request['run']}: {tasks}")
    require(lines(seen) == [f"{days[0]}:acme,bolt", f"{days[1]}:acme,bolt"],
            f"the members read: {lines(seen)}")
    target(case, "run", "totals", "--run-id", "totals-fresh", "--partition",
           f"daily={days[1]}", "--asset", "sales:totals")
    require(lines(seen)[-1] == f"{days[1]}:acme,bolt,cole", f"a fresh run read: {lines(seen)}")
    print("mapped: both campaign members read acme and bolt, the campaign's cut, though cole "
          "was rediscovered while the first ran; a fresh run read cole too")


def refailed(case):
    # 6. --reprocess failed over partitions.
    broken, seen = case.root / "flaky.broken", case.root / "flaky.seen"
    days = [f"2026-11-0{n}" for n in range(1, 6)]
    broken.write_text(f"{days[2]}\n{days[3]}\n")
    case.flow_file("flaky", FLAKY.format(broken=str(broken), seen=str(seen)))
    case.apply()
    case.backfills("create", "flaky", "--partitions", f"{days[0]}..{days[3]}", "--chunk", "2",
                   "--name", "flaky-first")
    Worker(case, "flaky-first", "--idle-exit", "15").exited()
    shown = case.show("flaky-first")
    require([(r["key"], r["outcome"]) for r in shown["requests"]]
            == [(days[0], "succeeded"), (days[2], "failed")], f"flaky-first: {shown}")
    broken.write_text(f"{days[2]}\n")
    span = f"{days[0]}..{days[4]}"
    case.backfills("create", "flaky", "--partitions", span, "--reprocess", "failed",
                   "--name", "flaky-failed")
    Worker(case, "flaky-failed", "--idle-exit", "15").exited()
    shown = case.show("flaky-failed")
    require(shown["backfill"]["values"]["prior"] == ["flaky-first"]
            and [(r["key"], r["outcome"]) for r in shown["requests"]]
            == [(days[2], "failed"), (days[3], "succeeded"), (days[4], "succeeded")]
            and shown["slices"]["not_run"] == {"succeeded": 2}, f"flaky-failed: {shown}")
    broken.write_text("")
    before = len(lines(seen))
    case.backfills("create", "flaky", "--partitions", span, "--reprocess", "failed",
                   "--name", "flaky-again")
    Worker(case, "flaky-again", "--idle-exit", "15").exited()
    shown = case.show("flaky-again")
    require([(r["key"], r["outcome"]) for r in shown["requests"]] == [(days[2], "succeeded")]
            and shown["slices"]["not_run"] == {"succeeded": 4}, f"flaky-again: {shown}")
    require(lines(seen)[before:] == [days[2]], f"flaky-again ran: {lines(seen)[before:]}")
    # A day whose newest member failed, written since outside any campaign.
    broken.write_text(f"{days[4]}\n")
    case.backfills("create", "flaky", "--partitions", f"{days[4]}..{days[4]}", "--reprocess",
                   "all", "--name", "flaky-broken")
    Worker(case, "flaky-broken", "--idle-exit", "15").exited()
    shown = case.show("flaky-broken")
    require([(r["key"], r["outcome"]) for r in shown["requests"]] == [(days[4], "failed")],
            f"flaky-broken: {shown}")
    broken.write_text("")
    target(case, "run", "flaky", "--run-id", "flaky-outside", "--partition", days[4])
    status = json.loads(target(case, "partitions", "status", "sales:flaky", "--partitions", span))
    found = {s["key"]: s["status"] for s in status["slices"]}
    require(found == {day: "current" for day in days}, f"status: {status}")
    before = len(lines(seen))
    case.backfills("create", "flaky", "--partitions", span, "--reprocess", "failed",
                   "--name", "flaky-last")
    Worker(case, "flaky-last", "--idle-exit", "15").exited()
    shown = case.show("flaky-last")
    require(shown["backfill"]["state"] == "completed" and not shown["requests"]
            and shown["slices"]["not_run"] == {"succeeded": 5}, f"flaky-last: {shown}")
    require(lines(seen)[before:] == [], f"flaky-last ran: {lines(seen)[before:]}")
    print("refailed: --reprocess failed re-ran the days whose newest member failed and the day "
          "no campaign ran, never one whose newest member succeeded, nor a failed day "
          "written since outside any campaign")


def judged(case):
    # 6b. (R32-PT09-6) every judged asset: a failed day of ``pair`` (two
    # assets) is passed over only once both were written since.
    broken, seen = case.root / "pair.broken", case.root / "pair.seen"
    days = ["2026-11-01", "2026-11-02"]
    span = f"{days[0]}..{days[1]}"
    broken.write_text(f"{days[0]}\n")
    case.flow_file("pair", PAIR.format(broken=str(broken), seen=str(seen)))
    case.apply()
    case.backfills("create", "pair", "--partitions", span, "--name", "pair-first")
    Worker(case, "pair-first", "--idle-exit", "15").exited()
    shown = case.show("pair-first")
    require([(r["key"], r["outcome"]) for r in shown["requests"]]
            == [(days[0], "failed"), (days[1], "succeeded")], f"pair-first: {shown}")
    # An ordinary run writes `left` of the failed day: `right` is not
    # written since, so the day runs again (and fails again).
    target(case, "run", "pair", "--run-id", "left-only", "--partition", days[0], "--asset",
           "sales:left")
    status = json.loads(target(case, "partitions", "status", "sales:left", "--partitions",
                               span))
    require({s["key"]: s["status"] for s in status["slices"]}
            == {day: "current" for day in days}, f"left status: {status}")
    case.backfills("create", "pair", "--partitions", span, "--reprocess", "failed",
                   "--name", "pair-one")
    before = len(lines(seen))
    Worker(case, "pair-one", "--idle-exit", "15").exited()
    shown = case.show("pair-one")
    require([(r["key"], r["outcome"]) for r in shown["requests"]] == [(days[0], "failed")]
            and shown["slices"]["not_run"] == {"succeeded": 1}, f"pair-one: {shown}")
    require(sorted(lines(seen)[before:]) == [f"left:{days[0]}", f"right:{days[0]}"],
            f"pair-one ran: {lines(seen)[before:]}")
    # Both assets written since, by two ordinary runs: passed over.
    broken.write_text("")
    target(case, "run", "pair", "--run-id", "left-since", "--partition", days[0], "--asset",
           "sales:left")
    target(case, "run", "pair", "--run-id", "right-since", "--partition", days[0], "--asset",
           "sales:right")
    before = len(lines(seen))
    case.backfills("create", "pair", "--partitions", span, "--reprocess", "failed",
                   "--name", "pair-both")
    Worker(case, "pair-both", "--idle-exit", "15").exited()
    shown = case.show("pair-both")
    require(shown["backfill"]["state"] == "completed" and not shown["requests"]
            and shown["slices"]["not_run"] == {"succeeded": 2}, f"pair-both: {shown}")
    require(lines(seen)[before:] == [], f"pair-both ran: {lines(seen)[before:]}")
    print("judged: a failed day of two assets ran again while only one was written since, "
          "and was passed over once both were")


def invalid(case):
    # 8. (R32-PT09-4) refused campaigns write nothing.
    before = case.count("automation", "kind = 'backfill'")
    for label, args, code in (
        ("two domains without DOMAIN=",
         ("totals", "--partitions", "2026-11-01..2026-11-02"), "BACKFILL_INVALID"),
        ("an unknown domain", ("days", "--partitions", "nope=2026-11-01..2026-11-02"),
         "BACKFILL_INVALID"),
        ("--chunk 0", ("days", "--partitions", "2026-11-01..2026-11-02", "--chunk", "0"),
         "BACKFILL_INVALID"),
        ("--reprocess stale without partitions",
         ("orders", "--every", "1h", "--from", "2026-12-01T00:00:00Z", "--to",
          "2026-12-01T03:00:00Z", "--reprocess", "stale"), "BACKFILL_INVALID"),
        ("an asset not recorded on the domain",
         ("days", "--partitions", "2026-11-01..2026-11-02", "--asset", "geo:stores"),
         "BACKFILL_INVALID"),
        ("a key that is no day", ("days", "--partitions", "2026-13-01..2026-13-02"),
         "PARTITION_KEY_INVALID"),
        ("a multi key whose month is no month",
         ("captions", "--partition", "source.month=alpha|2026-13"), "PARTITION_KEY_INVALID"),
    ):
        case.backfills("create", *args, "--name", "refused", code=2, error=code)
    require(case.count("automation", "kind = 'backfill'") == before,
            "a refused campaign wrote a row")
    print("invalid: two domains without DOMAIN=, an unknown domain, --chunk 0, stale without "
          "partitions and an unrecorded asset were BACKFILL_INVALID; keys outside the domain "
          "PARTITION_KEY_INVALID; nothing written")


def selected(request):
    return request["context"]["partitions"]["source.month"]["keys"]


def multied(case):
    # 7. A campaign over a multi domain.
    stall, marker = case.root / "captions.stall", case.root / "captions.started"
    broken, seen = case.root / "captions.broken", case.root / "captions.seen"
    broken.write_text("")
    case.flow_file("captions", CAPTIONS.format(stall=str(stall), marker=str(marker),
                                               broken=str(broken), seen=str(seen)))
    case.apply()
    target(case, "partitions", "add", "sources", "alpha", "beta")
    case.backfills("create", "captions", "--partitions",
                   "source.month=alpha|2026-01..beta|2026-02", code=2,
                   error="PARTITION_RANGE_UNORDERED")
    case.backfills("create", "captions", "--partitions", "source.month=all", code=2,
                   error="PARTITION_SELECTION_UNBOUNDED")
    alpha = [f"alpha|2026-0{m}" for m in range(1, 7)]
    stall.write_text("")
    created = case.backfills("create", "captions", "--partitions",
                             f"source.month={alpha[0]}..{alpha[-1]}", "--chunk", "2",
                             "--max-active", "1", "--name", "hist-alpha")["backfill"]
    revisions = created["values"]["membership.revisions"]
    require(len(revisions) == 3 and {"source.month", "sources"} <= set(revisions),
            f"the multi domain and its dimensions are pinned: {created}")
    doomed = Worker(case, "captions-doomed", "--lease-ms", "1000")

    def holds():
        return [h for h in case.flow("recovery", "list")["holds"]
                if h["run"].startswith("hist-alpha:")]

    # Under load the short lease may lapse before the body starts; the
    # attempt is then held just as if it had been killed inside its body.
    case.wait("the first captions body", lambda: marker.exists() or holds(), doomed)
    doomed.kill()
    stall.unlink()
    recovered = []

    def recover():
        found = holds()
        if found:
            return found
        recovered.append(Worker(case, f"captions-recover{len(recovered)}", "--idle-exit", "1"))
        recovered[-1].exited()
        return None

    (hold,) = case.wait("the captions hold", recover)
    Worker(case, "captions-idle", "--idle-exit", "15").exited()
    shown = case.show("hist-alpha")
    require([(selected(r), r["outcome"]) for r in shown["requests"]] == [(alpha[0:2], None)],
            f"passed the hold: {shown['requests']}")
    case.flow("recovery", "resolve", "--run", hold["run"], "--task", "captions",
              "--epoch", str(hold["epoch"]), "--action", "authorise-repeat",
              "--risk", "possible_overlap_and_duplicate_effects", "--actor", "operator",
              "--explanation", "the killed body wrote nothing")
    Worker(case, "captions-resolved", "--idle-exit", "15").exited()
    shown = case.show("hist-alpha")
    members = sorted(shown["requests"], key=lambda r: r["evaluation"])
    require(shown["backfill"]["state"] == "completed"
            and [(selected(r), r["outcome"]) for r in members]
            == [(alpha[i:i + 2], "succeeded") for i in (0, 2, 4)], f"hist-alpha: {shown}")
    slices = shown["slices"]
    require((slices["domain"], slices["chunk"], slices["requested"], slices["succeeded"],
             slices["materialized"]) == ("source.month", 2, 6, 6, 6), f"slices: {slices}")
    require(lines(seen) == [",".join(alpha[i:i + 2]) for i in (0, 2, 4)],
            f"bodies saw: {lines(seen)}")

    beta = [f"beta|2026-0{m}" for m in range(1, 4)]
    broken.write_text(f"{beta[1]}\n")
    span = f"source.month={beta[0]}..{beta[-1]}"
    case.backfills("create", "captions", "--partitions", span, "--name", "beta-first")
    Worker(case, "beta-first", "--idle-exit", "15").exited()
    shown = case.show("beta-first")
    require(sorted((selected(r), r["outcome"]) for r in shown["requests"])
            == [([beta[0]], "succeeded"), ([beta[1]], "failed"), ([beta[2]], "succeeded")],
            f"beta-first: {shown}")
    broken.write_text("")
    case.backfills("create", "captions", "--partitions", span, "--reprocess", "failed",
                   "--name", "beta-failed")
    Worker(case, "beta-failed", "--idle-exit", "15").exited()
    shown = case.show("beta-failed")
    require([(selected(r), r["outcome"]) for r in shown["requests"]]
            == [([beta[1]], "succeeded")]
            and shown["slices"]["not_run"] == {"succeeded": 2}, f"beta-failed: {shown}")
    case.backfills("create", "captions", "--partition", "source.month=beta|2026-05",
                   "--partition", "source.month=alpha|2026-07", "--partition",
                   "source.month=beta|2026-04", "--chunk", "2", "--max-active", "1",
                   "--name", "picked")
    Worker(case, "picked", "--idle-exit", "15").exited()
    shown = case.show("picked")
    members = sorted(shown["requests"], key=lambda r: r["evaluation"])
    require(shown["backfill"]["state"] == "completed"
            and [selected(r) for r in members]
            == [["alpha|2026-07", "beta|2026-04"], ["beta|2026-05"]], f"picked: {shown}")
    status = json.loads(target(case, "partitions", "status", "captions:raw", "--partitions",
                               f"{alpha[0]}..{alpha[-1]}"))
    require({s["key"]: s["status"] for s in status["slices"]}
            == {key: "current" for key in alpha}, f"status: {status}")
    print("multi: a campaign over source.month ran three chunks of two multi keys in time "
          "order, held its killed member until authorise-repeat, reran only the failed "
          "beta key, ordered a key list by source then month and refused what a run "
          "could not select")


def run(journey, postgres):
    case = Case(journey, postgres, "backfill")
    try:
        pinned(case)
        resumed(case)
        repaired(case)
        partitioned(case)
        mapped(case)
        refailed(case)
        judged(case)
        multied(case)
        invalid(case)
        drained(case)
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
    except (AssertionError, KeyError, OSError, ValueError, StopIteration, TypeError) as error:
        print(f"FAIL installed {name} ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed {name} ({backend}): {args.wheel}")
    return 0


def main():
    return execute(arguments(__doc__), "backfills", run)


if __name__ == "__main__":
    raise SystemExit(main())
