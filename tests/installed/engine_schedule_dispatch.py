"""Schedule evaluation and dispatch across processes, crashes and refusals,
from an exact installed wheel (AU-02, AU-04; R32-PC11-6, PC11-8 to PC11-13).

    python3 -B tests/installed/engine_schedule_dispatch.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey writes a project whose
target ``shared`` is a SQLite deployment or (``--postgres``) a disposable
socket-only PostgreSQL 16.4 deployment. Every schedule is declared
``paused: true`` and an operator resumes it when its step begins, so one step
never evaluates another's ticks. The hourly schedules tick at minute M of the
hour (UTC), where M is chosen so the latest tick is half an hour old and the
next half an hour ahead: no tick falls inside the journey. No step sleeps:
each waits for a process to stop, exit or for a stored state, bounded by the
processes that can make it true.

Crash points are real SIGKILLs of the installed ``rflow`` process group,
held at a named point of its automation pass by the test hook
``RUSTFLOW_AUTOMATION_STOP=DIR`` (``flow_engine::automation::stop``): the
process writes ``DIR/POINT.PID.stopped`` and waits for ``DIR/POINT.go``.

1. (PC11-8) with nothing due, ``rflow run --target shared`` exits
   ``no_work`` and the full deployment dump is unchanged; a schedule whose
   ``start`` lies ahead (a cursor ahead of the clock) is evaluated by an
   automation worker without a tick: revision and evaluation 0, no request,
   no evaluation row, due at its first tick;
2. (PC11-11) a ``--role tasks`` worker leaves a due schedule alone (no pass,
   evaluation 0); a ``--role automation`` worker evaluates it;
3. (PC11-8) two automation workers both read schedule ``p8`` due, held at
   ``evaluation-read``, and both read its pending request, held at
   ``dispatch-read``; released together they write one request and one run
   ``p8:KEY`` carrying the tick's context; once the run finished, the next
   evaluation records its outcome and end on the request;
4. (PC11-9) a worker SIGKILLed with its evaluation written but not committed
   leaves the row, its cursor and its requests as they were, and the next
   worker computes the same tick from the same cursor; one killed after the
   evaluation committed (a lost acknowledgement, dispatch stopped) leaves its
   request pending and another worker dispatches it; one killed before
   submitting the run, after the run committed but before the mark, and with
   the mark written but not committed: the next worker creates the run or
   finds it by its stable id and marks the request once. Every tick has one
   request and one run, each run one attempt;
5. (PC11-12, PC11-13) ``rflow schedules pause`` leaves ``p12`` paused with no
   due time and its cursor, a repeat writes nothing (dump unchanged), a
   worker evaluates nothing while it is paused; ``resume`` makes it due at
   once and the next evaluation follows ``catchup: latest`` from the cursor
   (the latest of four ticks, three coalesced). Its pending request (the
   evaluator killed after its commit) is ``SCHEDULE_TICK_REQUESTED`` to skip
   and dispatches while the schedule is paused; skipping it then is
   ``SCHEDULE_TICK_DISPATCHED`` naming the run, a coalesced tick
   ``SCHEDULE_TICK_PASSED``, a non-tick ``SCHEDULE_NOT_A_TICK``;
6. (PC11-11) with flow ``limited`` at ``max-active-runs: 1, on-limit: skip``
   and one unfinished run, the ``latest`` tick of ``live`` is ``skipped:
   run_limit`` and the ``all`` tick of ``catch`` stays pending, then runs
   once the limit frees; a run of ``dup``'s tick id with other content makes
   its request ``skipped: run_conflict``;
7. (PC11-10) ``late`` (``start-deadline: 10m``) records its half-hour-old
   tick ``skipped: missed_deadline``; ``old`` (02:00 in America/New_York,
   ``start`` in 2001) pins its calendar from 2000 through fifteen years after
   the current five-year period, so its first pass requests the latest tick
   before now and coalesces every one since 2001 instead of failing (W7,
   F10; a tick past a calendar's end failing is engine conformance);
   ``paged`` (``catchup: {mode: all, batch: 2}``,
   ``max-backlog: 3``, five missed ticks, a body held on a gate) requests two
   ticks, then one, then holds at ``backlog_full`` with three open; as the
   runs finish it resumes and requests the other two, oldest first;
   ``none`` (every minute, ``catchup: none``) records the missed ticks as
   ``missed``, runs none of them, and runs the next tick on time; skipping a
   missed tick (behind the cursor, no row) is ``SCHEDULE_TICK_PASSED``;
8. (PC11-11) with ``gone``'s request pending, the project retires flow
   ``other`` (``flows.on-missing: retire``) and keeps ``gone``
   (``schedules.on-missing: warn``): the request is ``skipped:
   flow_retired``, the schedule's evaluations are ``target_retired`` with the
   cursor moved to the database time, recorded once over two evaluations;
9. (PC11-12) once ``p12`` is retired by the project, ``pause``, ``resume``
   and ``skip`` are refused with ``AUTOMATION_ENDED``;
10. (PC11-6) ``deploy submit --flow ctx --param a=1 --param b=x`` stores the
   canonical context ``{"params": {"a": "1", "b": "x"}}``; the same
   parameters in another order replay the run and write nothing; other
   parameters or none under that run id, and parameters under a context-free
   run's id, are ``DEPLOY_RUN_CONFLICT`` with the dump unchanged; a context
   over 4096 bytes is ``RUN_CONTEXT_TOO_LARGE`` and writes nothing;
   ``--schedule p8 --tick T`` stores the tick (key, time, interval) p8's
   dispatched run carries, replays with nothing written and conflicts with plain parameters; both
   attempts of ``ctx``'s task (the first fails, one retry) read the same
   context.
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
import time
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

SCHEMA = "rf_dispatch"
DATABASE = "dispatch"
HOUR = 3600
MINUTE = 60
STOP_ENV = "RUSTFLOW_AUTOMATION_STOP"
SIMPLE = """\
from rflow.local import task


@task
def step():
    return 1
"""
# The body holds until the gate file exists.
GATED = """\
import time
from pathlib import Path

from rflow.local import task

GATE = Path({gate!r})


@task
def step():
    while not GATE.exists():
        time.sleep(0.05)
    return 1
"""
# Every attempt appends the run's context; the first one asks for its retry.
CONTEXT = """\
import json
from pathlib import Path

from rflow.local import RetryTask, run_context, task

MARKS = Path({marks!r})


@task(retry={{"delay_ms": 1}})
def step():
    with MARKS.open("a") as marks:
        marks.write(json.dumps(run_context().as_dict(), sort_keys=True) + "\\n")
    if len(MARKS.read_text().splitlines()) == 1:
        raise RetryTask()
    return 1
"""
PROJECT = """\
version: 1
name: sales
default-target: shared
targets:
  shared:
    backend: {backend}
flows:
{flows_extra}  settings:
    limited:
      max-active-runs: 1
      on-limit: skip
schedules:
{schedules_extra}{schedules}"""


def rfc3339(at_s):
    return datetime.fromtimestamp(at_s, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def seconds(text):
    return int(datetime.strptime(text, "%Y-%m-%dT%H:%M:%SZ")
               .replace(tzinfo=timezone.utc).timestamp())


def new_york_2am_through(at_s):
    """The latest 02:00 America/New_York at or before ``at_s``, in UTC
    seconds (the host's zone data, as the plan pins it)."""
    from zoneinfo import ZoneInfo
    zone = ZoneInfo("America/New_York")
    local = datetime.fromtimestamp(at_s, zone)
    for back in range(3):
        day = local.date() - timedelta(days=back)
        tick = int(datetime(day.year, day.month, day.day, 2, tzinfo=zone).timestamp())
        if tick <= at_s:
            return tick
    raise AssertionError(f"no 02:00 New York tick before {at_s}")


def key(at_s):
    return datetime.fromtimestamp(at_s, timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def exited(stdout):
    events = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
    return next(e for e in events if e.get("event") == "exited")


class Process:
    """One background ``rflow`` process in its own process group."""

    def __init__(self, case, name, args, stop=None):
        directory = case.root / "processes" / name
        directory.mkdir(parents=True)
        self.name = name
        self.output = (directory / "stdout").open("w+b")
        self.errors = (directory / "stderr").open("w+b")
        env = dict(case.journey.env)
        if stop is not None:
            env[STOP_ENV] = str(stop)
        self.process = subprocess.Popen(
            [case.journey.flow, *args], cwd=case.project, env=env, stdin=subprocess.DEVNULL,
            stdout=self.output, stderr=self.errors, start_new_session=True)
        case.started.append(self)

    def alive(self):
        return self.process.poll() is None

    def kill(self):
        """SIGKILL the command and every process under it, as a crash does.
        The native worker runs in its own session, so the tree is followed
        by parent; each process found is stopped first, so none forks or is
        reparented away before the whole tree is killed."""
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

    def finish(self, code=0):
        returned = self.process.wait()
        self.output.seek(0)
        self.errors.seek(0)
        stdout = self.output.read().decode("utf-8", errors="replace")
        stderr = self.errors.read().decode("utf-8", errors="replace")
        require(returned == code,
                f"{self.name}: expected exit {code}, got {returned}\n{stdout}\n{stderr}")
        return stdout


class Stop:
    """A stop directory: the points it holds a process at."""

    def __init__(self, case, name, points):
        self.dir = case.root / "stops" / name
        self.dir.mkdir(parents=True)
        for point, automation in points.items():
            (self.dir / point).write_text(automation)

    def stopped(self, point):
        return sorted(self.dir.glob(f"{point}.*.stopped"))

    def release(self, point):
        (self.dir / f"{point}.go").write_text("")


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "dispatch"
        self.project = self.root / "project"
        (self.project / "flows").mkdir(parents=True)
        self.started = []
        self.gate = self.root / "gated.open"
        for flow in ("orders", "limited", "other"):
            (self.project / "flows" / f"{flow}.py").write_text(SIMPLE)
        (self.project / "flows" / "gated.py").write_text(GATED.format(gate=str(self.gate)))
        self.context_marks = self.root / "ctx.marks"
        (self.project / "flows" / "ctx.py").write_text(
            CONTEXT.format(marks=str(self.context_marks)))
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            self.backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
        else:
            self.database = self.root / "deployment.db"
            self.backend = f"{{sqlite: {json.dumps(str(self.database))}}}"
        now = int(time.time()) // MINUTE * MINUTE
        self.minute = (now // MINUTE + 30) % 60
        # The latest tick at minute M is half an hour old, the next half an
        # hour ahead.
        self.last = now - 30 * MINUTE
        self.now = now
        self.schedules = self.declare()

    def declare(self):
        hourly = f"cron: '{self.minute} * * * *'"
        one = rfc3339(self.last - 30 * MINUTE)

        def entry(name, flow, *lines, cron=hourly, start=one):
            body = f"    flow: {flow}\n" + "".join(
                f"    {line}\n" for line in (cron, *lines, f"start: '{start}'", "paused: true"))
            return f"  {name}:\n{body}"

        return {
            "ahead": entry("ahead", "orders", start=rfc3339(self.now + 2 * HOUR)),
            "roles": entry("roles", "orders"),
            "p8": entry("p8", "orders"),
            **{f"p9{x}": entry(f"p9{x}", "orders") for x in "abcde"},
            "p12": entry("p12", "orders", start=rfc3339(self.last - 3 * HOUR - 30 * MINUTE)),
            "live": entry("live", "limited"),
            "catch": entry("catch", "limited", "catchup: all"),
            "dup": entry("dup", "orders"),
            "late": entry("late", "orders", "start-deadline: 10m"),
            "old": entry("old", "orders", "timezone: America/New_York",
                         cron="cron: '0 2 * * *'", start="2001-06-01T00:00:00Z"),
            "paged": entry("paged", "gated", "catchup: {mode: all, batch: 2}",
                           "max-backlog: 3", start=rfc3339(self.last - 4 * HOUR - 30 * MINUTE)),
            "none": entry("none", "orders", "catchup: none", cron="cron: '* * * * *'",
                          start=rfc3339(self.now - 5 * MINUTE)),
            "gone": entry("gone", "other"),
        }

    def write(self, drop=(), flows_extra="", schedules_extra=""):
        schedules = "".join(text for name, text in self.schedules.items() if name not in drop)
        (self.project / "rflow_project.yml").write_text(PROJECT.format(
            backend=self.backend, flows_extra=flows_extra, schedules_extra=schedules_extra,
            schedules=schedules))

    def command(self, label, *args, code=0, error=None, env=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=self.project,
                                    code=code, error=error, env=env)

    def apply(self, label):
        out = self.root / "plan.json"
        out.unlink(missing_ok=True)
        self.command(f"{label}: plan", "project", "plan", "--out", out)
        self.command(f"{label}: apply", "project", "apply", out)
        return json.loads(out.read_text())

    def schedules_(self, *args, code=0, error=None):
        stdout = self.command(f"schedules {' '.join(args)}", "schedules", *args, "--target",
                              "shared", code=code, error=error)
        return json.loads(stdout) if code == 0 else None

    def show(self, name):
        return self.schedules_("show", name, "--limit", "100")

    def row(self, name):
        return self.show(name)["schedule"]

    def requests(self, name):
        return self.show(name)["requests"]

    def resume(self, name):
        resumed = self.schedules_("resume", name)
        require(resumed["changed"] and resumed["schedule"]["state"] == "active",
                f"resume {name}: {resumed}")
        return resumed["schedule"]

    def pause(self, name):
        return self.schedules_("pause", name)

    def worker(self, label, *options, code=0, env=None):
        """One ``rflow worker --once`` to its exit: its exit event."""
        stdout = self.command(label, "worker", "--target", "shared", "--once",
                              "--no-maintenance", *options, code=code, env=env)
        return exited(stdout)

    def automation(self, label, *options):
        return self.worker(label, "--role", "automation", *options)

    def drain(self, label):
        """``rflow run --target shared``: run every unfinished run."""
        stdout = self.command(label, "run", "--target", "shared")
        return exited(stdout)

    def inspect(self, run, code=0):
        stdout = self.command(f"inspect {run}", "deploy", "inspect", "--run-id", run,
                              "--target", "shared", code=code,
                              error=None if code == 0 else "ENGINE_RUN_NOT_FOUND")
        return json.loads(stdout) if code == 0 else None

    def runs(self):
        stdout = self.command("runs list", "runs", "list", "--target", "shared", "--limit",
                              "256")
        return [r["run"] for r in json.loads(stdout)["runs"]]

    def dump(self):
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
        """Poll ``predicate``; fail once every named process has exited."""
        while True:
            ended = bool(processes) and all(not p.alive() for p in processes)
            value = predicate()
            if value:
                return value
            require(not ended, f"every process exited before {what}")
            time.sleep(0.05)

    def held(self, label, name, point):
        """An automation worker held at ``point`` for ``name``, then SIGKILLed."""
        stop = Stop(self, label, {point: name})
        process = Process(self, label, ["worker", "--target", "shared", "--once",
                                        "--no-maintenance", "--role", "automation"],
                          stop=stop.dir)
        self.wait(f"{label} at {point}", lambda: stop.stopped(point), process)
        process.kill()
        return stop


def setup(case):
    case.write()
    case.command("deploy init", "deploy", "init", "--target", "shared")
    case.apply("first apply")
    listed = case.schedules_("list")["schedules"]
    require(sorted(s["name"] for s in listed) == sorted(case.schedules)
            and all(s["state"] == "paused" and s["due_at_ms"] is None for s in listed),
            f"declared paused: {listed}")


def nothing_due(case):
    # 1. Nothing due writes nothing; a cursor ahead recomputes no tick. A
    # PostgreSQL target's first worker takes its due maintenance first.
    case.drain("first run --target")
    before = case.dump()
    event = case.drain("run --target with nothing due")
    require(event["exit"] == "no_work" and event["registered"] is False, f"no work: {event}")
    require(case.dump() == before, "a pass with nothing due wrote rows")
    resumed = case.resume("ahead")
    cursor = int(resumed["cursor"])
    start = case.now + 2 * HOUR
    require(cursor == start * 1000 - 1 and resumed["due_at_ms"] is not None,
            f"ahead resumed: {resumed}")
    event = case.automation("automation with a cursor ahead")
    row = case.row("ahead")
    first = next(t for t in range(start, start + HOUR + 1, MINUTE)
                 if datetime.fromtimestamp(t, timezone.utc).minute == case.minute)
    require((row["revision"], row["evaluation"], row["cursor"]) == (0, 0, resumed["cursor"])
            and row["due_at_ms"] == first * 1000, f"cursor ahead: {row} (first tick {first})")
    shown = case.show("ahead")
    require(shown["requests"] == [] and shown["evaluations"] == [], f"ahead: {shown}")
    require(event["automation"]["requested"] == 0, f"ahead pass: {event}")


def roles(case):
    # 2. Only a worker holding automation evaluates.
    case.resume("roles")
    # Registered and idle for two seconds with the schedule due: no pass.
    event = case.worker("tasks-only worker", "--role", "tasks", "--idle-exit", "2")
    require(event["registered"] and event["automation"]["passes"] == 0,
            f"a tasks-only worker evaluated: {event}")
    row = case.row("roles")
    require(row["evaluation"] == 0 and case.requests("roles") == [], f"tasks-only: {row}")
    event = case.automation("automation worker")
    require(event["automation"]["passes"] >= 1 and event["automation"]["requested"] == 1,
            f"automation worker: {event}")
    [request] = case.requests("roles")
    require(request["key"] == key(case.last) and request["state"] == "dispatched",
            f"roles request: {request}")


def one_run(case):
    # 3. Two evaluators and two dispatchers on one due tick.
    case.resume("p8")
    stops = [Stop(case, f"p8-{n}", {"evaluation-read": "p8", "dispatch-read": "p8"})
             for n in (1, 2)]
    processes = [Process(case, f"p8-{n}", ["worker", "--target", "shared", "--once",
                                           "--no-maintenance", "--role", "automation"],
                         stop=stop.dir) for n, stop in zip((1, 2), stops)]
    for stop, process in zip(stops, processes):
        case.wait("both evaluators read p8 due", lambda s=stop: s.stopped("evaluation-read"),
                  process)
    require(case.requests("p8") == [], "an evaluator wrote before its release")
    for stop in stops:
        stop.release("evaluation-read")
    for stop, process in zip(stops, processes):
        case.wait("both dispatchers read p8's request",
                  lambda s=stop: s.stopped("dispatch-read"), process)
    [request] = case.requests("p8")
    require(request["state"] == "pending", f"before dispatch: {request}")
    for stop in stops:
        stop.release("dispatch-read")
    events = [exited(process.finish()) for process in processes]
    require(sum(e["automation"]["requested"] for e in events) == 1
            and sum(e["automation"]["dispatched"] for e in events) == 1,
            f"two workers on one tick: {[e['automation'] for e in events]}")
    shown = case.show("p8")
    [request] = shown["requests"]
    run = f"p8:{key(case.last)}"
    require(request["state"] == "dispatched" and request["run"] == run
            and request["key"] == key(case.last), f"p8 request: {request}")
    require(len(shown["evaluations"]) == 1, f"two evaluations: {shown['evaluations']}")
    context = request["context"]
    require(context["automation"] == "p8" and context["kind"] == "schedule"
            and context["scheduled_at"] == rfc3339(case.last)
            and context["interval"] == {"start": rfc3339(case.last - HOUR),
                                        "end": rfc3339(case.last)}, f"context: {context}")
    state = case.inspect(run)
    require(state["context"] == context, f"the run's context: {state['context']}")
    require([r for r in case.runs() if r.startswith("p8:")] == [run], "p8 has another run")
    case.drain("run p8's tick")
    require(case.inspect(run)["state"] == "succeeded", "p8's run did not succeed")
    # The next evaluation records the outcome on the request.
    require(case.requests("p8")[0]["finished_at_ms"] is None, "recorded before an evaluation")
    case.pause("p8")
    case.resume("p8")
    case.automation("record p8's outcome")
    [request] = case.requests("p8")
    require(request["outcome"] == "succeeded" and request["finished_at_ms"] is not None,
            f"outcome not recorded: {request}")
    case.pause("p8")


def crashes(case):
    # 4. Lost commits and acknowledgements at each point of a pass.
    tick = key(case.last)
    # A lost evaluation commit: nothing stored, the same tick from the same cursor.
    before = case.resume("p9a")
    case.held("p9a-evaluation-commit", "p9a", "evaluation-commit")
    row = case.row("p9a")
    require((row["revision"], row["evaluation"], row["cursor"])
            == (0, 0, before["cursor"]) and case.requests("p9a") == []
            and case.show("p9a")["evaluations"] == [], f"a lost evaluation stored: {row}")
    event = case.automation("after the lost evaluation commit")
    require(event["automation"]["requested"] == 1, f"recomputed: {event}")
    [evaluation] = case.show("p9a")["evaluations"]
    require(evaluation["cut"]["cursor"] == before["cursor"]
            and evaluation["revision_before"] == 0
            and evaluation["explanation"]["requested"] == [tick], f"recomputed: {evaluation}")

    # Killed after the evaluation committed: its request stays for another pass.
    case.resume("p9b")
    case.held("p9b-evaluation-committed", "p9b", "evaluation-committed")
    [request] = case.requests("p9b")
    require(request["state"] == "pending" and request["run"] is None
            and case.row("p9b")["revision"] == 1, f"committed before dispatch: {request}")
    case.inspect(f"p9b:{tick}", code=2)
    event = case.automation("dispatch p9b's committed request")
    require((event["automation"]["requested"], event["automation"]["dispatched"]) == (0, 1),
            f"p9b dispatch: {event}")

    # Killed before submitting the run: none exists; the next pass creates it.
    case.resume("p9d")
    case.held("p9d-dispatch-run", "p9d", "dispatch-run")
    [request] = case.requests("p9d")
    require(request["state"] == "pending", f"p9d: {request}")
    case.inspect(f"p9d:{tick}", code=2)
    case.automation("dispatch p9d")

    # Killed after the run committed, before the mark; then with the mark
    # written and not committed: the stable id finds the run.
    for name, point in (("p9c", "dispatch-submitted"), ("p9e", "dispatch-mark")):
        case.resume(name)
        case.held(f"{name}-{point}", name, point)
        [request] = case.requests(name)
        require(request["state"] == "pending", f"{name}: {request}")
        state = case.inspect(f"{name}:{tick}")
        require(state["context"] == request["context"], f"{name} run: {state}")
        event = case.automation(f"dispatch {name} again")
        require(event["automation"]["dispatched"] == 1, f"{name} replay: {event}")

    case.drain("run the crash ticks")
    runs = case.runs()
    for name in ("p9a", "p9b", "p9c", "p9d", "p9e"):
        [request] = case.requests(name)
        run = f"{name}:{tick}"
        require(request["state"] == "dispatched" and request["run"] == run,
                f"{name}: {request}")
        require([r for r in runs if r.startswith(f"{name}:")] == [run], f"{name}: {runs}")
        state = case.inspect(run)
        attempts = [t["attempts"] for t in state["tasks"].values()]
        require(state["state"] == "succeeded" and attempts == [1], f"{name} run: {state}")
        case.pause(name)


def paused(case):
    # 5. Pause, resume and the operator's skip refusals.
    ticks = [case.last - n * HOUR for n in (3, 2, 1, 0)]
    case.resume("p12")
    paused = case.pause("p12")
    row = paused["schedule"]
    cursor = str((case.last - 3 * HOUR - 30 * MINUTE) * 1000 - 1)
    require(paused["changed"] and row["state"] == "paused" and row["due_at_ms"] is None
            and row["paused_at_ms"] is not None and row["cursor"] == cursor
            and row["revision"] == 0, f"paused: {paused}")
    before = case.dump()
    again = case.pause("p12")
    require(not again["changed"] and case.dump() == before, f"a repeated pause wrote: {again}")
    case.drain("a worker while p12 is paused")
    shown = case.show("p12")
    require(shown["schedule"]["evaluation"] == 0 and shown["requests"] == []
            and shown["evaluations"] == [], f"evaluated while paused: {shown['schedule']}")
    resumed = case.schedules_("resume", "p12")
    resumed_ms = int(time.time() * 1000)
    row = resumed["schedule"]
    require(resumed["changed"] and row["state"] == "active" and row["cursor"] == cursor
            and row["due_at_ms"] is not None and row["due_at_ms"] <= resumed_ms
            and row["paused_at_ms"] is None, f"resumed, not due now: {resumed}")
    require(not case.schedules_("resume", "p12")["changed"], "a repeated resume changed")
    case.held("p12-evaluation-committed", "p12", "evaluation-committed")
    [evaluation] = case.show("p12")["evaluations"]
    require(evaluation["explanation"]["requested"] == [key(ticks[-1])]
            and evaluation["explanation"]["coalesced"] == {"from": rfc3339(ticks[0]),
                                                           "to": rfc3339(ticks[-2])},
            f"catch-up from the cursor: {evaluation}")
    case.pause("p12")
    for at, error in ((ticks[-1], "SCHEDULE_TICK_REQUESTED"), (ticks[0], "SCHEDULE_TICK_PASSED"),
                      (ticks[-1] + MINUTE, "SCHEDULE_NOT_A_TICK")):
        case.schedules_("skip", "p12", "--at", rfc3339(at), "--reason", "x", code=2,
                        error=error)
    # A pending request dispatches while its schedule is paused.
    case.drain("dispatch p12 while paused")
    shown = case.show("p12")
    [request] = shown["requests"]
    run = f"p12:{key(ticks[-1])}"
    require(request["state"] == "dispatched" and request["run"] == run
            and shown["schedule"]["state"] == "paused" and shown["schedule"]["evaluation"] == 1,
            f"paused dispatch: {shown}")
    require(case.inspect(run)["state"] == "succeeded", "p12's run did not succeed")
    case.schedules_("skip", "p12", "--at", rfc3339(ticks[-1]), "--reason", "x", code=2,
                    error="SCHEDULE_TICK_DISPATCHED")
    case.schedules_("skip", "p12", "--at", rfc3339(ticks[-1]), "--reason", "x", code=2,
                    error=run)


def refusals(case):
    # 6. The run limit and a conflicting run.
    blocker = json.loads(case.command("submit blocker", "deploy", "submit", "--flow",
                                      "limited", "--run-id", "blocker", "--target", "shared"))
    require(blocker["run"] == "blocker", f"blocker: {blocker}")
    case.resume("live")
    case.resume("catch")
    case.automation("dispatch at the run limit")
    [live] = case.requests("live")
    require((live["state"], live["reason"], live["run"]) == ("skipped", "run_limit", None),
            f"live: {live}")
    [catch] = case.requests("catch")
    require(catch["state"] == "pending" and catch["not_before_ms"] > catch["created_at_ms"],
            f"catch: {catch}")
    case.worker("run the blocker", "--role", "tasks")
    require(case.inspect("blocker")["state"] == "succeeded", "the blocker did not finish")
    # The kept request is tried again ten seconds later.
    case.automation("dispatch once the limit freed", "--idle-exit", "60")
    [catch] = case.requests("catch")
    run = f"catch:{key(case.last)}"
    require(catch["state"] == "dispatched" and catch["run"] == run, f"catch: {catch}")
    case.drain("run catch's tick")
    require(case.inspect(run)["state"] == "succeeded", "catch's run did not succeed")
    runs = case.runs()
    require(not any(r.startswith("live:") for r in runs)
            and [r for r in runs if r.startswith("catch:")] == [run], f"runs: {runs}")
    for name in ("live", "catch"):
        case.pause(name)

    # A run of the tick's id with other content.
    case.resume("dup")
    case.held("dup-evaluation-committed", "dup", "evaluation-committed")
    run = f"dup:{key(case.last)}"
    case.command("submit dup's run id", "deploy", "submit", "--flow", "orders", "--run-id",
                 run, "--param", "by=hand", "--target", "shared")
    case.automation("dispatch dup")
    [request] = case.requests("dup")
    require((request["state"], request["reason"]) == ("skipped", "run_conflict"),
            f"dup: {request}")
    require(case.inspect(run)["context"] == {"params": {"by": "hand"}}, "dup's run changed")
    case.pause("dup")


def catchup(case):
    # 7. Start deadline, an early start's calendar, paging and `none`.
    case.resume("late")
    old = case.resume("old")
    case.automation("late and old")
    [request] = case.requests("late")
    require((request["key"], request["state"], request["reason"])
            == (key(case.last), "skipped", "missed_deadline"), f"late: {request}")
    shown = case.show("old")
    require(old["cursor"] == str(seconds("2001-06-01T00:00:00Z") * 1000 - 1), f"old: {old}")
    [evaluation] = shown["evaluations"]
    through = seconds(evaluation["explanation"]["through"])
    latest = new_york_2am_through(through)
    require(evaluation["result"] == "requested"
            and evaluation["explanation"]["requested"] == [key(latest)]
            and evaluation["explanation"]["coalesced"]["from"] == "2001-06-01T06:00:00Z",
            f"old: {evaluation}")
    [request] = shown["requests"]
    require((request["key"], request["state"]) == (key(latest), "dispatched"),
            f"old: {request}")
    case.pause("late")
    case.pause("old")

    ticks = [case.last - n * HOUR for n in (4, 3, 2, 1, 0)]
    case.resume("paged")
    none = case.resume("none")
    worker = Process(case, "paging-worker", ["worker", "--target", "shared", "--slots", "4",
                                             "--no-maintenance", "--idle-exit", "600"])
    shown = case.wait("paged to hold at its backlog", lambda: (
        lambda s: s if s["schedule"]["last_result"] == "backlog_full" else None)(
            case.show("paged")), worker)
    require(sorted(r["key"] for r in shown["requests"]) == [key(t) for t in ticks[:3]],
            f"the backlog: {shown['requests']}")
    evaluations = sorted(shown["evaluations"], key=lambda e: e["evaluation"])
    require([e["explanation"]["requested"] for e in evaluations]
            == [[key(t) for t in ticks[:2]], [key(ticks[2])]], f"batches: {evaluations}")
    require(int(shown["schedule"]["cursor"]) == ticks[2] * 1000, f"cursor: {shown['schedule']}")
    case.gate.write_text("open")
    shown = case.wait("paged to finish every tick", lambda: (
        lambda s: s if len(s["requests"]) == 5 and all(
            r["outcome"] == "succeeded" for r in s["requests"]) else None)(case.show("paged")),
        worker)
    evaluations = sorted(shown["evaluations"], key=lambda e: e["evaluation"])
    requested = [k for e in evaluations for k in e["explanation"].get("requested", [])]
    require(requested == [key(t) for t in ticks], f"paged order: {requested}")

    # `none`: every missed tick is recorded missed; the next one runs on time.
    first = sorted(case.show("none")["evaluations"], key=lambda e: e["evaluation"])[0]
    missed = first["explanation"].get("missed")
    require(none["cursor"] == str((case.now - 5 * MINUTE) * 1000 - 1), f"none: {none}")
    require(first["explanation"].get("requested", []) == [] and missed is not None
            and missed["from"] == rfc3339(case.now - 5 * MINUTE), f"none: {first}")
    through = datetime.strptime(missed["to"], "%Y-%m-%dT%H:%M:%SZ").replace(
        tzinfo=timezone.utc).timestamp()
    following = key(int(through) + MINUTE)
    request = case.wait("none's next tick", lambda: next(
        (r for r in case.requests("none") if r["key"] == following
         and r["outcome"] == "succeeded"), None), worker)
    require(request["state"] == "dispatched", f"none's next tick: {request}")
    case.schedules_("skip", "none", "--at", missed["from"], "--reason", "x", code=2,
                    error="SCHEDULE_TICK_PASSED")
    case.pause("none")
    case.pause("paged")
    worker.process.send_signal(signal.SIGTERM)
    worker.finish()


def retired_target(case):
    # 8. A retired flow skips its pending request, then passes ticks over.
    case.resume("gone")
    case.held("gone-evaluation-committed", "gone", "evaluation-committed")
    [request] = case.requests("gone")
    require(request["state"] == "pending", f"gone: {request}")
    (case.project / "flows" / "other.py").unlink()
    case.write(drop=("gone",), flows_extra="  on-missing: retire\n",
               schedules_extra="  on-missing: warn\n")
    plan = case.apply("retire flow other")
    require(any(a["kind"] == "flow" and a["name"] == "other" and a["action"] == "retire"
                for a in plan["actions"]), "flow other was not retired")
    require(case.row("gone")["state"] == "active", "gone was retired with its flow")
    event = case.automation("dispatch to a retired flow")
    [request] = case.requests("gone")
    require((request["state"], request["reason"], request["run"])
            == ("skipped", "flow_retired", None), f"gone: {request}")
    require(event["automation"]["skipped"] >= 1, f"gone skipped: {event}")
    for round_ in (1, 2):
        case.pause("gone")
        case.resume("gone")
        case.automation(f"evaluate gone ({round_})")
        shown = case.show("gone")
        row = shown["schedule"]
        require(row["last_result"] == "target_retired" and len(shown["requests"]) == 1,
                f"gone {round_}: {shown}")
        require(int(row["cursor"]) == row["last_evaluated_at_ms"], f"gone cursor: {row}")
        results = [e["result"] for e in shown["evaluations"]]
        require(results.count("target_retired") == 1, f"recorded once: {results}")


def ended(case):
    # 9. A retired schedule refuses the operator's actions.
    case.write(drop=("gone", "p12"), flows_extra="  on-missing: retire\n")
    case.apply("retire p12")
    require(case.row("p12")["state"] == "retired", "p12 was not retired")
    for action in (("pause", "p12"), ("resume", "p12"),
                   ("skip", "p12", "--at", rfc3339(case.last + HOUR), "--reason", "x")):
        case.schedules_(*action, code=2, error="AUTOMATION_ENDED")


def contexts(case):
    # 10. A run's context: stored canonical, replayed, conflicting, bounded.
    def submit(label, run, *options, code=0, error=None, flow="ctx"):
        stdout = case.command(label, "deploy", "submit", "--flow", flow, "--run-id", run,
                              *options, "--target", "shared", code=code, error=error)
        return json.loads(stdout) if code == 0 else None

    stored = {"params": {"a": "1", "b": "x"}}
    first = submit("submit c1", "c1", "--param", "b=x", "--param", "a=1")
    require(first["run"] == "c1" and first["context"] == stored, f"c1: {first}")
    before = case.dump()
    again = submit("replay c1", "c1", "--param", "a=1", "--param", "b=x")
    require(again == first, f"replayed c1: {again}")
    require(case.dump() == before, "a replay wrote rows")
    for label, options in (("other parameters", ("--param", "a=2", "--param", "b=x")),
                           ("no parameters", ())):
        submit(f"c1 with {label}", "c1", *options, code=2, error="DEPLOY_RUN_CONFLICT")
        require(case.dump() == before, f"c1 with {label} wrote rows")
    plain = submit("submit c0", "c0", flow="orders")
    require(plain["context"] is None, f"c0: {plain}")
    before = case.dump()
    submit("c0 with parameters", "c0", "--param", "a=1", flow="orders", code=2,
           error="DEPLOY_RUN_CONFLICT")
    require(case.dump() == before, "c0 with parameters wrote rows")
    submit("an oversized context", "c9", "--param", "big=" + "x" * 5000, code=2,
           error="RUN_CONTEXT_TOO_LARGE")
    require(case.dump() == before, "an oversized context wrote rows")
    case.inspect("c9", code=2)

    # A schedule's tick context: the tick its dispatched run carries.
    tick = ("--schedule", "p8", "--tick", rfc3339(case.last))
    dispatched = case.inspect(f"p8:{key(case.last)}")["context"]
    fresh = submit("p8's tick as c8", "c8", *tick, flow="orders")
    require(fresh["context"]["schedule"] == "p8"
            and all(fresh["context"][field] == dispatched[field]
                    for field in ("key", "scheduled_at", "interval")), f"c8: {fresh}")
    before = case.dump()
    replayed = submit("replay c8", "c8", *tick, flow="orders")
    require(replayed == fresh, f"replayed c8: {replayed}")
    require(case.dump() == before, "c8's replay wrote rows")
    submit("c8 with a plain context", "c8", "--param", "a=1", flow="orders", code=2,
           error="DEPLOY_RUN_CONFLICT")
    require(case.dump() == before, "c8 with a plain context wrote rows")

    # Every attempt of the run reads its context, the retry included.
    case.drain("run the context runs")
    state = case.inspect("c1")
    require(state["state"] == "succeeded" and state["tasks"]["step"]["attempts"] == 2,
            f"c1 ran: {state}")
    seen = [json.loads(line) for line in case.context_marks.read_text().splitlines()]
    require(seen == [stored, stored], f"the attempts' contexts: {seen}")


def run(journey, postgres):
    case = Case(journey, postgres)
    try:
        setup(case)
        nothing_due(case)
        roles(case)
        one_run(case)
        crashes(case)
        paused(case)
        refusals(case)
        catchup(case)
        retired_target(case)
        ended(case)
        contexts(case)
    finally:
        for process in case.started:
            if process.alive():
                process.kill()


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
        with tempfile.TemporaryDirectory(prefix="rf-dispatch-") as temp:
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
        print(f"FAIL installed schedule dispatch ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed schedule dispatch ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
