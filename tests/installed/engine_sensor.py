"""Sensors (AU-05), from an exact installed wheel.

    python3 -B tests/installed/engine_sensor.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey writes a project with the
flow ``load`` and the ``@sensor`` function ``inbox.watch`` (no project-file
entry; ``sensors.settings`` only overrides its ``every``), whose body lists an
inbox directory after its cursor and asks for one ``load`` run per new file.
The target ``shared`` is a SQLite deployment or (``--postgres``) a
disposable socket-only PostgreSQL 16.4 deployment. Separate processes play
the evaluator and the worker through the installed ``rflow``:

1. (AU05-1) ``rflow project apply`` creates sensor ``inbox.watch``;
   ``rflow sensors list`` shows it active with no cursor. ``rflow sensors
   evaluate --dry-run`` prints the requests the body would make and writes
   nothing; ``rflow run --target shared inbox.watch`` is refused with
   ``FLOW_IS_EVALUATOR``, writing nothing.
2. (AU05-2, kill before acceptance) an automation-role process starts
   evaluation 1; a tasks-role process starts the body and is SIGKILLed
   inside it. Nothing is requested and the cursor stays. A second
   tasks-role process runs the retry_safe evaluator again once its lease
   expired, and the completion that accepts it requests both files and
   moves the cursor in one transaction.
3. (AU05-3, kill after acceptance and before dispatch) the tasks-role
   process that accepted the evaluation dispatches nothing; it is SIGKILLed
   after acceptance. Two automation-role processes dispatch at once: each
   file is one run, ``inbox.watch:FILE``, with the file in its parameters,
   and each runs once; once both runs succeeded, ``sensors show`` gives
   each request's ``outcome`` ``succeeded`` and ``open_requests`` 0 before
   the next evaluation records the outcomes.
4. (AU05-4) ``rflow sensors reset --clear`` and a new file: the next
   evaluation returns all three files; the two already requested replay and
   only the new one runs. ``sensors show --evaluation N`` prints the
   replayed keys. ``pause`` stops evaluation and ``resume`` restarts it.
5. (manual evaluation) ``rflow sensors evaluate NAME --target shared``
   without ``--dry-run`` is refused with ``SENSOR_REFUSED`` while an
   evaluation is in flight and while the sensor is paused, and with
   ``PROJECT_NOT_APPLIED`` while the project file has changes the target
   has not applied, writing nothing. Then it starts one evaluation, marked
   ``manual`` with the actor and the time, and leaves the next due time;
   one ``rflow run --target shared`` runs the body, whose acceptance
   requests the new file and moves the cursor, and the requested run.
   ``sensors show`` lists the manual evaluation with its actor and the
   request, the cursor moved once and the file ran once. Repeating it with
   nothing new records a manual ``no_action`` evaluation that requests
   nothing and leaves the cursor; after ``reset --cursor`` to the earlier
   file the next manual evaluation replays the key already requested and
   starts no second run. A missing sensor is refused with
   ``SENSOR_NOT_FOUND``, and (end of step 6) a retired one with
   ``SENSOR_REFUSED``, writing nothing.
6. (PT-08, P12 and the S13 catalog clause) the project adds the flow
   ``bill``, whose asset is partitioned by the dynamic domain ``customers``,
   and the sensor ``tenants.watch``, which discovers a tenant directory's
   names as members of ``customers``, retires those listed in a ``gone``
   file, and asks for one ``bill`` run per new tenant selecting it. The
   accepting completion adds the members (source ``sensor:tenants.watch``)
   with the requests and the cursor; each requested run selects its key,
   which ``rflow explain`` lists at the run's pinned revision. A later
   evaluation retires one key: the current revision no longer lists it,
   the earlier one still does. A request of ``bill`` selecting no customer
   is recorded ``skipped`` (reason ``partition_selection_required``, code
   ``PARTITION_SELECTION_REQUIRED``) at its first dispatch and never tried
   again; ``sensors show --evaluation N`` lists it under ``refused``.
7. (R32-AU08-4) with ``retention.runs.keep-last: 1`` and
   ``retention.automation.requests.keep-for: 30d`` applied, ``rflow
   retention explain-automation inbox.watch`` keeps each request, its
   deduplication record, while its run exists (``run_exists``); once
   ``rflow maintenance run --job retention.runs`` removed all but each
   flow's newest run, the request whose run is the newest still stays for
   ``run_exists`` and every other for the keep-for (``keep_for``); a sensor
   request names no upstream run, so ``upstream_exists`` never applies.
   ``--job retention.automation`` removes none of them; applied with
   ``keep-for: 1s``, it removes exactly the requests kept for the keep-for
   once they are due, and the one whose run exists stays.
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
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

SCHEMA = "rf_sensor"
DATABASE = "sensor"
SENSOR = "inbox.watch"
PROJECT = """\
version: 1
name: sales
default-target: shared
targets:
  shared:
    backend: {backend}
sensors:
  settings:
    inbox.watch:
      every: 1m
"""
LOAD = """\
from rflow.local import run_context, task


@task
def step():
    with open({log!r}, "a") as log:
        log.write(run_context().params["file"] + "\\n")
    return 1
"""
INBOX = """\
import os
import time

from rflow.local import Evaluation, RunRequest, sensor


@sensor(every="5m")
def watch(cursor):
    with open({starts!r}, "a") as log:
        log.write("start\\n")
    while os.path.exists({gate!r}):
        time.sleep(0.01)
    names = sorted(n for n in os.listdir({inbox!r}) if cursor is None or n > cursor)
    return Evaluation(
        [RunRequest("load", key=n, params={{"file": n}}) for n in names],
        cursor=names[-1] if names else cursor,
    )
"""


BILL = """\
from rflow.local import asset, dynamic, task

customers = asset("sales:bills", partitions=dynamic("customers"))


@task(assets=["sales:bills"], record_assets=True)
def bill():
    return {"sales:bills": 1}
"""
TENANTS = """\
import os

from rflow.local import Evaluation, RunRequest, sensor


@sensor(every="1m")
def watch(cursor):
    gone = open({gone!r}).read().split() if os.path.exists({gone!r}) else []
    names = sorted(n for n in os.listdir({tenants!r}) if n not in gone)
    new = [n for n in names if cursor is None or n > cursor]
    # A request selecting no customer, which a run of bill needs.
    unselected = [RunRequest("bill", key="unselected")] if os.path.exists({bad!r}) else []
    return Evaluation(
        [RunRequest("bill", key=n, partitions={{"customers": [n]}}) for n in new] + unselected,
        cursor=names[-1] if names else cursor,
        discoveries={{"customers": names}} if names else {{}},
        retirements={{"customers": gone}} if gone else {{}},
    )
"""
TENANT_SENSOR = "tenants.watch"


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "sensor"
        self.project = self.root / "project"
        self.inbox = self.root / "inbox"
        self.gate = self.root / "gate"
        self.starts = self.root / "starts.log"
        self.loads = self.root / "loads.log"
        for path in (self.project / "flows", self.inbox):
            path.mkdir(parents=True)
        (self.project / "flows" / "load.py").write_text(LOAD.format(log=str(self.loads)))
        (self.project / "flows" / "inbox.py").write_text(INBOX.format(
            starts=str(self.starts), gate=str(self.gate), inbox=str(self.inbox)))
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
        else:
            self.database = self.root / "deployment.db"
            backend = f"{{sqlite: {json.dumps(str(self.database))}}}"
        self.backend = backend
        (self.project / "rflow_project.yml").write_text(PROJECT.format(backend=backend))

    def command(self, label, *args, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=self.project,
                                    code=code, error=error)

    def sensors(self, *args, code=0, error=None):
        stdout = self.command(f"sensors {' '.join(args)}", "sensors", *args, "--target",
                              "shared", code=code, error=error)
        return json.loads(stdout) if code == 0 else None

    def partitions_show(self):
        return json.loads(self.command("partitions show", "partitions", "show", "customers",
                                       "--target", "shared"))["domain"]

    def show(self):
        return self.sensors("show", SENSOR)

    def requested(self):
        return sorted(r["key"] for r in self.show()["requests"] if not r["key"].startswith("eval-"))

    def run(self, label, *args, code=0, error=None):
        return self.command(label, "run", "--target", "shared", *args, code=code, error=error)

    def background(self, *args):
        return subprocess.Popen(
            [self.journey.flow, "run", "--target", "shared", *args], cwd=self.project,
            env=self.journey.env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            start_new_session=True)

    def kill(self, process):
        """SIGKILL the background command and every process under it, as a
        host that is lost. The native worker runs in its own session and its
        task bodies in their own process groups, so the tree is followed by
        parent: each process found is stopped first, so none forks or is
        reparented away before the whole tree is killed."""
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

    def lines(self, path):
        return path.read_text().split() if path.exists() else []

    def wait_for(self, label, ready, process):
        """Poll a durable condition while a background process works; the
        condition, not the interval, decides."""
        while not ready():
            require(process.poll() is None, f"{label}: the process exited first")
            time.sleep(0.02)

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


def applied(case):
    # 1. Applied from code alone; dry run and a hand-started run write nothing.
    case.command("deploy init", "deploy", "init", "--target", "shared")
    out = case.root / "plan.json"
    case.command("plan", "project", "plan", "--out", out, "--json")
    plan = json.loads(out.read_text())
    action = next(a for a in plan["actions"] if a["kind"] == "sensor")
    require((action["name"], action["action"]) == (SENSOR, "create"), f"plan: {action}")
    every = next(v for v in action["values"] if v["path"] == "every")
    require((every["value"], every["origin"]) == ("1m", "explicit"), f"every: {every}")
    case.command("apply", "project", "apply", out, "--json")
    listed = case.sensors("list")["sensors"]
    require([(s["name"], s["state"], s["cursor"], s["flow"]) for s in listed]
            == [(SENSOR, "active", None, SENSOR)], f"list: {listed}")
    for name in ("a1", "a2"):
        (case.inbox / name).write_text(name)
    before = case.dump()
    dry = json.loads(case.command("dry run", "sensors", "evaluate", SENSOR, "--dry-run",
                                  "--target", "shared"))
    require([r["key"] for r in dry["evaluation"]["requests"]] == ["a1", "a2"]
            and dry["evaluation"]["cursor"] == "a2", f"dry run: {dry}")
    case.run("by hand", SENSOR, code=2, error="FLOW_IS_EVALUATOR")
    require(case.dump() == before, "a dry run or a refused run wrote rows")
    case.starts.unlink()


def before_acceptance(case):
    # 2. The evaluator process starts evaluation 1; the worker dies inside
    # the body; another worker runs it again after the lease.
    case.run("evaluate", "--role", "automation")
    shown = case.show()
    require(shown["sensor"]["evaluation_run"] == f"{SENSOR}:eval-1", f"started: {shown}")
    case.gate.write_text("")
    worker = case.background("--role", "tasks", "--lease-ms", "1000")
    case.wait_for("body started", lambda: case.lines(case.starts), worker)
    case.kill(worker)
    case.gate.unlink()
    row = case.show()["sensor"]
    require((row["cursor"], row["revision"]) == (None, 0) and case.requested() == [],
            f"a killed body applied something: {row}")
    # 3 (first half): the worker that accepts is SIGKILLed once the
    # acceptance is durable, if it has not exited by then.
    accepted = lambda: case.show()["sensor"]["revision"] == 1  # noqa: E731
    while not accepted():
        worker = case.background("--role", "tasks", "--lease-ms", "1000")
        while worker.poll() is None and not accepted():
            time.sleep(0.02)
        if worker.poll() is None:
            case.kill(worker)
        else:
            require(worker.returncode == 0, "a tasks worker failed")
    row = case.show()["sensor"]
    require((row["cursor"], row["revision"], row["last_result"]) == ('"a2"', 1, "requested"),
            f"accepted: {row}")
    require(case.lines(case.starts) == ["start", "start"], "the body ran other than twice")
    require(case.requested() == ["a1", "a2"], f"requests: {case.requested()}")


def before_dispatch(case):
    # 3. Accepted and not dispatched: a tasks worker never dispatches, and
    # the one killed after acceptance left the requests pending; two
    # evaluator processes dispatch them once.
    pending = [r for r in case.show()["requests"] if not r["key"].startswith("eval-")]
    require(all(r["state"] == "pending" for r in pending), f"dispatched early: {pending}")
    first, second = (case.background("--role", "automation") for _ in range(2))
    for process in (first, second):
        require(process.wait() == 0, "an evaluator process failed")
    shown = case.show()["requests"]
    runs = {r["key"]: r["run"] for r in shown if not r["key"].startswith("eval-")}
    require(runs == {"a1": f"{SENSOR}:a1", "a2": f"{SENSOR}:a2"}, f"runs: {shown}")
    inspected = json.loads(case.command("inspect", "deploy", "inspect", "--run-id",
                                        f"{SENSOR}:a1", "--target", "shared"))
    require(inspected["context"]["params"] == {"file": "a1"}, f"context: {inspected}")
    case.run("load runs", "--role", "tasks")
    require(sorted(case.lines(case.loads)) == ["a1", "a2"], "a file ran other than once")
    # Before the next evaluation records it, show reads each run's outcome:
    # no request of a finished run is open.
    shown = case.show()
    done = {r["key"]: r["outcome"] for r in shown["requests"] if not r["key"].startswith("eval-")}
    require(done == {"a1": "succeeded", "a2": "succeeded"} and shown["open_requests"] == 0,
            f"finished requests shown open: {shown['open_requests']} {shown['requests']}")


def reset_and_replay(case):
    # 4. A cleared cursor: the old files replay and only the new one runs.
    reset = case.sensors("reset", SENSOR, "--clear")["sensor"]
    require((reset["cursor"], reset["revision"]) == (None, 2), f"reset: {reset}")
    (case.inbox / "a3").write_text("a3")
    # An evaluation started before the reset is superseded; the next one
    # reads the cleared cursor. Evaluator and worker alternate until the new
    # file ran (a bounded number of rounds, each deciding by stored state).
    for _ in range(4):
        case.run("evaluate after reset", "--role", "automation")
        case.run("work after reset", "--role", "tasks")
        if "a3" in case.lines(case.loads):
            break
    row = case.show()["sensor"]
    require((row["cursor"], row["revision"]) == ('"a3"', 3), f"after reset: {row}")
    require(case.requested() == ["a1", "a2", "a3"], f"requests: {case.requested()}")
    require(sorted(case.lines(case.loads)) == ["a1", "a2", "a3"], "a replayed file ran again")
    n = row["evaluation"]
    if row["evaluation_run"] is None or row["last_result"] != "requested":
        raise AssertionError(f"the last evaluation did not request a3: {row}")
    explained = case.sensors("show", SENSOR, "--evaluation", str(n))["evaluation"]
    require(explained["explanation"].get("replayed") == ["a1", "a2"]
            and explained["explanation"]["requested"] == ["a3"], f"explained: {explained}")
    paused = case.sensors("pause", SENSOR)["sensor"]
    require((paused["state"], paused["due_at_ms"]) == ("paused", None), f"paused: {paused}")
    case.run("paused", "--role", "automation")
    require(case.show()["sensor"]["evaluation"] == n, "a paused sensor was evaluated")
    resumed = case.sensors("resume", SENSOR)["sensor"]
    require(resumed["state"] == "active", f"resumed: {resumed}")
    case.run("resumed", "--role", "automation")
    require(case.show()["sensor"]["evaluation"] == n + 1, "a resumed sensor was not evaluated")
    case.sensors("show", "absent", code=2, error="SENSOR_NOT_FOUND")


def manual(case):
    # 5. A manual evaluation: refused while one is in flight, while paused
    # and while the project file is not applied; then one evaluation now.
    row = case.show()["sensor"]
    n = row["evaluation"]
    require(row["evaluation_run"] == f"{SENSOR}:eval-{n}", f"none in flight: {row}")
    evaluate = ("manual", "sensors", "evaluate", SENSOR, "--target", "shared", "--actor", "ops")
    before = case.dump()
    case.command(*evaluate, code=2, error="SENSOR_REFUSED")
    require(case.dump() == before, "a refused manual evaluation in flight wrote rows")
    case.run("finish in flight", "--role", "tasks")
    case.sensors("pause", SENSOR)
    paused = case.dump()
    case.command(*evaluate, code=2, error="SENSOR_REFUSED")
    require(case.dump() == paused, "a refused manual evaluation of a paused sensor wrote rows")
    case.sensors("resume", SENSOR)
    project = case.project / "rflow_project.yml"
    applied_text = project.read_text()
    project.write_text(applied_text.replace("every: 1m", "every: 2m"))
    unapplied = case.dump()
    case.command(*evaluate, code=2, error="PROJECT_NOT_APPLIED")
    require(case.dump() == unapplied, "a manual evaluation of an unapplied project wrote rows")
    project.write_text(applied_text)
    (case.inbox / "a4").write_text("a4")
    before = case.show()["sensor"]
    due = before["due_at_ms"]
    started = json.loads(case.command(*evaluate))
    require((started["evaluation"], started["run"], started["sensor"]["due_at_ms"])
            == (n + 1, f"{SENSOR}:eval-{n + 1}", due), f"manual start: {started}")
    require(started["manual"]["actor"] == "ops", f"manual: {started}")
    require(case.show()["sensor"]["due_at_ms"] == due, "a manual evaluation moved the due time")
    request = next(r for r in case.show()["requests"] if r["key"] == f"eval-{n + 1}")
    require(request["context"]["manual"]["actor"] == "ops", f"manual request: {request}")
    # The command started it; the next worker runs the body and the run it
    # requests.
    case.run("manual work")
    require(sorted(case.lines(case.loads)) == ["a1", "a2", "a3", "a4"],
            f"loads: {case.lines(case.loads)}")
    shown = case.sensors("show", SENSOR, "--evaluation", str(n + 1))
    explained = shown["evaluation"]
    require(explained["result"] == "requested"
            and explained["explanation"]["requested"] == ["a4"]
            and explained["explanation"]["manual"] == started["manual"],
            f"manual evaluation: {explained}")
    require(any(e["evaluation"] == n + 1 and e["explanation"].get("manual")
                for e in shown["evaluations"]), f"show: {shown['evaluations']}")
    require(shown["sensor"]["cursor"] == '"a4"' and "a4" in case.requested(),
            f"after the manual evaluation: {shown['sensor']}")
    request = next(r for r in shown["requests"] if r["key"] == "a4")
    require((request["run"], request["outcome"]) == (f"{SENSOR}:a4", "succeeded"),
            f"a4: {request}")
    # The cursor moved once, from a3 to a4.
    require((before["cursor"], shown["sensor"]["revision"]) == ('"a3"', before["revision"] + 1),
            f"cursor moved other than once: {before} -> {shown['sensor']}")
    manual_repeat(case, evaluate, n + 2, shown["sensor"]["revision"])


def manual_repeat(case, evaluate, n, revision):
    # 5 (continued). Repeating the manual evaluation is idempotent: with
    # nothing new it is recorded no_action, requests nothing and leaves the
    # cursor; after a reset to an earlier cursor the key already requested
    # replays and no second run starts. A missing sensor is refused.
    def requests(shown):
        return [(r["key"], r["run"], r["evaluation"]) for r in shown["requests"]
                if not r["key"].startswith("eval-")]

    made = requests(case.show())
    again = json.loads(case.command(*evaluate))
    require((again["evaluation"], again["manual"]["actor"]) == (n, "ops"), f"repeat: {again}")
    case.run("manual repeat work")
    shown = case.sensors("show", SENSOR, "--evaluation", str(n))
    explained = shown["evaluation"]
    require((explained["result"], explained["explanation"]["requested"])
            == ("no_action", []) and explained["explanation"]["manual"] == again["manual"],
            f"empty manual evaluation: {explained}")
    require((shown["sensor"]["cursor"], shown["sensor"]["revision"]) == ('"a4"', revision),
            f"an empty manual evaluation moved the cursor: {shown['sensor']}")
    require(requests(shown) == made, f"an empty manual evaluation changed the requests: "
            f"{made} -> {requests(shown)}")
    reset = case.sensors("reset", SENSOR, "--cursor", '"a3"')["sensor"]
    require((reset["cursor"], reset["revision"]) == ('"a3"', revision + 1), f"reset: {reset}")
    replay = json.loads(case.command(*evaluate))
    require(replay["evaluation"] == n + 1, f"replay start: {replay}")
    case.run("manual replay work")
    shown = case.sensors("show", SENSOR, "--evaluation", str(n + 1))
    explained = shown["evaluation"]["explanation"]
    require((explained["requested"], explained.get("replayed")) == ([], ["a4"])
            and explained["manual"] == replay["manual"], f"manual replay: {explained}")
    require((shown["sensor"]["cursor"], shown["sensor"]["revision"]) == ('"a4"', revision + 2),
            f"after the manual replay: {shown['sensor']}")
    require(requests(shown) == made, f"a replayed key changed the requests: "
            f"{made} -> {requests(shown)}")
    require(sorted(case.lines(case.loads)) == ["a1", "a2", "a3", "a4"],
            f"a replayed key ran again: {case.lines(case.loads)}")
    before = case.dump()
    case.command("manual absent", "sensors", "evaluate", "absent", "--target", "shared",
                 code=2, error="SENSOR_NOT_FOUND")
    require(case.dump() == before, "a manual evaluation of a missing sensor wrote rows")


def membership(case):
    # 6. A sensor's discoveries and retirements, with its requests.
    tenants, gone = case.root / "tenants", case.root / "gone"
    tenants.mkdir()
    for name in ("acme", "bolt"):
        (tenants / name).mkdir()
    (case.project / "flows" / "bill.py").write_text(BILL)
    bad = case.root / "unselected"
    (case.project / "flows" / "tenants.py").write_text(TENANTS.format(
        gone=str(gone), tenants=str(tenants), bad=str(bad)))
    (case.project / "rflow_project.yml").write_text(
        PROJECT.format(backend=case.backend) + "partitions:\n  customers: {kind: dynamic}\n")
    out = case.root / "plan-tenants.json"
    case.command("plan tenants", "project", "plan", "--out", out, "--json")
    case.command("apply tenants", "project", "apply", out, "--json")
    shown = lambda: case.sensors("show", TENANT_SENSOR)  # noqa: E731
    members = lambda *revision: json.loads(case.command(  # noqa: E731
        "partitions list", "partitions", "list", "--domain", "customers", *revision,
        "--target", "shared"))["keys"]
    require(members() == [], "customers has members before any evaluation")
    for _ in range(4):
        case.run("evaluate tenants", "--role", "automation")
        case.run("work tenants", "--role", "tasks")
        if shown()["sensor"]["cursor"] == '"bolt"':
            break
    row = shown()["sensor"]
    require((row["cursor"], row["last_result"]) == ('"bolt"', "requested"), f"tenants: {row}")
    listed = members()
    require([(k["key"], k["source"]) for k in listed]
            == [("acme", f"sensor:{TENANT_SENSOR}"), ("bolt", f"sensor:{TENANT_SENSOR}")],
            f"members: {listed}")
    domain = case.partitions_show()
    discovered = domain["revision"]
    explained = case.sensors("show", TENANT_SENSOR, "--evaluation",
                             str(row["evaluation"]))["evaluation"]["explanation"]
    require(explained["membership"]["customers"]["revision"] == discovered
            and explained["membership"]["customers"]["added"]["keys"] == ["acme", "bolt"],
            f"explained: {explained}")
    requests = {r["key"]: r for r in shown()["requests"] if not r["key"].startswith("eval-")}
    require(sorted(requests) == ["acme", "bolt"], f"tenant requests: {requests}")
    case.run("dispatch tenants", "--role", "automation")
    for name in ("acme", "bolt"):
        request = requests[name]
        require(request["context"]["partitions"] == {"customers": {"keys": [name]}},
                f"{name}: {request}")
        explained = json.loads(case.command(
            f"explain {name}", "explain", "--run-id", f"{TENANT_SENSOR}:{name}", "--task", "bill",
            "--target", "shared"))
        [output] = explained["partitions"]["outputs"]
        require(output["domain"] == "customers"
                and [s["key"] for s in output["slices"]] == [name],
                f"{name} explain: {explained['partitions']}")
    # A later evaluation retires bolt; the earlier revision still lists it.
    gone.write_text("bolt\n")
    case.sensors("pause", TENANT_SENSOR)
    case.sensors("resume", TENANT_SENSOR)
    for _ in range(4):
        case.run("evaluate retirement", "--role", "automation")
        case.run("work retirement", "--role", "tasks")
        if [k["key"] for k in members()] == ["acme"]:
            break
    require([k["key"] for k in members()] == ["acme"], f"after retirement: {members()}")
    require([k["key"] for k in members("--revision", str(discovered))] == ["acme", "bolt"],
            "the discovering revision changed")
    # A request whose selection submission refuses is skipped with the code
    # at its first dispatch, never tried again; the requesting evaluation
    # names it under `refused`.
    bad.write_text("")
    case.sensors("pause", TENANT_SENSOR)
    case.sensors("resume", TENANT_SENSOR)
    unselected = lambda: next((r for r in shown()["requests"]  # noqa: E731
                               if r["key"] == "unselected"), None)
    for _ in range(4):
        case.run("evaluate unselected", "--role", "automation")
        case.run("work unselected", "--role", "tasks")
        if unselected() is not None:
            break
    case.run("dispatch unselected", "--role", "automation")
    request = unselected()
    require(request is not None
            and (request["state"], request["reason"], request["code"], request["run"])
            == ("skipped", "partition_selection_required", "PARTITION_SELECTION_REQUIRED", None),
            f"unselected: {request}")
    explained = case.sensors("show", TENANT_SENSOR, "--evaluation",
                             str(request["evaluation"]))["evaluation"]["explanation"]
    require(explained.get("refused") == [{"key": "unselected",
                                          "code": "PARTITION_SELECTION_REQUIRED"}],
            f"refused: {explained}")
    case.run("dispatch again", "--role", "automation")
    require(unselected() == request, f"unselected changed: {unselected()}")
    # Removing the function retires its sensor; a manual evaluation of a
    # retired sensor is refused, writing nothing.
    (case.project / "flows" / "tenants.py").unlink()
    out = case.root / "plan-retire.json"
    case.command("plan retire", "project", "plan", "--out", out, "--json")
    case.command("apply retire", "project", "apply", out, "--json")
    require(shown()["sensor"]["state"] == "retired", f"retired: {shown()['sensor']}")
    before = case.dump()
    case.command("manual retired", "sensors", "evaluate", TENANT_SENSOR, "--target", "shared",
                 code=2, error="SENSOR_REFUSED")
    require(case.dump() == before, "a manual evaluation of a retired sensor wrote rows")


RETENTION = """\
retention:
  runs: {keep-last: 1}
  automation:
    requests: {keep-for: 30d}
"""


def retained(case):
    # 7. A sensor's request is its deduplication record: it stays while its
    # run exists and for requests.keep-for once that run is gone.
    (case.project / "rflow_project.yml").write_text(
        PROJECT.format(backend=case.backend) + "partitions:\n  customers: {kind: dynamic}\n"
        + RETENTION)
    out = case.root / "plan-retention.json"
    case.command("plan retention", "project", "plan", "--out", out, "--json")
    case.command("apply retention", "project", "apply", out, "--json")
    requests = case.show()["requests"]
    require(len(requests) >= 3, f"too few sensor requests: {requests}")

    def exists(run):
        """Whether the run's row is still stored (read-only SQL)."""
        statement = f"SELECT count(*) FROM {{}}run WHERE run = '{run}'"
        if case.postgres:
            return int(case.journey.sql(DATABASE, statement.format(f"{SCHEMA}.")).strip()) == 1
        with sqlite3.connect(case.database.as_uri() + "?mode=ro", uri=True) as connection:
            return connection.execute(statement.format("")).fetchone()[0] == 1

    def expected():
        return {r["key"]: ("kept", "run_exists" if r["run"] and exists(r["run"]) else "keep_for")
                for r in requests}

    def explained():
        report = json.loads(case.command("explain-automation", "retention", "explain-automation",
                                         SENSOR, "--target", "shared", "--json"))
        return {r["key"]: (r["state"], r["reason"]) for r in report["requests"]}

    before = expected()
    require(explained() == before and set(before.values()) == {("kept", "run_exists")},
            f"before run retention: {explained()} != {before}")
    removed = json.loads(case.command("retention.runs", "maintenance", "run", "--job",
                                      "retention.runs", "--target", "shared", "--json"))
    [job] = removed["jobs"]
    require(job["removed"], f"retention.runs removed nothing: {job}")
    want = expected()
    require(explained() == want, f"after run retention: {explained()} != {want}")
    require({("kept", "run_exists"), ("kept", "keep_for")} <= set(want.values()),
            f"not every reason is shown: {want}")
    removed = json.loads(case.command("retention.automation", "maintenance", "run", "--job",
                                      "retention.automation", "--target", "shared", "--json"))
    [job] = removed["jobs"]
    require(not any(item.startswith(f"request:{SENSOR}:") for item in job["removed"])
            and case.show()["requests"] == requests,
            f"retention.automation removed a sensor request: {job}")
    # With requests.keep-for: 1s each request kept only for the keep-for is
    # due once it finished more than a second ago, and goes; the one whose
    # run exists stays.
    project = case.project / "rflow_project.yml"
    project.write_text(project.read_text().replace("{keep-for: 30d}", "{keep-for: 1s}"))
    out = case.root / "plan-keep-for.json"
    case.command("plan keep-for", "project", "plan", "--out", out, "--json")
    case.command("apply keep-for", "project", "apply", out, "--json")
    lapsed = sorted(k for k, why in want.items() if why == ("kept", "keep_for"))
    while not all(explained().get(k, ("",))[0] == "due" for k in lapsed):
        time.sleep(0.1)
    removed = json.loads(case.command("retention.automation", "maintenance", "run", "--job",
                                      "retention.automation", "--target", "shared", "--json"))
    [job] = removed["jobs"]
    gone = sorted(item.split(":", 2)[2] for item in job["removed"]
                  if item.startswith(f"request:{SENSOR}:"))
    left = {k: why for k, why in want.items() if k not in lapsed}
    require(gone == lapsed and explained() == left,
            f"keep-for 1s: removed {gone}, kept {explained()}, expected {lapsed} then {left}")
    print("retained: a sensor's requests stay while their run exists (run_exists) and for "
          "requests.keep-for (keep_for), and go once the keep-for passed")


def run(journey, postgres):
    case = Case(journey, postgres)
    applied(case)
    before_acceptance(case)
    before_dispatch(case)
    reset_and_replay(case)
    manual(case)
    membership(case)
    retained(case)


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
        with tempfile.TemporaryDirectory(prefix="rf-sensor-") as temp:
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
        print(f"FAIL installed sensors ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed sensors ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
