"""Ordered days and gates from an exact installed wheel.

    python3 -B tests/installed/engine_ordered_days.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey applies one project to a
SQLite deployment, or (``--postgres``) to a disposable PostgreSQL 16.4
deployment reached from two emulated independent hosts (see
``isolated_hosts.py``): node-a and node-b each install the wheel into their
own private filesystem, hold an identical copy of the project and reach the
database only through its declared address. Everything goes through the
installed ``rflow``: ``project apply``, ``run``, ``rerun --parent``,
``backfills``, ``schedules show``, ``streams``, ``runs list``, ``explain``
and ``deploy inspect``, each on the project's target (``--target``).

Three flows share one shape: ``extract`` fails on the second day until the
source is fixed, and ``load_wait``, ``load_skip`` and ``load_fail`` are
ordered over their own previous day (``@task(order=...)``) with the
responses wait, skip and fail. Each flow runs four days of the previous
calendar month (days 1 to 4; day 1 is each stream's start boundary, taken
from the schedule's ``start``), started three ways:

1. ``scheduled``: an active schedule catches up all four ticks on node-a;
2. ``filled``: ``rflow backfills create --schedule`` of a paused schedule's
   ticks, created on node-b and run by node-a (``--on-failure skip``: the
   campaign admits every member and the streams alone order the days);
3. ``manual``: ``rflow run FLOW --schedule --tick``, days 1 and 2 on node-a,
   days 3 and 4 on node-b.

For every starter the failed second day makes the third day wait, skip or
fail by response, and the fourth day waits for the third, or skips or fails
in turn. ``schedules show`` or ``backfills show`` and ``streams list
--waiting`` name each waiting day, and ``explain`` shows guard 9's gate of
the waiting, skipped and failed loads. Before the repair a rerun that selects
only the later days' loads cannot bypass the failed day (they skip and fail
again). After the source is fixed, the second day is repaired on node-b (a
linked ``rflow rerun --parent`` or ``rflow backfills repair``, whose run
carries the failed run's context, so ``extract`` reads the second day's key
again and succeeds only because the source is fixed): its failed
run keeps its history, its stream units now name the repair, and the waiting
third and fourth days are admitted at once. Their skipped and failed loads
are admitted by their own reruns.

An empty day: in ``quiet`` a plain task's success records the fact
``succeeded`` but not ``materialized``. On the second day ``count``
(requires succeeded) runs; ``note_wait``, ``note_skip`` and ``note_fail``
(require materialized) wait, skip and fail; ``full``, whose own day did
materialize its asset, runs. ``rflow streams pass`` of the empty first day
lets the waiting day through, and reruns admit the skipped and failed ones.
That empty success stands only for the next day: run the fourth day before
the third and its ``count`` waits with gate reason ``missing``; running the
third day lets it through.

Within one run (``checks``): a gate on a plain task that succeeded admits
``is: succeeded`` and refuses ``is: materialized`` (skip, fail). A gate on
an asset's ``checked`` fact admits only the version whose own required
check passed: v1 passes, v2's check fails and v3 records no check, and the
gated task of v2 and v3 is skipped; it never borrows v1's pass.
"""

import argparse
import calendar
import json
import os
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

from local_preview import ROOT, require

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
GATE_LANES = {
    "family": "ordered days and gates",
    "interpreters": "3.14",
    "summary": (
        "ordered tasks over their previous day and in-run gates are execution-engine admission: "
        "a failed, an empty and a repaired day under wait, skip and fail, started by a schedule, "
        "a backfill and a manual run, on SQLite and on PostgreSQL from two independent hosts, "
        "driven through the installed `rflow` streams, schedules, backfills and rerun commands."
    ),
    "lanes": {
        "engine_ordered_days": (),
        "postgres-engine_ordered_days": ("--postgres",),
    },
}

DATABASE = "days"
SCHEMA = "days"
RESPONSES = ("wait", "skip", "fail")
PROJECT = """\
version: 1
name: days
default-target: shared
targets:
  shared:
    backend: {backend}
schedules:
  nightly:
    flow: scheduled
    cron: "{cron}"
    start: "{start}"
    catchup: all
  fill-ticks:
    flow: filled
    cron: "{cron}"
    start: "{start}"
    paused: true
  manual-ticks:
    flow: manual
    cron: "{cron}"
    start: "{start}"
    paused: true
  quiet-ticks:
    flow: quiet
    cron: "{cron}"
    start: "{start}"
    paused: true
"""
DAYS = """\
from pathlib import Path

from rflow.local import run_context, task

FIXED = Path({fixed!r})
BROKEN = {broken!r}


@task
def extract():
    context = run_context()
    if context is not None and context.key == BROKEN and not FIXED.exists():
        raise ValueError("the second day's source is broken")
    return [1, 2, 3]


@task(inputs={{"rows": "extract"}}, order=True)
def load_wait(rows):
    return sum(rows)


@task(inputs={{"rows": "extract"}}, order={{"otherwise": "skip"}})
def load_skip(rows):
    return sum(rows)


@task(inputs={{"rows": "extract"}}, order={{"otherwise": "fail"}})
def load_fail(rows):
    return sum(rows)
"""
QUIET = """\
from rflow.local import task


@task(order=True)
def count():
    return 0


@task(order={"requires": "materialized"})
def note_wait():
    return 0


@task(order={"requires": "materialized", "otherwise": "skip"})
def note_skip():
    return 0


@task(order={"requires": "materialized", "otherwise": "fail"})
def note_fail():
    return 0


@task(assets=["quiet:rows"], record_assets=True,
      order={"requires": "materialized", "otherwise": "fail"})
def full():
    return [1]
"""
CHECKS = """\
from pathlib import Path

from rflow.local import AssetResult, task

VERDICT = Path({verdict!r})


@task
def poll():
    return []


@task(gate={{"task": "poll", "is": "succeeded"}})
def counts():
    return 1


@task(gate={{"task": "poll", "is": "materialized", "otherwise": "skip"}})
def loads():
    return 1


@task(gate={{"task": "poll", "is": "materialized", "otherwise": "fail"}})
def strict():
    return 1


@task(assets=["fx:rates"], record_assets=True, checks={{"positive": "fx:rates"}})
def publish():
    verdict = VERDICT.read_text().strip()
    if verdict == "absent":
        return [1]
    return AssetResult({{"fx:rates": [1]}}, checks={{"positive": verdict == "pass"}})


@task(after=["publish"], gate={{"asset": "fx:rates", "is": "checked", "otherwise": "skip"}})
def report():
    return 1
"""
# A stuck journey is found by its lack of progress, not by elapsed time: a
# worker pass that changes nothing this many times in a row fails it.
STILL_PASSES = 40


def days_of_previous_month(now):
    year, month = (now.year, now.month - 1) if now.month > 1 else (now.year - 1, 12)
    return year, month, [calendar.timegm((year, month, day, 0, 0, 0)) for day in (1, 2, 3, 4)]


def key(at_s):
    return time.strftime("%Y%m%dT%H%M%SZ", time.gmtime(at_s))


def instant(at_s):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(at_s))


class LocalNode:
    """The SQLite deployment's one node: the journey's own venv."""

    def __init__(self, journey, root, name):
        self.journey, self.name = journey, name
        self.project = root / "project"
        self.inner = self.project
        self.env = dict(journey.env)

    def path(self, inner):
        return Path(inner)

    def rflow(self, *args, code=0, error=None, env=None):
        label = f"{self.name}: rflow {' '.join(str(a) for a in args[:4])}"
        result = subprocess.run([self.journey.flow, *map(str, args)], cwd=self.project,
                                env={**self.env, **(env or {})}, capture_output=True, check=False)
        return checked(label, result.returncode, result.stdout, result.stderr, code, error)


class HostNode:
    """One emulated independent host with its own installation and project copy."""

    def __init__(self, host, name):
        self.host, self.name = host, name
        self.inner = Path("/run/host/project")
        self.project = host.path(self.inner)

    def path(self, inner):
        return self.host.path(inner)

    def rflow(self, *args, code=0, error=None, env=None):
        label = f"{self.name}: rflow {' '.join(str(a) for a in args[:4])}"
        proc = self.host.popen(["/run/host/venv/bin/rflow", *args], cwd=str(self.inner),
                               env=self.host.profile_env(env), stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE)
        stdout, stderr = proc.communicate()
        return checked(label, proc.returncode, stdout, stderr, code, error)


def checked(label, returncode, stdout, stderr, code, error):
    stdout, stderr = (data.decode("utf-8", errors="replace") for data in (stdout, stderr))
    codes = code if isinstance(code, tuple) else (code,)
    require(returncode in codes, f"{label}: expected exit {code}, got {returncode}\n"
            f"stdout: {stdout[-4000:]}\nstderr: {stderr[-4000:]}")
    if error is not None:
        require(error in stderr, f"{label}: unexpected diagnostic: {stderr}")
    if not stdout.strip():
        return None
    # Worker passes print one JSON event per line; the last is the exit.
    return json.loads(stdout.strip().splitlines()[-1]) if "\n" in stdout.strip() \
        else json.loads(stdout)


class Days:
    def __init__(self, a, b, days):
        self.a, self.b = a, b
        self.days = days
        self.keys = [key(day) for day in days]
        self.runs = 0

    # ------------------------------------------------------------ project
    def write(self, backend, cron, start):
        for node in {self.a.name: self.a, self.b.name: self.b}.values():
            flows = node.project / "flows"
            flows.mkdir(parents=True, exist_ok=True)
            (node.project / "rflow_project.yml").write_text(
                PROJECT.format(backend=backend, cron=cron, start=start))
            for flow in ("scheduled", "filled", "manual"):
                (flows / f"{flow}.py").write_text(
                    DAYS.format(fixed=str(node.inner / f"fixed-{flow}"), broken=self.keys[1]))
            (flows / "quiet.py").write_text(QUIET)
            (flows / "checks.py").write_text(CHECKS.format(verdict=str(node.inner / "verdict")))

    def everywhere(self, name, text):
        for node in (self.a, self.b):
            (node.project / name).write_text(text)

    def apply(self):
        self.a.rflow("deploy", "init", "--target", "shared")
        self.a.rflow("project", "plan", "--out", "plan.json", "--json")
        applied = self.a.rflow("project", "apply", "plan.json", "--json")
        require(applied["generation"] == 1 and not applied["replayed"], f"apply: {applied}")

    # ------------------------------------------------------------ reading
    def inspect(self, node, run):
        return node.rflow("deploy", "inspect", "--target", "shared", "--run-id", run)

    def states(self, node, run):
        report = self.inspect(node, run)
        return {task: (row["state"], row.get("failure")) for task, row in report["tasks"].items()}

    def stream(self, node, name):
        return node.rflow("streams", "show", name, "--target", "shared")

    def unit(self, node, name, position):
        units = [u for u in self.stream(node, name)["units"] if u["position"] == position]
        require(len(units) == 1, f"{name} {position}: {units}")
        return units[0]

    def pass_(self, node):
        # A pass may finish a day that fails by design (exit 1, RUN_FAILED);
        # the journey checks each day's state itself.
        return node.rflow("run", "--target", "shared", code=(0, 1))

    def settle(self, node, what, observe, done):
        """Worker passes on `node` until `done(observe())`; fail once
        STILL_PASSES passes in a row change nothing."""
        last, still = None, 0
        while True:
            value = observe()
            if done(value):
                return value
            still = still + 1 if value == last else 0
            require(still < STILL_PASSES, f"{what}: no progress: {value}")
            last = value
            self.pass_(node)
            time.sleep(0.5)

    def rerun(self, node, flow, parent, run, *tasks, downstream=False, code=0):
        args = ["rerun", f"flows/{flow}.py", "--parent", parent, "--run-id", run]
        for task in tasks:
            args += ["--from", task]
        if downstream:
            args.append("--downstream")
        report = node.rflow(*args, "--target", "shared", code=code)
        # A linked run carries its parent's run context.
        parent_context = self.inspect(node, parent)["context"]
        require(parent_context is not None and report["report"]["context"] == parent_context,
                f"{run} context: {report['report']['context']} (parent {parent_context})")
        return report

    def explain(self, node, run, task):
        return node.rflow("explain", "--run-id", run, "--task", task, "--target", "shared")

    # ------------------------------------------------------------- checks
    def ordered(self, flow, runs, waiting, repair, node_of_repair):
        """The failed second day under every response, then its repair."""
        expected_failed = {
            "extract": ("failed", "task"), "load_wait": ("upstream_failed", None),
            "load_skip": ("upstream_failed", None), "load_fail": ("upstream_failed", None),
        }
        held = {
            "extract": ("succeeded", None), "load_wait": ("ready", None),
            "load_skip": ("skipped", "gate_unsatisfied"),
            "load_fail": ("upstream_failed", "gate_failed"),
        }

        def observe():
            return [self.states(self.a, run) for run in runs]

        observed = self.settle(self.a, f"{flow} held", observe, lambda value: value[2] == held
                               and value[3] == held)
        require(observed[0] == {task: ("succeeded", None) for task in held},
                f"{flow} first day: {observed[0]}")
        require({task: state[0] for task, state in observed[1].items()}
                == {task: state[0] for task, state in expected_failed.items()},
                f"{flow} failed day: {observed[1]}")
        # The first day is each stream's start boundary.
        for response in RESPONSES:
            stream = f"task:{flow}.load_{response}"
            first = self.unit(self.b, stream, self.keys[0])
            require(first["facts"] == ["succeeded"] and first["run"] == runs[0],
                    f"{stream} first unit: {first}")
        decided = self.b.rflow("inspect", "--target", "shared", "--run-id", runs[2],
                               "--attempts")
        decisions = {i["task"]: [(d["kind"], d["gates"]["reason"]) for d in i["gate_decisions"]]
                     for i in decided["invocations"]}
        require(decisions["load_skip"] == [("skipped", "unsatisfied")]
                and decisions["load_fail"] == [("failed", "unsatisfied")]
                and decisions["load_wait"] == [], f"{flow} third day decisions: {decisions}")
        # `explain` reads guard 9's gate of the waiting, skipped and failed loads.
        for task, (state, _) in held.items():
            if task == "extract":
                continue
            explained = self.explain(self.b, runs[2], task)
            require(explained["state"] == state
                    and explained["gate"]["reason"] == "unsatisfied", f"{flow} {task}: {explained}")
        guard = [g for g in self.explain(self.a, runs[2], "load_wait")["guards"]
                 if g["guard"].startswith("9 ")]
        require([g["verdict"] for g in guard] == ["wait"], f"{flow} guard 9: {guard}")
        # The waiting days are named where they were started.
        require([(w["key"], w["task"], w["reason"]) for w in waiting()]
                == [(self.keys[2], "load_wait", "unsatisfied"),
                    (self.keys[3], "load_wait", "pending")], f"{flow} waiting: {waiting()}")
        waiting_streams = [s["name"] for s in self.b.rflow(
            "streams", "list", "--target", "shared", "--waiting")["streams"]]
        require(f"task:{flow}.load_wait" in waiting_streams,
                f"{flow} waiting streams: {waiting_streams}")
        occupant = self.unit(self.b, f"task:{flow}.load_wait", self.keys[2])["occupants"]
        require(len(occupant) == 1 and occupant[0]["run"] == runs[2]
                and occupant[0]["gate"]["reason"] == "unsatisfied"
                and "rflow rerun --parent" in occupant[0]["next"], f"{flow} occupant: {occupant}")

        # A selection of the later days cannot bypass the failed day.
        for index in (2, 3):
            self.runs += 1
            report = self.rerun(self.b, flow, runs[index], f"select-{self.runs}", "load_skip",
                                "load_fail", code=1)["report"]
            require({t: report["tasks"][t]["state"] for t in ("load_skip", "load_fail")}
                    == {"load_skip": "skipped", "load_fail": "upstream_failed"},
                    f"{flow} day {index + 1} selection bypassed the failed day: {report}")

        # The repair of the failed day on node-b.
        for node in (self.a, self.b):
            (node.project / f"fixed-{flow}").touch()
        repaired = repair()
        for response in RESPONSES:
            unit = self.unit(self.b, f"task:{flow}.load_{response}", self.keys[1])
            require(unit["run"] == repaired and unit["facts"] == ["succeeded"],
                    f"{flow} repaired unit: {unit}")
        original = self.states(self.b, runs[1])
        require(original["extract"][0] == "failed", f"{flow} the failed run changed: {original}")
        listed = {r["run"] for r in self.b.rflow("runs", "list", "--target", "shared", "--flow",
                                                  flow, "--limit", "100")["runs"]}
        require(set(runs) <= listed, f"{flow} runs: {listed}")
        require(self.inspect(self.b, repaired)["state"] == "succeeded", f"{flow} repair state")

        # The waiting days are admitted; the skipped and failed ones by their reruns.
        def admitted():
            return [self.states(node_of_repair, run)["load_wait"] for run in runs[2:]]

        self.settle(node_of_repair, f"{flow} wake", admitted,
                    lambda value: value == [("succeeded", None)] * 2)
        require(waiting() == [], f"{flow} still waiting: {waiting()}")
        for index in (2, 3):
            self.runs += 1
            run = f"admit-{self.runs}"
            report = self.rerun(self.b, flow, runs[index], run, "load_skip", "load_fail")["report"]
            require(report["state"] == "succeeded", f"{flow} day {index + 1} rerun: {report}")
            for response in RESPONSES:
                unit = self.unit(self.a, f"task:{flow}.load_{response}", self.keys[index])
                require(unit["facts"] == ["succeeded"]
                        and unit["run"] == (runs[index] if response == "wait" else run),
                        f"{flow} day {index + 1} unit: {unit}")
        print(f"{flow}: a failed day held the next by wait, skip and fail; its repair let "
              "both later days through", flush=True)

    def scheduled(self):
        self.pass_(self.a)
        runs = [f"nightly:{k}" for k in self.keys]

        def waiting():
            return self.b.rflow("schedules", "show", "nightly", "--target", "shared",
                                "--json")["waiting"]

        def repair():
            report = self.rerun(self.b, "scheduled", runs[1], "nightly-repair", "extract",
                                downstream=True)["report"]
            require(report["state"] == "succeeded", f"repair: {report}")
            return "nightly-repair"

        self.ordered("scheduled", runs, waiting, repair, self.b)

    def filled(self):
        created = self.b.rflow("backfills", "create", "filled", "--schedule", "fill-ticks",
                               "--from", instant(self.days[0]),
                               "--to", instant(self.days[3] + 86400),
                               "--on-failure", "skip", "--name", "fill", "--target", "shared",
                               "--json")
        require(created["created"] and created["backfill"]["state"] == "active", f"{created}")
        runs = [f"fill:{k}" for k in self.keys]

        def waiting():
            return self.b.rflow("backfills", "show", "fill", "--target", "shared",
                                "--json")["waiting"]

        def repair():
            repaired = self.b.rflow("backfills", "repair", "fill", self.keys[1], "--target",
                                    "shared", "--json")
            require(repaired["parent"] == runs[1], f"repair: {repaired}")
            run = repaired["run"]
            self.settle(self.b, "backfill repair", lambda: self.inspect(self.b, run)["state"],
                        lambda state: state == "succeeded")
            return run

        def admitted():
            shown = self.b.rflow("backfills", "show", "fill", "--target", "shared", "--json")
            return [r["key"] for r in shown["requests"]], shown["coverage"]

        self.settle(self.a, "backfill admission", admitted,
                    lambda value: value[0] == self.keys)
        self.ordered("filled", runs, waiting, repair, self.a)

    def manual(self):
        # A day that fails by design fails its job (exit 1); the states are
        # checked below, here and in empty().
        runs = [f"manual-{index + 1}" for index in range(4)]
        for index, day in enumerate(self.days):
            node = self.a if index < 2 else self.b
            node.rflow("run", "--target", "shared", "manual", "--schedule", "manual-ticks",
                       "--tick", instant(day), "--run-id", runs[index], code=(0, 1))
        units = [self.unit(self.a, "task:manual.load_wait", k) for k in self.keys]
        require([u["label"] for u in units] == [instant(day) for day in self.days],
                f"manual units: {units}")

        def waiting():
            occupied = [(k, occupant) for k in self.keys
                        for occupant in self.unit(self.b, "task:manual.load_wait", k)["occupants"]]
            return [{"key": k, "task": o["task"], "reason": o["gate"]["reason"]}
                    for k, o in occupied]

        def repair():
            report = self.rerun(self.b, "manual", runs[1], "manual-repair", "extract",
                                downstream=True)["report"]
            require(report["state"] == "succeeded", f"repair: {report}")
            return "manual-repair"

        self.ordered("manual", runs, waiting, repair, self.b)

    def empty(self):
        runs = ["quiet-1", "quiet-2"]
        for index, node in enumerate((self.a, self.b)):
            node.rflow("run", "--target", "shared", "quiet", "--schedule", "quiet-ticks",
                       "--tick", instant(self.days[index]), "--run-id", runs[index],
                       code=(0, 1))
        second = self.states(self.a, runs[1])
        require(second == {
            "count": ("succeeded", None), "full": ("succeeded", None),
            "note_wait": ("ready", None), "note_skip": ("skipped", "gate_unsatisfied"),
            "note_fail": ("upstream_failed", "gate_failed"),
        }, f"empty day: {second}")
        first = self.unit(self.b, "task:quiet.note_wait", self.keys[0])
        require(first["facts"] == ["succeeded"], f"empty unit: {first}")
        materialized = self.unit(self.b, "asset:quiet:rows", self.keys[0])
        require(set(materialized["facts"]) >= {"succeeded", "materialized"},
                f"materialized unit: {materialized}")
        gate = self.unit(self.b, "task:quiet.note_wait", self.keys[1])["occupants"][0]["gate"]
        require(gate["reason"] == "unsatisfied" and gate["lacking"] == "materialized",
                f"empty gate: {gate}")
        for response in RESPONSES:
            passed = self.b.rflow("streams", "pass", f"task:quiet.note_{response}", self.keys[0],
                                  "--actor", "ops", "--reason", "an empty day is complete",
                                  "--target", "shared")
            require(passed["mark"]["action"] == "pass" and not passed["replayed"], f"{passed}")
        self.settle(self.a, "passed empty day", lambda: self.states(self.a, runs[1])["note_wait"],
                    lambda state: state == ("succeeded", None))
        report = self.rerun(self.b, "quiet", runs[1], "quiet-2-admitted", "note_skip",
                            "note_fail")["report"]
        require(report["state"] == "succeeded", f"passed empty day rerun: {report}")
        # The second day's empty success stands for the third day only: with
        # the third day never run, the fourth day's `count` waits on it.
        self.a.rflow("run", "--target", "shared", "quiet", "--schedule", "quiet-ticks",
                     "--tick", instant(self.days[3]), "--run-id", "quiet-4", code=(0, 1))
        require(self.states(self.a, "quiet-4")["count"] == ("ready", None),
                f"day after a gap: {self.states(self.a, 'quiet-4')}")
        gate = self.unit(self.b, "task:quiet.count", self.keys[3])["occupants"][0]["gate"]
        require(gate["reason"] == "missing", f"day after a gap: {gate}")
        self.b.rflow("run", "--target", "shared", "quiet", "--schedule", "quiet-ticks",
                     "--tick", instant(self.days[2]), "--run-id", "quiet-3", code=(0, 1))
        self.settle(self.a, "gap filled", lambda: self.states(self.a, "quiet-4")["count"],
                    lambda state: state == ("succeeded", None))
        print("empty: a success without materialization satisfied succeeded only; a pass let "
              "each response through; it did not stand for a later day's own predecessor",
              flush=True)

    def gates(self):
        expected = {"poll": ("succeeded", None), "counts": ("succeeded", None),
                    "loads": ("skipped", "gate_unsatisfied"),
                    "strict": ("upstream_failed", "gate_failed"),
                    "publish": ("succeeded", None)}
        for version, (node, verdict, report) in enumerate((
                (self.a, "pass", ("succeeded", None)),
                (self.b, "fail", ("skipped", "gate_unsatisfied")),
                (self.b, "absent", ("skipped", "gate_unsatisfied"))), start=1):
            self.everywhere("verdict", verdict)
            run = f"checks-v{version}"
            node.rflow("run", "--target", "shared", "checks", "--run-id", run, code=(0, 1))
            states = self.states(self.a, run)
            require(states == {**expected, "report": report}, f"{run} ({verdict}): {states}")
        print("gates: a plain success admits succeeded and refuses materialized; v2 and v3 "
              "never borrow v1's passed check", flush=True)


def sqlite(journey, root):
    node = LocalNode(journey, root, "local")
    days = Days(node, node, DAYS_OF_MONTH)
    days.write(f"{{sqlite: {json.dumps(str(root / 'deploy.db'))}}}", CRON, START)
    return days


def journey_steps(days):
    days.apply()
    days.scheduled()
    days.filled()
    days.manual()
    days.empty()
    days.gates()


def run_sqlite(args):
    from postgres_preview import Journey

    with tempfile.TemporaryDirectory(prefix="rf-days-") as temp:
        root = Path(temp).resolve()
        require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
        journey = Journey(root, None)
        journey.install(args.wheel)
        journey_steps(sqlite(journey, root))


def run_postgres(args):
    from isolated_hosts import DB_ADDRESS, lab
    from postgres_preview import Journey

    root = Path(tempfile.mkdtemp(prefix="rf-days-", dir=os.environ.get("TMPDIR", "/tmp")))
    try:
        docker = shutil.which("docker")
        require(docker is not None, "the PostgreSQL fixture needs Docker")
        pg = Journey(root / f"pg{secrets.token_hex(4)}", Path(docker).resolve())
        pg.root.mkdir()
        with pg.server(args.image), lab(root) as world:
            world.database_host(pg.socket)
            pg.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{DB_ADDRESS}:5432/{DATABASE}?sslmode=disable"
            nodes = []
            for index, name in enumerate(("node-a", "node-b")):
                host = world.worker_host(name, index, own_root=True)
                host.install(args.wheel)
                nodes.append(HostNode(host, name))
            days = Days(*nodes, DAYS_OF_MONTH)
            days.write(f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}", CRON, START)
            journey_steps(days)
    finally:
        shutil.rmtree(root, ignore_errors=True)


YEAR, MONTH, DAYS_OF_MONTH = days_of_previous_month(datetime.now(timezone.utc))
CRON = f"0 0 1-4 {MONTH} *"
START = instant(DAYS_OF_MONTH[0])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true",
                        help="PostgreSQL 16.4 from two emulated independent hosts")
    parser.add_argument("--image", default="postgres:16.4",
                        help="cached image for the PostgreSQL server")
    args = parser.parse_args()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    args.wheel = args.wheel.resolve()
    if args.wheel.suffix != ".whl" or not args.wheel.is_file() or args.wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    if args.postgres:
        from isolated_hosts import reexec_in_lab

        reexec_in_lab()
    try:
        (run_postgres if args.postgres else run_sqlite)(args)
    except (AssertionError, KeyError, OSError, ValueError, TypeError, IndexError,
            subprocess.SubprocessError) as error:
        print(f"FAIL installed ordered days ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed ordered days ({backend}): {args.wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
