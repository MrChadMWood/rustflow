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
   never requested after ``rflow triggers resume --catch-up none``;
6. slices (AU-06 part b, R32-S15): the project adds the flows ``orders``
   (``sales:orders`` by the static domain ``regions``: eu, fr, us) and
   ``report`` (``sales:report`` per region, reading its region of
   ``sales:orders``) and the trigger ``refresh`` of ``report``, true for
   the regions whose upstream slices are all materialized and whose report
   is missing or stale. A run of ``orders`` at eu and fr requests exactly
   those two regions, one run each (``context.partitions``), and nothing
   for us; the report body ran each region alone; more jobs add none (the
   reports are current). A rerun of ``orders`` at eu makes the report of
   eu stale: it alone is requested again. ``rflow triggers show`` reports
   the slice counts and reasons (us false: ``no_materialization``, eu and
   fr false: ``current``, then eu true: ``stale``);
7. predicates (R32-S15): the project adds the triggers ``changed`` (orders
   ``updated``), ``busy`` (orders ``in-progress`` at eu and us) and
   ``mixed`` (orders materialized and the unpartitioned ``fx:rates``
   stale). ``mixed`` leaves eu and fr unknown with the reason
   ``not_partitioned`` and requests nothing; records older than the
   triggers are no update. While a run of orders at eu (``o3``) is held in
   its body, ``busy`` requests the report of eu alone (true:
   ``in_progress``, us false); while that report is held too, pairs of
   plain jobs started together evaluate the same cut and add no request,
   the evaluation recording eu ``suppressed: in_flight``. Once ``o3`` is
   accepted, ``changed`` requests eu once (later jobs record it), and a
   newer run at eu and fr requests both again.

8. (R32-AU06-1) a run of A with a 128-byte run id, run by two workers
   started together (each evaluating and dispatching), gives one request
   keyed by a 64-character digest and one run of B with the upstream
   context. With ``--postgres`` a database-side gate at COMMIT on the
   ``automation_request`` table (``engine_commit_gate.py``) holds the
   evaluation of runs ``a11`` and ``a12`` of A; the evaluating worker is
   SIGKILLed while it waits; ``a11``'s transaction is ended (lost commit,
   nothing stored), ``a12``'s commits after the kill (lost
   acknowledgement); later jobs request each once and run B once;
9. (R32-AU06-2) the triggers ``ghost`` (a run of the unregistered flow
   ``nothere``: ``unknown``, ``flow_not_registered``), ``present`` (``not``
   missing of an asset nothing materializes: false, ``no_materialization``)
   and ``on-fx`` (``sales:fx`` updated; its flow ``consume`` also writes
   ``sales:fx``) store one evaluation each and request nothing, also when
   evaluated again over the same state. With two workers running together,
   ``publish`` p1 requests ``consume`` once; p2, while that run waits, is
   suppressed (``in_flight``); the run's own update is absorbed
   (``own_run``); p3 requests once more: two requests, two runs;
10. (R32-AU06-3) ``gated`` (a run of A gated by ``sales:approval``
   materialized) explains its run ``a20`` as ``waiting`` until ``approve``
   runs, then requests it; ``rflow triggers resume --catch-up latest``
   requests only the newest run of A finished while paused, ``all`` every
   one; a partition key in a leaf, slices beside a run predicate, a run
   predicate on the trigger's own flow and an unknown run state are refused
   at plan with
   ``CONDITION_INVALID`` and the project file's line; ``ghost`` removed
   under ``schedules: {on-missing: warn}`` is planned ``retire`` and
   retired;
11. (R32-AU08-4) with ``retention.runs.keep-last: 1`` and
   ``retention.automation.requests.keep-for: 30d`` applied, after ``rflow
   maintenance run --job retention.runs`` removed all but the newest run of
   each flow, ``rflow retention explain-automation`` keeps the request of
   ``a30`` while A's run exists (``upstream_exists``), the others for the
   keep-for (``keep_for``), and ``on-fx``'s newest while its run exists
   (``run_exists``); ``--job retention.automation`` removes none of them.
   Applied with ``keep-for: 1s``, it removes exactly the requests kept for
   the keep-for once ``explain-automation`` reports them due; the others
   stay.

No step sleeps for a time: each waits for a file the body writes, re-runs a
bounded job until the stored state it needs is there, or (the keep-for)
polls ``explain-automation`` until the requests are due.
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


# retry_safe: step 2's job runs A with a 1 s lease, which a loaded host can
# let lapse; the lost attempt then runs again instead of holding the run.
@task(loss_policy="retry_safe")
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
    if context.automation is None:
        return None  # a run of B started by hand (step 10)
    (marks / f"started-{{os.getpid()}}").write_text(json.dumps(context.as_dict()))
    # A barrier, not a time: the journey opens the gate.
    while not Path({gate!r}).exists():
        time.sleep(0.02)
    return context.automation
"""
SLICED = """\
  refresh:
    flow: report
    every: 1s
    when:
      all:
        - {deps: 'sales:report', all: materialized, partitions: all}
        - any:
          - {asset: 'sales:report', is: missing, partitions: all}
          - {asset: 'sales:report', is: stale, partitions: all}
"""
REGIONS = """\
from rflow.local import asset, static

orders = asset("sales:orders", partitions=static(["eu", "fr", "us"], name="regions"))
reports = asset("sales:report", partitions=static(["eu", "fr", "us"], name="regions"))
"""
# While the hold file exists a body waits on it (a barrier, not a time),
# after its started mark.
ORDERS = REGIONS + """
import os
import time
from pathlib import Path
from rflow.local import partition_keys, task


@task(assets=["sales:orders"], record_assets=True)
def land():
    keys = partition_keys(orders)
    hold = Path({hold!r})
    if hold.exists():
        Path({marks!r}, f"orders-{{os.getpid()}}-{{'-'.join(keys)}}").write_text("started")
        while hold.exists():
            time.sleep(0.02)
    return {{key: 1 for key in keys}}
"""
REPORT = REGIONS + """
import json
import os
import time
from pathlib import Path
from rflow.local import partition_keys, task


@task(assets=["sales:report"], record_assets=True)
def report(rows=orders.data()):
    keys = partition_keys(reports)
    Path({marks!r}, f"report-{{os.getpid()}}-{{'-'.join(keys)}}").write_text(json.dumps(keys))
    while Path({hold!r}).exists():
        time.sleep(0.02)
    return {{key: rows[key] + 1 for key in keys}}
"""
# Step 7 (R32-AU06-2): an asset-update trigger whose own flow writes the
# asset it watches, a trigger on a flow that is not registered and one on
# an asset nothing materializes.
WATCH = """\
  on-fx:
    flow: consume
    when: {asset: 'sales:fx', is: updated}
    every: 1s
  ghost:
    flow: load
    when: {run: nothere, is: succeeded}
    every: 1s
  present:
    flow: load
    when: {not: {asset: 'sales:fx2', is: missing}}
    every: 1s
"""
PUBLISH = """\
from rflow.local import asset, task

fx = asset("sales:fx")


@task(assets=["sales:fx"], record_assets=True)
def fetch():
    return 1
"""
CONSUME = """\
import os
import time
from pathlib import Path
from rflow.local import asset, run_context, task

fx = asset("sales:fx")


@task(assets=["sales:fx"], record_assets=True)
def use():
    Path({marks!r}, f"consume-{{os.getpid()}}").write_text(run_context().key)
    while not Path({gate!r}).exists():
        time.sleep(0.02)
    return 2
"""
# Step 8 (R32-AU06-3): a run of extract gated by an asset.
GATED = """\
  gated:
    flow: load
    when:
      all:
        - {run: extract, is: succeeded}
        - {asset: 'sales:approval', is: materialized}
    every: 1s
"""
APPROVE = """\
from rflow.local import asset, task

approval = asset("sales:approval")


@task(assets=["sales:approval"], record_assets=True)
def sign():
    return 1
"""
# Plan refusals: each replaces the condition of after-extract.
REFUSED = (
    ("a partition key", "{asset: 'sales:fx', is: updated, partition: '2026-12-01'}"),
    ("slices beside a run predicate", "{all: [{run: extract, is: succeeded}, "
     "{asset: 'sales:report', is: missing, partitions: all}]}"),
    ("a run predicate on its own flow", "{run: load, is: succeeded}"),
    ("an unknown run state", "{run: extract, is: started}"),
)
# Step 10 (R32-AU08-4): run retention keeps the newest run of each flow;
# a trigger's request stays requests.keep-for once its runs are gone.
RETENTION = """\
retention:
  runs: {keep-last: 1}
  automation:
    requests: {keep-for: 30d}
"""
# A 128-byte upstream run id: its request is keyed by a 64-character digest.
LONG = "x" * 128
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
        self.orders_hold = self.root / "hold-orders"
        self.report_hold = self.root / "hold-report"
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
        self.profile = self.root / "profile.json"
        fields = ({"backend": "postgres", "url": url, "schema": SCHEMA} if postgres
                  else {"backend": "sqlite", "path": str(self.db)})
        self.profile.write_text(json.dumps({"version": 1, "namespace": "sales", **fields}))
        self.profile.chmod(0o600)
        (self.project / "rflow_project.yml").write_text(PROJECT.format(backend=backend))

    def command(self, label, *args, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *map(str, args)],
                                    cwd=self.project, code=code, error=error)

    def rows(self, statement):
        """Every row of one query on the engine's tables; `@` is the schema prefix."""
        if self.postgres:
            out = self.journey.sql(DATABASE, statement.replace("@", f"{SCHEMA}."))
            return [tuple(line.split("|")) for line in out.strip().splitlines() if line]
        with sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True) as conn:
            return [tuple("" if v is None else str(v) for v in row)
                    for row in conn.execute(statement.replace("@", ""))]

    def requests(self, trigger=TRIGGER):
        return self.rows("SELECT key, state, run, outcome FROM @automation_request "
                         f"WHERE automation = '{trigger}' ORDER BY key")

    def selected(self, trigger):
        """The regions each request of ``trigger`` selects, oldest first."""
        rows = self.rows("SELECT context FROM @automation_request "
                         f"WHERE automation = '{trigger}' ORDER BY created_at_ms, key")
        return [json.loads(row[0])["partitions"]["regions"]["keys"] for row in rows]

    def runs_of(self, flow):
        return [row[0] for row in self.rows(f"SELECT run FROM @run WHERE flow = '{flow}' "
                                            "ORDER BY run")]

    def triggers(self, *args):
        return json.loads(self.command(f"triggers {' '.join(args)}", "triggers", *args,
                                       "--target", "shared"))

    def state(self, run):
        return json.loads(self.command(f"inspect {run}", "deploy", "inspect", "--run-id", run,
                                       "--target", "shared"))["state"]

    def plan(self, label, code=0, error=None):
        out = self.root / f"plan-{label.replace(' ', '-')}.json"
        return self.command(f"plan {label}", "project", "plan", "--out", out, code=code,
                            error=error), out

    def apply(self, label):
        plan, out = self.plan(label)
        self.command(f"apply {label}", "project", "apply", out)
        return plan

    def worker(self, name, *extra):
        """One background ``rflow worker`` of the target; its output goes to
        its own file."""
        output = (self.root / f"worker-{name}.out").open("w+b")
        process = subprocess.Popen(
            [self.journey.flow, "worker", "--target", "shared", "--no-maintenance", *extra],
            cwd=self.project, env=self.journey.env, stdin=subprocess.DEVNULL, stdout=output,
            stderr=subprocess.STDOUT, start_new_session=True)
        process.output = output
        return process

    def wait(self, label, done, *workers):
        """Poll the stored state until ``done()``; a worker that exits first fails."""
        while not done():
            for worker in workers:
                require(worker.poll() is None, f"{label}: a worker exited ({worker.returncode})")
            time.sleep(0.05)

    def show(self, trigger):
        return self.triggers("show", trigger)

    def tree(self, trigger):
        evaluations = self.show(trigger)["evaluations"]
        return evaluations[-1]["explanation"] if evaluations else None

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
    log = case.root / "job-a1.out"
    with log.open("wb") as output:
        job = subprocess.Popen(
            [case.journey.flow, "run", "--target", "shared", "extract", "--run-id", "a1",
             "--lease-ms", "1000"],
            cwd=case.project, env=case.journey.env, stdout=output,
            stderr=subprocess.STDOUT, start_new_session=True)
    try:
        while not any(case.marks.iterdir()):
            require(job.poll() is None, f"the job exited ({job.returncode}) before B started: "
                    f"{log.read_bytes()[-2000:]!r}")
            time.sleep(0.05)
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
    case.command("failed A", "run", "--target", "shared", "extract", "--run-id", "a2", code=1,
                 error="RUN_FAILED: run a2 failed")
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


def explained(case, trigger):
    """The stored explanations with slices ``rflow triggers show`` reports."""
    shown = case.triggers("show", trigger)
    return [e["explanation"] for e in shown["evaluations"]
            if isinstance(e["explanation"], dict) and e["explanation"].get("slices")]


def sliced(case, trigger="refresh"):
    """The slice explanations of ``trigger``."""
    return [e["slices"] for e in explained(case, trigger)]


def slices(case):
    """Step 6: a trigger over partition slices."""
    flows = case.project / "flows"
    (flows / "orders.py").write_text(ORDERS.format(marks=str(case.marks),
                                                   hold=str(case.orders_hold)))
    (flows / "report.py").write_text(REPORT.format(marks=str(case.marks),
                                                   hold=str(case.report_hold)))
    project = case.project / "rflow_project.yml"
    project.write_text(project.read_text() + SLICED)
    out = case.root / "plan-slices.json"
    plan = case.command("plan slices", "project", "plan", "--out", out)
    require("create condition refresh" in plan, f"plan: {plan}")
    case.command("apply slices", "project", "apply", out)

    def finished(count):
        rows = case.requests("refresh")
        return len(rows) == count and all(row[3] == "succeeded" for row in rows)

    def reported():
        return sorted(json.loads(path.read_text())
                      for path in case.marks.glob("report-*"))

    case.command("orders eu fr", "run", "--target", "shared", "orders", "--run-id", "o1",
                 "--partition", "regions=eu", "--partition", "regions=fr")
    case.until("reports of eu and fr", lambda: finished(2))
    require(sorted(case.selected("refresh")) == [["eu"], ["fr"]],
            f"selected: {case.selected('refresh')}")
    require(reported() == [["eu"], ["fr"]], f"report bodies: {reported()}")
    for _ in range(2):
        case.command("one more job", "run", "--target", "shared")
    require(len(case.requests("refresh")) == 2, f"requested again: {case.requests('refresh')}")
    explained = sliced(case)
    require(explained and all(e["domain"] == "regions" and e["candidates"] == 3
                              for e in explained), f"slices: {explained}")
    require(any(e.get("reasons", {}).get("false", {}).get("no_materialization")
                for e in explained), f"us is not explained: {explained}")
    require(any(e.get("reasons", {}).get("false", {}).get("current") == 2 for e in explained),
            f"no evaluation found the reports of eu and fr current: {explained}")

    case.command("orders eu again", "run", "--target", "shared", "orders", "--run-id", "o2",
                 "--partition", "regions=eu")
    case.until("report of eu again", lambda: finished(3))
    require(case.selected("refresh")[-1] == ["eu"], f"selected: {case.selected('refresh')}")
    require(reported() == [["eu"], ["eu"], ["fr"]], f"report bodies: {reported()}")
    explained = sliced(case)
    require(any(e.get("reasons", {}).get("true", {}).get("stale") for e in explained),
            f"no evaluation explains the stale report: {explained}")


PREDICATES = """\
  changed:
    flow: report
    every: 1s
    when: {asset: 'sales:orders', is: updated, partitions: all}
  busy:
    flow: report
    every: 1s
    when: {asset: 'sales:orders', is: in-progress, partitions: {keys: [eu, us]}}
  mixed:
    flow: report
    every: 1s
    when:
      all:
        - {asset: 'sales:orders', is: materialized, partitions: all}
        - {asset: 'fx:rates', is: stale}
"""


def job(case):
    """One plain scheduled job, in the background."""
    return subprocess.Popen(
        [case.journey.flow, "run", "--target", "shared"], cwd=case.project,
        env=case.journey.env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        start_new_session=True)


def ended(process, label):
    code = process.wait()  # bounded: the job exits once nothing is left it may do
    require(code == 0, f"{label}: exit {code}")


def predicates(case):
    """Step 7: updated, in-progress, unknown leaves and same-tick suppression."""
    project = case.project / "rflow_project.yml"
    project.write_text(project.read_text() + PREDICATES)
    out = case.root / "plan-predicates.json"
    plan = case.command("plan predicates", "project", "plan", "--out", out)
    require(all(f"create condition {name}" in plan for name in ("changed", "busy", "mixed")),
            f"plan: {plan}")
    case.command("apply predicates", "project", "apply", out)

    def finished(trigger, count):
        rows = case.requests(trigger)
        return len(rows) == count and all(row[3] == "succeeded" for row in rows)

    def reports():
        return len(list(case.marks.glob("report-*")))

    # fx:rates is no partitioned asset: its leaf leaves eu and fr (whose
    # orders are materialized) unknown, with the reason; us is false.
    case.until("mixed evaluated", lambda: any(
        e["counts"] == {"false": 1, "unknown": 2} for e in sliced(case, "mixed")))
    mixed = next(e for e in sliced(case, "mixed") if e["counts"] == {"false": 1, "unknown": 2})
    require(mixed["reasons"]["unknown"].get("not_partitioned") == 2
            and sorted(u["partition"] for u in mixed["unknown"]) == ["eu", "fr"],
            f"unknown reasons: {mixed}")
    # Records older than the trigger are no update; nothing is in progress.
    for name in ("changed", "busy"):
        require(sliced(case, name) and case.requests(name) == [],
                f"{name} before any change: {sliced(case, name)} {case.requests(name)}")
    require(sliced(case, "changed")[0]["reasons"]["false"].get("not_updated") == 2,
            f"changed: {sliced(case, 'changed')}")

    # A run of orders at eu is unfinished while its body is held: eu is in
    # progress, us is not, and busy requests the report of eu once.
    case.orders_hold.write_text("hold")
    case.report_hold.write_text("hold")
    before = reports()
    unfinished = subprocess.Popen(
        [case.journey.flow, "run", "--target", "shared", "orders", "--run-id", "o3",
         "--partition", "regions=eu"], cwd=case.project, env=case.journey.env,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
    jobs = []
    try:
        # Any worker evaluates busy (o3 is in progress from its
        # submission); the report run it requests, and o3's body, then wait
        # on their holds in whichever workers claimed them. A plain job is
        # started whenever none is running, in case one worker holds both.
        while not (list(case.marks.glob("orders-*")) and reports() > before):
            require(unfinished.poll() is None, f"o3 ended while held: {unfinished.returncode}")
            if not jobs or jobs[-1].poll() is not None:
                require(len(jobs) < ATTEMPTS, "no worker evaluated busy")
                jobs.append(job(case))
            time.sleep(0.05)
        require(list(case.marks.glob("orders-*")) and reports() == before + 1,
                f"o3 held and busy started {reports() - before} reports")
        require(case.selected("busy") == [["eu"]]
                and [row[1] for row in case.requests("busy")] == ["dispatched"],
                f"busy: {case.requests('busy')} {case.selected('busy')}")
        first = next(e for e in sliced(case, "busy") if e["counts"].get("true"))
        require(first["candidates"] == 2 and first["reasons"]["true"].get("in_progress") == 1
                and first["true"][0]["partition"] == "eu", f"busy explained: {first}")
        # Two evaluators of one cut while the request is open: none adds a
        # request; the evaluation records eu suppressed: in_flight.
        for _ in range(ATTEMPTS):
            if any(e.get("suppressed") == "in_flight" and e["slices"].get("suppressed") == ["eu"]
                   for e in explained(case, "busy")):
                break
            pair = [job(case), job(case)]
            for process in pair:
                ended(process, "an evaluator")
        suppressed = [e for e in explained(case, "busy") if e.get("suppressed") == "in_flight"]
        require(suppressed and suppressed[0]["slices"]["suppressed"] == ["eu"],
                f"no suppressed evaluation: {explained(case, 'busy')}")
        require(len(case.requests("busy")) == 1, f"busy requested again: {case.requests('busy')}")
        print(f"busy: one request {case.selected('busy')}, true {first['reasons']['true']}, "
              f"then suppressed: in_flight {suppressed[0]['slices']['suppressed']}; "
              f"mixed unknown {mixed['reasons']['unknown']}", flush=True)
    finally:
        case.report_hold.unlink(missing_ok=True)
        case.orders_hold.unlink(missing_ok=True)
        for process in [*jobs, unfinished]:
            process.wait()  # bounded: the holds are gone
    require(unfinished.returncode == 0, f"o3: exit {unfinished.returncode}")
    case.until("busy's report", lambda: finished("busy", 1))

    # o3's record of eu is newer than the trigger: changed requests eu once.
    case.until("changed after o3", lambda: finished("changed", 1))
    require(case.selected("changed") == [["eu"]], f"changed: {case.selected('changed')}")
    for _ in range(2):
        case.command("one more job", "run", "--target", "shared")
    require(len(case.requests("changed")) == 1 and len(case.requests("busy")) == 1,
            f"requested again: {case.requests('changed')} {case.requests('busy')}")
    require(any(e.get("recorded") == ["eu"] for e in sliced(case, "changed")),
            f"changed records eu: {sliced(case, 'changed')}")
    # A newer record of eu is a new update; fr's first one too.
    case.triggers("pause", "busy")
    case.command("orders eu fr again", "run", "--target", "shared", "orders", "--run-id",
                 "o4", "--partition", "regions=eu", "--partition", "regions=fr")
    case.until("changed after o4", lambda: finished("changed", 3))
    require(sorted(case.selected("changed")) == [["eu"], ["eu"], ["fr"]],
            f"changed: {case.selected('changed')}")
    require(case.requests("mixed") == [], f"mixed requested: {case.requests('mixed')}")
def kill(process):
    if process.poll() is None:
        os.killpg(process.pid, signal.SIGKILL)
    process.wait()
    process.output.close()


def exited(process):
    code = process.wait()  # bounded by --idle-exit
    process.output.seek(0)
    tail = process.output.read()[-2000:]
    process.output.close()
    require(code == 0, f"worker exit {code}: {tail!r}")


def concurrent(case):
    """Step 7 (R32-AU06-1): two workers evaluate and dispatch together; a
    128-byte upstream run id; on PostgreSQL, lost evaluation commits."""
    case.command("A with a long id", "deploy", "submit", "--flow", "extract", "--run-id", LONG,
                 "--target", "shared")
    workers = [case.worker(f"pair-{n}", "--slots", "2", "--idle-exit", "3") for n in (1, 2)]
    for worker in workers:
        exited(worker)
    [(key, state, run, outcome)] = [row for row in case.requests()
                                    if row[0] not in ("a1", "a3")]
    require(len(key) == 64 and all(c in "0123456789abcdef" for c in key)
            and run == f"{TRIGGER}:{key}" and outcome == "succeeded",
            f"the long id's request: {(key, state, run, outcome)}")
    [(context,)] = case.rows(f"SELECT context FROM @automation_request WHERE run = '{run}'")
    require(json.loads(context)["upstream"]["run"] == LONG, f"upstream context: {context}")
    require(case.runs_of("load").count(run) == 1 and case.state(run) == "succeeded",
            f"runs of B: {case.runs_of('load')}")
    if not case.postgres:
        print("concurrent: two workers wrote one request and one run; the 128-byte upstream "
              "id is keyed by its digest")
        return
    from engine_commit_gate import CommitGate
    for upstream, how in (("a11", "commit"), ("a12", "acknowledgement")):
        case.command(f"A {upstream}", "deploy", "submit", "--flow", "extract", "--run-id",
                     upstream, "--target", "shared")
        exited(case.worker(f"{upstream}-tasks", "--role", "tasks", "--idle-exit", "1"))
        require(case.state(upstream) == "succeeded", f"{upstream} did not run")
        gate = CommitGate(case.journey, DATABASE, SCHEMA, "automation_request")
        try:
            evaluator = case.worker(f"{upstream}-automation", "--role", "automation")
            pid = gate.waiting(f"{upstream} at COMMIT", evaluator)
            kill(evaluator)
            if how == "commit":
                gate.lose_commit(pid)
            else:
                gate.lose_acknowledgement(pid)
        finally:
            gate.close()
        stored = [row for row in case.requests() if row[0] == upstream]
        require(len(stored) == (1 if how == "acknowledgement" else 0),
                f"{upstream}: after the lost {how}: {stored}")
        case.until(f"B after {upstream}", lambda: any(
            row[0] == upstream and row[3] == "succeeded" for row in case.requests()))
        require([row[0] for row in case.requests()].count(upstream) == 1
                and case.runs_of("load").count(f"{TRIGGER}:{upstream}") == 1,
                f"{upstream}: requested twice: {case.requests()}")
    print("concurrent: two workers wrote one request and one run; the 128-byte upstream id is "
          "keyed by its digest; a lost commit or acknowledgement requested nothing twice")


def evidence(case):
    """Step 8 (R32-AU06-2): unknown and false reasons stored once; an asset
    update requests once per version, suppressed while in flight, and the
    trigger's own update is absorbed."""
    flows = case.project / "flows"
    (flows / "publish.py").write_text(PUBLISH)
    gate = case.root / "consume-gate"
    (flows / "consume.py").write_text(CONSUME.format(marks=str(case.marks), gate=str(gate)))
    project = case.project / "rflow_project.yml"
    project.write_text(project.read_text() + WATCH)
    plan = case.apply("watch")
    require(all(f"create condition {name}" in plan for name in ("on-fx", "ghost", "present")),
            f"plan: {plan}")
    names = ("on-fx", "ghost", "present")
    case.until("first evaluations", lambda: all(case.tree(name) for name in names))
    first = {name: case.show(name)["trigger"]["last_evaluated_at_ms"] for name in names}
    require(case.tree("ghost")["tree"] == {"run": "nothere", "is": "succeeded",
                                            "value": "unknown", "reason": "flow_not_registered"},
            f"ghost: {case.tree('ghost')}")
    present = case.tree("present")["tree"]
    require(present["value"] == "false" and present["not"]["reason"] == "no_materialization",
            f"present: {present}")
    require(case.tree("on-fx")["tree"]["reason"] == "no_materialization",
            f"on-fx: {case.tree('on-fx')}")
    # Evaluated again over the same state: no second evaluation stored.
    case.until("evaluated again", lambda: all(
        case.show(name)["trigger"]["last_evaluated_at_ms"] > first[name] for name in names))
    for name in names:
        shown = case.show(name)
        require(len(shown["evaluations"]) == 1 and shown["requests"] == [],
                f"{name}: {len(shown['evaluations'])} evaluations, {shown['requests']}")

    # Two workers evaluate together throughout.
    workers = [case.worker(f"watch-{n}", "--slots", "4", "--idle-exit", "20") for n in (1, 2)]
    try:
        def consumed():
            return sorted(path.read_text() for path in case.marks.glob("consume-*"))

        case.command("publish p1", "deploy", "submit", "--flow", "publish", "--run-id", "p1",
                     "--target", "shared")
        case.wait("on-fx requested for p1", lambda: len(consumed()) == 1, *workers)
        case.command("publish p2", "deploy", "submit", "--flow", "publish", "--run-id", "p2",
                     "--target", "shared")
        case.wait("p2 suppressed in flight", lambda: (case.tree("on-fx") or {}).get(
            "suppressed") == "in_flight", *workers)
        require(len(case.requests("on-fx")) == 1, f"on-fx: {case.requests('on-fx')}")
        gate.write_text("open")

        def own(count):
            rows = case.requests("on-fx")
            return (len(rows) == count and all(row[3] == "succeeded" for row in rows)
                    and case.tree("on-fx")["tree"]["reason"] == "own_run")

        case.wait("on-fx's own update absorbed", lambda: own(1), *workers)
        case.command("publish p3", "deploy", "submit", "--flow", "publish", "--run-id", "p3",
                     "--target", "shared")
        case.wait("on-fx requested once for p3", lambda: own(2), *workers)
        for worker in workers:
            exited(worker)
    finally:
        for worker in workers:
            if not worker.output.closed:
                kill(worker)
    rows = case.requests("on-fx")
    require(len(rows) == 2 and all(len(row[0]) == 64 for row in rows)
            and sorted(case.runs_of("consume")) == sorted(row[2] for row in rows)
            and len(consumed()) == 2, f"on-fx: {rows}, runs {case.runs_of('consume')}")
    print("evidence: unknown and false reasons stored once; one request per update across two "
          "workers, suppressed in flight, the trigger's own update absorbed")


def steering(case):
    """Step 9 (R32-AU06-3): a run gated by an asset waits; resume
    --catch-up latest and all; plan refusals; a removed trigger retires
    under schedules.on-missing: warn."""
    (case.project / "flows" / "approve.py").write_text(APPROVE)
    project = case.project / "rflow_project.yml"
    project.write_text(project.read_text() + GATED)
    require("create condition gated" in case.apply("gated"), "gated was not created")
    case.command("A a20", "run", "--target", "shared", "extract", "--run-id", "a20")
    case.until("a20 waits", lambda: (case.tree("gated") or {}).get("waiting") == "a20")
    waiting = case.tree("gated")["tree"]
    require(waiting["value"] == "false" and waiting["all"][1]["reason"] == "no_materialization",
            f"gated: {waiting}")
    require(case.requests("gated") == [], f"gated: {case.requests('gated')}")
    case.command("approve", "run", "--target", "shared", "approve", "--run-id", "ap1")
    case.until("a20 requested", lambda: [row[:1] + row[3:] for row in case.requests("gated")]
               == [("a20", "succeeded")])

    def requested():
        return [row[0] for row in case.requests()]

    for mode, runs, want in (("latest", ("a21", "a22"), ["a22"]),
                             ("all", ("a23", "a24"), ["a23", "a24"])):
        before = requested()
        case.triggers("pause", TRIGGER)
        for run in runs:
            case.command(f"A {run} while paused", "run", "--target", "shared", "extract",
                         "--run-id", run)
        resumed = case.triggers("resume", TRIGGER, "--catch-up", mode)["trigger"]
        require(resumed["state"] == "active", f"resume: {resumed}")
        case.until(f"catch-up {mode}", lambda: all(
            any(row[0] == run and row[3] == "succeeded" for row in case.requests())
            for run in want) and case.show(TRIGGER)["trigger"]["last_evaluated_at_ms"]
            > resumed["changed_at_ms"])
        added = [key for key in requested() if key not in before]
        require(added == want, f"--catch-up {mode}: requested {added}, not {want}")

    # Plan refusals: the applied project is unchanged.
    text = project.read_text()
    original = "    when: {run: extract, is: succeeded}\n"
    require(original in text, "after-extract's condition moved")
    for label, when in REFUSED:
        project.write_text(text.replace(original, f"    when: {when}\n", 1))
        case.plan(label, code=2, error="rflow_project.yml:")
        case.plan(label, code=2, error="CONDITION_INVALID")
    project.write_text(text)

    # Removed under schedules.on-missing: warn: retired all the same.
    removed = text.replace(WATCH, WATCH.replace(WATCH[WATCH.index("  ghost:"):
                                                      WATCH.index("  present:")], ""))
    removed = removed.replace("triggers:\n", "schedules: {on-missing: warn}\ntriggers:\n", 1)
    project.write_text(removed)
    plan = case.apply("removed")
    require("retire condition ghost" in plan, f"plan: {plan}")
    require(case.show("ghost")["trigger"]["state"] == "retired",
            f"ghost: {case.show('ghost')['trigger']}")
    print("steering: a gated run waited for its asset; --catch-up latest requested the newest "
          "run, all every one; malformed conditions refused CONDITION_INVALID; a removed "
          "trigger retired under schedules.on-missing: warn")


def kept(case):
    """Step 10 (R32-AU08-4): a trigger's request is its deduplication
    record: it stays while its run exists, while the upstream run it names
    exists, and for requests.keep-for once both are gone."""
    case.command("A a30", "run", "--target", "shared", "extract", "--run-id", "a30")
    case.until("B after a30", lambda: any(row[0] == "a30" and row[3] == "succeeded"
                                          for row in case.requests()))
    # The newest run of B, started by hand: after-extract's run for a30 is
    # no longer the newest of its flow.
    case.command("B by hand", "run", "--target", "shared", "load", "--run-id", "last-load")
    project = case.project / "rflow_project.yml"
    project.write_text(project.read_text().replace("triggers:\n", RETENTION + "triggers:\n", 1))
    case.apply("retention")

    def reasons(trigger):
        report = json.loads(case.command(
            f"explain-automation {trigger}", "retention", "explain-automation", trigger,
            "--profile", case.profile, "--json"))
        return {r["key"]: (r["state"], r["reason"]) for r in report["requests"]}

    keys = [row[0] for row in case.requests()]
    require(reasons(TRIGGER) == {key: ("kept", "run_exists") for key in keys},
            f"before run retention: {reasons(TRIGGER)}")
    report = json.loads(case.command("retention.runs", "maintenance", "run", "--profile",
                                     case.profile, "--job", "retention.runs", "--json"))
    [job] = report["jobs"]
    require(f"{TRIGGER}:a30" in job["removed"] and "a30" not in job["removed"]
            and "last-load" not in job["removed"], f"retention.runs: {job}")
    want = {key: ("kept", "keep_for") for key in keys} | {"a30": ("kept", "upstream_exists")}
    require(reasons(TRIGGER) == want, f"after run retention: {reasons(TRIGGER)}")
    fx = reasons("on-fx")
    require(sorted(fx.values()) == [("kept", "keep_for"), ("kept", "run_exists")],
            f"on-fx: {fx}")
    report = json.loads(case.command("retention.automation", "maintenance", "run", "--profile",
                                     case.profile, "--job", "retention.automation", "--json"))
    [job] = report["jobs"]
    require(not any(item.startswith((f"request:{TRIGGER}:", "request:on-fx:"))
                    for item in job["removed"]), f"retention.automation: {job}")
    require([row[0] for row in case.requests()] == keys, "a kept request went")
    # With requests.keep-for: 1s each request kept only for the keep-for is
    # due once it finished more than a second ago, and goes; those whose run
    # or upstream run exists stay.
    project.write_text(project.read_text().replace("{keep-for: 30d}", "{keep-for: 1s}"))
    case.apply("keep-for")
    lapsed = sorted(key for key, why in want.items() if why == ("kept", "keep_for"))
    while not all(reasons(TRIGGER).get(key, ("",))[0] == "due" for key in lapsed):
        time.sleep(0.1)
    report = json.loads(case.command("retention.automation", "maintenance", "run", "--profile",
                                     case.profile, "--job", "retention.automation", "--json"))
    [job] = report["jobs"]
    gone = sorted(item.split(":", 2)[2] for item in job["removed"]
                  if item.startswith(f"request:{TRIGGER}:"))
    left = {key: why for key, why in want.items() if key not in lapsed}
    require(gone == lapsed and reasons(TRIGGER) == left,
            f"keep-for 1s: removed {gone}, kept {reasons(TRIGGER)}, expected {lapsed} then {left}")
    print("kept: a trigger's requests stay while their run exists (run_exists), while the "
          "upstream run exists (upstream_exists) and for requests.keep-for (keep_for), and go "
          "once the keep-for passed")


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
                slices(case)
                predicates(case)
                concurrent(case)
                evidence(case)
                steering(case)
                kept(case)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration,
            subprocess.SubprocessError) as error:
        print(f"FAIL installed conditions ({backend}): {error!r}", file=sys.stderr)
        return 1
    print(f"PASS installed conditions ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
