"""Capture and consumption driven by automation (CAP-03), from an exact installed wheel.

    python3 -B tests/installed/engine_capture_automation.py WHEEL [--postgres]

A fresh venv installs only the wheel. One project, target ``shared`` on a
SQLite deployment or (``--postgres``) a disposable socket-only PostgreSQL
16.4 deployment, declares:

- flow ``extract``: task ``poll`` captures from the source ``orders``
  (``src=source("orders")``) into the unpartitioned asset ``raw:orders``,
  ordered by tick (``order={"requires": {"any": ["materialized",
  "covered"]}}``), started by the paused schedule ``hourly``
  (``rflow run extract --schedule hourly --tick T``);
- flow ``load``: ``batches=landing.unconsumed(versions="all")`` appends each
  version's rows to a destination file and records ``dest:orders`` with the
  named check ``complete``, which gates ``publish`` (``is: checked``); the
  trigger ``backlog`` starts it while
  ``{consumer: load.apply.batches, is: pending}``;
- flow ``drain``: ``unconsumed(limit=1, versions="all")``, no asset,
  run by a sequential backfill over keys;
- the ``@sensor`` ``drops.watch`` (cursor: the newest drop file name) asks
  for one run of flow ``intake`` per new drop file; ``intake`` captures the
  file's rows from the source ``drops`` (cursor: the row count) into
  ``raw:drops``, which flow ``filed`` consumes, started by the trigger
  ``filing``.

Through the installed ``rflow``:

1. ``rflow project plan`` shows the consumers and sources added (``0
   pending``), ``apply`` registers the consumers before any run, and the
   plan JSON carries them on each flow action.
2. (W04, P25) Tick 1 lands a batch, tick 2 is an empty poll (``covered``)
   while ``backlog`` is paused: the batch stays pending although the newest
   poll was empty. Resumed, ``backlog`` is true (``pending``) and requests
   ``load`` once; the load applies the batch and its check passes
   (``publish`` runs). The next
   evaluation is false (``nothing_pending``) and requests nothing.
3. (W23) Tick 4 is started before tick 3: its poll waits on the stream
   (``missing``), since a dense order needs tick 3's materialization or
   explicit coverage. Tick 3 lands a batch; tick 4 then runs and is an
   empty poll. The consumer's pending versions are exactly the two batches'
   (no placeholder for the empty ticks 2 and 4), and ``backlog`` loads the
   second.
4. (backfill over a consumer) ``drain``'s consumer, registered at apply,
   has both versions pending; ``rflow backfills create drain --keys FILE
   --order sequential`` runs three members, each selecting one version in
   arrival order, and the third is skipped ``nothing_pending``.
5. (P09, sensor) Two automation-role jobs started together evaluate the
   sensor once (one evaluation run, revision 1); a manual evaluation while
   it is in flight is refused ``SENSOR_REFUSED``. Its acceptance requests
   one ``intake`` run per file; the two polls of ``drops`` advance the
   source to revision 2 with cursor ``3`` while the sensor's cursor is the
   file name ``d2`` at revision 1: the two cursors are separate. ``filing``
   loads both versions. ``rflow sensors reset --clear`` and a manual
   evaluation replay the two requests and start no ``intake`` run: the
   source stays at revision 2.
6. (plan output) a plan of the project without ``drain``'s port and with
   a new landing version pending shows ``removed consumer
   drain.apply.batches ... (1 pending)`` and the warning
   ``CONSUMER_REMOVED``; the apply's text names it too.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
GATE_LANES = {
    "family": "capture-automation",
    "interpreters": "3.14",
    "summary": (
        "a schedule and a sensor start capturing tasks on the execution engine, a trigger "
        "`{consumer: NAME, is: pending}` loads the backlog an empty poll left, a dense tick "
        "order waits on explicit coverage, a backfill drains a consumer one version per "
        "member, and `rflow project plan` shows consumers and sources added and removed with "
        "their pending counts, on SQLite and PostgreSQL through the installed `rflow`."
    ),
    "lanes": {
        "engine_capture_automation": (),
        "postgres-engine_capture_automation": ("--postgres",),
    },
}

SCHEMA = "rf_capture_automation"
DATABASE = "capture_automation"
LOAD_CONSUMER = "load.apply.batches"
DRAIN_CONSUMER = "drain.apply.batches"
FILED_CONSUMER = "filed.file.drops"
SENSOR = "drops.watch"
START = "2026-01-01T00:00:00Z"
TICKS = [f"2026-01-01T0{hour}:00:00Z" for hour in range(5)]
# Bounded worker jobs for a backfill: each admits and runs members; the
# stored state, not time, decides when the loop ends.
ATTEMPTS = 60
PROJECT = """\
version: 1
name: capture
default-target: shared
targets:
  shared:
    backend: {backend}
schedules:
  hourly:
    flow: extract
    every: 1h
    start: "{start}"
    paused: true
triggers:
  backlog:
    flow: load
    when: {{consumer: load.apply.batches, is: pending}}
    every: 1s
  filing:
    flow: filed
    when: {{consumer: filed.file.drops, is: pending}}
    every: 1s
sensors:
  settings:
    drops.watch:
      every: 1m
"""
EXTRACT = """\
import json
from pathlib import Path

from rflow.local import source, task

INBOX = Path({inbox!r})


@task(assets=["raw:orders"], record_assets=True,
      order={{"requires": {{"any": ["materialized", "covered"]}}}})
def poll(src=source("orders")):
    after = int(src.cursor or 0)
    new = [row for row in map(json.loads, INBOX.read_text().splitlines()) if row["id"] > after]
    if not new:
        return src.empty(range={{"after": after}})
    last = new[-1]["id"]
    return src.batch(new, cursor=str(last), range={{"after": after, "to": last}})
"""
LANDING = 'landing = asset("raw:orders")'
LOAD = f"""\
import json
from pathlib import Path

from rflow.local import AssetResult, asset, task

{LANDING}
DEST = Path({{dest!r}})


@task(assets=["dest:orders"], record_assets=True, checks={{{{"complete": "dest:orders"}}}})
def apply(batches=landing.unconsumed(versions="all")):
    with DEST.open("a") as dest:
        for batch in batches:
            dest.write(json.dumps([row["id"] for row in batch.value]) + "\\n")
    rows = [json.loads(line) for line in DEST.read_text().splitlines()]
    return AssetResult({{{{"dest:orders": rows}}}}, checks={{{{"complete": all(rows)}}}})


@task(after=["apply"], gate={{{{"asset": "dest:orders", "is": "checked", "otherwise": "skip"}}}})
def publish():
    return 1
"""
DRAIN = f"""\
import json
from pathlib import Path

from rflow.local import asset, run_context, task

{LANDING}
LOG = Path({{log!r}})


@task
def apply(batches=landing.unconsumed(limit=1, versions="all")):
    with LOG.open("a") as log:
        log.write(json.dumps([run_context().key, [[row["id"] for row in batch.value]
                                                 for batch in batches]]) + "\\n")
    return len(batches)
"""
DROPS = """\
import os

from rflow.local import Evaluation, RunRequest, sensor

DIRECTORY = {drops!r}


@sensor(every="5m")
def watch(cursor):
    names = sorted(n for n in os.listdir(DIRECTORY) if cursor is None or n > cursor)
    return Evaluation(
        [RunRequest("intake", key=n, params={{"file": n}}) for n in names],
        cursor=names[-1] if names else cursor,
    )
"""
INTAKE = """\
import json
from pathlib import Path

from rflow.local import run_context, source, task

DIRECTORY = Path({drops!r})


@task(assets=["raw:drops"], record_assets=True)
def capture(src=source("drops")):
    rows = json.loads((DIRECTORY / run_context().params["file"]).read_text())
    count = int(src.cursor or 0) + len(rows)
    return src.batch(rows, cursor=str(count))
"""
FILED = """\
import json
from pathlib import Path

from rflow.local import asset, task

drops = asset("raw:drops")
LOG = Path({log!r})


@task
def file(drops=drops.unconsumed(versions="all")):
    with LOG.open("a") as log:
        log.write(json.dumps([batch.value for batch in drops]) + "\\n")
    return len(drops)
"""


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "capture"
        self.project = self.root / "project"
        self.inbox = self.root / "inbox.jsonl"
        self.dest = self.root / "dest.jsonl"
        self.drained = self.root / "drained.jsonl"
        self.filed = self.root / "filed.jsonl"
        self.drops = self.root / "drops"
        flows = self.project / "flows"
        for path in (flows, self.drops):
            path.mkdir(parents=True)
        self.inbox.write_text("")
        (flows / "extract.py").write_text(EXTRACT.format(inbox=str(self.inbox)))
        (flows / "load.py").write_text(LOAD.format(dest=str(self.dest)))
        (flows / "drain.py").write_text(DRAIN.format(log=str(self.drained)))
        (flows / "drops.py").write_text(DROPS.format(drops=str(self.drops)))
        (flows / "intake.py").write_text(INTAKE.format(drops=str(self.drops)))
        (flows / "filed.py").write_text(FILED.format(log=str(self.filed)))
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
        else:
            backend = f"{{sqlite: {json.dumps(str(self.root / 'deployment.db'))}}}"
        (self.project / "rflow_project.yml").write_text(
            PROJECT.format(backend=backend, start=START))
        self.rows = 0

    def command(self, label, *args, code=0, error=None):
        argv = [self.journey.flow, *map(str, args)]
        if isinstance(code, tuple):
            # A job whose run waits or fails by design: its states are checked.
            result = subprocess.run(argv, cwd=self.project, env=self.journey.env,
                                    capture_output=True, text=True, check=False)
            require(result.returncode in code, f"{label}: exit {result.returncode}: "
                    f"{result.stdout} {result.stderr}")
            return result.stdout
        return self.journey.command(label, argv, cwd=self.project, code=code, error=error)

    def json(self, label, *args, code=0, error=None):
        out = self.command(label, *args, "--target", "shared", code=code, error=error)
        return json.loads(out) if code == 0 else None

    def plan(self, label):
        out = self.root / f"plan-{label}.json"
        text = self.command(f"plan {label}", "project", "plan", "--out", out)
        return text, out

    def job(self, label, *args, code=0):
        return self.command(label, "run", "--target", "shared", *args, code=code)

    def background(self, *args):
        return subprocess.Popen(
            [self.journey.flow, "run", "--target", "shared", *args], cwd=self.project,
            env=self.journey.env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            start_new_session=True)

    def tick(self, index, code=0):
        run = f"tick-{index + 1}"
        self.job(run, "extract", "--schedule", "hourly", "--tick", TICKS[index], "--run-id", run,
                 code=code)
        return run

    def inspect(self, run):
        return self.json(f"inspect {run}", "deploy", "inspect", "--run-id", run)

    def add_rows(self, count):
        with self.inbox.open("a") as inbox:
            for _ in range(count):
                self.rows += 1
                inbox.write(json.dumps({"id": self.rows}) + "\n")

    def pending(self, consumer):
        return [v["run"] for v in self.json(f"pending {consumer}", "consumers", "pending",
                                            consumer)["pending"]]

    def trigger(self, name):
        return self.json(f"triggers show {name}", "triggers", "show", name)

    def evaluate(self, name):
        """Make trigger ``name`` due now (pause, then resume) and run one
        job: it evaluates the trigger, runs what it requested and, once
        that run is done, evaluates it again before it exits. Returns the
        trees of the evaluations it stored, oldest first, and every
        request."""
        before = self.trigger(name)["trigger"]["evaluation"]
        self.json(f"pause {name}", "triggers", "pause", name)
        resumed = self.json(f"resume {name}", "triggers", "resume", name, "--catch-up",
                            "all")["trigger"]["changed_at_ms"]
        self.job(f"evaluate {name}")
        shown = self.trigger(name)
        # Evaluated once at least (an unchanged outcome stores nothing).
        require(shown["trigger"]["last_evaluated_at_ms"] >= resumed,
                f"{name} was not evaluated: {shown['trigger']}")
        trees = [e["explanation"]["tree"] for e in shown["evaluations"]
                 if e["evaluation"] > before]
        return trees, shown["requests"]

    def lines(self, path):
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() \
            else []

    def sensor(self):
        return self.json("sensors show", "sensors", "show", SENSOR)

    def source(self, name):
        return self.json(f"sources show {name}", "sources", "show", name)["source"]

    def unit(self, tick):
        """The unit of the ordered stream of ``raw:orders`` at ``tick``."""
        position = tick.replace("-", "").replace(":", "")
        units = self.json("streams show", "streams", "show", "asset:raw:orders")["units"]
        found = [u for u in units if u["position"] == position]
        require(len(found) == 1, f"raw:orders unit {position}: {units}")
        return found[0]


def consumers_of(plan_path, flow):
    plan = json.loads(plan_path.read_text())
    action = next(a for a in plan["actions"] if a["kind"] == "flow" and a["name"] == flow)
    return action.get("consumers", []), action.get("sources", []), plan["warnings"]


def applied(case):
    # 1. The plan shows the consumers and sources it adds; apply registers.
    case.command("deploy init", "deploy", "init", "--target", "shared")
    text, out = case.plan("first")
    for line in (f"added consumer {LOAD_CONSUMER} of raw:orders (0 pending)",
                 f"added consumer {DRAIN_CONSUMER} of raw:orders (0 pending)",
                 f"added consumer {FILED_CONSUMER} of raw:drops (0 pending)",
                 "added source orders (revision 0)", "added source drops (revision 0)"):
        require(line in text, f"plan lacks {line!r}: {text}")
    consumers, sources, _ = consumers_of(out, "load")
    require(consumers == [{"name": LOAD_CONSUMER, "asset": "raw:orders", "task": "apply",
                           "change": "added", "pending": 0}] and sources == [],
            f"load action: {consumers} {sources}")
    _, sources, _ = consumers_of(out, "extract")
    require(sources == [{"name": "orders", "task": "poll", "change": "added", "revision": 0}],
            f"extract action: {sources}")
    applied = case.command("apply", "project", "apply", out)
    require(f"added consumer {LOAD_CONSUMER}" in applied, f"apply: {applied}")
    listed = {c["name"]: c["pending"] for c in case.json("consumers", "consumers",
                                                         "list")["consumers"]}
    require(listed == {LOAD_CONSUMER: 0, DRAIN_CONSUMER: 0, FILED_CONSUMER: 0},
            f"consumers: {listed}")
    # The sensor and its trigger wait until step 5.
    case.json("pause sensor", "sensors", "pause", SENSOR)
    case.json("pause filing", "triggers", "pause", "filing")
    # Every later plan shows them kept; nothing else would change.
    text, _ = case.plan("again")
    require("added consumer" not in text, f"plan after apply: {text}")


def backlog(case):
    # 2. W04, P25: a batch, then an empty poll, with the trigger paused.
    case.json("pause backlog", "triggers", "pause", "backlog")
    case.add_rows(2)
    first = case.tick(0)
    second = case.tick(1)
    polls = case.json("polls", "sources", "polls", "orders")["polls"]
    require([(p["revision"], p["coverage"], p["run"]) for p in polls]
            == [(2, "empty", second), (1, "batch", first)], f"polls: {polls}")
    require(case.pending(LOAD_CONSUMER) == [first], "the batch is not pending after an empty poll")
    trees, requests = case.evaluate("backlog")
    leaf = trees[0]
    require((leaf["value"], leaf["reason"], leaf["pending"]) == ("true", "pending", 1)
            and leaf["oldest"][1], f"backlog trees: {trees}")
    require(len(requests) == 1 and requests[0]["outcome"] == "succeeded",
            f"backlog requests: {requests}")
    require(case.lines(case.dest) == [[1, 2]], f"destination: {case.lines(case.dest)}")
    load = case.inspect(requests[0]["run"])
    require(load["state"] == "succeeded" and load["tasks"]["publish"]["state"] == "succeeded",
            f"load (its check gates publish): {load}")
    require(case.pending(LOAD_CONSUMER) == [], "the load left the batch pending")
    trees, requests = case.evaluate("backlog")
    newest = case.trigger("backlog")["evaluations"][-1]["explanation"]["tree"]
    require(trees == [] and (newest["value"], newest["reason"]) == ("false", "nothing_pending")
            and len(requests) == 1, f"after the load: {newest} {requests}")


def dense(case):
    # 3. W23: tick 4 waits on tick 3 (dense); the consumer sees only batches.
    # The trigger is paused while the ticks run, so the pending versions
    # can be read before it loads them.
    case.json("pause backlog", "triggers", "pause", "backlog")
    fourth = case.tick(3, code=(0, 1))
    require(case.inspect(fourth)["tasks"]["poll"]["state"] == "ready",
            f"tick 4 ran before tick 3: {case.inspect(fourth)}")
    gate = case.unit(TICKS[3])["occupants"][0]["gate"]
    require(gate["reason"] == "missing", f"tick 4 gate: {gate}")
    case.add_rows(2)
    third = case.tick(2)
    case.job("tick 4 after tick 3")
    require(case.inspect(fourth)["state"] == "succeeded", f"tick 4: {case.inspect(fourth)}")
    polls = case.json("polls", "sources", "polls", "orders")["polls"]
    require([(p["coverage"], p["run"]) for p in polls]
            == [("empty", fourth), ("batch", third), ("empty", "tick-2"), ("batch", "tick-1")],
            f"polls: {polls}")
    # Only landed versions are pending: no placeholder for ticks 2 and 4.
    require(case.pending(LOAD_CONSUMER) == [third], f"pending: {case.pending(LOAD_CONSUMER)}")
    _, requests = case.evaluate("backlog")
    require(len(requests) == 2 and case.lines(case.dest) == [[1, 2], [3, 4]],
            f"second load: {requests} {case.lines(case.dest)}")


def backfill(case):
    # 4. A sequential backfill drains drain's consumer, one version a member.
    require(case.pending(DRAIN_CONSUMER) == ["tick-1", "tick-3"],
            f"drain pending: {case.pending(DRAIN_CONSUMER)}")
    keys = case.root / "keys.txt"
    keys.write_text("k1\nk2\nk3\n")
    created = case.json("backfill", "backfills", "create", "drain", "--keys", keys,
                        "--order", "sequential", "--name", "drain-all")
    require(created["created"], f"backfill: {created}")

    def states():
        return [case.inspect(f"drain-all:{key}")["state"]
                if any(r == f"drain-all:{key}" for r in runs()) else None
                for key in ("k1", "k2", "k3")]

    def runs():
        shown = case.json("backfill show", "backfills", "show", "drain-all")
        return [r["run"] for r in shown["requests"] if r.get("run")]
    for _ in range(ATTEMPTS):
        if states() == ["succeeded"] * 3:
            break
        case.job("backfill job")
    require(states() == ["succeeded"] * 3, f"backfill members: {states()}")
    require(case.lines(case.drained) == [["k1", [[1, 2]]], ["k2", [[3, 4]]]],
            f"drained: {case.lines(case.drained)}")
    third = case.inspect("drain-all:k3")["tasks"]["apply"]
    require(third["state"] == "skipped" and "nothing_pending" in json.dumps(third),
            f"third member: {third}")
    require(case.pending(DRAIN_CONSUMER) == [], "the backfill left versions pending")


def sensed(case):
    # 5. P09: one evaluation of a revision; the sensor and source cursors differ.
    (case.drops / "d1").write_text(json.dumps([{"id": "a"}, {"id": "b"}]))
    (case.drops / "d2").write_text(json.dumps([{"id": "c"}]))
    # Resumed, the sensor is due: two automation-role jobs started together
    # start one evaluation of revision 0.
    case.json("resume sensor", "sensors", "resume", SENSOR)
    evaluators = [case.background("--role", "automation") for _ in range(2)]
    for process in evaluators:
        require(process.wait() == 0, "an evaluator job failed")
    row = case.sensor()["sensor"]
    require((row["evaluation"], row["evaluation_run"], row["revision"])
            == (1, f"{SENSOR}:eval-1", 0), f"two evaluators: {row}")
    case.command("manual in flight", "sensors", "evaluate", SENSOR, "--target", "shared",
                 "--actor", "ops", code=2, error="SENSOR_REFUSED")
    case.job("evaluate and intake")
    row = case.sensor()["sensor"]
    require((row["cursor"], row["revision"]) == ('"d2"', 1), f"sensor: {row}")
    # The same job ran the requested intake runs to the end.
    source = case.source("drops")
    require((source["revision"], source["cursor"]) == (2, "3"), f"source: {source}")
    require(len(case.pending(FILED_CONSUMER)) == 2, "the intakes are not pending")
    _, requests = case.evaluate("filing")
    require(len(requests) == 1 and sorted(map(json.dumps, sum(case.lines(case.filed), [])))
            == sorted(map(json.dumps, [[{"id": "a"}, {"id": "b"}], [{"id": "c"}]])),
            f"filed: {case.lines(case.filed)}")
    # A sensor reset replays its requests; the source checkpoint stays.
    case.json("sensor reset", "sensors", "reset", SENSOR, "--clear")
    case.command("manual", "sensors", "evaluate", SENSOR, "--target", "shared", "--actor", "ops")
    case.job("replay")
    row = case.sensor()["sensor"]
    runs = sorted(r["run"] for r in case.sensor()["requests"]
                  if not r["key"].startswith("eval-"))
    require(row["revision"] == 3 and runs == [f"{SENSOR}:d1", f"{SENSOR}:d2"],
            f"replayed: {row} {runs}")
    require(case.source("drops")["revision"] == 2, "a replayed request polled again")


def removed(case):
    # 6. A plan without drain's port shows it removed with what is pending.
    case.add_rows(1)
    case.tick(4)
    require(case.pending(DRAIN_CONSUMER) == ["tick-5"], "tick 5 is not pending for drain")
    (case.project / "flows" / "drain.py").write_text(
        "from rflow.local import task\n\n\n@task\ndef apply():\n    return 0\n")
    text, out = case.plan("removed")
    require(f"removed consumer {DRAIN_CONSUMER} of raw:orders (1 pending)" in text
            and "CONSUMER_REMOVED" in text, f"plan: {text}")
    consumers, _, warnings = consumers_of(out, "drain")
    require(consumers == [{"name": DRAIN_CONSUMER, "asset": "raw:orders", "task": "apply",
                           "change": "removed", "pending": 1}], f"drain: {consumers}")
    require([(w["code"], w["consumer"], w["pending"]) for w in warnings]
            == [("CONSUMER_REMOVED", DRAIN_CONSUMER, 1)], f"warnings: {warnings}")
    applied = case.command("apply removed", "project", "apply", out)
    require(f"removed consumer {DRAIN_CONSUMER}" in applied, f"apply: {applied}")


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
        with tempfile.TemporaryDirectory(prefix="rf-capauto-") as temp:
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
                for step in (applied, backlog, dense, backfill, sensed, removed):
                    step(case)
                    print(f"{step.__name__}: ok", flush=True)
    except (AssertionError, KeyError, OSError, ValueError, IndexError, StopIteration,
            subprocess.SubprocessError) as error:
        print(f"FAIL installed capture automation ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed capture automation ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
