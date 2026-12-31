"""What a schedule's runs carry, and how its records go (AU-08), from an exact installed wheel.

    python3 -B tests/installed/automation_lineage.py WHEEL [--postgres]

A fresh venv installs only the wheel. A project with flow ``orders``
and schedule ``hourly`` (``every: 1h``, ``catchup: {mode: all, batch:
1}``, ``start`` half an hour before the hour three hours ago), with
``retention.runs.keep-last: 1`` and ``maintenance.max-items: 1``, is planned
and applied to a SQLite deployment or (``--postgres``) a disposable
socket-only PostgreSQL 16.4 deployment. The missed ticks are the schedule's
own: its start lies in the past. One ``rflow worker --no-maintenance``
evaluates it, one tick per evaluation, dispatches one run per missed tick
and runs them. Through the installed ``rflow``:

1. each run ``hourly:KEY`` has its tick's context, and the task body reads
   ``run_context().automation == "hourly"``;
2. ``rflow catalog openlineage-engine`` gives the DAG run's START and
   terminal events the standard ``nominalTime`` facet (from the context's
   interval) and the ``rflow_trigger`` facet, both valid against their
   pinned schemas; task events carry neither; ``--include-evaluations``
   changes nothing for a schedule;
3. ``rflow catalog export-engine`` lists automation ``hourly`` (kind,
   flow, state, requests) and gives each run a ``schedule`` trigger naming
   it, with its key and ``scheduled_at``;
4. ``rflow history export-engine`` writes each run's manifest with its
   ``context``;
5. (R32-AU08-1) without a ``retention.automation`` rule ``rflow
   maintenance status`` reports the job not due; after ``rflow maintenance
   run --job retention.runs`` removed all runs but one, ``--job
   retention.automation`` removes nothing and writes nothing, and ``rflow
   retention explain-automation hourly`` gives ``no_rule`` for the requests
   of the removed runs, ``run_exists`` for the last;
6. (R32-AU08-3, R32-AU08-6, R32-AU08-2) with the rules
   ``evaluations.keep-last: 1`` and ``requests.keep-for: 30d`` and the
   flow's ``backfill:`` block applied, the requests of the removed runs stay
   ``fill_pending`` until the policy ``hourly.fill`` has considered their
   ticks; ``--dry-run`` lists the older evaluations and writes nothing; once
   a worker evaluated the policy (no gap, no backfill) they are due, and the
   step removes exactly the requests of the removed runs and every
   evaluation but the latest, at most one record per step;
7. a submit of ``hourly:KEY`` for the removed tick and for a tick before
   the schedule's start, neither with a request, is refused with
   ``RUN_EXPIRED`` and writes nothing;
8. (R32-AU08-2, R32-AU08-3, R32-AU08-6) with a ``history`` destination and
   the schedule ``backlog`` of flow ``ledger`` (``max-active-runs: 1``,
   ``on-limit: skip``) applied, its first tick's body waits and the later
   ticks stay ``pending`` at the run limit; the step and its rehearsal keep
   the pending requests (``pending``), the one whose run exists
   (``run_exists``) and every evaluation the history export has not
   exported, and record no error; released, the pending ticks still
   dispatch and run;
9. once ``rflow history export-engine --limit 1`` acknowledged the
   evaluations, the step removes every evaluation of ``backlog`` but the
   latest.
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
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey
from workspace_export import export_postgres, export_sqlite

sys.path.insert(0, str(ROOT / "web" / "app" / "tests"))
from read_model import Export  # noqa: E402
from engine_lineage_export import Schemas, validate  # noqa: E402

SCHEMA = "flow_native_v2"
DATABASE = "automation"
HOUR_MS = 3_600_000
PROJECT = """\
version: 1
name: sales
default-target: dev
targets:
  dev:
    backend: {backend}
{destinations}retention:
  runs: {{keep-last: 1}}
{automation}maintenance: {{max-items: 1}}
schedules:
  hourly:
    flow: orders
    every: 1h
    start: '{start}'
    catchup: {{mode: all, batch: 1}}
{backlog}{flows}"""
# Added at step 5: the rules, and the automatic backfill policy hourly.fill.
RULES = """\
  automation:
    evaluations: {keep-last: 1}
    requests: {keep-for: 30d}
"""
FILL = """\
flows:
  settings:
    orders:
      backfill: {lookback: 1d}
"""
# Added at step 7: a history destination and the schedule backlog of the
# flow ledger, which admits one active run (on-limit: skip).
DESTINATIONS = """\
destinations:
  archive:
    kind: history
    location: {archive}
"""
BACKLOG = """\
  backlog:
    flow: ledger
    every: 1h
    start: '{start}'
    catchup: {{mode: all, batch: 1}}
"""
LEDGER_SETTINGS = """\
    ledger:
      max-active-runs: 1
      on-limit: skip
"""
LEDGER = """\
import time
from pathlib import Path

from rflow.local import run_context, task

FIRST = {first!r}
STARTED = Path({started!r})
RELEASE = Path({release!r})


@task
def post():
    if run_context().key == FIRST:
        STARTED.write_text("started")
        while not RELEASE.exists():
            time.sleep(0.02)
    return 1
"""
FLOW = """\
from rflow.local import run_context, task


@task
def report():
    context = run_context()
    return {"automation": None if context is None else context.automation}


@task
def plain():
    return 7
"""


def rfc3339(ms):
    return datetime.fromtimestamp(ms // 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def key_of(ms):
    return datetime.fromtimestamp(ms // 1000, timezone.utc).strftime("%Y%m%dT%H%M%SZ")


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "automation"
        self.project = self.root / "project"
        self.empty = self.root / "empty"
        self.empty.mkdir(parents=True)
        self.profile = self.root / "profile.json"
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            fields = {"backend": "postgres", "url": url, "schema": SCHEMA}
            backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
            self.env = journey.flow_env(DATABASE)
            self.store = ["--postgres"]
        else:
            self.db = self.root / "deployment.db"
            fields = {"backend": "sqlite", "path": str(self.db)}
            backend = f"{{sqlite: {json.dumps(str(self.db))}}}"
            self.env = dict(journey.env)
            self.store = ["--db", str(self.db)]
        self.profile.write_text(json.dumps({"version": 1, "namespace": "sales", **fields}))
        self.profile.chmod(0o600)
        self.backend = backend
        # The first missed tick: the hour three hours before this one. The
        # schedule's start lies half an hour before it, so nothing but the
        # schedule's own calendar makes the ticks.
        now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
        self.first = (now_ms // HOUR_MS - 3) * HOUR_MS
        self.start = self.first - HOUR_MS // 2
        self.archive = self.root / "archive"
        self.release = self.root / "ledger.release"
        self.started = self.root / "ledger.started"
        self.exports = 0

    def command(self, label, *args, cwd=None, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *map(str, args)],
                                    cwd=cwd or self.empty, env=self.env, code=code, error=error)

    def json(self, label, *args):
        return json.loads(self.command(label, *args))

    def rows(self, statement):
        """Every row of one query on the engine's tables; `@` is the schema prefix."""
        if self.postgres:
            out = self.journey.sql(DATABASE, statement.replace("@", f"{SCHEMA}."))
            return [tuple(line.split("|")) for line in out.strip().splitlines() if line]
        with sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True) as conn:
            return [tuple("" if v is None else str(v) for v in row)
                    for row in conn.execute(statement.replace("@", ""))]

    def dump(self):
        return [self.rows(f"SELECT * FROM @{table} ORDER BY 1, 2")
                for table in ("run", "automation_request", "automation_evaluation",
                              "automation", "automation_member")]

    def apply(self, stage):
        """Stage 1: no automation rule; 2: the rules and the policy
        hourly.fill; 3: also a history destination and the schedule
        backlog of the flow ledger."""
        flows = self.project / "flows"
        flows.mkdir(parents=True, exist_ok=True)
        (flows / "orders.py").write_text(FLOW)
        text = {"backend": self.backend, "start": rfc3339(self.start), "destinations": "",
                "automation": "", "backlog": "", "flows": ""}
        if stage >= 2:
            text.update(automation=RULES, flows=FILL)
        if stage >= 3:
            (flows / "ledger.py").write_text(LEDGER.format(
                first=key_of(self.first), started=str(self.started),
                release=str(self.release)))
            text.update(destinations=DESTINATIONS.format(archive=json.dumps(str(self.archive))),
                        backlog=BACKLOG.format(start=rfc3339(self.start)),
                        flows=text["flows"] + LEDGER_SETTINGS)
        (self.project / "rflow_project.yml").write_text(PROJECT.format(**text))
        out = self.root / f"plan-{stage}.json"
        self.command("project plan", "project", "plan", "--out", out, "--json", cwd=self.project)
        self.command("project apply", "project", "apply", out, "--json", cwd=self.project)

    def requests(self, automation="hourly"):
        return dict(self.rows("SELECT key, run FROM @automation_request "
                              f"WHERE automation = '{automation}' ORDER BY key"))

    def states(self, automation):
        return dict(self.rows("SELECT key, state FROM @automation_request "
                              f"WHERE automation = '{automation}' ORDER BY key"))

    def evaluations(self, automation):
        return [int(row[0]) for row in self.rows(
            "SELECT evaluation FROM @automation_evaluation "
            f"WHERE automation = '{automation}' ORDER BY evaluation")]

    def inspect(self, run_id):
        return self.json(f"inspect {run_id}", "deploy", "inspect", "--run-id", run_id,
                         "--profile", self.profile)

    def lineage(self, *args):
        export = self.json("openlineage-engine", "catalog", "openlineage-engine", *args,
                           *self.store)
        require(export["skipped"] == [], f"skipped: {export['skipped']}")
        return export

    def catalog(self):
        self.exports += 1
        destination = self.root / f"catalog-{self.exports}"
        if self.postgres:
            export_postgres(self.journey, DATABASE, self.root, destination)
        else:
            export_sqlite(self.journey.flow, self.root, self.env, destination, self.db)
        return Export(destination)

    def explain(self, automation="hourly"):
        return self.json("explain-automation", "retention", "explain-automation", automation,
                         "--profile", self.profile, "--json")

    def reasons(self, automation="hourly"):
        return {r["key"]: (r["state"], r["reason"])
                for r in self.explain(automation)["requests"]}

    def maintenance(self, job, *extra):
        return self.json(f"maintenance run {job}", "maintenance", "run", "--profile",
                         self.profile, "--job", job, "--json", *extra)

    def status(self):
        report = self.json("maintenance status", "maintenance", "status", "--profile",
                           self.profile, "--json")
        return {job["kind"]: job for job in report["jobs"]}


def removed(report, kind):
    [job] = [job for job in report["jobs"] if job["kind"] == kind]
    return job["removed"]


def job_of(report, kind):
    [job] = [job for job in report["jobs"] if job["kind"] == kind]
    return job


def wait(label, condition, worker=None):
    """Poll until `condition()` holds; a worker that exits first fails."""
    while not condition():
        if worker is not None and worker.poll() is not None:
            raise AssertionError(f"{label}: the worker exited ({worker.returncode})")
        time.sleep(0.05)


def steps(case):
    case.apply(1)

    # 1. One run per missed tick, each with its context. The ticks are the
    # schedule's own: its start lies in the past, so its calendar has
    # missed every hour since.
    out = case.command("worker", "worker", "--profile", case.profile, "--idle-exit", "1",
                       "--no-maintenance")
    events = [json.loads(line) for line in out.splitlines() if line.startswith("{")]
    exited = next(e for e in events if e.get("event") == "exited")
    requests = case.requests()
    keys = sorted(requests)
    require(len(keys) >= 4 and keys[0] == key_of(case.first), f"requests: {requests}")
    require(exited["succeeded"] == 2 * len(keys) and exited["failed"] == 0, f"worker: {exited}")
    runs = {key: requests[key] for key in keys}
    require(all(run == f"hourly:{key}" for key, run in runs.items()), f"runs: {runs}")
    contexts = {}
    for key, run in runs.items():
        inspected = case.inspect(run)
        context = inspected["context"]
        require(inspected["state"] == "succeeded"
                and (context["automation"], context["kind"], context["key"])
                == ("hourly", "schedule", key), f"{run}: {inspected}")
        require(inspected["tasks"]["report"]["value"] == {"automation": "hourly"},
                f"{run} body: {inspected['tasks']['report']}")
        contexts[run] = context
    # catchup batch 1: one tick per evaluation, so several evaluations.
    evaluations = case.evaluations("hourly")
    require(len(evaluations) >= len(keys), f"evaluations: {evaluations}")

    # 2. Lineage: the DAG run's START and terminal events carry both facets.
    schemas = Schemas()
    last = runs[keys[-1]]
    export = case.lineage("--run-id", last)
    validate(schemas, export["events"])
    dag = [e for e in export["events"] if "rflow_trigger" in e["run"].get("facets", {})]
    require(sorted(e["eventType"] for e in dag) == ["COMPLETE", "START"], f"dag events: {dag}")
    interval = contexts[last]["interval"]
    want = ({"nominalStartTime": interval["start"], "nominalEndTime": interval["end"]}
            if interval["start"] else {"nominalStartTime": interval["end"]})
    for event in dag:
        facets = event["run"]["facets"]
        trigger = {k: v for k, v in facets["rflow_trigger"].items() if not k.startswith("_")}
        require(trigger == {"level": "observed", "automation": "hourly", "kind": "schedule",
                            "key": keys[-1]}, f"rflow_trigger: {trigger}")
        nominal = {k: v for k, v in facets["nominalTime"].items() if not k.startswith("_")}
        require(nominal == want, f"nominalTime: {nominal} != {want}")
    others = [e for e in export["events"] if e not in dag]
    require(others and not any({"rflow_trigger", "nominalTime"}
                               & set(e.get("run", {}).get("facets", {})) for e in others),
            "a task event carries a trigger facet")
    whole = case.lineage()
    require(case.lineage("--include-evaluations") == whole,
            "--include-evaluations changed a schedule's export")
    validate(schemas, whole["events"])

    # 3. Catalog: the automation and the trigger of each run it started.
    catalog = case.catalog()
    [automation] = [a for a in catalog.collection("automations") if a["id"] == "hourly"]
    require((automation["kind"], automation["state"]) == ("schedule", "active")
            and sorted(r["key"] for r in automation["requests"]) == keys
            and all(r["run"]["id"] == runs[r["key"]] for r in automation["requests"]),
            f"automation: {automation}")
    triggers = {r["id"]: r["trigger"] for r in catalog.collection("runs")}
    for key, run in runs.items():
        trigger = triggers[run]
        require(trigger["kind"] == "schedule" and trigger["source"]["id"] == "hourly"
                and trigger["key"] == key
                and trigger["scheduled_at"] == contexts[run]["scheduled_at"].replace(
                    "Z", ".000Z"), f"{run} trigger: {trigger}")

    # 4. History: each manifest carries its run's context.
    archive = case.root / "history"
    case.command("history export-engine", "history", "export-engine", archive, *case.store)
    manifests = {entry["run"]: entry for path in sorted(archive.glob("runs-*.json"))
                 for entry in json.loads(path.read_text())["runs"]}
    for run, context in contexts.items():
        require(manifests[run]["context"] == context, f"{run} manifest: {manifests.get(run)}")

    # 5. No retention.automation rule (R32-AU08-1): the job is not due and
    # removes nothing, even once the runs are gone; explain names no_rule.
    require(case.reasons() == {key: ("kept", "run_exists") for key in keys},
            f"explain: {case.explain()}")
    gone = removed(case.maintenance("retention.runs"), "retention.runs")
    require(sorted(gone) == [runs[key] for key in keys[:-1]], f"retention.runs: {gone}")
    job = case.status()["retention.automation"]
    require(job["due"] is False, f"retention.automation without a rule: {job}")
    before = case.dump()
    nothing = removed(case.maintenance("retention.automation"), "retention.automation")
    require(nothing == [] and case.dump() == before, f"removed without a rule: {nothing}")
    want = {key: ("kept", "no_rule") for key in keys[:-1]} | {keys[-1]: ("kept", "run_exists")}
    require(case.reasons() == want, f"explain without a rule: {case.explain()}")

    # 6. The rules and the automatic backfill policy hourly.fill applied
    # (R32-AU08-3, R32-AU08-6): the policy has considered no tick yet, so
    # the requests of the removed runs stay (fill_pending). A rehearsal
    # lists what the step would remove, in bounded steps
    # (maintenance.max-items 1), and writes nothing.
    case.apply(2)
    want = {key: ("kept", "fill_pending") for key in keys[:-1]} | {keys[-1]: ("kept", "run_exists")}
    require(case.reasons() == want, f"explain before the policy: {case.explain()}")
    before = case.dump()
    older = [f"evaluation:hourly:{n}" for n in case.evaluations("hourly")[:-1]]
    rehearsed = job_of(case.maintenance("retention.automation", "--dry-run"),
                       "retention.automation")
    require(rehearsed["removed"] == older, f"rehearsal: {rehearsed} != {older}")
    require(case.dump() == before, "a rehearsal wrote rows")
    # One worker evaluates the policy: every tick ran, so no gap and no
    # backfill; its cursor passes every tick, and the requests may go.
    case.command("worker (policy)", "worker", "--profile", case.profile, "--idle-exit", "1",
                 "--no-maintenance")
    require(case.requests("hourly.fill") == {}, f"policy requests: {case.requests('hourly.fill')}")
    # That worker also ran a tick the schedule reached meanwhile, if an
    # hour began: its run exists.
    spent, kept = keys[:-1], [key for key in sorted(case.requests()) if key not in keys[:-1]]
    want = {key: ("due", None) for key in spent} | {key: ("kept", "run_exists") for key in kept}
    require(case.reasons() == want, f"explain after the policy: {case.explain()}")
    latest = case.evaluations("hourly")[-1]
    epoch = case.status()["retention.automation"]["epoch"]
    report = removed(case.maintenance("retention.automation"), "retention.automation")
    # Bounded steps: maintenance.max-items 1 lets each step remove at most
    # one record, so the job took at least one step per record removed.
    job = case.status()["retention.automation"]
    require(job["epoch"] - epoch >= len(report) and job["items_removed"] == len(report)
            and job["last_error"] is None, f"steps: {job} for {report}")
    require(sorted(item for item in report if item.startswith("request:"))
            == [f"request:hourly:{key}" for key in spent],
            f"retention.automation: {report}")
    # evaluations.keep-last 1 removes the older ones, never the latest.
    require(case.evaluations("hourly") == [latest]
            and f"evaluation:hourly:{latest}" not in report, f"left: {case.evaluations('hourly')}")
    require(sorted(case.requests()) == kept, f"left: {case.requests()}")
    require(case.reasons() == {key: ("kept", "run_exists") for key in kept},
            f"explain after: {case.explain()}")

    # 7. Spent ticks cannot run: a removed tick and a tick before the
    # schedule's start (neither has a request), nothing written.
    before = case.dump()
    for tick in (f"hourly:{keys[0]}", f"hourly:{key_of(case.first - HOUR_MS)}"):
        case.command(f"submit {tick}", "deploy", "submit", "--flow", "orders", "--run-id",
                     tick, "--profile", case.profile, code=2, error="RUN_EXPIRED")
    require(case.dump() == before, "a refused submit wrote rows")

    # 8. A history destination and the schedule backlog of flow ledger
    # (max-active-runs 1, on-limit skip) applied; its worker stays up 20 s
    # once idle, past the 10 s a request refused at the run limit waits (R32-AU08-2, R32-AU08-3,
    # R32-AU08-6). Its first tick's run waits in its body; the next tick
    # stays pending at the run limit (catchup all). The step keeps the
    # pending request and the one whose run exists, attempts no delete the
    # store refuses, and keeps every evaluation the history export has not
    # exported.
    case.apply(3)
    log = (case.root / "backlog-worker.log").open("w")
    worker = subprocess.Popen([case.journey.flow, "worker", "--profile", str(case.profile),
                               "--idle-exit", "20", "--no-maintenance"], cwd=case.empty,
                              env=case.env, stdout=log, stderr=subprocess.STDOUT)
    try:
        first = key_of(case.first)
        wait("backlog first run", case.started.exists, worker)
        # Every missed tick requested: the first dispatched, the rest pending.
        wait("backlog pending ticks", lambda: len(case.states("backlog")) >= len(keys), worker)
        states = case.states("backlog")
        pending = sorted(key for key, state in states.items() if state == "pending")
        require(states[first] == "dispatched" and pending, f"backlog: {states}")
        backlog = case.explain("backlog")
        reasons = {r["key"]: (r["state"], r["reason"]) for r in backlog["requests"]}
        require(reasons[first] == ("kept", "run_exists")
                and all(reasons[key] == ("kept", "pending") for key in pending),
                f"explain backlog: {backlog}")
        require(backlog["exported_evaluation"] == 0 and backlog["evaluations_through"] is None,
                f"unexported evaluations: {backlog}")
        evaluations = case.evaluations("backlog")
        require(len(evaluations) >= 2, f"backlog evaluations: {evaluations}")
        rehearsed = job_of(case.maintenance("retention.automation", "--dry-run"),
                           "retention.automation")
        require(not any(item.startswith(("request:backlog:", "evaluation:backlog:"))
                        for item in rehearsed["removed"]), f"rehearsal: {rehearsed}")
        report = removed(case.maintenance("retention.automation"), "retention.automation")
        require(not any(item.startswith(("request:backlog:", "evaluation:backlog:"))
                        for item in report), f"retention.automation: {report}")
        job = case.status()["retention.automation"]
        require(job["last_error"] is None, f"retention.automation: {job}")
        require(case.states("backlog") == states and case.evaluations("backlog")[:len(evaluations)]
                == evaluations, "a kept record went")
        # The pending tick still dispatches once the run limit clears.
        case.release.write_text("release")

        def drained():
            states = case.states("backlog")
            return (len(states) >= len(keys) and set(states.values()) == {"dispatched"}
                    and all(case.inspect(f"backlog:{key}")["state"] == "succeeded"
                            for key in states))

        wait("backlog drained", drained, worker)
    finally:
        case.release.write_text("release")
        if worker.poll() is None:
            worker.wait()
        log.close()
    require(worker.returncode == 0, f"backlog worker: {worker.returncode}")

    # 9. The history export acknowledges the evaluations (batches of one);
    # only then does keep-last remove them, the latest kept.
    exported = case.json("history export-engine (evaluations)", "history", "export-engine",
                         case.root / "evaluations", "--limit", "1", *case.store)
    batches = [b for b in exported["automation_evaluations"] if b["automation"] == "backlog"]
    require(batches, f"history export: {exported['automation_evaluations']}")
    backlog = case.explain("backlog")
    latest = case.evaluations("backlog")[-1]
    require(backlog["exported_evaluation"] >= latest - 1 and backlog["evaluations_through"],
            f"exported: {backlog}")
    report = removed(case.maintenance("retention.automation"), "retention.automation")
    require(any(item.startswith("evaluation:backlog:") for item in report)
            and case.evaluations("backlog") == [latest], f"after export: {report}")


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
        with tempfile.TemporaryDirectory(prefix="rf-automation-") as temp:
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
                case.command("deploy init", "deploy", "init", "--profile", case.profile)
                steps(case)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration,
            subprocess.SubprocessError) as error:
        print(f"FAIL installed automation lineage ({backend}): {error!r}", file=sys.stderr)
        return 1
    print(f"PASS installed automation lineage ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
