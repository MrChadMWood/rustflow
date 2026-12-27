"""What a schedule's runs carry, and how its records go (AU-08), from an exact installed wheel.

    python3 -B tests/installed/automation_lineage.py WHEEL [--postgres]

A fresh venv installs only the wheel. A project with flow ``sales.orders``
and schedule ``hourly`` (``every: 1h``, ``catchup: {mode: all}``), with
``retention.runs.keep-last: 1`` and ``retention.automation`` rules, is
planned and applied to a SQLite deployment or (``--postgres``) a disposable
socket-only PostgreSQL 16.4 deployment. The schedule's cursor is moved back
three hours in the store (the installed binary has no test clock, so the
missed ticks are made by the store, not by waiting), and one ``rflow worker
--no-maintenance`` evaluates it, dispatches one run per missed tick and runs
them. Through the installed ``rflow``:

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
5. ``rflow retention explain-automation hourly`` keeps every request
   (``run_exists``); after ``rflow maintenance run --job retention.runs``
   removes all runs but one, ``--job retention.automation`` removes exactly
   the requests of the removed runs, and explain lists the one left;
6. a submit of ``hourly:KEY`` for a tick before the cursor that has no
   request (and never had a run) is refused with ``RUN_EXPIRED`` and writes
   nothing.
"""

import argparse
import json
import os
import shutil
import sqlite3
import subprocess
import sys
import tempfile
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
retention:
  runs: {{keep-last: 1}}
  automation:
    evaluations: {{keep-last: 5}}
    requests: {{keep-for: 30d}}
schedules:
  hourly:
    flow: sales.orders
    every: 1h
    catchup: {{mode: all}}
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
        self.text = PROJECT.format(backend=backend)
        self.exports = 0

    def command(self, label, *args, cwd=None, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *map(str, args)],
                                    cwd=cwd or self.empty, env=self.env, code=code, error=error,
                                    timeout=600)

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

    def write(self, statement):
        if self.postgres:
            self.journey.sql(DATABASE, statement.replace("@", f"{SCHEMA}."))
            return
        conn = sqlite3.connect(self.db)
        try:
            with conn:
                conn.execute(statement.replace("@", ""))
        finally:
            conn.close()

    def dump(self):
        return [self.rows(f"SELECT * FROM @{table} ORDER BY 1, 2")
                for table in ("run", "automation_request", "automation_evaluation")]

    def apply(self):
        path = self.project / "flows" / "sales" / "orders.py"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(FLOW)
        (self.project / "rflow_project.yml").write_text(self.text)
        out = self.root / "plan.json"
        self.command("project plan", "project", "plan", "--out", out, "--json", cwd=self.project)
        self.command("project apply", "project", "apply", out, "--json", cwd=self.project)

    def requests(self):
        return dict(self.rows("SELECT key, run FROM @automation_request "
                              "WHERE automation = 'hourly' ORDER BY key"))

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

    def explain(self):
        return self.json("explain-automation", "retention", "explain-automation", "hourly",
                         "--profile", self.profile, "--json")

    def maintenance(self, job):
        return self.json(f"maintenance run {job}", "maintenance", "run", "--profile",
                         self.profile, "--job", job, "--json")


def removed(report, kind):
    [job] = [job for job in report["jobs"] if job["kind"] == kind]
    return job["removed"]


def steps(case):
    case.apply()
    [(cursor,)] = case.rows("SELECT cursor FROM @automation WHERE name = 'hourly'")
    # Three hours missed: the cursor at the hour three hours before the
    # applied one, due now.
    back = (int(cursor) // HOUR_MS - 3) * HOUR_MS
    case.write(f"UPDATE @automation SET cursor = '{back}', due_at_ms = 0, "
               f"revision = revision + 1 WHERE name = 'hourly'")

    # 1. One run per missed tick, each with its context.
    out = case.command("worker", "worker", "--profile", case.profile, "--idle-exit", "1",
                       "--no-maintenance")
    events = [json.loads(line) for line in out.splitlines() if line.startswith("{")]
    exited = next(e for e in events if e.get("event") == "exited")
    requests = case.requests()
    keys = sorted(requests)
    require(len(keys) >= 3 and keys[0] == key_of(back + HOUR_MS), f"requests: {requests}")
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

    # 5. Retention: requests stay with their runs, and go after them.
    explained = case.explain()
    require([(r["key"], r["state"], r["reason"]) for r in explained["requests"]]
            == [(key, "kept", "run_exists") for key in keys], f"explain: {explained}")
    gone = removed(case.maintenance("retention.runs"), "retention.runs")
    require(sorted(gone) == [runs[key] for key in keys[:-1]], f"retention.runs: {gone}")
    dropped = removed(case.maintenance("retention.automation"), "retention.automation")
    require(sorted(dropped) == [f"request:hourly:{key}" for key in keys[:-1]],
            f"retention.automation: {dropped}")
    require(sorted(case.requests()) == keys[-1:], f"left: {case.requests()}")
    explained = case.explain()
    require([(r["key"], r["state"], r["reason"]) for r in explained["requests"]]
            == [(keys[-1], "kept", "run_exists")], f"explain after: {explained}")

    # 6. A tick before the cursor with no request cannot run.
    before = case.dump()
    spent = f"hourly:{key_of(back - HOUR_MS)}"
    case.command(f"submit {spent}", "deploy", "submit", "--flow", "sales.orders", "--run-id",
                 spent, "--profile", case.profile, code=2, error="RUN_EXPIRED")
    require(case.dump() == before, "a refused submit wrote rows")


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
