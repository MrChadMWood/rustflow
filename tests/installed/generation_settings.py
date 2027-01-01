"""Generation settings enforced by workers (PC-09), from an exact installed wheel.

    python3 -B tests/installed/generation_settings.py WHEEL [--postgres]

A fresh venv installs only the wheel. On a SQLite deployment or
(``--postgres``) a disposable socket-only PostgreSQL 16.4 deployment, a
project with three flows (``etl.orders``, ``hr.payroll`` and ``ops.audit``,
each a task that succeeds and one that fails with a marker its source never
spells out) is
planned and applied with ``rflow project plan/apply``; runs are submitted by
flow name and run by ``rflow worker``. The journey checks that:

1. (R32-PC09-3) with the defaults ``rflow project show`` and the plan's
   ``generation`` resource list every documented ``generate`` setting, each
   with its value, its origin (``default``, or ``derived`` for an ``auto``
   setting without a destination) and source ``builtin``, among them
   ``generate.failure-text.store`` ``message`` and
   ``generate.attempt-report.resources`` true; with two settings changed
   both still list every setting and those two are ``explicit`` with their
   file and line; the
   failing attempt keeps ``Class: message`` (the marker is in the database
   files: the control for every later grep), the succeeding one its times,
   CPU and peak memory, and ``rflow inspect --attempts`` names the settings
   and the project generation each attempt ran under;
2. (R32-PC09-1) with ``failure-text.store: class`` (and
   ``failure-text.export: message``) the failing attempt's report holds the
   class alone: the marker is in no database file (SQLite: the database,
   its WAL and shared memory; PostgreSQL: the whole data directory after a
   checkpoint), and neither ``rflow catalog export-engine
   --failure-messages`` nor ``rflow catalog openlineage-engine
   --failure-messages`` writes it, while both carry the class; the plan
   shows the changed value with ``before`` and ``after``;
3. (R32-PC09-2) with ``attempt-report.resources: false`` and the override
   ``"hr.*": {failure-text: {store: class}}`` an ``hr.payroll`` attempt keeps
   the class alone and an ``etl.orders`` attempt its message (its marker is
   in the database, the ``hr`` marker is not); no attempt of either flow
   keeps a time or measurement; ``project show`` lists the override under
   ``hr.payroll`` only, and no warning; an override that would enable
   resources or message text, or a lineage event family the deployment does
   not emit, is refused (exit 2, ``may only reduce``) and nothing is
   applied;
4. (R32-PC09-2, R32-PC09-3) with history, lineage and catalog destinations,
   ``failure-text.export: message``, ``source-in-exports: true``,
   ``retention.runs: {keep-last: 1}`` and ``auto-maintenance: false``, the
   override ``"hr.*": {history: {export: false}, lineage: {emit: false},
   catalog: {export: false}}`` and ``"ops.*": {failure-text: {export:
   class}, source-in-exports: false}``: after runs of ``etl.orders`` and
   ``hr.payroll`` by a tasks-only worker, ``rflow retention explain`` keeps
   the older ``etl.orders`` run for its history and lineage while the older
   ``hr.payroll`` run is due with ``keep_last`` alone; the default worker
   that runs ``ops.audit``, then idle workers, archive, emit and publish
   until one finds nothing more to export: the
   history archive holds every ``etl.orders`` and ``ops.audit`` run and no
   ``hr.payroll`` run, the lineage segments and the catalog head carry no
   ``hr.payroll`` run, the ``etl.orders`` failure message and the source of
   its tasks (the standard ``sourceCode`` job facet; the catalog task's
   ``code.source``), and of ``ops.audit`` the failure class alone and no
   source; the older ``etl.orders`` run is then due;
5. (R32-PC09-3) ``generate.catalog.contracts`` and
   ``generate.lineage.include-maintenance``, set at the deployment or in an
   override, are refused by ``project show`` and ``project plan`` (exit 2,
   ``GENERATION_UNSUPPORTED``) and nothing is applied.
"""

import argparse
import gzip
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

sys.path.insert(0, str(ROOT / "web" / "app" / "tests"))
from read_model import Export  # noqa: E402

SCHEMA = "flow_native_v2"
DATABASE = "generation"
PASSWORD = "rflow-generation-password-never-in-a-plan"
PROJECT = """\
version: 1
name: sales
default-target: dev
targets:
  dev:
    backend: {backend}
"""
# The marker is joined at run time, so no stored plan or source bundle
# holds it: only failure text can bring it into the store.
FLOW = """\
from rflow.local import task

PHASE = {phase!r}


@task
def {first}():
    return [1, 2, 3]


@task(inputs={{"rows": "{first}"}})
def {second}(rows):
    raise ValueError("row " + "-".join(("genmark", PHASE, {name!r})) + " is not valid")
"""
# Flow name to its directory, module and task names. ops.audit's tasks have
# their own names: a catalog task is named by its task name alone.
FLOWS = {
    "etl.orders": ("etl", "orders", ("extract", "load")),
    "hr.payroll": ("hr", "payroll", ("extract", "load")),
    "ops.audit": ("ops", "audit", ("gather", "store")),
}
CLASS_ONLY = """\
generate:
  failure-text: {store: class, export: message}
"""
OVERRIDE = """\
generate:
  attempt-report: {resources: false}
  overrides:
    "hr.*":
      failure-text: {store: class}
      lineage: {emit: false}
"""
WIDENING = {
    "resources": """\
generate:
  attempt-report: {resources: false}
  overrides:
    "etl.*": {attempt-report: {resources: true}}
""",
    "message": """\
generate:
  failure-text: {store: class}
  overrides:
    "etl.*": {failure-text: {store: message}}
""",
    "events": """\
generate:
  lineage: {events: [run]}
  overrides:
    "etl.*": {lineage: {events: [run, job]}}
""",
}
# 4. Every export with a destination; overrides reduce each per flow.
EXPORTS = """\
    auto-maintenance: false
destinations:
  hist:
    kind: history
    location: {root}/history
  ol:
    kind: lineage
    location: {root}/lineage
  site:
    kind: catalog
    location: {root}/site
retention:
  runs: {{keep-last: 1}}
generate:
  failure-text: {{export: message}}
  source-in-exports: true
  overrides:
    "hr.*":
      history: {{export: false}}
      lineage: {{emit: false}}
      catalog: {{export: false}}
    "ops.*":
      failure-text: {{export: class}}
      source-in-exports: false
"""
EXPORT_JOBS = ("history.export", "lineage.emit", "catalog.export")
# 5. Keys the beta does not support, refused wherever they are set.
UNSUPPORTED = {
    "contracts": "generate:\n  catalog: {contracts: false}\n",
    "maintenance lineage": "generate:\n  lineage: {include-maintenance: true}\n",
    "contracts override": "generate:\n  overrides:\n    \"hr.*\": {catalog: {contracts: false}}\n",
    "maintenance override": ("generate:\n  overrides:\n"
                             "    \"hr.*\": {lineage: {include-maintenance: false}}\n"),
}
# Every documented `generate` setting (docs/reference/project-file.md) with
# its value and origin in a project that sets none and declares no
# destination: an `auto` setting resolves to false, origin derived.
DOCUMENTED = {
    "failure-text.store": ("message", "default"),
    "failure-text.export": ("class", "default"),
    "attempt-report.resources": (True, "default"),
    "observed-schema": (True, "default"),
    "source-in-exports": (False, "default"),
    "history.export": (False, "derived"),
    "lineage.emit": (False, "derived"),
    "lineage.events": (["run", "job", "dataset"], "default"),
    "lineage.include-evaluations": (False, "default"),
    "catalog.export": (False, "derived"),
    "catalog.window.runs-per-flow": (200, "default"),
    "catalog.window.days": (30, "default"),
    "overrides": ({}, "default"),
}
MEASURES = ("started_at_ms", "finished_at_ms", "cpu_ms", "peak_rss_bytes")


def marker(phase, flow):
    return "-".join(("genmark", phase, FLOWS[flow][1]))


def tree(directory):
    """`{relative name: bytes}` of every file under `directory`, gzip
    members decompressed."""
    out = {}
    for path in sorted(directory.rglob("*")):
        if path.is_file():
            data = path.read_bytes()
            out[str(path.relative_to(directory))] = (
                gzip.decompress(data) if path.name.endswith(".gz") else data)
    return out


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "generation"
        self.project = self.root / "project"
        self.empty = self.root / "empty"
        self.empty.mkdir(parents=True)
        self.profile = self.root / "profile.json"
        self.runs, self.plans = 0, 0
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            fields = {"backend": "postgres", "url": url, "schema": SCHEMA}
            backend = (f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}, "
                       "password: {env: RFLOW_PASSWORD}}}")
            self.env = {**journey.flow_env(DATABASE), "RFLOW_PASSWORD": PASSWORD}
            self.store = ["--postgres"]
        else:
            self.db = self.root / "deployment.db"
            fields = {"backend": "sqlite", "path": str(self.db)}
            backend = f"{{sqlite: {json.dumps(str(self.db))}}}"
            self.env = dict(journey.env)
            self.store = ["--db", str(self.db)]
        self.profile.write_text(json.dumps({"version": 1, "namespace": "sales", **fields}))
        self.profile.chmod(0o600)
        self.base = PROJECT.format(backend=backend)

    def command(self, label, *args, cwd=None, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=cwd or self.empty,
                                    env=self.env, code=code, error=error)

    def write(self, phase, extra=""):
        for flow, (directory, name, (first, second)) in FLOWS.items():
            path = self.project / "flows" / directory / f"{name}.py"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(FLOW.format(phase=phase, name=name, first=first, second=second))
        (self.project / "rflow_project.yml").write_text(self.base + extra)

    def plan(self):
        self.plans += 1
        out = self.root / f"plan-{self.plans}.json"
        self.command("project plan", "project", "plan", "--out", out, "--json", cwd=self.project)
        return out, json.loads(out.read_text())

    def apply(self, phase, extra=""):
        self.write(phase, extra)
        path, plan = self.plan()
        applied = json.loads(self.command("project apply", "project", "apply", path, "--json",
                                          cwd=self.project))
        self.generation = applied["generation"]
        return plan

    def show(self):
        return json.loads(self.command("project show", "project", "show", "--json",
                                       cwd=self.project))

    def run(self, flow, *options):
        """Submit and run one run of `flow`; `options` go to `rflow worker`."""
        self.runs += 1
        run_id = f"run-{self.runs}"
        self.command(f"submit {run_id}", "deploy", "submit", "--flow", flow, "--run-id", run_id,
                     "--profile", self.profile)
        stdout = self.command("worker", "worker", "--profile", self.profile, "--idle-exit", "1",
                              *options)
        events = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
        exited = next(e for e in events if e.get("event") == "exited")
        require(exited["succeeded"] == 1 and exited["failed"] == 1, f"{run_id}: {exited}")
        self.exited = exited
        return run_id

    def explain(self, run_id):
        """`(state, sorted reasons)` of `rflow retention explain`."""
        view = json.loads(self.command(f"retention explain {run_id}", "retention", "explain",
                                       run_id, "--profile", self.profile, "--json"))["runs"][0]
        return view["state"], sorted(view.get("reasons", []))

    def worker(self):
        """`rflow worker` with nothing to run: its `exited` event."""
        stdout = self.command("idle worker", "worker", "--profile", self.profile,
                              "--idle-exit", "1")
        events = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
        exited = next(e for e in events if e.get("event") == "exited")
        require(exited["claimed"] == 0, f"an idle worker ran a task: {exited}")
        return exited

    def jobs(self):
        status = json.loads(self.command("maintenance status", "maintenance", "status",
                                         "--profile", self.profile, "--json"))
        return {job["kind"]: job for job in status["jobs"]}

    def attempts(self, run_id):
        """`{task: attempt}` of `rflow inspect --attempts`."""
        report = json.loads(self.command("inspect", "inspect", "--run-id", run_id, "--attempts",
                                         *self.store))
        require(report["schema"] == "rustflow.engine-inspect/1", f"inspect: {report}")
        out = {}
        for row in report["invocations"]:
            [attempt] = row["attempts"]
            out[row["task"]] = attempt
        return out

    def stored(self, text):
        """Whether `text` is anywhere in the deployment's database files."""
        needle = text.encode()
        if self.postgres:
            self.journey.sql("postgres", "CHECKPOINT")
            found = subprocess.run(
                [*self.journey.docker, "exec", self.journey.name, "sh", "-c",
                 f'grep -rlaF -- "{text}" "$PGDATA" || true'],
                capture_output=True, text=True, check=True)
            return bool(found.stdout.strip())
        files = sorted(self.db.parent.glob(self.db.name + "*"))
        require(files, "no database files")
        return any(needle in path.read_bytes() for path in files)

    def exports(self, label):
        """The bytes of a catalog and an OpenLineage export with failure messages."""
        catalog = self.root / f"catalog-{label}"
        catalog.mkdir(mode=0o700)
        self.command("catalog export", "catalog", "export-engine", catalog, *self.store,
                     "--failure-messages")
        lineage = self.command("openlineage export", "catalog", "openlineage-engine",
                               *self.store, "--failure-messages")
        written = b"".join(p.read_bytes() for p in sorted(catalog.rglob("*")) if p.is_file())
        return written.decode(errors="replace") + lineage


def leaves(tree, prefix=""):
    """`{path: setting}` of every leaf of `project show`'s generate tree."""
    out = {}
    for key, node in tree.items():
        path = f"{prefix}{key}"
        if isinstance(node, dict) and "origin" in node:
            out[path] = node
        else:
            require(isinstance(node, dict) and node, f"generate.{path}: {node}")
            out.update(leaves(node, path + "."))
    return out


def every_setting(shown, plan, changed=()):
    """Show and the plan list every documented setting with its origin;
    `changed` paths are explicit in the project file."""
    shown = leaves(shown["settings"]["generate"])
    [resource] = [a for a in plan["actions"] if a["kind"] == "generation"]
    planned = {value["path"]: value for value in resource["values"]}
    require(sorted(shown) == sorted(DOCUMENTED) == sorted(planned),
            f"generate settings: show {sorted(shown)}, plan {sorted(planned)}")
    for path, (value, origin) in DOCUMENTED.items():
        for where, setting in (("show", shown[path]), ("plan", planned[path])):
            if path in changed:
                require(setting["origin"] == "explicit"
                        and setting["source"].startswith("rflow_project.yml:"),
                        f"{where} generate.{path}: {setting}")
            else:
                require(setting["value"] == value and setting["origin"] == origin
                        and setting["source"] == "builtin", f"{where} generate.{path}: {setting}")
    return resource


def settings_of(attempt):
    return attempt["generate"]


def defaults(case):
    # 1. Defaults: messages and measurements are kept; the control marker.
    case.write("p0")
    shown = case.show()
    generate = shown["settings"]["generate"]
    for path, value in (("failure-text.store", "message"), ("attempt-report.resources", True)):
        head, tail = path.split(".")
        leaf = generate[head][tail]
        require(leaf["value"] == value and leaf["origin"] == "default"
                and leaf["source"] == "builtin", f"generate.{path}: {leaf}")
    require(not shown["warnings"], f"warnings of the defaults: {shown['warnings']}")
    plan = case.apply("p0")
    every_setting(shown, plan)
    run_id = case.run("etl.orders")
    attempts = case.attempts(run_id)
    failed, succeeded = attempts["load"], attempts["extract"]
    require(failed["report"]["failure_message"]
            == f"ValueError: row {marker('p0', 'etl.orders')} is not valid",
            f"default failure text: {failed['report']}")
    require(all(succeeded["report"].get(key) is not None for key in MEASURES),
            f"default measurements: {succeeded['report']}")
    for attempt in attempts.values():
        require(settings_of(attempt)["failure_text"] == "message"
                and settings_of(attempt)["resources"] is True
                and settings_of(attempt)["generation"] == case.generation
                and settings_of(attempt)["flow_generation"] == case.generation,
                f"recorded settings: {attempt}")
    require(case.stored(marker("p0", "etl.orders")), "the control marker is not in the store")


def class_only(case):
    # 2. failure-text.store: class keeps no part of the message anywhere.
    plan = case.apply("p1", CLASS_ONLY)
    resource = every_setting(case.show(), plan, ("failure-text.store", "failure-text.export"))
    value = next(v for v in resource["values"] if v["path"] == "failure-text.store")
    require(resource["action"] == "update" and value["origin"] == "explicit"
            and value.get("before") == "message" and value.get("after") == "class",
            f"the plan's failure-text.store: {value}")
    run_id = case.run("etl.orders")
    attempts = case.attempts(run_id)
    failed = attempts["load"]
    require(failed["report"]["failure_message"] == "ValueError" and failed["failure_class"],
            f"class-only report: {failed}")
    require(settings_of(failed)["failure_text"] == "class"
            and settings_of(failed)["generation"] == case.generation, f"recorded: {failed}")
    require(all(attempts["extract"]["report"].get(key) is not None for key in MEASURES),
            "class-only dropped the measurements")
    text = marker("p1", "etl.orders")
    require(not case.stored(text), f"{text} is in the database files")
    exported = case.exports("class")
    require(text not in exported, f"{text} was exported")
    require("ValueError" in exported, "the exports do not carry the class")
    require(marker("p0", "etl.orders") in exported, "the earlier message is not exported")


def overrides(case):
    # 3. An override reduces its own flows only and enables nothing.
    plan = case.apply("p2", OVERRIDE)
    shown = case.show()
    flows = {flow["name"]: flow for flow in shown["flows"]}
    override = flows["hr.payroll"].get("generate", {})
    require(override.get("failure-text", {}).get("store", {}).get("value") == "class"
            and override.get("lineage", {}).get("emit", {}).get("value") is False
            and override["lineage"]["emit"]["source"].startswith("rflow_project.yml:")
            and "generate" not in flows["etl.orders"], f"overrides shown: {flows}")
    require(not shown["warnings"] and not plan["warnings"],
            f"warnings: {shown['warnings']} {plan['warnings']}")
    hr = case.attempts(case.run("hr.payroll"))
    etl = case.attempts(case.run("etl.orders"))
    kept = {key: value for key, value in hr["load"]["report"].items() if value is not None}
    require(kept == {"failure_message": "ValueError"}, f"hr report: {hr['load']}")
    require(etl["load"]["report"]["failure_message"]
            == f"ValueError: row {marker('p2', 'etl.orders')} is not valid",
            f"etl report: {etl['load']}")
    for flow, attempts in (("hr", hr), ("etl", etl)):
        for task, attempt in attempts.items():
            report = attempt["report"] or {}
            require(all(report.get(key) is None for key in MEASURES),
                    f"{flow}.{task} kept a measurement: {report}")
            require(settings_of(attempt)["resources"] is False, f"{flow}.{task}: {attempt}")
    require(settings_of(hr["load"])["failure_text"] == "class"
            and settings_of(etl["load"])["failure_text"] == "message", "recorded failure text")
    require(not case.stored(marker("p2", "hr.payroll")), "the hr marker is in the store")
    require(case.stored(marker("p2", "etl.orders")), "the etl marker is not in the store")
    applied = case.generation
    for name, extra in WIDENING.items():
        case.write("p3", extra)
        case.command(f"widening {name}", "project", "show", cwd=case.project, code=2,
                     error="may only reduce")
    case.write("p2", OVERRIDE)
    status = json.loads(case.command("project status", "project", "status", "--json",
                                     cwd=case.project))
    require(status["generation"] == applied, f"a refused project was applied: {status}")


def exported(exited):
    """The export steps a worker took, each one that wrote or acknowledged."""
    steps = [step for step in exited.get("maintenance", []) if step["kind"] in EXPORT_JOBS]
    require(not any(step.get("refused") for step in steps), f"a refused export: {steps}")
    return {step["kind"] for step in steps}


def lineage_events(directory):
    """Every event of the lineage destination's segments."""
    return [json.loads(line) for name, data in tree(directory).items()
            if name.startswith("segments/") for line in data.splitlines() if line]


def exports(case):
    # 4. The exports apply each flow's overrides.
    case.apply("p4", EXPORTS.format(root=case.root))
    shown = case.show()
    require(shown["settings"]["generate"]["source-in-exports"]["value"] is True,
            f"source-in-exports: {shown['settings']['generate']['source-in-exports']}")
    flows = {flow["name"]: flow for flow in shown["flows"]}
    hr, ops = flows["hr.payroll"]["generate"], flows["ops.audit"]["generate"]
    require(hr["history"]["export"]["value"] is False and hr["lineage"]["emit"]["value"] is False
            and hr["catalog"]["export"]["value"] is False
            and ops["failure-text"]["export"]["value"] == "class"
            and ops["source-in-exports"]["value"] is False
            and "generate" not in flows["etl.orders"], f"overrides shown: {flows}")
    # Retention runs on demand here (auto-maintenance off): at most its warning.
    require({w["code"] for w in shown["warnings"]} <= {"RETENTION_ON_DEMAND"},
            f"warnings: {shown['warnings']}")
    hr_runs = [f"run-{n}" for n in (3,)]
    etl_runs = [f"run-{n}" for n in (1, 2, 4)]
    etl_runs.append(case.run("etl.orders", "--role", "tasks"))
    hr_runs.append(case.run("hr.payroll", "--role", "tasks"))
    require(case.exited.get("maintenance", []) == [], f"a tasks-only worker exported: {case.exited}")
    # The older runs are past keep-last; only etl.orders waits for its exports.
    require(case.explain(hr_runs[0]) == ("due", ["keep_last"]),
            f"{hr_runs[0]}: {case.explain(hr_runs[0])}")
    require(case.explain(etl_runs[-2]) == ("kept", ["unemitted_lineage", "unexported_history"]),
            f"{etl_runs[-2]}: {case.explain(etl_runs[-2])}")
    jobs = case.jobs()
    require(all(jobs[kind]["due"] for kind in EXPORT_JOBS), f"export jobs before: {jobs}")
    ops_run = case.run("ops.audit")
    # The worker that ran ops.audit, then idle workers, take the export steps
    # until one finds nothing to export: the hr.payroll runs never count as
    # pending, so the probes go quiet.
    exits = [case.exited]
    while exported(exits[-1]):
        require(len(exits) < 6, f"the exports never went quiet: {exits}")
        exits.append(case.worker())
    done = {kind for exited in exits for kind in exported(exited)}
    require(done == set(EXPORT_JOBS), f"export steps: {exits}")
    require(case.explain(etl_runs[-2]) == ("due", ["keep_last"]),
            f"exported {etl_runs[-2]}: {case.explain(etl_runs[-2])}")
    etl_marker, ops_marker = marker("p4", "etl.orders"), marker("p4", "ops.audit")

    # History: every run but hr.payroll's.
    archived = set()
    for name, data in tree(case.root / "history").items():
        require(b"hr.payroll" not in data and marker("p2", "hr.payroll").encode() not in data,
                f"hr.payroll in the history archive: {name}")
        if name.startswith("runs-"):
            archived |= {run["run"] for run in json.loads(data)["runs"]}
    require(archived == {*etl_runs, ops_run}, f"archived runs: {sorted(archived)}")

    # Lineage: no hr.payroll event; etl.orders with its message and source,
    # ops.audit with its class alone and no source.
    events = lineage_events(case.root / "lineage")
    text = json.dumps(events)
    require(events and "hr.payroll" not in text and ops_marker not in text
            and etl_marker in text, "lineage events of the overridden flows")
    dags = {e["job"]["name"] for e in events if e["job"]["facets"].get("jobType", {})
            .get("jobType") == "DAG"}
    require(dags == {"etl.orders", "ops.audit"}, f"lineage jobs: {sorted(dags)}")
    [failed] = [e for e in events if e["job"]["name"] == "ops.audit.store"
                and e.get("eventType") == "FAIL"]
    require(failed["run"]["facets"]["errorMessage"]["message"] == "ValueError",
            f"ops.audit failure: {failed['run']['facets']['errorMessage']}")
    declared = {}
    for e in events:
        if "eventType" not in e and e["job"]["name"].count(".") == 2:
            declared.setdefault(e["job"]["name"], []).append(e["job"]["facets"])
    for task in ("extract", "load"):
        sources = [f["sourceCode"] for f in declared[f"etl.orders.{task}"] if "sourceCode" in f]
        require(sources and all(s["language"] == "python" and f"def {task}(" in s["sourceCode"]
                                and s["sourceCode"].startswith("@task")
                                and s["_schemaURL"].endswith("SourceCodeJobFacet")
                                for s in sources), f"etl.orders.{task} source: {sources}")
    for task in ("gather", "store"):
        require(declared[f"ops.audit.{task}"]
                and not any("sourceCode" in f for f in declared[f"ops.audit.{task}"]),
                f"ops.audit.{task} carries its source")

    # Catalog: the same reductions in the published head.
    export = Export(case.root / "site")
    runs = {run["id"] for run in export.collection("runs")}
    require(runs == {*etl_runs, ops_run}, f"catalog runs: {sorted(runs)}")
    tasks = {task["id"]: task for task in export.collection("tasks")}
    for task in ("extract", "load"):
        source = tasks[task]["code"].get("source") or ""
        require(source.startswith("@task") and f"def {task}(" in source,
                f"catalog {task} source: {tasks[task]['code']}")
    for task in ("gather", "store"):
        require("source" not in tasks[task]["code"], f"catalog {task}: {tasks[task]['code']}")
    published = b"\n".join(tree(case.root / "site").values()).decode(errors="replace")
    require(etl_marker in published and ops_marker not in published
            and "hr.payroll" not in published, "the catalog of the overridden flows")


def unsupported(case):
    # 5. Keys the beta does not support are refused, not stored and ignored.
    applied = json.loads(case.command("project status", "project", "status", "--json",
                                      cwd=case.project))["generation"]
    for name, extra in UNSUPPORTED.items():
        case.write("p5", extra)
        refused = case.root / "refused-plan.json"
        for verb, *args in (("show",), ("plan", "--out", refused)):
            case.command(f"{name} {verb}", "project", verb, *args, cwd=case.project, code=2,
                         error="GENERATION_UNSUPPORTED")
        require(not refused.exists(), f"{name}: a refused project was planned")
    case.write("p4", EXPORTS.format(root=case.root))
    status = json.loads(case.command("project status", "project", "status", "--json",
                                     cwd=case.project))
    require(status["generation"] == applied, f"a refused project was applied: {status}")


def run(journey, postgres):
    case = Case(journey, postgres)
    case.command("deploy init", "deploy", "init", "--profile", case.profile)
    defaults(case)
    class_only(case)
    overrides(case)
    exports(case)
    unsupported(case)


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
        with tempfile.TemporaryDirectory(prefix="rf-generation-") as temp:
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
    except (AssertionError, KeyError, OSError, ValueError, StopIteration,
            subprocess.SubprocessError) as error:
        print(f"FAIL installed generation settings ({backend}): {error!r}", file=sys.stderr)
        return 1
    print(f"PASS installed generation settings ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
