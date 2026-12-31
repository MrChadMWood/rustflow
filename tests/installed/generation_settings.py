"""Generation settings enforced by workers (PC-09), from an exact installed wheel.

    python3 -B tests/installed/generation_settings.py WHEEL [--postgres]

A fresh venv installs only the wheel. On a SQLite deployment or
(``--postgres``) a disposable socket-only PostgreSQL 16.4 deployment, a
project with two flows (``etl.orders`` and ``hr.payroll``, each a task that
succeeds and one that fails with a marker its source never spells out) is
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
   ``hr.payroll`` only, and an override's ``lineage.emit`` is accepted with
   ``GENERATION_NOT_APPLIED``; an override that would enable resources or
   message text is refused (exit 2, ``may only reduce``) and nothing is
   applied.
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
def extract():
    return [1, 2, 3]


@task(inputs={{"rows": "extract"}})
def load(rows):
    raise ValueError("row " + "-".join(("genmark", PHASE, {name!r})) + " is not valid")
"""
FLOWS = {"etl.orders": ("etl", "orders"), "hr.payroll": ("hr", "payroll")}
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
}
# Every documented `generate` setting (docs/formats/project-file.md) with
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
    "lineage.include-maintenance": (False, "default"),
    "lineage.include-evaluations": (False, "default"),
    "catalog.export": (False, "derived"),
    "catalog.window.runs-per-flow": (200, "default"),
    "catalog.window.days": (30, "default"),
    "catalog.contracts": (True, "default"),
    "overrides": ({}, "default"),
}
MEASURES = ("started_at_ms", "finished_at_ms", "cpu_ms", "peak_rss_bytes")


def marker(phase, flow):
    return "-".join(("genmark", phase, FLOWS[flow][1]))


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
        for flow, (directory, name) in FLOWS.items():
            path = self.project / "flows" / directory / f"{name}.py"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(FLOW.format(phase=phase, name=name))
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

    def run(self, flow):
        self.runs += 1
        run_id = f"run-{self.runs}"
        self.command(f"submit {run_id}", "deploy", "submit", "--flow", flow, "--run-id", run_id,
                     "--profile", self.profile)
        stdout = self.command("worker", "worker", "--profile", self.profile, "--idle-exit", "1")
        events = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
        exited = next(e for e in events if e.get("event") == "exited")
        require(exited["succeeded"] == 1 and exited["failed"] == 1, f"{run_id}: {exited}")
        return run_id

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
    require(not [w for w in shown["warnings"] if w["code"] == "GENERATION_NOT_APPLIED"],
            f"warnings of the defaults: {shown['warnings']}")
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
            and "generate" not in flows["etl.orders"], f"overrides shown: {flows}")
    warned = [w for w in shown["warnings"] if w["code"] == "GENERATION_NOT_APPLIED"]
    require([w["setting"] for w in warned] == ["generate.overrides.hr.*.lineage.emit"]
            and warned[0]["source"].startswith("rflow_project.yml:"), f"warnings: {warned}")
    require([w for w in plan["warnings"] if w["code"] == "GENERATION_NOT_APPLIED"] == warned,
            f"plan warnings: {plan['warnings']}")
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


def run(journey, postgres):
    case = Case(journey, postgres)
    case.command("deploy init", "deploy", "init", "--profile", case.profile)
    defaults(case)
    class_only(case)
    overrides(case)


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
