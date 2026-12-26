"""Prune, protect, adopt and drift of a project, from an exact installed wheel.

    python3 -B tests/installed/project_prune.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey writes a project ``sales``
with three Python flows (``etl.orders``, ``guarded`` with ``max-active-runs:
1, on-limit: skip``, and ``report`` with ``protect: true``) and targets a
SQLite deployment or (``--postgres``) a disposable socket-only PostgreSQL
16.4 deployment, through the installed ``flow``:

1. a routing policy published by hand before any project is shown as
   ``adopt`` (from ``direct``) by the first plan, and the apply replaces it
   with the project's;
2. with ``etl.orders`` stopped unfinished and ``guarded`` at its limit,
   deleting both flow files gives a plan with ``FLOW_MISSING`` warnings and
   no action; ``--prune`` gives a ``retire`` action for each with its
   unfinished runs, open holds and once admissions;
3. after the apply both flows are ``retired`` with their revisions: a new
   ``deploy submit --flow`` of either is refused with ``FLOW_RETIRED``
   (``guarded`` too, not ``RUN_LIMIT_REACHED``) and writes nothing, the
   admitted run replays, and a worker finishes both unfinished runs on their
   original revisions;
4. deleting the protected ``report`` fails the plan with ``FLOW_PROTECTED``,
   with ``--prune`` and with ``flows.on-missing: retire``;
5. a hand ``flow policy publish`` is refused with
   ``RESOURCE_MANAGED_BY_PROJECT``; with ``--override-project`` it publishes,
   the next plan shows the policy ``drifted`` with the revision it restores,
   and the apply restores it;
6. declaring ``etl.orders`` and ``guarded`` again (``guarded`` with
   ``max-active-runs: 2``) plans ``reactivate`` with the limit's ``before``
   and ``after``, and the flow accepts a new run;
7. a second project ``billing`` is refused with ``RESOURCE_OWNED_ELSEWHERE``
   and with ``--take-ownership`` adopts what it declares.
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
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

SCHEMA = "rf_prune"

PROJECT = """\
version: 1
name: {name}
default-target: dev
targets:
  dev:
    backend: {backend}
{flows}"""
ORDERS = """\
from flow_sdk.local import task


@task
def extract():
    return [1, 2, 3]


@task(inputs={"rows": "extract"})
def load(rows):
    return len(rows)
"""
SINGLE = """\
from flow_sdk.local import task


@task
def {task}():
    return 1
"""
HAND_POLICY = {"version": 1, "groups": {"hand": {"tasks": ["build"]}}}


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "prune"
        self.project = self.root / "sales"
        self.billing = self.root / "billing"
        self.empty = self.root / "empty"
        for directory in (self.project / "flows" / "etl", self.billing / "flows", self.empty):
            directory.mkdir(parents=True)
        self.profile = self.root / "profile.json"
        if postgres:
            journey.sql("postgres", "CREATE DATABASE prune")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/prune"
            fields = {"backend": "postgres", "url": url, "schema": SCHEMA}
            self.backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
        else:
            database = self.root / "deployment.db"
            fields = {"backend": "sqlite", "path": str(database)}
            self.backend = f"{{sqlite: {json.dumps(str(database))}}}"
        self.profile.write_text(json.dumps({"version": 1, "namespace": "sales", **fields}))
        self.profile.chmod(0o600)

    def write_project(self, directory=None, name="sales", guarded=1, on_missing=None):
        """The project file, with settings for the flows whose files exist."""
        directory = directory or self.project
        present = {path.stem for path in (directory / "flows").glob("*.py")}
        entries = ""
        if "guarded" in present:
            entries += f"    guarded: {{max-active-runs: {guarded}, on-limit: skip}}\n"
        if "report" in present:
            entries += "    report: {protect: true}\n"
        flows = "flows:\n" if entries or on_missing else ""
        if on_missing is not None:
            flows += f"  on-missing: {on_missing}\n"
        if entries:
            flows += "  settings:\n" + entries
        (directory / "rflow_project.yml").write_text(
            PROJECT.format(name=name, backend=self.backend, flows=flows))

    def write_flows(self, orders=True, guarded=True, report=True):
        flows = self.project / "flows"
        for path, text, keep in ((flows / "etl" / "orders.py", ORDERS, orders),
                                 (flows / "guarded.py", SINGLE.format(task="check"), guarded),
                                 (flows / "report.py", SINGLE.format(task="build"), report)):
            if keep:
                path.write_text(text)
            elif path.exists():
                path.unlink()

    def flow(self, label, *args, code=0, error=None, cwd=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=cwd or self.project,
                                    code=code, error=error, timeout=600)

    def plan(self, name, *extra, code=0, error=None, cwd=None):
        out = self.root / f"{name}.json"
        stdout = self.flow(f"plan {name}", "project", "plan", "--out", out, *extra,
                           code=code, error=error, cwd=cwd)
        if code not in (0, 2) or error is not None:
            return None, None, None
        return out, json.loads(out.read_bytes()), stdout

    def apply(self, path, cwd=None):
        return json.loads(self.flow(f"apply {path.name}", "project", "apply", path, "--json",
                                    cwd=cwd))

    def deploy(self, label, *args, code=0, error=None):
        stdout = self.journey.command(
            label, [self.journey.flow, *args, "--profile", self.profile],
            cwd=self.empty, code=code, error=error, timeout=600)
        return json.loads(stdout) if code == 0 and stdout.strip() else None

    def worker(self, *extra):
        stdout = self.journey.command(
            "worker", [self.journey.flow, "worker", "--profile", self.profile, "--idle-exit", "1",
                       *extra],
            cwd=self.empty, timeout=600)
        events = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
        exited = [event for event in events if event.get("event") == "exited"]
        require(len(exited) == 1, f"worker events: {events}")
        return exited[0]

    def dump(self):
        """Every row of the tables a submission or an apply writes."""
        tables = ("run", "invocation", "flow", "resource", "project_revision", "route_policy")
        if self.postgres:
            query = " UNION ALL ".join(
                f"SELECT '{table}', md5(string_agg(t::text, ',' ORDER BY t::text)) "
                f"FROM {SCHEMA}.{table} t" for table in tables)
            return self.journey.command(
                "dump",
                [*self.journey.docker, "exec", self.journey.name, "psql", "-h", "/run/rustflow",
                 "-U", "postgres", "-d", "prune", "-XAt", "-v", "ON_ERROR_STOP=1", "-c", query])
        connection = sqlite3.connect(self.root / "deployment.db")
        try:
            return [sorted(connection.execute(f'SELECT * FROM "{table}"').fetchall(), key=repr)
                    for table in tables]
        finally:
            connection.close()

    def status(self, cwd=None):
        return json.loads(self.flow("status", "project", "status", "--json", cwd=cwd))


def actions(plan):
    return {(action["kind"], action["name"]): action for action in plan["actions"]}


def changed(plan):
    return sorted((action["kind"], action["name"], action["action"])
                  for action in plan["actions"] if action["action"] != "none")


def value(action, path):
    return next(item for item in action["values"] if item["path"] == path)


def run(journey, postgres):
    case = Case(journey, postgres)
    case.deploy("deploy init", "deploy", "init")
    case.write_flows()
    case.write_project()

    # 1. A policy published before any project is adopted.
    hand = case.root / "hand.json"
    hand.write_text(json.dumps(HAND_POLICY))
    published = case.deploy("hand policy", "policy", "publish", hand)
    first, plan, _ = case.plan("first")
    policy = actions(plan)[("route_policy", "default")]
    require(policy["action"] == "adopt" and policy["managed_by"] == "direct",
            f"first plan's policy: {policy['action']} {policy.get('managed_by')}")
    require(value(policy, "revision")["before"] == published["revision"],
            f"adopted revision: {value(policy, 'revision')}")
    require(case.apply(first)["policy_generation"] == 2, "the adopted policy was not replaced")

    # 2. Two unfinished runs, then both flow files deleted.
    old = case.deploy("submit orders-1", "deploy", "submit", "--flow", "etl.orders",
                      "--run-id", "orders-1")
    event = case.worker("--exclude-task", "load")
    require(event["succeeded"] >= 1, f"the first worker: {event}")
    guarded = case.deploy("submit guarded-1", "deploy", "submit", "--flow", "guarded",
                          "--run-id", "guarded-1")
    case.write_flows(orders=False, guarded=False)
    case.write_project()
    _, warned, _ = case.plan("warned", "--detailed-exitcode")
    require(sorted(warned["warnings"], key=lambda w: w["flow"]) == [
        {"code": "FLOW_MISSING", "flow": "etl.orders", "unfinished_runs": 1},
        {"code": "FLOW_MISSING", "flow": "guarded", "unfinished_runs": 1}],
        f"warnings: {warned['warnings']}")
    require(changed(warned) == [], f"a missing flow has an action: {changed(warned)}")
    pruned_path, pruned, human = case.plan("pruned", "--prune", "--detailed-exitcode", code=2)
    require(changed(pruned) == [("flow", "etl.orders", "retire"), ("flow", "guarded", "retire")],
            f"pruned: {changed(pruned)}")
    for name in ("etl.orders", "guarded"):
        retire = actions(pruned)[("flow", name)]
        require((retire["unfinished_runs"], retire["open_holds"], retire["once_admissions"])
                == (1, 0, 0) and retire["before"] == retire["after"], f"retire {name}: {retire}")
    require("retire flow etl.orders (1 unfinished runs, 0 open holds, 0 once admissions)"
            in human, f"plan rendering: {human}")
    require(pruned["warnings"] == [], f"pruned warnings: {pruned['warnings']}")

    # 3. Retired: new runs refused, admitted runs finish on their revision.
    applied = case.apply(pruned_path)
    require(applied["changes"] == 2, f"pruned apply: {applied}")
    flows = {flow["name"]: flow for flow in case.status()["flows"]}
    require(flows["etl.orders"]["state"] == "retired" and flows["guarded"]["state"] == "retired"
            and flows["etl.orders"]["revision"] == old["revision"]
            and flows["report"]["state"] == "active", f"flows: {flows}")
    before = case.dump()
    case.deploy("submit orders-2", "deploy", "submit", "--flow", "etl.orders", "--run-id",
                "orders-2", code=2, error="FLOW_RETIRED")
    case.deploy("submit guarded-2", "deploy", "submit", "--flow", "guarded", "--run-id",
                "guarded-2", code=2, error="FLOW_RETIRED")
    require(case.dump() == before, "a refused submission wrote rows")
    replay = case.deploy("replay orders-1", "deploy", "submit", "--flow", "etl.orders",
                         "--run-id", "orders-1")
    require(replay["revision"] == old["revision"], f"replay: {replay['revision']}")
    case.worker()
    for run_id, revision in (("orders-1", old["revision"]), ("guarded-1", guarded["revision"])):
        report = case.deploy(f"inspect {run_id}", "deploy", "inspect", "--run-id", run_id)
        require(report["state"] == "succeeded" and report["revision"] == revision,
                f"{run_id}: {report['state']} {report['revision']}")
    _, after, _ = case.plan("after-prune", "--prune", "--detailed-exitcode")
    require(changed(after) == [] and after["warnings"] == [], "a retired flow is acted on again")

    # 4. A protected flow fails the plan.
    case.write_flows(orders=False, guarded=False, report=False)
    case.write_project()
    case.plan("protected", "--prune", code=2, error="FLOW_PROTECTED")
    case.plan("protected-exit", "--prune", "--detailed-exitcode", code=1, error="FLOW_PROTECTED")
    case.write_project(on_missing="retire")
    case.plan("protected-setting", code=2, error="FLOW_PROTECTED")
    require(not (case.root / "protected.json").exists(), "a failed plan wrote its file")
    case.write_flows(orders=False, guarded=False)
    case.write_project()

    # 5. A hand publication over the project's policy: refused, overridden,
    # drifted and restored.
    current = case.deploy("policy show", "policy", "show")["policy"]["revision"]
    case.deploy("hand over project", "policy", "publish", hand, code=2,
                error="RESOURCE_MANAGED_BY_PROJECT")
    require(case.deploy("policy show", "policy", "show")["policy"]["revision"] == current,
            "a refused publication changed the policy")
    case.deploy("override", "policy", "publish", hand, "--override-project")
    drifted_path, drifted, human = case.plan("drifted", "--detailed-exitcode", code=2)
    require(changed(drifted) == [("route_policy", "default", "drifted")],
            f"drifted: {changed(drifted)}")
    revision = value(actions(drifted)[("route_policy", "default")], "revision")
    require(revision["before"] == published["revision"] and revision["after"] == current,
            f"drifted revision: {revision}")
    require("drifted route_policy default" in human, f"plan rendering: {human}")
    case.apply(drifted_path)
    require(case.deploy("policy show", "policy", "show")["policy"]["revision"] == current,
            "the apply did not restore the policy")
    case.plan("restored", "--detailed-exitcode")

    # 6. Declared again, with another limit: reactivated.
    case.write_flows()
    case.write_project(guarded=2)
    back_path, back, _ = case.plan("back", "--detailed-exitcode", code=2)
    require(changed(back) == [("flow", "etl.orders", "reactivate"),
                              ("flow", "guarded", "reactivate")], f"back: {changed(back)}")
    limit = value(actions(back)[("flow", "guarded")], "max-active-runs")
    require((limit["before"], limit["after"]) == (1, 2), f"limit: {limit}")
    case.apply(back_path)
    case.deploy("submit orders-3", "deploy", "submit", "--flow", "etl.orders", "--run-id",
                "orders-3")

    # 7. Another project: refused, then adopting what it declares.
    (case.billing / "flows" / "report.py").write_text(SINGLE.format(task="build"))
    case.write_project(case.billing, name="billing")
    case.plan("billing", code=2, error="RESOURCE_OWNED_ELSEWHERE", cwd=case.billing)
    taken_path, taken, _ = case.plan("taken", "--take-ownership", cwd=case.billing)
    report = actions(taken)[("flow", "report")]
    require(report["action"] == "adopt" and report["managed_by"] == "project:sales",
            f"taken report: {report['action']} {report.get('managed_by')}")
    case.apply(taken_path, cwd=case.billing)
    owners = {(flow["name"], flow["managed_by"]) for flow in case.status(case.billing)["flows"]}
    require(("report", "project:billing") in owners
            and ("etl.orders", "project:sales") in owners, f"owners: {owners}")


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
        with tempfile.TemporaryDirectory(prefix="rf-prune-") as temp:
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
            subprocess.TimeoutExpired) as error:
        print(f"FAIL installed project prune ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed project prune ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
