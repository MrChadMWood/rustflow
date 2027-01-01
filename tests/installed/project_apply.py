"""Plan and apply a project to a shared deployment, from an exact installed wheel.

    python3 -B tests/installed/project_apply.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey writes a project with two
Python flows, a worker group with a pool route and settings, and targets a
SQLite deployment or (``--postgres``) a disposable socket-only PostgreSQL
16.4 deployment, through the installed ``rflow``:

1. a plan against the empty deployment lists ``create`` for every flow, the
   routing policy and each settings resource, every value with its origin
   and source; planning twice gives identical bytes;
2. applying it gives project generation 1; applying the same file again
   answers ``replayed: true`` and the stored row counts are unchanged;
3. re-planning without edits has no changes and exits 0 with
   ``--detailed-exitcode``; after one edit it exits 2 and exactly the edited
   value shows ``before`` and ``after``;
4. plan A, edit, plan B, apply B, apply A: ``PROJECT_PLAN_STALE``, nothing
   written;
5. ``rflow policy publish --override-project`` between plan and apply:
   ``PROJECT_PLAN_STALE`` (without the flag the publication is refused with
   ``RESOURCE_MANAGED_BY_PROJECT``), and the next plan shows the policy
   ``drifted``;
6. a plan file with one value edited by hand: ``PROJECT_PLAN_DIGEST``;
7. after a flow file is deleted the plan carries ``FLOW_MISSING`` with the
   flow's unfinished-run count and no action for it, and after the apply the
   flow still accepts a submission;
8. a run stopped unfinished (a worker that excludes its second task)
   completes on its original revision after the flow is edited and applied,
   and a new run uses the new revision;
9. ``rflow deploy submit --flow NAME`` works from an empty directory;
10. no plan file holds a password or an environment value;
11. after ``maintenance.strict`` and a worker profile are applied, a worker
    with the default roles claims no maintenance job, though one is due (a
    ``--role maintenance`` worker then claims it), and ``workers inspect``
    says why; ``rflow worker --profile-name`` starts from the applied
    profile, an unknown name is refused and a flag that would widen the
    profile is refused with ``WORKER_PROFILE_WIDENED``.
"""

import argparse
import json
import os
import shutil
import sqlite3
import sys
import tempfile
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

PROD_PASSWORD = "rflow-prod-password-never-in-a-plan"
DEV_PASSWORD = "rflow-dev-password-never-in-a-plan"
ENV_MARKER = "rflow-environment-value-never-in-a-plan"
ORIGINS = {"explicit", "default", "derived"}
SCHEMA = "rf_project"

PROJECT = """\
version: 1
name: sales
default-target: dev
targets:
  dev:
    backend: {backend}
  prod:
    backend:
      postgres:
        url: postgresql://rf_sales@db.internal:5432/rflow
        schema: sales
        password: {{env: RFLOW_PROD_PASSWORD}}
maintenance:
  max-delay: {max_delay}
retention:
  runs: {{keep-for: 90d}}
workers:
  groups:
    loaders: {{tasks: [etl.orders.load]}}
  routes:
    groups:
      loaders: {{pools: [etl]}}
"""
ORDERS = """\
from rflow.local import task

MARKS = {marks!r}


@task
def extract():
    return [1, 2, 3]


@task(inputs={{"rows": "extract"}})
def load(rows):
    with open(MARKS, "a") as file:
        file.write("{version}\\n")
    return len(rows)
"""
REPORT = """\
from rflow.local import task


@task
def build():
    return 1
"""
POLICY = {"version": 1, "groups": {"hand": {"tasks": ["build"]}},
          "group_routes": {"hand": {"pools": ["manual"]}}}


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "apply"
        self.project = self.root / "project"
        self.empty = self.root / "empty"
        (self.project / "flows" / "etl").mkdir(parents=True)
        self.empty.mkdir()
        self.marks = self.root / "marks.txt"
        self.profile = self.root / "profile.json"
        self.env = {**journey.env, "RFLOW_PROD_PASSWORD": PROD_PASSWORD,
                    "RFLOW_DEV_PASSWORD": DEV_PASSWORD, "RFLOW_UNRELATED": ENV_MARKER}
        self.plans = []
        if postgres:
            journey.sql("postgres", "CREATE DATABASE project")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/project"
            fields = {"backend": "postgres", "url": url, "schema": SCHEMA}
            self.backend = (f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}, "
                            "password: {env: RFLOW_DEV_PASSWORD}}}")
        else:
            database = self.root / "deployment.db"
            fields = {"backend": "sqlite", "path": str(database)}
            self.backend = f"{{sqlite: {json.dumps(str(database))}}}"
        self.profile.write_text(json.dumps({"version": 1, "namespace": "sales", **fields}))
        self.profile.chmod(0o600)
        self.write_project("24h")
        self.write_orders("v1")
        (self.project / "flows" / "report.py").write_text(REPORT)

    def write_project(self, max_delay, profiles=False):
        text = PROJECT.format(backend=self.backend, max_delay=max_delay)
        if profiles:
            text = text.replace(f"  max-delay: {max_delay}\n",
                                f"  max-delay: {max_delay}\n  strict: true\n")
            text += "  profiles:\n    loader: {roles: [tasks], pools: [etl], slots: 2}\n"
        (self.project / "rflow_project.yml").write_text(text)

    def write_orders(self, version):
        (self.project / "flows" / "etl" / "orders.py").write_text(
            ORDERS.format(marks=str(self.marks), version=version))

    def flow(self, label, *args, code=0, error=None, cwd=None):
        return self.journey.command(label, [self.journey.flow, *args], cwd=cwd or self.project,
                                    env=self.env, code=code, error=error)

    def plan(self, name, *extra, code=0):
        out = self.root / f"{name}.json"
        self.flow(f"plan {name}", "project", "plan", "--out", out, "--json", *extra, code=code)
        data = out.read_bytes()
        # Case 10, for every plan file.
        for secret in (PROD_PASSWORD, DEV_PASSWORD, ENV_MARKER):
            require(secret.encode() not in data, f"plan {name} holds a secret or env value")
        require(b"RFLOW_PROD_PASSWORD" not in data and b"password" not in data.lower(),
                f"plan {name} names a password")
        self.plans.append(out)
        return out, json.loads(data)

    def apply(self, path, code=0, error=None):
        stdout = self.flow(f"apply {path.name}", "project", "apply", path, "--json",
                           code=code, error=error)
        return json.loads(stdout) if code == 0 else None

    def deploy(self, label, *args, code=0, error=None, cwd=None):
        stdout = self.journey.command(
            label, [self.journey.flow, *args, "--profile", self.profile],
            cwd=cwd or self.empty, env=self.env, code=code, error=error)
        return json.loads(stdout) if code == 0 and stdout.strip() else None

    def worker(self, *extra, code=0, error=None):
        stdout = self.journey.command(
            "worker", [self.journey.flow, "worker", "--profile", self.profile, "--idle-exit", "1",
                       *extra],
            cwd=self.empty, env=self.env, code=code, error=error)
        if code:
            return None
        events = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
        exited = [event for event in events if event.get("event") == "exited"]
        require(len(exited) == 1, f"worker events: {events}")
        return exited[0]

    def counts(self):
        """Stored rows of every table project apply writes."""
        tables = ("project_revision", "flow", "resource", "route_policy", "plan")
        if self.postgres:
            query = "SELECT " + ", ".join(
                f"(SELECT count(*) FROM {SCHEMA}.{table})" for table in tables)
            stdout = self.journey.command(
                "row counts",
                [*self.journey.docker, "exec", self.journey.name, "psql", "-h", "/run/rustflow",
                 "-U", "postgres", "-d", "project", "-XAt", "-F", ",", "-v", "ON_ERROR_STOP=1",
                 "-c", query])
            return tuple(int(value) for value in stdout.strip().split(","))
        connection = sqlite3.connect(self.root / "deployment.db")
        try:
            return tuple(connection.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0]
                         for table in tables)
        finally:
            connection.close()

    def status(self):
        return json.loads(self.flow("status", "project", "status", "--json"))


def changed(plan):
    return [(action["kind"], action["name"], value["path"], value["before"], value["after"])
            for action in plan["actions"] for value in action["values"] if "before" in value]


def run(journey, postgres):
    case = Case(journey, postgres)
    case.deploy("deploy init", "deploy", "init")

    # 1. Every resource is created, every value has an origin and a source.
    first, plan = case.plan("first")
    again, _ = case.plan("again")
    require(first.read_bytes() == again.read_bytes(), "planning twice differs")
    require(plan["schema"] == "rflow.project-plan/1" and plan["project"] == "sales"
            and plan["target"]["name"] == "dev" and plan["target"]["namespace"] == "sales",
            f"plan header: {plan['target']}")
    require(plan["base"]["project_generation"] == 0 and plan["base"]["policy_generation"] == 0,
            f"base: {plan['base']}")
    kinds = {(action["kind"], action["name"]): action for action in plan["actions"]}
    expected = {("flow", "etl.orders"), ("flow", "report"), ("route_policy", "default"),
                ("generation", "default"), ("maintenance", "default"),
                ("retention_policy", "runs"), ("retention_policy", "workers")}
    require(expected <= set(kinds), f"actions: {sorted(kinds)}")
    require(all(action["action"] == "create" for action in plan["actions"]),
            "a first plan only creates")
    require(plan["changes"] == len(plan["actions"]), "changes counts the actions")
    for action in plan["actions"]:
        require(action["values"], f"{action['kind']} {action['name']}: no values")
        for value in action["values"]:
            require(value["origin"] in ORIGINS and value["source"] and "value" in value,
                    f"{action['kind']} {action['name']}: {value}")
    orders = {value["path"]: value for value in kinds[("flow", "etl.orders")]["values"]}
    require(orders["tasks.load.loss_policy"]["origin"] == "default"
            and orders["revision"]["origin"] == "derived"
            and orders["revision"]["value"] in plan["documents"],
            f"flow values: {sorted(orders)}")
    keep = {value["path"]: value for value in kinds[("retention_policy", "runs")]["values"]}
    require(keep["keep-for"]["value"] == "90d" and keep["keep-for"]["origin"] == "explicit"
            and keep["keep-for"]["source"].startswith("rflow_project.yml:"),
            f"retention values: {keep}")

    # 2. Generation 1, then a replay that writes nothing.
    applied = case.apply(first)
    require(applied["generation"] == 1 and not applied["replayed"]
            and applied["policy_generation"] == 1, f"first apply: {applied}")
    counts = case.counts()
    require(counts[:2] == (1, 2), f"rows after the apply: {counts}")
    replay = case.apply(first)
    require(replay["generation"] == 1 and replay["replayed"], f"re-apply: {replay}")
    require(case.counts() == counts, "a replay wrote rows")

    # 3. No edits: no changes, exit 0. One edit: exit 2, only that value.
    _, unchanged = case.plan("unchanged", "--detailed-exitcode")
    require(unchanged["changes"] == 0
            and all(action["action"] == "none" for action in unchanged["actions"]),
            "a re-plan without edits has changes")
    case.write_project("12h")
    plan_a, edited = case.plan("edited", "--detailed-exitcode", code=2)
    require(changed(edited) == [("maintenance", "default", "max-delay", "24h", "12h")],
            f"edited values: {changed(edited)}")

    # 4. Plan A, edit, plan B, apply B, apply A.
    case.write_project("6h")
    plan_b, _ = case.plan("b")
    require(case.apply(plan_b)["generation"] == 2, "apply B")
    counts = case.counts()
    case.apply(plan_a, code=2, error="PROJECT_PLAN_STALE")
    require(case.counts() == counts, "a stale apply wrote rows")

    # 5. A direct policy publication between plan and apply.
    plan_c, _ = case.plan("c")
    policy = case.root / "policy.json"
    policy.write_text(json.dumps(POLICY))
    case.deploy("policy publish", "policy", "publish", policy, code=2,
                error="RESOURCE_MANAGED_BY_PROJECT")
    case.deploy("policy publish --override-project", "policy", "publish", policy,
                "--override-project")
    case.apply(plan_c, code=2, error="PROJECT_PLAN_STALE")
    plan_d, restored = case.plan("d")
    require([(kind, name) for kind, name, *_ in changed(restored)]
            == [("route_policy", "default")], f"after publish: {changed(restored)}")
    require([action["action"] for action in restored["actions"]
             if action["kind"] == "route_policy"] == ["drifted"], "the policy is not drifted")
    require(case.apply(plan_d)["policy_generation"] == 3, "the project's policy again")

    # 6. One value edited by hand.
    case.write_project("3h")
    plan_e, _ = case.plan("e")
    text = plan_e.read_text()
    require(text.count('"3h"') == 1, "the edited value appears once")
    forged = case.root / "forged.json"
    forged.write_text(text.replace('"3h"', '"4h"'))
    counts = case.counts()
    case.apply(forged, code=2, error="PROJECT_PLAN_DIGEST")
    require(case.counts() == counts, "an edited plan wrote rows")
    case.apply(plan_e)

    # 7. A deleted flow file: a warning with its unfinished runs, no action.
    case.deploy("submit report", "deploy", "submit", "--flow", "report", "--run-id", "rep-1")
    (case.project / "flows" / "report.py").unlink()
    plan_f, missing = case.plan("missing")
    # The project sets retention.runs without a history destination, so
    # every plan also carries HISTORY_NOT_ARCHIVED (PC-07), and on the
    # SQLite target, whose maintenance is not automatic, RETENTION_ON_DEMAND.
    require([warning for warning in missing["warnings"]
             if warning["code"] not in ("HISTORY_NOT_ARCHIVED", "RETENTION_ON_DEMAND")]
            == [{"code": "FLOW_MISSING", "flow": "report", "unfinished_runs": 1}],
            f"warnings: {missing['warnings']}")
    on_demand = [warning for warning in missing["warnings"]
                 if warning["code"] == "RETENTION_ON_DEMAND"]
    require([(w["target"], w["setting"]) for w in on_demand]
            == ([] if case.postgres else [("dev", "targets.dev.auto-maintenance")])
            and all("rflow maintenance run --target dev" in w["message"] for w in on_demand),
            f"on-demand retention warnings: {on_demand}")
    require(all(action["name"] != "report" for action in missing["actions"]),
            "a missing flow has an action")
    case.apply(plan_f)
    case.deploy("submit report again", "deploy", "submit", "--flow", "report",
                "--run-id", "rep-2")

    # 8. An unfinished run keeps its revision; a new run uses the newest.
    old = case.deploy("submit old", "deploy", "submit", "--flow", "etl.orders",
                      "--run-id", "orders-old")
    event = case.worker("--exclude-task", "load")
    require(event["succeeded"] >= 1, f"the first worker: {event}")
    stopped = case.deploy("inspect old", "deploy", "inspect", "--run-id", "orders-old")
    require(stopped["state"] == "active" and stopped["tasks"]["load"]["state"] == "ready"
            and stopped["tasks"]["extract"]["state"] == "succeeded",
            f"the stopped run: {stopped['tasks']}")
    case.write_orders("v2")
    plan_g, edited = case.plan("g")
    require({(kind, name) for kind, name, *_ in changed(edited)} == {("flow", "etl.orders")},
            f"edited flow: {changed(edited)}")
    case.apply(plan_g)
    flows = {flow["name"]: flow for flow in case.status()["flows"]}
    require(flows["etl.orders"]["revision"] != old["revision"], "the flow kept its revision")

    # 9. From an empty directory.
    require(not any(case.empty.iterdir()), "the empty directory is not empty")
    new = case.deploy("submit new", "deploy", "submit", "--flow", "etl.orders",
                      "--run-id", "orders-new", cwd=case.empty)
    require(new["revision"] == flows["etl.orders"]["revision"], f"new run: {new['revision']}")
    case.worker("--pool", "etl")
    for run_id, revision in (("orders-old", old["revision"]), ("orders-new", new["revision"])):
        report = case.deploy(f"inspect {run_id}", "deploy", "inspect", "--run-id", run_id)
        require(report["state"] == "succeeded" and report["revision"] == revision,
                f"{run_id}: {report['state']} {report['revision']}")
    require(sorted(case.marks.read_text().split()) == ["v1", "v2"],
            f"bodies that ran: {case.marks.read_text()!r}")
    require(len(case.plans) >= 10, "every plan file was checked")

    # 11. Applied settings and a named worker profile.
    case.write_project("3h", profiles=True)
    plan_h, joined = case.plan("profiles")
    require({(kind, name) for kind, name, *_ in changed(joined)} == {("maintenance", "default")}
            and any(action["kind"] == "worker_profile" and action["name"] == "loader"
                    and action["action"] == "create" for action in joined["actions"]),
            f"profile plan: {changed(joined)}")
    case.apply(plan_h)

    def epochs():
        status = case.deploy("maintenance status", "maintenance", "status", "--json")
        return {job["kind"]: job["epoch"] for job in status["jobs"]}

    # An on-demand retention.runs step with the test-only 1 ms interval
    # leaves that job due for the next workers, whatever ran before.
    case.deploy("maintenance run", "maintenance", "run", "--job", "retention.runs",
                "--retention-interval-ms", "1", "--json")
    before = epochs()
    event = case.worker()
    require(event["maintenance"] == [], f"a default worker under strict: {event}")
    require(epochs() == before, f"a default worker under strict claimed a job: {before}")
    inspected = case.deploy("inspect default", "workers", "inspect", event["incarnation"])
    require({kind["reason"]["code"] for kind in inspected["maintenance_kinds"]}
            == {"strict_requires_declared_role"}, f"strict: {inspected['maintenance_kinds']}")
    case.worker("--role", "maintenance")
    require(epochs()["retention.runs"] > before["retention.runs"],
            f"the due job was not claimable: {before} {epochs()}")
    case.worker("--profile-name", "nobody", code=2, error="WORKER_PROFILE")
    case.worker("--profile-name", "loader", "--role", "maintenance", code=2,
                error="WORKER_PROFILE_WIDENED")
    case.worker("--profile-name", "loader", "--pool", "other", code=2,
                error="WORKER_PROFILE_WIDENED")
    case.deploy("submit named", "deploy", "submit", "--flow", "etl.orders", "--run-id",
                "orders-named")
    event = case.worker("--profile-name", "loader")
    inspected = case.deploy("inspect named", "workers", "inspect", event["incarnation"])
    require(inspected["profile"]["roles"] == ["tasks"]
            and inspected["capability"]["pools"] == ["etl"]
            and inspected["capability"]["slots"] == 2,
            f"named worker: {inspected['profile']} {inspected['capability']}")
    report = case.deploy("inspect orders-named", "deploy", "inspect", "--run-id", "orders-named")
    require(report["state"] == "succeeded", f"the named worker's run: {report['state']}")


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
        with tempfile.TemporaryDirectory(prefix="rf-apply-") as temp:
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
    except (AssertionError, KeyError, OSError, ValueError) as error:
        print(f"FAIL installed project apply ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed project apply ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
