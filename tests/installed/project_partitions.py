"""Partition domains as project resources (PT-05) and partitioned assets
(PT-06 lowering), from an exact installed wheel.

    python3 -B tests/installed/project_partitions.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey writes a project with the
flow ``orders`` and the ``partitions:`` domains ``customers`` (dynamic) and
``regions`` (static ``us``, ``eu``), whose target ``shared`` is a SQLite
deployment or (``--postgres``) a disposable socket-only PostgreSQL 16.4
deployment. Through the installed ``rflow``:

1. (PT05-1) ``rflow project plan`` creates both domains and ``rflow project
   apply`` applies them: ``rflow partitions list`` reports both ``active`` at
   revision 1, owned by the project, ``show regions`` lists its keys in
   order, an unknown domain is ``PARTITION_DOMAIN_UNKNOWN``, and planning
   again changes nothing;
2. (PT05-2, S10) ``rflow partitions add customers`` adds keys as one new
   revision and repeating it writes nothing (the deployment dump is
   unchanged); ``retire --reason`` retires a key, recording the reason an
   earlier revision's listing shows, and ``add`` reintroduces it with a new
   member row beside the retired one; ``list --domain customers --revision
   N`` reads each revision as it was, ``--after KEY`` pages; membership
   never makes a plan change; a static domain's keys are
   ``PARTITION_MEMBERSHIP_FIXED``, a never-added key ``PARTITION_KEY_UNKNOWN``
   and ``retire`` without ``--reason`` a usage error;
3. (PT05-3) a changed static key list makes ``rflow run --target shared
   orders`` refuse with ``PROJECT_NOT_APPLIED`` naming ``update
   partition_domain regions``; the plan lists the keys it adds and retires,
   the apply makes revision 2, and revision 1 still lists its keys;
4. (PT05-4) removing ``customers`` warns ``PARTITION_DOMAIN_MISSING``; with
   ``partitions.on-missing: retire`` the plan retires it and the apply makes
   it ``retired`` with its members kept, ``add`` is then
   ``PARTITION_DOMAIN_RETIRED``, and declaring it again plans
   ``reactivate``;
5. (PT05-5) ``kind: time`` in the file is ``PARTITION_DOMAIN_INVALID``, a
   changed kind ``PARTITION_DOMAIN_CONFLICT``, and a second project that
   declares ``regions`` is refused with ``RESOURCE_OWNED_ELSEWHERE`` until
   ``--take-ownership`` plans ``adopt``;
6. (PT06) in a second project and deployment, a flow whose recorded asset
   declares ``partitions=daily()``: ``rflow project plan`` creates the
   ``daily`` domain and the ``asset_partition`` binding, the apply registers
   them, ``rflow run --target shared sales --partition KEY --dry-run`` shows
   the task's slices and writes nothing, an unknown key is
   ``PARTITION_KEY_INVALID``, ``rflow deploy submit --flow sales
   --partition KEY`` submits a run whose context names the partition, and
   ``rflow explain`` shows the run's ``partitions``;
7. (PT07) ``rflow partitions status sales:daily`` shows the submitted
   partition ``in_progress`` (standing ``missing``, the run as its
   producer) and the next one ``missing``, ``--only missing`` keeps that
   one, an unpartitioned asset is ``ASSET_NOT_PARTITIONED``, and ``rflow
   deploy submit --asset`` naming an asset no task records is
   ``SELECT_UNKNOWN_ASSET`` with nothing written.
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

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
GATE_LANES = {
    "family": "partition domains as project resources",
    "interpreters": "3.14",
    "summary": (
        "the `partitions:` domains' plan and apply actions, their revisions and dynamic "
        "membership are native engine behaviour in the plan, apply and membership transactions "
        "on SQLite and PostgreSQL, driven through the installed `rflow partitions` commands; "
        "a flow's partitioned asset is registered by apply and selected by `--partition`, "
        "and `rflow partitions status` reads its partitions' status."
    ),
    "lanes": {
        "project_partitions": (),
        "postgres-project_partitions": ("--postgres",),
    },
}

SCHEMA = "rf_partitions"
DATABASE = "partitions"
PROJECT = """\
version: 1
name: {name}
default-target: shared
targets:
  shared:
    backend: {backend}
{extra}"""
FLOW = """\
from rflow.local import task


@task
def step():
    return 1
"""
CUSTOMERS = "  customers: {kind: dynamic}\n"
PARTITIONED = """\
from rflow.local import asset, daily, task

days = asset("sales:daily", partitions=daily(), start="2024-01-01")


@task(assets=["sales:daily"], record_assets=True)
def total():
    return {"sales:daily": 1}
"""


def regions(*keys):
    return f"  regions: {{kind: static, keys: [{', '.join(keys)}]}}\n"


class Case:
    def __init__(self, journey, postgres, place="partitions", database=DATABASE,
                 flows=(("orders", FLOW),)):
        self.journey, self.postgres, self.database_name = journey, postgres, database
        self.root = journey.root / place
        self.project = self.root / "project"
        (self.project / "flows").mkdir(parents=True)
        for name, text in flows:
            (self.project / "flows" / f"{name}.py").write_text(text)
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {database}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{database}"
            self.backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
        else:
            self.database = self.root / "deployment.db"
            self.backend = f"{{sqlite: {json.dumps(str(self.database))}}}"

    def write(self, domains, project=None, name="sales"):
        body = f"partitions:\n{domains}" if domains else ""
        (project or self.project).joinpath("rflow_project.yml").write_text(
            PROJECT.format(name=name, backend=self.backend, extra=body))

    def command(self, label, *args, code=0, error=None, cwd=None):
        return self.journey.command(label, [self.journey.flow, *args],
                                    cwd=cwd or self.project, code=code, error=error)

    def plan(self, label, *flags, code=0, error=None, cwd=None):
        out = self.root / "plan.json"
        out.unlink(missing_ok=True)
        self.command(label, "project", "plan", "--out", out, "--json", *flags, code=code,
                     error=error, cwd=cwd)
        return json.loads(out.read_text()) if code == 0 else None

    def apply(self, label, *flags, cwd=None):
        plan = self.plan(f"{label}: plan", *flags, cwd=cwd)
        self.command(f"{label}: apply", "project", "apply", self.root / "plan.json", "--json",
                     cwd=cwd)
        return plan

    def partitions(self, *args, code=0, error=None):
        stdout = self.command(f"partitions {' '.join(args)}", "partitions", *args, "--target",
                              "shared", code=code, error=error)
        return json.loads(stdout) if code == 0 else None

    def keys(self, *args):
        return [entry["key"] for entry in self.partitions("list", *args)["keys"]]

    def refused(self, label, *args, error):
        before = self.dump()
        result = subprocess.run(
            [self.journey.flow, "run", "--target", "shared", *args], cwd=self.project,
            env=self.journey.env, capture_output=True, check=False)
        stderr = result.stderr.decode("utf-8", errors="replace")
        require(result.returncode == 2 and error in stderr,
                f"{label}: expected exit 2 with {error}, got {result.returncode}: {stderr}")
        require(self.dump() == before, f"{label}: a refused run wrote rows")
        return stderr

    def members(self, key):
        """(added_revision, retired_revision) of each ``customers`` row of `key`."""
        statement = ("SELECT added_revision, retired_revision FROM {}partition_member "
                     f"WHERE domain = 'customers' AND key = '{key}' ORDER BY added_revision")
        if self.postgres:
            out = self.journey.sql(self.database_name, statement.format(f"{SCHEMA}."))
            return [tuple(int(v) if v else None for v in line.split("|"))
                    for line in out.splitlines() if line]
        connection = sqlite3.connect(self.database)
        try:
            return connection.execute(statement.format("")).fetchall()
        finally:
            connection.close()

    def dump(self):
        if self.postgres:
            return self.journey.command("pg_dump", [
                *self.journey.docker, "exec", self.journey.name, "pg_dump", "-h",
                "/run/rustflow", "-U", "postgres", "-d", self.database_name, "--data-only", "--schema",
                SCHEMA, "--no-owner"])
        connection = sqlite3.connect(self.database)
        try:
            return "\n".join(connection.iterdump())
        finally:
            connection.close()


def action(plan, name):
    found = [a for a in plan["actions"]
             if a["kind"] == "partition_domain" and a["name"] == name]
    require(len(found) == 1, f"no single action for partition domain {name}: {plan['actions']}")
    return found[0]


def created(case):
    # 1. Planned, applied, listed and shown.
    case.write(CUSTOMERS + regions("us", "eu"))
    case.command("deploy init", "deploy", "init", "--target", "shared")
    plan = case.apply("first apply")
    for name in ("customers", "regions"):
        require(action(plan, name)["action"] == "create", f"{name}: {plan['actions']}")
    listed = case.partitions("list")["domains"]
    require([(d["name"], d["kind"], d["state"], d["revision"], d["managed_by"]) for d in listed]
            == [("customers", "dynamic", "active", 1, "project:sales"),
                ("regions", "static", "active", 1, "project:sales")], f"list: {listed}")
    shown = case.partitions("show", "regions")
    require([(k["key"], k["ordinal"], k["source"]) for k in shown["keys"]]
            == [("us", 0, "project"), ("eu", 1, "project")], f"show: {shown}")
    require(shown["definition"]["values"] == {"keys": ["us", "eu"], "kind": "static"},
            f"definition: {shown['definition']}")
    case.partitions("show", "absent", code=2, error="PARTITION_DOMAIN_UNKNOWN")
    require(case.plan("plan again")["changes"] == 0, "a second plan changed something")


def membership(case):
    # 2. Add, replay, retire, reintroduce; pinned revisions read as they were.
    added = case.partitions("add", "customers", "acme", "beta")
    require(added["changed"] and added["added"] == ["acme", "beta"]
            and added["domain"]["revision"] == 2, f"add: {added}")
    before = case.dump()
    again = case.partitions("add", "customers", "acme", "beta")
    require(not again["changed"] and again["unchanged"] == ["acme", "beta"]
            and again["domain"]["revision"] == 2, f"replay: {again}")
    require(case.dump() == before, "a repeated add wrote rows")
    retired = case.partitions("retire", "customers", "beta", "--reason", "churned")
    require(retired["retired"] == ["beta"] and retired["reason"] == "churned"
            and retired["domain"]["revision"] == 3, f"retire: {retired}")
    back = case.partitions("add", "customers", "beta", "gamma")
    require(back["reintroduced"] == ["beta"] and back["added"] == ["gamma"]
            and back["domain"]["revision"] == 4, f"reintroduce: {back}")
    # The reintroduction is a new member row; the retired one stays as it was.
    require(case.members("beta") == [(2, 3), (4, None)], f"beta rows: {case.members('beta')}")
    for revision, expected in ((2, ["acme", "beta"]), (3, ["acme"]),
                               (4, ["acme", "beta", "gamma"])):
        got = case.keys("--domain", "customers", "--revision", str(revision))
        require(got == expected, f"revision {revision}: {got}")
    # A key read at a revision before its retirement carries the reason.
    earlier = {k["key"]: k for k in
               case.partitions("list", "--domain", "customers", "--revision", "2")["keys"]}
    require(earlier["beta"].get("retired_revision") == 3
            and earlier["beta"].get("retired_reason") == "churned"
            and "retired_reason" not in earlier["acme"], f"retired reason: {earlier}")
    page = case.partitions("list", "--domain", "customers", "--after", "acme", "--limit", "1")
    require([k["key"] for k in page["keys"]] == ["beta"] and page["next_after"] == "beta",
            f"page: {page}")
    require(case.plan("plan after membership changes")["changes"] == 0,
            "membership showed as a change")
    case.partitions("add", "regions", "apac", code=2, error="PARTITION_MEMBERSHIP_FIXED")
    case.partitions("retire", "customers", "never", "--reason", "x", code=2,
                    error="PARTITION_KEY_UNKNOWN")
    case.partitions("retire", "customers", "acme", code=2)
    require(case.partitions("show", "customers")["domain"]["revision"] == 4,
            "a refused change wrote a revision")


def definition(case):
    # 3. A static key change is an update; apply makes a new revision.
    case.write(CUSTOMERS + regions("eu", "apac"))
    stderr = case.refused("run after a key change", "orders", error="PROJECT_NOT_APPLIED")
    require("update partition_domain regions" in stderr, f"key change: {stderr}")
    plan = case.apply("key change")
    entry = action(plan, "regions")
    require(entry["action"] == "update"
            and entry["keys"] == {"added": ["apac"], "retired": ["us"]}, f"update: {entry}")
    shown = case.partitions("show", "regions")
    require(shown["domain"]["revision"] == 2
            and [k["key"] for k in shown["keys"]] == ["eu", "apac"], f"revision 2: {shown}")
    require(case.keys("--domain", "regions", "--revision", "1") == ["us", "eu"],
            "revision 1 lost its keys")


def removal(case):
    # 4. Warn by default; retire on request; declaring again reactivates.
    case.write(regions("eu", "apac"))
    plan = case.plan("plan without customers")
    require([w["code"] for w in plan["warnings"]] == ["PARTITION_DOMAIN_MISSING"]
            and plan["changes"] == 0, f"warn: {plan}")
    case.write("  on-missing: retire\n" + regions("eu", "apac"))
    plan = case.apply("retire customers")
    entry = action(plan, "customers")
    require(entry["action"] == "retire" and entry["open_runs"] == 0, f"retire: {entry}")
    shown = case.partitions("show", "customers")
    require(shown["domain"]["state"] == "retired"
            and [k["key"] for k in shown["keys"]] == ["acme", "beta", "gamma"],
            f"retired: {shown}")
    case.partitions("add", "customers", "delta", code=2, error="PARTITION_DOMAIN_RETIRED")
    case.write(CUSTOMERS + regions("eu", "apac"))
    plan = case.apply("reactivate")
    require(action(plan, "customers")["action"] == "reactivate", f"reactivate: {plan}")
    require(case.partitions("show", "customers")["domain"]["state"] == "active",
            "customers was not reactivated")


def refusals(case):
    # 5. Kinds are checked and owners kept.
    case.write(CUSTOMERS + regions("eu", "apac") + "  hourly: {kind: time}\n")
    case.plan("plan with a time domain", code=2, error="PARTITION_DOMAIN_INVALID")
    case.write("  customers: {kind: static, keys: [a]}\n" + regions("eu", "apac"))
    case.plan("plan changing a kind", code=2, error="PARTITION_DOMAIN_CONFLICT")
    case.write(CUSTOMERS + regions("eu", "apac"))
    other = case.root / "other"
    (other / "flows").mkdir(parents=True)
    (other / "flows" / "orders.py").write_text(FLOW)
    case.write(regions("eu", "apac"), project=other, name="billing")
    case.plan("plan of another project", code=2, error="RESOURCE_OWNED_ELSEWHERE", cwd=other)
    plan = case.apply("adopt", "--take-ownership", cwd=other)
    entry = action(plan, "regions")
    require(entry["action"] == "adopt" and entry["managed_by"] == "project:sales",
            f"adopt: {entry}")
    shown = case.partitions("show", "regions")
    require(shown["domain"]["managed_by"] == "project:billing"
            and shown["domain"]["revision"] == 2, f"adopted: {shown}")


def lowered(journey, postgres):
    # 6. A flow's partitioned asset: registered by apply, selected by a run.
    case = Case(journey, postgres, place="lowered", database="lowered",
                flows=(("sales", PARTITIONED),))
    case.write("")
    case.command("deploy init", "deploy", "init", "--target", "shared")
    plan = case.apply("partitioned apply")
    kinds = {(a["kind"], a["name"]): a["action"] for a in plan["actions"]}
    require(kinds.get(("partition_domain", "daily")) == "create"
            and kinds.get(("asset_partition", "sales:daily")) == "create", f"plan: {kinds}")
    require(case.plan("plan again")["changes"] == 0, "a second plan changed something")
    before = case.dump()
    stdout = case.command("dry run", "run", "--target", "shared", "sales", "--partitions",
                          "2024-03-01..2024-03-02", "--dry-run")
    slices = json.loads(stdout)
    [output] = slices["tasks"]["total"]["outputs"]
    require(slices["dry_run"] and (output["asset"], output["domain"]) == ("sales:daily", "daily")
            and [s["key"] for s in output["slices"]] == ["2024-03-01", "2024-03-02"],
            f"dry run: {slices}")
    require(case.dump() == before, "a dry run wrote rows")
    case.command("unknown key", "run", "--target", "shared", "sales", "--partition", "march",
                 "--dry-run", code=2, error="PARTITION_KEY_INVALID")
    report = json.loads(case.command(
        "submit", "deploy", "submit", "--flow", "sales", "--run-id", "march-1", "--partition",
        "2024-03-01", "--target", "shared"))
    require(report["context"]["partitions"] == {"daily": {"keys": ["2024-03-01"]}},
            f"submit: {report}")
    explained = json.loads(case.command(
        "explain", "explain", "--run-id", "march-1", "--task", "total", "--target", "shared"))
    [output] = explained["partitions"]["outputs"]
    require(output["domain"] == "daily"
            and output["slices"] == [{"key": "2024-03-01", "state": "required"}],
            f"explain: {explained['partitions']}")

    # 7. The partitions' status: the submitted one is in progress.
    status = case.partitions("status", "sales:daily", "--partitions", "2024-03-01..2024-03-02")
    found = {s["key"]: (s["status"], s["standing"]) for s in status["slices"]}
    require(found == {"2024-03-01": ("in_progress", "missing"),
                      "2024-03-02": ("missing", "missing")}
            and status["slices"][0]["producers"][0]["run"] == "march-1"
            and status["counts"] == {"in_progress": 1, "missing": 1}, f"status: {status}")
    only = case.partitions("status", "sales:daily", "--partitions", "2024-03-01..2024-03-02",
                           "--only", "missing")
    require([s["key"] for s in only["slices"]] == ["2024-03-02"], f"--only missing: {only}")
    case.partitions("status", "sales:other", code=2, error="ASSET_NOT_PARTITIONED")
    before = case.dump()
    case.command("unknown asset", "deploy", "submit", "--flow", "sales", "--run-id", "march-2",
                 "--partition", "2024-03-02", "--asset", "sales:nothing", "--target", "shared",
                 code=2, error="SELECT_UNKNOWN_ASSET")
    require(case.dump() == before, "a refused selection wrote rows")


def run(journey, postgres):
    case = Case(journey, postgres)
    created(case)
    membership(case)
    definition(case)
    removal(case)
    refusals(case)
    lowered(journey, postgres)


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
        with tempfile.TemporaryDirectory(prefix="rf-partitions-") as temp:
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
        print(f"FAIL installed project partitions ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed project partitions ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
