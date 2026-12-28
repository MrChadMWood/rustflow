"""A shared PostgreSQL deployment's group roles, from an exact installed wheel.

    python3 -B tests/installed/deployment_roles.py WHEEL --postgres

A fresh venv installs only the wheel. On a disposable socket-only
PostgreSQL 16.4 server with trust authentication (no login has a password),
an administrator creates three logins: ``rf_owner`` (may create schemas and
roles), ``rf_node`` and ``rf_dash``. A project names one target per login,
each with ``roles: true``, and a SQLite target with the setting. Through the
installed ``rflow``:

1. ``project show`` reports ``roles`` and the derived ``role-prefix`` (the
   schema) of each target; the SQLite target's setting is a warning;
2. ``deploy init`` as the owner creates the deployment and the NOLOGIN group
   roles ``<schema>_read`` and ``<schema>_runtime``; ``deploy grants
   --apply`` twice creates nothing more and leaves the same privileges;
   ``deploy grants`` without ``--apply`` prints SQL that is the same text the
   administrator can run; the administrator grants one role to each login;
3. a login that is no member yet, and a read member, get the named refusal
   ``DEPLOY_PERMISSION`` for ``project apply``, ``deploy submit`` and a
   worker's registration (before any claim), and nothing is written; the read
   member plans the project, inspects a run, lists runs and ordered streams
   and exports the catalog, and its ``streams start`` is refused with
   ``DEPLOY_PERMISSION`` while the runtime member's is recorded;
4. ``project apply`` and ``rflow run --target T FLOW`` as the runtime member:
   the flow completes and the worker does the due maintenance, the applied
   retention pass and catalog export included; the orphan sweep runs as the
   runtime member on a worker with an artifact store. ``project apply`` by a
   non-owner does not touch grants;
5. as the runtime member, ``TRUNCATE``, disabling or dropping a trigger, and
   creating or dropping a table are refused by PostgreSQL; deleting an
   attempt is refused by the schema's trigger;
6. a worker that connects as the owner runs with no warning, and ``deploy
   check`` reports ``OWNER_CREDENTIAL``; as the runtime member it reports
   nothing; a table the owner adds later makes ``deploy check`` and
   ``project plan`` report the roles out of date until the owner runs
   ``deploy grants --apply``;
7. the deployment, dumped without owner or privileges and restored into a
   new database, has no grants: the runtime member is refused until
   ``restore activate`` (as the owner) grants the roles again, then runs;
8. on the SQLite target the setting is a warning and ``rflow run --target
   --apply`` (which initializes and applies the target) succeeds.

Every connection is a Unix socket with trust authentication and no
password (case 8 of the acceptance list).
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

SCHEMA = "flow_native_v2"
READ, RUNTIME = f"{SCHEMA}_read", f"{SCHEMA}_runtime"
LOGINS = ("rf_owner", "rf_node", "rf_dash")

PROJECT = """\
version: 1
name: sales
default-target: shared
targets:
  owner:
    backend: {{postgres: {{url: {owner}, schema: {schema}}}}}
    roles: true
  shared:
    backend: {{postgres: {{url: {node}, schema: {schema}}}}}
    roles: true
  dash:
    backend: {{postgres: {{url: {dash}, schema: {schema}}}}}
    roles: true
  lite:
    backend: {{sqlite: .rflow/lite.db}}
    roles: true
destinations:
  site:
    kind: catalog
    location: ../site
retention:
  runs: {{keep-for: 90d}}
  orphans: {{sweep: true}}
"""
ORDERS = """\
from rflow.local import task


@task
def extract():
    return [1, 2, 3]


@task(inputs={"rows": "extract"})
def load(rows):
    return len(rows)
"""


class Case:
    def __init__(self, journey):
        self.journey = journey
        self.root = journey.root / "roles"
        self.project = self.root / "project"
        (self.project / "flows").mkdir(parents=True)
        (self.project / ".rflow").mkdir()
        self.empty = self.root / "empty"
        self.empty.mkdir()
        journey.sql("postgres", "CREATE DATABASE roles")
        journey.sql("postgres", "CREATE DATABASE restored")
        journey.sql("postgres",
                    "CREATE ROLE rf_owner LOGIN CREATEROLE; CREATE ROLE rf_node LOGIN; "
                    "CREATE ROLE rf_dash LOGIN; GRANT CREATE ON DATABASE roles TO rf_owner; "
                    "GRANT CREATE ON DATABASE restored TO rf_owner")
        self.socket = quote(str(journey.socket), safe="")
        (self.project / "rflow_project.yml").write_text(PROJECT.format(
            schema=SCHEMA, **{login.removeprefix("rf_"): self.url(login) for login in LOGINS}))
        (self.project / "flows" / "orders.py").write_text(ORDERS)
        self.profiles = {}
        for login in LOGINS:
            for db in ("roles", "restored"):
                profile = self.root / f"{login}-{db}.json"
                profile.write_text(json.dumps({
                    "version": 1, "backend": "postgres", "url": self.url(login, db),
                    "schema": SCHEMA, "roles": True}))
                profile.chmod(0o600)
                self.profiles[login, db] = profile

    def url(self, login, db="roles"):
        return f"postgresql://{login}@{self.socket}/{db}"

    def run(self, label, args, *, cwd=None, env=None, code=0, error=None):
        """One installed command: (stdout, stderr)."""
        result = subprocess.run(args, cwd=cwd or self.project, env=env or self.journey.env,
                                capture_output=True, timeout=600, check=False)
        stdout, stderr = (data.decode("utf-8", "replace")
                          for data in (result.stdout, result.stderr))
        require(result.returncode == code,
                f"{label}: expected exit {code}, got {result.returncode}\n"
                f"stdout: {stdout}\nstderr: {stderr}")
        if error is not None:
            require(error in stderr, f"{label}: expected {error}: {stderr}")
        return stdout, stderr

    def flow(self, label, *args, code=0, error=None, cwd=None, env=None):
        return self.run(label, [self.journey.flow, *map(str, args)], code=code, error=error,
                        cwd=cwd, env=env)

    def json(self, label, *args, **options):
        stdout, _ = self.flow(label, *args, **options)
        return json.loads(stdout)

    def psql(self, login, statement, *, db="roles", code=0):
        result = subprocess.run(
            [*self.journey.docker, "exec", self.journey.name, "psql", "-h", "/run/rustflow",
             "-U", login, "-d", db, "-XAt", "-v", "ON_ERROR_STOP=1", "-c", statement],
            capture_output=True, timeout=60, check=False)
        stderr = result.stderr.decode("utf-8", "replace")
        require(result.returncode == code,
                f"psql as {login}: {statement}: exit {result.returncode}: {stderr}")
        return result.stdout.decode(), stderr

    def counts(self, db="roles"):
        query = "SELECT " + ", ".join(
            f"(SELECT count(*) FROM {SCHEMA}.{table})"
            for table in ("run", "attempt", "worker", "project_revision", "plan", "order_mark"))
        return self.journey.sql(db, query).strip()

    def privileges(self, db="roles"):
        """Every table privilege the two roles hold."""
        return self.journey.sql(db, (
            "SELECT grantee || ':' || table_name || ':' || privilege_type "
            "FROM information_schema.role_table_grants "
            f"WHERE table_schema = '{SCHEMA}' AND grantee IN ('{READ}', '{RUNTIME}') "
            "ORDER BY 1")).split()

    def exited(self, stdout):
        events = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
        exited = [event for event in events if event.get("event") == "exited"]
        require(len(exited) == 1, f"worker events: {events}")
        return exited[0]


def own(plan):
    """A plan's warnings, without the project's about the SQLite target and
    the expected HISTORY_NOT_ARCHIVED: the project keeps runs by retention
    and declares no history destination."""
    return [warning for warning in plan["warnings"]
            if warning.get("target") != "lite" and warning["code"] != "HISTORY_NOT_ARCHIVED"]


def show_and_init(case):
    # 1. The settings with their origins; the SQLite target's is a warning.
    shown = case.json("project show", "project", "show", "--json")
    targets = shown["settings"]["targets"]
    for name in ("owner", "shared", "dash"):
        require(targets[name]["roles"]["value"] is True
                and targets[name]["roles"]["origin"] == "explicit"
                and targets[name]["role-prefix"] == {**targets[name]["role-prefix"],
                                                     "value": SCHEMA, "origin": "derived"},
                f"target {name}: {targets[name]}")
    require({"code": "ROLES_IGNORED", "target": "lite"}.items()
            <= next((w for w in shown["warnings"] if w["code"] == "ROLES_IGNORED"), {}).items(),
            f"warnings: {shown['warnings']}")

    # 2. The owner creates the deployment and the roles.
    created = case.json("deploy init as the owner", "deploy", "init", "--target", "owner")
    require(created["roles"] == {**created["roles"], "created": [READ, RUNTIME],
                                 "granted": [READ, RUNTIME], "finished": True},
            f"deploy init: {created['roles']}")
    roles = case.journey.sql("postgres", (
        "SELECT rolname || ':' || rolcanlogin FROM pg_roles "
        f"WHERE rolname IN ('{READ}', '{RUNTIME}') ORDER BY 1")).split()
    require(roles == [f"{READ}:false", f"{RUNTIME}:false"], f"group roles: {roles}")
    privileges = case.privileges()
    require(f"{RUNTIME}:attempt:DELETE" in privileges and f"{READ}:attempt:SELECT" in privileges
            and f"{READ}:attempt:INSERT" not in privileges
            and not any(p.endswith((":TRUNCATE", ":TRIGGER", ":REFERENCES")) for p in privileges),
            f"privileges: {privileges}")
    for _ in range(2):
        again = case.json("deploy grants --apply", "deploy", "grants", "--apply",
                          "--target", "owner")
        require(again["created"] == [] and again["finished"] is True
                and again["granted"] == [READ, RUNTIME], f"grants again: {again}")
        require(case.privileges() == privileges, "a repeated grant changed the privileges")
    script, _ = case.flow("deploy grants", "deploy", "grants", "--target", "owner")
    require(f'CREATE ROLE "{RUNTIME}" NOLOGIN' in script and "PASSWORD" not in script
            and "TRUNCATE" not in script, f"grants script: {script}")
    case.journey.sql("roles", script)
    require(case.privileges() == privileges, "the printed script changed the privileges")


def refusals(case):
    # 3. No member, then a read member: named refusals, nothing written.
    plan = case.root / "plan.json"
    case.flow("plan as the owner", "project", "plan", "--target", "owner", "--out", plan)
    before = case.counts()
    case.flow("apply before membership", "project", "apply", plan, "--target", "dash",
              code=2, error="DEPLOY_PERMISSION")
    case.journey.sql("roles", f"GRANT {RUNTIME} TO rf_node; GRANT {READ} TO rf_dash")
    read_plan = case.root / "read-plan.json"
    planned = case.json("plan as the read member", "project", "plan", "--target", "dash",
                        "--out", read_plan, "--json")
    require(planned["changes"] > 0 and own(planned) == [], f"read plan: {planned}")
    _, stderr = case.flow("apply as the read member", "project", "apply", read_plan,
                          "--target", "dash", code=2, error="DEPLOY_PERMISSION")
    require("permission denied for table" in stderr and RUNTIME in stderr
            and "rflow deploy grants --apply" in stderr, f"refusal: {stderr}")
    dash = case.profiles["rf_dash", "roles"]
    case.flow("submit as the read member", "deploy", "submit", case.project / "flows" / "orders.py",
              "--run-id", "refused", "--profile", dash, code=2, error="DEPLOY_PERMISSION")
    require(case.counts() == before, "a refused command wrote rows")


def runtime(case):
    # 4. Apply and the scheduled-job command as the runtime member.
    plan = case.root / "runtime-plan.json"
    case.flow("plan as the runtime member", "project", "plan", "--out", plan)
    privileges = case.privileges()
    applied = case.json("apply as the runtime member", "project", "apply", plan, "--json")
    require(applied["generation"] == 1, f"apply: {applied}")
    require(case.privileges() == privileges, "a non-owner apply changed grants")
    node, dash = case.profiles["rf_node", "roles"], case.profiles["rf_dash", "roles"]
    case.flow("submit as the runtime member", "deploy", "submit", "--flow", "orders",
              "--run-id", "queued", "--profile", node, cwd=case.empty)
    before = case.counts()
    case.flow("worker as the read member", "worker", "--once", "--profile", dash,
              cwd=case.empty, code=2, error="DEPLOY_PERMISSION")
    require(case.counts() == before, "the read member's worker wrote rows")
    stdout, stderr = case.flow("run --target as the runtime member", "run", "--target",
                               "shared", "orders", "--run-id", "nightly")
    exited = case.exited(stdout)
    kinds = [step["kind"] for step in exited["maintenance"]]
    # The worker continues every unfinished run: queued and nightly.
    require(exited["succeeded"] == 4 and {"retention.runs", "catalog.export"} <= set(kinds),
            f"run --target: {exited}")
    require("warning" not in stderr, f"run --target warned: {stderr}")
    require(any((case.root / "site").iterdir()), "the catalog destination is empty")
    store = case.root / "artifacts"
    store.mkdir(mode=0o700)
    stdout, _ = case.flow(
        "sweep as the runtime member", "worker", "--once", "--profile",
        case.profiles["rf_node", "roles"], "--role", "maintenance:artifacts.sweep",
        "--artifact-root", store, cwd=case.empty)
    swept = case.exited(stdout)
    require([step["kind"] for step in swept["maintenance"]] == ["artifacts.sweep"],
            f"sweep: {swept}")

    # 3, continued: the read member reads.
    report = case.json("inspect as the read member", "deploy", "inspect", "--run-id", "nightly",
                       "--profile", dash)
    require(report["state"] == "succeeded", f"inspect: {report['state']}")
    directory = str(case.journey.socket).replace("\\", "\\\\").replace("'", "\\'")
    env = {**case.journey.env,
           "RUSTFLOW_POSTGRES_DSN": f"host='{directory}' dbname=roles user=rf_dash"}
    listed = case.json("runs list as the read member", "runs", "list", "--postgres", env=env)
    require(sorted(run["run"] for run in listed["runs"]) == ["nightly", "queued"],
            f"runs: {listed}")
    # Ordered streams: the read member lists them; a mark writes, so it is
    # refused with nothing written; the runtime member marks.
    streams = case.json("streams list as the read member", "streams", "list",
                        "--target", "dash")
    require(streams["streams"] == [], f"streams: {streams}")
    before = case.counts()
    mark = ("--at", "2026-12-01", "--actor", "ops", "--reason", "first day")
    case.flow("streams start as the read member", "streams", "start", "loads", *mark,
              "--target", "dash", code=2, error="DEPLOY_PERMISSION")
    require(case.counts() == before, "a refused mark wrote rows")
    started = case.json("streams start as the runtime member", "streams", "start", "loads",
                        *mark, "--target", "shared")
    require(started["stream"]["start"] == "20261201T000000Z", f"start: {started}")
    (case.root / "read-site").mkdir(mode=0o700)
    exported = case.json("catalog export as the read member", "catalog", "export-engine",
                         case.root / "read-site", "--postgres", env=env)
    require(exported.get("generation"), f"export: {exported}")

    # 5. What neither role may do; the guard binds the runtime member.
    for statement in (f"TRUNCATE {SCHEMA}.attempt",
                      f"ALTER TABLE {SCHEMA}.attempt DISABLE TRIGGER ALL",
                      f"DROP TRIGGER attempt_no_delete ON {SCHEMA}.attempt",
                      f"CREATE TABLE {SCHEMA}.extra (x int)",
                      f"DROP TABLE {SCHEMA}.attempt"):
        for login in ("rf_node", "rf_dash"):
            _, stderr = case.psql(login, statement, code=1)
            require("permission denied" in stderr or "must be owner" in stderr,
                    f"{login}: {statement}: {stderr}")
    _, stderr = case.psql("rf_node", f"DELETE FROM {SCHEMA}.attempt", code=1)
    require("rejected" in stderr, f"delete an attempt: {stderr}")
    require(case.psql("rf_owner", f"SELECT count(*) FROM {SCHEMA}.attempt")[0].strip() == "4",
            "the attempts are gone")


def owner_and_check(case):
    # 6. The owner's worker: no warning; `deploy check` reports it.
    stdout, stderr = case.flow("run --target as the owner", "run", "--target", "owner")
    require("warning" not in stderr.lower(), f"the owner's worker warned: {stderr}")
    checked = case.json("deploy check as the owner", "deploy", "check", "--target", "owner")
    require([finding["code"] for finding in checked["findings"]] == ["OWNER_CREDENTIAL"]
            and checked["findings"][0]["message"] == "workers connect as the schema owner"
            and checked["connects_as_owner"] is True, f"owner check: {checked}")
    checked = case.json("deploy check as the runtime member", "deploy", "check", "--target",
                        "shared")
    require(checked["findings"] == [] and checked["roles"]["runtime"]["member"] is True
            and checked["roles"]["runtime"]["current"] is True, f"runtime check: {checked}")
    case.psql("rf_owner", f"CREATE TABLE {SCHEMA}.later (x int)")
    checked = case.json("deploy check after a new table", "deploy", "check", "--target",
                        "shared", code=1)
    require([finding["code"] for finding in checked["findings"]] == ["ROLES_OUT_OF_DATE"]
            and checked["findings"][0]["command"] == "rflow deploy grants --apply",
            f"stale check: {checked}")
    planned = case.json("plan with stale roles", "project", "plan", "--target", "dash",
                        "--out", case.root / "stale.json", "--json")
    require([warning["code"] for warning in own(planned)] == ["ROLES_OUT_OF_DATE"],
            f"stale plan: {planned['warnings']}")
    case.flow("grants as the runtime member", "deploy", "grants", "--apply", "--target",
              "shared", code=2, error="DEPLOY_NOT_OWNER")
    case.flow("grants as the owner", "deploy", "grants", "--apply", "--target", "owner")
    case.psql("rf_owner", f"DROP TABLE {SCHEMA}.later")
    checked = case.json("deploy check after grants", "deploy", "check", "--target", "shared")
    require(checked["findings"] == [], f"check after grants: {checked}")


def restore(case):
    # 7. Dump without owner or privileges, restore elsewhere, reactivate.
    owner = case.profiles["rf_owner", "roles"]
    status = case.json("restore status", "restore", "status", "--profile", owner)
    incarnation = status["incarnation"]
    case.flow("restore deactivate", "restore", "deactivate", "--profile", owner,
              "--expect-incarnation", incarnation)
    dump = subprocess.run(
        [*case.journey.docker, "exec", case.journey.name, "pg_dump", "-h", "/run/rustflow",
         "-U", "postgres", "-d", "roles", "--schema", SCHEMA, "--no-owner", "--no-privileges"],
        capture_output=True, timeout=120, check=True).stdout
    subprocess.run(
        [*case.journey.docker, "exec", "-i", case.journey.name, "psql", "-h", "/run/rustflow",
         "-U", "rf_owner", "-d", "restored", "-X", "-q", "-v", "ON_ERROR_STOP=1"],
        input=dump, capture_output=True, timeout=120, check=True)
    require(case.privileges("restored") == [], "the restored schema has grants")
    restored = case.profiles["rf_owner", "restored"]
    node = case.profiles["rf_node", "restored"]
    case.flow("restored, runtime before activation", "deploy", "status", "--profile", node,
              code=2, error="DEPLOY_PERMISSION")
    case.flow("restore validate", "restore", "validate", "--profile", restored,
              "--expect-incarnation", incarnation)
    activated = case.json("restore activate", "restore", "activate", "--profile", restored,
                          "--expect-incarnation", incarnation)
    require(activated["roles"] == {**activated["roles"], "created": [],
                                   "granted": [READ, RUNTIME], "finished": True},
            f"activate: {activated.get('roles')}")
    require(case.privileges("restored") == case.privileges(), "the restored grants differ")
    case.flow("submit on the restored deployment", "deploy", "submit", "--flow", "orders",
              "--run-id", "after-restore", "--profile", node, cwd=case.empty)
    stdout, _ = case.flow("worker on the restored deployment", "worker", "--once",
                          "--profile", node, cwd=case.empty)
    require(case.exited(stdout)["succeeded"] == 2, "the restored deployment did not run")


def sqlite(case):
    # 8. The setting on SQLite: a warning, and the command succeeds.
    stdout, stderr = case.flow("run --target on SQLite", "run", "--target", "lite", "orders",
                               "--run-id", "lite", "--apply")
    require("ROLES_IGNORED" in stderr, f"no warning on SQLite: {stderr}")
    require(case.exited(stdout)["succeeded"] == 2, "the SQLite run did not finish")


def run(journey):
    case = Case(journey)
    show_and_init(case)
    refusals(case)
    runtime(case)
    owner_and_check(case)
    restore(case)
    sqlite(case)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", required=True,
                        help="use the socket-only PostgreSQL fixture")
    parser.add_argument("--image", default="postgres:16.4",
                        help="cached image for the PostgreSQL fixture")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-dr-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker")
            require(docker is not None, "the PostgreSQL fixture needs Docker")
            require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                    "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(wheel)
            with journey.server(args.image):
                run(journey)
    except (AssertionError, KeyError, OSError, ValueError, StopIteration,
            subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
        print(f"FAIL installed deployment roles (PostgreSQL): {error!r}", file=sys.stderr)
        return 1
    print(f"PASS installed deployment roles (PostgreSQL): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
