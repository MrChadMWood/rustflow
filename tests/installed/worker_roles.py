"""Worker roles route work, bounds stop a worker claiming, and
``rflow run --target`` is the single scheduled-job command.

    python3 -B tests/installed/worker_roles.py WHEEL [--postgres]

From a fresh venv with the wheel installed, through the installed ``rflow``,
on a SQLite profile, or (``--postgres``) a disposable socket-only PostgreSQL
16.4 profile for the role guard and ``run --target``:

1. a worker with only the ``tasks`` role claims no maintenance job, though
   one is due, and ``workers inspect`` gives ``role_not_held`` for it;
2. a worker with only the ``maintenance`` role claims the due job and no
   task, though tasks are ready; once it exits ``tasks explain`` lists it
   under ``ignored_workers`` (``exited``) and ``workers inspect --run-id``
   gives the task's reason ``role_not_held``;
3. with ``maintenance.strict`` (the test option ``--maintenance-strict``) a
   worker with the default roles claims no job, and ``workers inspect`` says
   why;
4. ``--max-items`` and ``--max-wall`` stop a worker claiming while tasks
   remain ready: it finishes what it holds and exits 0 with exit
   ``bounded`` (SQLite);
5. command-line flags narrow a worker profile and never widen it: a wider
   role or bound is refused and nothing is written (SQLite);
6. ``rflow run --target T FLOW --run-id R --apply`` initializes the target,
   applies the project, runs the flow and does due maintenance; run again
   (without ``--apply``), and ``rflow run --target T`` with no flow, it
   writes no rows: the deployment's full dump is unchanged.

The worker profile normally comes from the project (``--profile-name``);
the test-only ``--profile-document FILE`` stands in for it here.
"""

import argparse
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import time
from contextlib import nullcontext
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

SOURCE = """\
from rflow.local import task


@task()
def a():
    return 1


@task()
def b():
    return 2


@task()
def c():
    return 3
"""
# Each body outlasts the --max-wall bound of case 4.
SLOW = """\
import time

from rflow.local import task


@task()
def first():
    time.sleep(4)
    return 1


@task()
def second():
    time.sleep(4)
    return 2
"""
PROJECT = """\
version: 1
name: roles
default-target: shared
targets:
  shared:
    backend: {backend}
"""


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "roles"
        self.root.mkdir()
        self.profile = self.root / "profile.json"
        if postgres:
            journey.sql("postgres", "CREATE DATABASE roles")
            self.url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/roles"
            fields = {"backend": "postgres", "url": self.url, "schema": "rf_roles",
                      "namespace": "roles"}
        else:
            fields = {"backend": "sqlite", "path": str(self.root / "deployment.db")}
        self.profile.write_text(json.dumps({"version": 1, **fields}))
        self.profile.chmod(0o600)

    def flow(self, *args, code=0, error=None):
        stdout = self.journey.command(
            f"flow {' '.join(map(str, args[:2]))}",
            [self.journey.flow, *args, "--profile", self.profile], code=code, error=error,
        )
        return json.loads(stdout) if code == 0 and stdout.strip() else None

    def worker(self, name, *options):
        """One `rflow worker` to its exit: its exit event."""
        stdout = self.journey.command(
            f"worker {name}",
            [self.journey.flow, "worker", "--profile", self.profile, "--logical-id", name,
             "--idle-exit", "1", *options],
        )
        events = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
        registered = next(e for e in events if e["event"] == "registered")
        exited = next(e for e in events if e["event"] == "exited")
        return registered["incarnation"], exited

    def job(self):
        status = self.flow("maintenance", "status", "--json")
        return next(job for job in status["jobs"] if job["kind"] == "workers.reap")

    def submit(self, source, run):
        path = self.root / f"{run}.py"
        path.write_text(source)
        self.journey.command("deploy submit", [
            self.journey.flow, "deploy", "submit", path, "--run-id", run,
            "--profile", self.profile])

    def ready(self, run):
        return self.flow("deploy", "inspect", "--run-id", run)["counts"].get("ready", 0)


def reason(kinds, kind="workers.reap"):
    entry = next(k for k in kinds if k["kind"] == kind)
    return None if entry["claimable"] else entry["reason"]["code"]


def role_guard(case):
    case.flow("deploy", "init")
    require(case.job()["due"] and case.job()["epoch"] == 0, f"initial job: {case.job()}")

    # 3. Strict maintenance: the default roles claim no job.
    strict, event = case.worker("strict", "--maintenance-strict")
    require(event["exit"] == "idle" and event["maintenance"] == [],
            f"strict default worker: {event}")
    require(case.job()["epoch"] == 0, f"the strict worker claimed: {case.job()}")
    inspected = case.flow("workers", "inspect", strict, "--maintenance-strict")
    require(reason(inspected["maintenance_kinds"]) == "strict_requires_declared_role"
            and inspected["profile"]["roles"] == ["all"]
            and inspected["profile"]["roles_declared"] is False,
            f"strict inspect: {inspected['maintenance_kinds']} {inspected['profile']}")

    # 1. A tasks-only worker claims no job, and inspect says why.
    tasks_only, event = case.worker("tasks-only", "--role", "tasks")
    require(event["exit"] == "idle" and event["maintenance"] == [], f"tasks-only: {event}")
    require(case.job()["epoch"] == 0, f"the tasks-only worker claimed: {case.job()}")
    inspected = case.flow("workers", "inspect", tasks_only)
    require(reason(inspected["maintenance_kinds"]) == "role_not_held"
            and inspected["profile"]["roles"] == ["tasks"]
            and inspected["capability"]["roles"] == ["tasks"],
            f"tasks-only inspect: {inspected['maintenance_kinds']} {inspected['profile']}")

    # 2. A maintenance-only worker claims the job and no ready task.
    case.submit(SOURCE, "ready")
    janitor, event = case.worker("janitor", "--role", "maintenance")
    require(event["claimed"] == 0 and len(event["maintenance"]) >= 1
            and not event["maintenance"][0]["refused"], f"maintenance-only: {event}")
    require(case.job()["epoch"] >= 1, f"the job was not claimed: {case.job()}")
    require(case.ready("ready") == 3, f"a task ran: {case.ready('ready')}")
    # The janitor exited: `tasks explain` no longer counts it, and
    # `workers inspect` still gives its reason.
    explained = case.flow("tasks", "explain", "--run-id", "ready", "--task", "a")
    require(janitor not in {w["incarnation"] for w in explained["workers"]}
            and {w["incarnation"]: w["reason"] for w in explained["ignored_workers"]}
            .get(janitor) == "exited", f"tasks explain: {explained}")
    inspected = case.flow("workers", "inspect", janitor, "--run-id", "ready")
    entry = next(t for t in inspected["tasks"] if t["task"] == "a")
    require(not entry["eligible"]
            and {"code": "role_not_held"} in entry["reasons"], f"workers inspect: {entry}")
    require(reason(inspected["maintenance_kinds"]) is None, f"janitor inspect: {inspected}")
    return janitor


def bounds(case):
    # 4. --max-items: one claim, then drain and exit while two are ready.
    _, event = case.worker("one-item", "--no-maintenance", "--slots", "1", "--max-items", "1")
    require(event["exit"] == "bounded" and event["claimed"] == 1 and event["succeeded"] == 1,
            f"--max-items: {event}")
    require(case.ready("ready") == 2, f"after --max-items: {case.ready('ready')}")
    # --max-wall: the held body outlasts the bound and finishes; nothing more.
    case.submit(SLOW, "slow")
    _, event = case.worker("walled", "--no-maintenance", "--slots", "1", "--max-wall", "2",
                           "--allow-task", "first", "--allow-task", "second")
    require(event["exit"] == "bounded" and event["claimed"] == 1 and event["succeeded"] == 1,
            f"--max-wall: {event}")
    require(case.ready("slow") == 1, f"after --max-wall: {case.ready('slow')}")

    # 5. Flags narrow a profile; they never widen it, and nothing is written.
    document = case.root / "janitor.json"
    document.write_text(json.dumps({"roles": ["maintenance"],
                                    "bounds": {"max_wall_ms": 60_000, "max_items": 50}}))
    before = case.flow("workers", "list")["workers"]
    for flags, needle in (
        (["--role", "tasks"], "WORKER_PROFILE_WIDENED: role tasks is not held"),
        (["--max-wall", "2m"], "max_wall_ms 120000 is above"),
        (["--max-items", "51"], "max_items 51 is above"),
    ):
        case.journey.command(
            f"widen {flags}",
            [case.journey.flow, "worker", "--profile", case.profile, "--idle-exit", "1",
             "--profile-document", document, *flags],
            code=2, error=needle,
        )
    require(case.flow("workers", "list")["workers"] == before, "a refused profile wrote a worker")
    narrowed, event = case.worker("narrowed", "--profile-document", document, "--role",
                                  "maintenance:workers.reap", "--max-wall", "30")
    inspected = case.flow("workers", "inspect", narrowed)
    require(inspected["profile"]["roles"] == ["maintenance:workers.reap"]
            and inspected["profile"]["bounds"] == {"max_items": 50, "max_wall_ms": 30_000}
            and event["claimed"] == 0, f"narrowed profile: {inspected['profile']} {event}")


def dump(case):
    """Every row of the deployment, in a stable order."""
    if case.postgres:
        return case.journey.command("pg_dump", [
            *case.journey.docker, "exec", case.journey.name, "pg_dump", "-h", "/run/rustflow",
            "-U", "postgres", "-d", "roles", "--data-only", "--schema", "rf_target",
            "--no-owner"])
    connection = sqlite3.connect(case.root / "project" / ".rflow" / "shared.db")
    try:
        return "\n".join(connection.iterdump())
    finally:
        connection.close()


def run_target(case):
    # 6. The single scheduled-job command on a project target.
    project = case.root / "project"
    (project / "flows").mkdir(parents=True)
    if case.postgres:
        # A deployment of its own, initialized as an operator would.
        backend = json.dumps({"postgres": {"url": case.url, "schema": "rf_target"}})
        profile = case.root / "target.json"
        profile.write_text(json.dumps({"version": 1, "backend": "postgres", "url": case.url,
                                       "schema": "rf_target", "namespace": "roles"}))
        profile.chmod(0o600)
        case.journey.command("deploy init", [case.journey.flow, "deploy", "init",
                                             "--profile", profile])
    else:
        backend = "{sqlite: .rflow/shared.db}"
    (project / "rflow_project.yml").write_text(PROJECT.format(backend=backend))
    (project / "flows" / "orders.py").write_text(SOURCE)
    run = [case.journey.flow, "run", "--target", "shared"]

    def scheduled(label, *args):
        stdout = case.journey.command(label, [*run, *args], cwd=project)
        return [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]

    if not case.postgres:
        # The first scheduled job initializes the SQLite target.
        (project / ".rflow").mkdir()
    # It also applies the project, which a run otherwise refuses
    # (PROJECT_NOT_APPLIED).
    lines = scheduled("first run --target", "orders", "--run-id", "nightly", "--apply")
    submitted = next(line for line in lines if "action" in line)
    exited = next(line for line in lines if line.get("event") == "exited")
    # PostgreSQL workers do the maintenance that deletes on their own; a
    # SQLite target's do not (`auto-maintenance` is derived off).
    kinds = [step["kind"] for step in exited["maintenance"]]
    require(submitted["action"] == "started" and exited["exit"] == "idle"
            and exited["claimed"] == exited["succeeded"] == 3
            and (kinds[:1] == ["workers.reap"] if case.postgres else "workers.reap" not in kinds),
            f"first run --target: {submitted} {exited}")
    before = dump(case)
    lines = scheduled("second run --target", "orders", "--run-id", "nightly")
    submitted = next(line for line in lines if "action" in line)
    exited = next(line for line in lines if line.get("event") == "exited")
    require(submitted["action"] == "replayed" and exited["exit"] == "no_work"
            and exited["registered"] is False, f"second run --target: {submitted} {exited}")
    lines = scheduled("run --target without a flow")
    exited = next(line for line in lines if line.get("event") == "exited")
    require(exited["exit"] == "no_work", f"run --target alone: {exited}")
    require(dump(case) == before, "a repeated run --target wrote rows")


def run(journey, postgres):
    case = Case(journey, postgres)
    role_guard(case)
    if not postgres:
        bounds(case)
    run_target(case)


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
        with tempfile.TemporaryDirectory(prefix="rf-roles-") as temp:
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
        print(f"FAIL installed worker roles ({backend}): {error!r}", file=sys.stderr)
        return 1
    print(f"PASS installed worker roles ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
