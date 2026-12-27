"""Workers of a shared deployment take its maintenance jobs, and
``workers.reap`` removes the registrations nobody uses any more.

    python3 -B tests/installed/maintenance_jobs.py WHEEL [--postgres]

From a fresh venv with the wheel installed, through the installed ``rflow``,
on a SQLite profile or (``--postgres``) a disposable socket-only PostgreSQL
16.4 profile (the SQLite deployment applies ``auto-maintenance: true``, as a
SQLite target's workers delete nothing on their own):

1. after 20 idle worker starts and a database clock past the idle age (the
   test-only ``rflow worker --reap-idle-ms`` option shortens it), one further
   worker start leaves only the workers that have attempts or are live, and
   ``workers list`` shows the same;
2. a worker with an attempt is never reaped, and the schema refuses to
   delete it (or any attempt) directly;
3. of two workers started together exactly one claims the job; while it
   holds the job, ``maintenance status`` shows it leased to that worker and
   the other worker exits without a claim;
4. a worker that claimed and stopped before completing loses the job when
   the lease ends on the database clock: the next worker completes it under
   a higher epoch, and the first worker's late completion is refused and
   changes nothing;
5. ``rflow maintenance status --json`` reports the last success, the items
   removed (the sum of what the workers report) and the next due time, and
   lists every maintenance kind, the kinds without a step never claimed;
6. a worker started with ``--no-maintenance`` claims no job.

The pause of case 3 and 4 is the test-only ordering hook
``--maintenance-hold-file``; every wait polls a condition, bounded by the
workers that can make it true.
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
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

REAP_IDLE_MS = 8_000
# Every maintenance kind has its job from init; these have a step.
KINDS = ["artifacts.sweep", "catalog.export", "contracts.generate", "history.compact",
         "history.export", "lineage.emit", "retention.automation", "retention.runs",
         "retention.values", "workers.reap"]
STEPS = {"artifacts.sweep", "catalog.export", "history.export", "lineage.emit",
         "retention.automation", "retention.runs", "retention.values", "workers.reap"}
# Steps with no work here: no catalog, history or lineage destination, no
# value or automation retention rule and no orphan sweep is applied.
IDLE = {"artifacts.sweep", "catalog.export", "history.export", "lineage.emit",
        "retention.automation", "retention.values"}
AUTOMATIC = """\
version: 1
name: maint
default-target: dev
targets:
  dev:
    backend: {{sqlite: {db}}}
    auto-maintenance: true
"""
SOURCE = """\
from rflow.local import task


@task()
def only():
    return 1
"""


class Worker:
    """One ``rflow worker`` process; its JSON events go to its own file."""

    def __init__(self, case, name, *extra, maintenance=True, reap=True, wait=True):
        self.case, self.name = case, name
        directory = case.root / "workers" / name
        directory.mkdir(parents=True)
        self.output = (directory / "worker.out").open("w+b")
        options = ["--idle-exit", "1"]
        if not maintenance:
            options += ["--no-maintenance"]
        elif reap:
            options += ["--reap-idle-ms", str(REAP_IDLE_MS)]
        self.process = subprocess.Popen(
            [case.journey.flow, "worker", "--profile", case.profile, "--logical-id", name,
             *options, *extra],
            cwd=directory, env=case.journey.env, stdin=subprocess.DEVNULL,
            stdout=self.output, stderr=subprocess.STDOUT, start_new_session=True,
        )
        case.started.append(self)
        self.incarnation = None
        if wait:
            self.registered()

    def registered(self):
        self.incarnation = self.event("registered")["incarnation"]
        return self

    def events(self):
        self.output.flush()
        self.output.seek(0)
        found = []
        for line in self.output.read().decode("utf-8", errors="replace").splitlines():
            try:
                value = json.loads(line)
            except ValueError:
                continue
            if isinstance(value, dict) and "event" in value:
                found.append(value)
        return found

    def event(self, kind):
        """The first `kind` event, bounded by the worker's own exit."""
        while True:
            ended = self.process.poll() is not None
            for event in self.events():
                if event["event"] == kind:
                    return event
            if ended:
                break
            time.sleep(0.05)
        self.output.seek(0)
        raise AssertionError(f"{self.name}: no {kind} event: {self.output.read()[-2000:]!r}")

    def exited(self):
        code = self.process.wait()  # bounded by --idle-exit
        event = self.event("exited")
        require(code == 0, f"{self.name}: exit code {code}: {event}")
        self.case.removed += sum(len(step["items"]) for step in event["maintenance"]
                                 if not step["refused"])
        return event


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "maintenance"
        self.root.mkdir()
        self.started, self.removed = [], 0
        self.profile = self.root / "profile.json"
        if postgres:
            journey.sql("postgres", "CREATE DATABASE maintenance")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/maintenance"
            fields = {"backend": "postgres", "url": url, "schema": "rf_maint",
                      "namespace": "maint"}
        else:
            fields = {"backend": "sqlite", "path": str(self.root / "deployment.db"),
                      "namespace": "maint"}
        self.profile.write_text(json.dumps({"version": 1, **fields}))
        self.profile.chmod(0o600)

    def automatic(self):
        """A SQLite target's workers delete only when it says so: apply
        ``auto-maintenance: true`` (a PostgreSQL target does by default)."""
        project = self.root / "project"
        project.mkdir()
        (project / "rflow_project.yml").write_text(AUTOMATIC.format(
            db=json.dumps(str(self.root / "deployment.db"))))
        plan = self.root / "plan.json"
        for args in (("plan", "--out", plan), ("apply", plan)):
            self.journey.command(f"project {args[0]}",
                                 [self.journey.flow, "project", *args, "--json"], cwd=project)

    def flow(self, *args, code=0):
        stdout = self.journey.command(
            f"flow {' '.join(args[:2])}",
            [self.journey.flow, *args, "--profile", self.profile], code=code,
        )
        return json.loads(stdout) if code == 0 and stdout.strip() else None

    def status(self):
        status = self.flow("maintenance", "status", "--json")
        kinds = [job["kind"] for job in status["jobs"]]
        require(status["version"] == 1 and kinds == KINDS, f"status: {status}")
        # A kind without a step, or without work, is listed and never claimed.
        for other in status["jobs"]:
            require(other["implemented"] == (other["kind"] in STEPS)
                    and (other["kind"] in STEPS - IDLE
                         or (other["epoch"] == 0 and not other["due"])),
                    f"job {other}")
        job = next(job for job in status["jobs"] if job["kind"] == "workers.reap")
        require(job["scope"] == "deployment", f"job identity: {job}")
        return status["now_ms"], job

    def workers(self):
        listed = self.flow("workers", "list")
        require(listed["next"] is None, "one page of workers")
        return {row["incarnation"]: row for row in listed["workers"]}

    def wait(self, what, predicate, *workers):
        """Poll `predicate`; when `workers` are named, fail once all exited."""
        while True:
            ended = bool(workers) and all(w.process.poll() is not None for w in workers)
            value = predicate()
            if value:
                return value
            require(not ended, f"every worker exited before {what}")
            time.sleep(0.1)

    def wait_due(self):
        return self.wait("the job is due", lambda: self.status()[1]["due"]
                         and self.status()[1]["state"] == "idle")

    def forbidden_delete(self, table, column, value):
        """A direct delete the schema must refuse."""
        statement = f"DELETE FROM {table} WHERE {column} = '{value}'"
        if self.postgres:
            self.journey.command(
                f"delete from {table}",
                [*self.journey.docker, "exec", self.journey.name, "psql", "-h", "/run/rustflow",
                 "-U", "postgres", "-d", "maintenance", "-XAt", "-v", "ON_ERROR_STOP=1",
                 "-c", statement.replace("FROM ", "FROM rf_maint.")],
                code=1, error="rejected",
            )
            return
        connection = sqlite3.connect(self.root / "deployment.db")
        try:
            connection.execute("PRAGMA busy_timeout = 30000")
            connection.execute(statement)
        except sqlite3.DatabaseError as error:
            require("rejected" in str(error), f"delete from {table}: {error}")
        else:
            raise AssertionError(f"the schema allowed DELETE FROM {table}")
        finally:
            connection.close()


def run(journey, postgres):
    case = Case(journey, postgres)
    case.flow("deploy", "init")
    if not postgres:
        case.automatic()
    now, job = case.status()
    # The job exists from init, due, never claimed.
    require(job["state"] == "idle" and job["epoch"] == 0 and job["lease"] is None
            and job["due"] and job["last_success_at_ms"] is None
            and job["items_removed"] == 0, f"initial job: {job}")

    # 6. --no-maintenance claims nothing, though the job is due.
    plain = Worker(case, "plain", maintenance=False)
    event = plain.exited()
    require(event["exit"] == "idle" and event["maintenance_checks"] == 0
            and event["maintenance"] == [], f"--no-maintenance worker: {event}")
    _, job = case.status()
    require(job["epoch"] == 0 and job["due"], f"--no-maintenance changed the job: {job}")

    # 2. A worker with an attempt.
    source = case.root / "flow.py"
    source.write_text(SOURCE)
    case.journey.command("deploy submit", [
        case.journey.flow, "deploy", "submit", source, "--run-id", "r1",
        "--profile", case.profile])
    ran = Worker(case, "ran")
    event = ran.exited()
    require(event["claimed"] == event["succeeded"] == 1, f"the attempt worker: {event}")

    # 1. Twenty idle starts, five at a time.
    idle = []
    for batch in range(4):
        group = [Worker(case, f"idle{batch * 5 + n}") for n in range(5)]
        for worker in group:
            require(worker.exited()["exit"] == "idle", f"{worker.name}: not idle")
        idle += group
    # Past the idle age of every registration on the database clock.
    seen = max(row["last_seen_at_ms"] for row in case.workers().values())
    case.wait("the idle age", lambda: case.status()[0] >= seen + REAP_IDLE_MS)
    case.wait_due()
    reaper = Worker(case, "reaper")
    event = reaper.exited()
    require(any(step["items"] for step in event["maintenance"]),
            f"the further worker reaped nothing: {event}")
    remaining = case.workers()
    require(set(remaining) == {ran.incarnation, reaper.incarnation},
            f"left after the reap: {sorted(row['logical_id'] for row in remaining.values())}")
    require(all(w.incarnation not in remaining for w in [plain, *idle]),
            "an idle registration survived")
    now, job = case.status()
    require(job["items_removed"] == case.removed == 21, f"items removed: {job} {case.removed}")

    # 2. The attempt holder stays past any idle age, and no direct delete works.
    case.forbidden_delete("worker", "incarnation", ran.incarnation)
    case.forbidden_delete("attempt", "worker_incarnation", ran.incarnation)
    require(ran.incarnation in case.workers(), "the attempt holder was deleted")

    # 3. Two workers together: exactly one claims, the other sees it leased.
    case.wait_due()
    holds = {name: case.root / f"hold-{name}" for name in ("left", "right")}
    pair = [Worker(case, name, "--lease-ms", "600000", "--maintenance-hold-file", holds[name],
                   wait=False) for name in holds]
    for worker in pair:
        worker.registered()
    claimed = case.wait("a claim", lambda: [
        w for w in pair if Path(f"{holds[w.name]}.claimed").exists()], *pair)
    require(len(claimed) == 1, "both workers claimed the job")
    holder = claimed[0]
    other = next(w for w in pair if w is not holder)
    event = other.exited()
    require(event["exit"] == "idle" and event["maintenance_checks"] >= 1
            and event["maintenance"] == [], f"the other worker claimed: {event}")
    require(not Path(f"{holds[other.name]}.claimed").exists(), "the other worker claimed")
    claim = json.loads(Path(f"{holds[holder.name]}.claimed").read_text())
    now, job = case.status()
    require(job["state"] == "leased" and job["lease"]["owner"] == holder.incarnation
            and not job["lease"]["expired"] and job["epoch"] == claim["epoch"],
            f"while held: {job} {claim}")
    holds[holder.name].touch()
    event = holder.exited()
    require([s["epoch"] for s in event["maintenance"]][:1] == [claim["epoch"]]
            and not event["maintenance"][0]["refused"], f"the holder: {event}")
    _, job = case.status()
    require(job["state"] == "idle" and job["lease"] is None
            and job["epoch"] >= claim["epoch"], f"after the hold: {job}")

    # 4. A claim whose worker stops past its lease.
    case.wait_due()
    hold = case.root / "hold-stopped"
    stopped = Worker(case, "stopped", "--lease-ms", "1000", "--maintenance-hold-file", hold)
    first = json.loads(case.wait("the claim", lambda: Path(f"{hold}.claimed").exists()
                                 and Path(f"{hold}.claimed").read_text(), stopped))
    case.wait("the lease to end", lambda: case.status()[1]["lease"]["expired"])
    # The default idle age: this step reaps nothing, so `stopped` stays.
    late = Worker(case, "late", reap=False)
    event = late.exited()
    steps = event["maintenance"]
    require(len(steps) >= 1 and steps[0]["epoch"] == first["epoch"] + 1
            and not steps[0]["refused"], f"the next worker: {event}")
    _, after = case.status()
    hold.touch()
    event = stopped.exited()
    require(event["maintenance"][:1] == [{"kind": "workers.reap", "epoch": first["epoch"],
                                          "items": [], "refused": True}],
            f"the late completion: {event}")
    now, job = case.status()
    require(job == after, f"a refused completion changed the job: {after} -> {job}")

    # 5. What the status reports.
    require(job["last_success_at_ms"] is not None and job["last_success_at_ms"] <= now
            and job["next_due_at_ms"] > job["last_success_at_ms"]
            and job["items_removed"] == case.removed
            and job["last_error"] is None, f"final status: {job} removed={case.removed}")
    inspected = case.flow("workers", "inspect", ran.incarnation)
    require(inspected["maintenance"] == [] and inspected["last_seen_at_ms"] > 0,
            f"workers inspect: {inspected}")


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
        with tempfile.TemporaryDirectory(prefix="rf-maint-") as temp:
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
    except (AssertionError, KeyError, OSError, ValueError, subprocess.TimeoutExpired) as error:
        print(f"FAIL installed maintenance jobs ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed maintenance jobs ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
