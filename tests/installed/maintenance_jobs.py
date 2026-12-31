"""Workers of a shared deployment take its maintenance jobs, and
``workers.reap`` removes the registrations nobody uses any more.

    python3 -B tests/installed/maintenance_jobs.py WHEEL [--postgres]

From a fresh venv with the wheel installed, through the installed ``rflow``,
on a SQLite profile or (``--postgres``) a disposable socket-only PostgreSQL
16.4 profile. ``rflow project plan`` and ``apply`` give the deployment its
maintenance settings: ``retention.workers.idle: 2s`` (the ``workers.reap``
idle age), ``maintenance.max-items: 5`` (the rows one step examines) and, on
SQLite, ``auto-maintenance: true`` (a SQLite target's workers delete nothing
on their own). The workers that set the scene start with
``--no-maintenance``, so the job stays due for the one that reaps:

1. after 20 idle worker starts and a database clock past the applied idle
   age, one further worker start removes them in steps of at most five
   items, and leaves only the workers that have attempts, own a domain or
   are live; ``workers list`` shows the same;
2. a worker with an attempt and a worker that owns a domain (``rflow policy
   publish``, ``rflow domains assign`` while it runs, then ``rflow workers
   drain``) are never reaped, past any idle age, and the schema refuses to delete them directly; a ``DELETE`` on
   every other non-empty table (listed read-only from ``sqlite_master`` or
   ``information_schema``) is refused too, and every table but the
   rebuildable hint tables has a delete guard (read from the same catalog);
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
6. a worker started with ``--no-maintenance`` claims no job;
7. with ``retention.workers.idle: forever`` applied, a worker drained with
   ``rflow workers drain`` is reaped by ``rflow maintenance run --job
   workers.reap`` while every other registration, though unseen past the
   earlier idle age, stays.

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

# The applied `retention.workers.idle` and `maintenance.max-items`.
IDLE = "2s"
IDLE_MS = 2_000
MAX_ITEMS = 5
# Rebuildable hints: the only tables without a delete guard.
HINTS = {"artifact_condemned", "limit_waiter", "propagation", "retention_pin"}
# Tables a delete is tried on in every run of this journey.
GUARDED = {"attempt", "deployment", "deployment_incarnation", "domain", "invocation",
           "maintenance_job", "plan", "resource", "run", "worker"}
# Every maintenance kind has its job from init; these have a step.
KINDS = ["artifacts.sweep", "catalog.export", "contracts.generate", "history.compact",
         "history.export", "lineage.emit", "lineage.import", "retention.automation",
         "retention.runs", "retention.values", "workers.reap"]
STEPS = {"artifacts.sweep", "catalog.export", "history.export", "lineage.emit",
         "lineage.import", "retention.automation", "retention.runs", "retention.values",
         "workers.reap"}
# Steps with no work here: no catalog, history or lineage destination, no
# lineage import, no value or automation retention rule and no orphan sweep
# is applied.
WITHOUT_WORK = {"artifacts.sweep", "catalog.export", "history.export", "lineage.emit",
                "lineage.import", "retention.automation", "retention.values"}
PROJECT = """\
version: 1
name: maint
default-target: dev
targets:
  dev:
    backend: {backend}
{auto}maintenance:
  max-items: {items}
retention:
  workers: {{idle: {idle}}}
"""
POLICY = {"domains": {"ledger": {"members": {"tasks": ["post"]}}}}
SOURCE = """\
from rflow.local import task


@task()
def only():
    return 1
"""


class Worker:
    """One ``rflow worker`` process; its JSON events go to its own file."""

    def __init__(self, case, name, *extra, maintenance=True, wait=True, idle_exit=True):
        self.case, self.name = case, name
        directory = case.root / "workers" / name
        directory.mkdir(parents=True)
        self.output = (directory / "worker.out").open("w+b")
        # Without an idle exit the worker runs until it is drained.
        options = ["--idle-exit", "1"] if idle_exit else []
        if not maintenance:
            options += ["--no-maintenance"]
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
        code = self.process.wait()  # bounded by --idle-exit or a drain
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
        self.started, self.removed, self.applied = [], 0, 0
        self.profile = self.root / "profile.json"
        if postgres:
            journey.sql("postgres", "CREATE DATABASE maintenance")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/maintenance"
            fields = {"backend": "postgres", "url": url, "schema": "rf_maint",
                      "namespace": "maint"}
            self.backend = f"{{postgres: {{url: {json.dumps(url)}, schema: rf_maint}}}}"
        else:
            fields = {"backend": "sqlite", "path": str(self.root / "deployment.db"),
                      "namespace": "maint"}
            self.backend = f"{{sqlite: {json.dumps(str(self.root / 'deployment.db'))}}}"
        self.profile.write_text(json.dumps({"version": 1, **fields}))
        self.profile.chmod(0o600)

    def apply(self, idle):
        """Plan and apply the project with the idle age `idle`. A SQLite
        target's workers delete only when it says so: it applies
        ``auto-maintenance: true`` (a PostgreSQL target does by default)."""
        project = self.root / "project"
        project.mkdir(exist_ok=True)
        auto = "" if self.postgres else "    auto-maintenance: true\n"
        (project / "rflow_project.yml").write_text(PROJECT.format(
            backend=self.backend, auto=auto, items=MAX_ITEMS, idle=idle))
        self.applied += 1
        plan = self.root / f"plan-{self.applied}.json"
        for args in (("plan", "--out", plan), ("apply", plan)):
            self.journey.command(f"project {args[0]}",
                                 [self.journey.flow, "project", *args, "--json"], cwd=project)
        shown = json.loads(self.journey.command(
            "project show", [self.journey.flow, "project", "show", "--json"], cwd=project))
        require(idle in json.dumps(shown), f"project show: no idle age {idle}: {shown}")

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
                    and (other["kind"] in STEPS - WITHOUT_WORK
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

    def psql(self, statement, code=0, error=None):
        return self.journey.command(
            f"psql {statement[:40]}",
            [*self.journey.docker, "exec", self.journey.name, "psql", "-h", "/run/rustflow",
             "-U", "postgres", "-d", "maintenance", "-XAt", "-v", "ON_ERROR_STOP=1",
             "-c", statement],
            code=code, error=error,
        )

    def tables(self):
        """Every engine table and its row count, read only."""
        if self.postgres:
            names = self.psql("SELECT table_name FROM information_schema.tables WHERE "
                              "table_schema = 'rf_maint' AND table_type = 'BASE TABLE' "
                              "ORDER BY table_name").split()
            return {name: int(self.psql(f'SELECT count(*) FROM rf_maint."{name}"'))
                    for name in names}
        uri = (self.root / "deployment.db").as_uri() + "?mode=ro"
        with sqlite3.connect(uri, uri=True) as connection:
            names = [row[0] for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' "
                "AND name NOT LIKE 'sqlite_%' ORDER BY name")]
            return {name: connection.execute(f'SELECT count(*) FROM "{name}"').fetchone()[0]
                    for name in names}

    def forbidden_delete(self, table, where=""):
        """A direct delete the schema must refuse; tried in a transaction
        that is rolled back, so an allowed delete changes nothing either."""
        statement = f'DELETE FROM "{table}"{where}'
        if self.postgres:
            self.psql(f"BEGIN; {statement.replace('FROM ', 'FROM rf_maint.')}; ROLLBACK",
                      code=1, error="rejected")
            return
        connection = sqlite3.connect(self.root / "deployment.db", isolation_level=None)
        try:
            connection.execute("PRAGMA busy_timeout = 30000")
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(statement)
        except sqlite3.DatabaseError as error:
            require("rejected" in str(error), f"delete from {table}: {error}")
        else:
            raise AssertionError(f"the schema allowed {statement}")
        finally:
            if connection.in_transaction:
                connection.execute("ROLLBACK")
            connection.close()

    def guarded(self):
        """The tables with a delete guard in the schema, read only."""
        if self.postgres:
            return set(self.psql(
                "SELECT DISTINCT event_object_table FROM information_schema.triggers WHERE "
                "trigger_schema = 'rf_maint' AND event_manipulation = 'DELETE'").split())
        uri = (self.root / "deployment.db").as_uri() + "?mode=ro"
        with sqlite3.connect(uri, uri=True) as connection:
            return {row[0] for row in connection.execute(
                "SELECT tbl_name FROM sqlite_master WHERE type = 'trigger' "
                "AND name = tbl_name || '_no_delete'")}

    def every_delete_refused(self, referenced):
        """A delete on every non-empty table but the hints is refused; on
        `worker`, of the referenced registrations."""
        counts = self.tables()
        # Every table but the hints has a guard, also the empty ones no
        # delete is tried on here.
        require(self.guarded() == set(counts) - HINTS,
                f"guards: {sorted(self.guarded() ^ (set(counts) - HINTS))}")
        exercised = []
        for table, rows in counts.items():
            if rows == 0 or table in HINTS:
                continue
            where = ""
            if table == "worker":
                where = " WHERE incarnation IN ({})".format(
                    ", ".join(f"'{incarnation}'" for incarnation in referenced))
            self.forbidden_delete(table, where)
            exercised.append(table)
        require(GUARDED <= set(exercised), f"not tried: {sorted(GUARDED - set(exercised))}")
        require(self.tables() == counts, "a refused delete changed a table")
        return exercised


def run(journey, postgres):
    case = Case(journey, postgres)
    case.flow("deploy", "init")
    case.apply(IDLE)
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

    # 2. A worker with an attempt, and a worker that owns a domain.
    source = case.root / "flow.py"
    source.write_text(SOURCE)
    case.journey.command("deploy submit", [
        case.journey.flow, "deploy", "submit", source, "--run-id", "r1",
        "--profile", case.profile])
    ran = Worker(case, "ran", maintenance=False)
    event = ran.exited()
    require(event["claimed"] == event["succeeded"] == 1, f"the attempt worker: {event}")
    # A domain is assigned only to a live worker (an exited one is refused
    # WORKER_NOT_ADMITTING), so the owner runs until it is assigned and
    # then drained: a drained owner is still never reaped.
    owner = Worker(case, "owner", maintenance=False, idle_exit=False)
    policy = case.root / "policy.json"
    policy.write_text(json.dumps(POLICY))
    published = case.flow("policy", "publish", str(policy), "--override-project")
    require(not published["replayed"], f"policy publish: {published}")
    assigned = case.flow("domains", "assign", "ledger", "--owner", owner.incarnation)
    require(assigned["owner"] == owner.incarnation, f"domains assign: {assigned}")
    request = case.flow("workers", "drain", owner.incarnation)
    require(request["found"] and request["drain_requested_at_ms"], f"owner drain: {request}")
    event = owner.exited()
    require(event["exit"] == "drained", f"the owner: {event}")

    # 1. Twenty idle starts, five at a time; none of them claims the job.
    idle = []
    for batch in range(4):
        group = [Worker(case, f"idle{batch * 5 + n}", maintenance=False) for n in range(5)]
        for worker in group:
            require(worker.exited()["exit"] == "idle", f"{worker.name}: not idle")
        idle += group
    _, job = case.status()
    require(job["epoch"] == 0, f"a --no-maintenance worker claimed: {job}")
    # Past the applied idle age of every registration on the database clock.
    seen = max(row["last_seen_at_ms"] for row in case.workers().values())
    case.wait("the idle age", lambda: case.status()[0] >= seen + IDLE_MS)
    reaper = Worker(case, "reaper")
    event = reaper.exited()
    steps = [step for step in event["maintenance"] if step["kind"] == "workers.reap"]
    sizes = [len(step["items"]) for step in steps]
    # 21 registrations, at most five a step: at least five steps.
    require(not any(step["refused"] for step in steps) and sum(sizes) == 21
            and max(sizes) <= MAX_ITEMS and len(steps) >= 5,
            f"the reap was not in bounded batches: {sizes} {event}")
    print(f"reaped in steps of {sizes} items")
    remaining = case.workers()
    require(set(remaining) == {ran.incarnation, owner.incarnation, reaper.incarnation},
            f"left after the reap: {sorted(row['logical_id'] for row in remaining.values())}")
    require(all(w.incarnation not in remaining for w in [plain, *idle]),
            "an idle registration survived")
    now, job = case.status()
    require(job["items_removed"] == case.removed == 21, f"items removed: {job} {case.removed}")

    # 2. The attempt holder and the domain owner stay past any idle age, and
    # no direct delete works, on them or on any other table.
    case.forbidden_delete("worker", f" WHERE incarnation = '{ran.incarnation}'")
    case.forbidden_delete("worker", f" WHERE incarnation = '{owner.incarnation}'")
    case.forbidden_delete("attempt", f" WHERE worker_incarnation = '{ran.incarnation}'")
    exercised = case.every_delete_refused([ran.incarnation, owner.incarnation])
    print(f"delete refused on {len(exercised)} tables: {' '.join(exercised)}")
    require({ran.incarnation, owner.incarnation} <= set(case.workers()),
            "a referenced registration was deleted")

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

    # 4. A claim whose worker stops past its lease. From here no
    # registration is unseen for long enough: the idle age is `forever`.
    case.wait_due()
    case.apply("forever")
    domains = case.flow("domains", "list")["domains"]
    require([(d["name"], d["owner"]) for d in domains] == [("ledger", owner.incarnation)],
            f"the domain after the apply: {domains}")
    hold = case.root / "hold-stopped"
    stopped = Worker(case, "stopped", "--lease-ms", "1000", "--maintenance-hold-file", hold)
    first = json.loads(case.wait("the claim", lambda: Path(f"{hold}.claimed").exists()
                                 and Path(f"{hold}.claimed").read_text(), stopped))
    case.wait("the lease to end", lambda: case.status()[1]["lease"]["expired"])
    late = Worker(case, "late")
    event = late.exited()
    steps = event["maintenance"]
    require(len(steps) >= 1 and steps[0]["epoch"] == first["epoch"] + 1
            and not steps[0]["refused"] and steps[0]["items"] == [],
            f"the next worker: {event}")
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

    # 7. A drained registration goes while the idle age keeps the others.
    drained = Worker(case, "drained", maintenance=False)
    drained.exited()
    request = case.flow("workers", "drain", drained.incarnation)
    require(request["found"] and request["drain_requested_at_ms"], f"drain: {request}")
    referenced = {ran.incarnation, owner.incarnation, drained.incarnation}

    def unseen():
        clock = case.status()[0]
        return [row["logical_id"] for row in case.workers().values()
                if row["incarnation"] not in referenced
                and clock - row["last_seen_at_ms"] >= IDLE_MS]

    stale = case.wait(f"an unreferenced registration unseen past {IDLE}", unseen)
    before = case.workers()
    reaped = case.flow("maintenance", "run", "--job", "workers.reap", "--json")
    jobs = {entry["kind"]: entry for entry in reaped["jobs"]}
    require(jobs["workers.reap"]["removed"] == [drained.incarnation]
            and not jobs["workers.reap"]["more"], f"maintenance run: {reaped}")
    left = case.workers()
    require(set(left) == (set(before) - {drained.incarnation}) | {reaped["worker"]},
            f"after the drained reap: {sorted(row['logical_id'] for row in left.values())}")
    print(f"drained reaped; kept though unseen past {IDLE}: {' '.join(sorted(stale))}")
    _, job = case.status()
    require(job["items_removed"] == case.removed + 1, f"items after maintenance run: {job}")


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
    except (AssertionError, KeyError, OSError, ValueError) as error:
        print(f"FAIL installed maintenance jobs ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed maintenance jobs ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
