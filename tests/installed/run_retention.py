"""Run retention on a shared deployment, from an exact installed wheel.

    python3 -B tests/installed/run_retention.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey writes a project whose
``retention.runs`` keeps the last two runs, with ``maintenance.max-items: 4``
so one removal takes several transactions, and applies it with ``flow
project apply`` to a SQLite deployment or (``--postgres``) a disposable
socket-only PostgreSQL 16.4 deployment. Through the installed ``rflow``:

1. with ``keep-last: 2``, five finished runs of one flow leave two runs and
   three ``removed`` tombstones; the flow changes after the third run, and
   without a ``retention.plans`` rule the plan revision only the removed
   runs used survives;
2. ``rflow retention explain`` names why each run stays: ``keep_last``,
   ``pinned`` (``rflow retention pin``), ``unfinished_task``, and
   ``held_task`` with ``open_hold`` for a run whose worker was killed, with
   ``active_reservation`` for the reserved write scope of its partitioned
   task (also while it is dispatched), and ``deferred_task`` for a run whose
   checkpoint task deferred (``deferral="checkpoint_v1"``) and waits for its
   wake; a pinned run stays until ``rflow retention unpin``;
3. (SQLite, last) a parent run bound by a retained linked rerun (``flow
   rerun --parent``) is kept with ``linked_rerun`` while an older run goes;
4. a worker killed during a removal leaves ``expiring`` tombstones; while
   they are expiring ``rflow deploy inspect`` and ``retention explain``
   answer from the tombstone, never from the remaining rows; the next
   worker finishes the removal;
5. resubmitting a removed run id answers ``RUN_EXPIRED`` and creates
   nothing;
6. a policy loosened (``keep-last: 10`` applied) between a worker's claim
   of ``retention.runs`` and its step keeps every run;
7. a direct ``DELETE`` on ``attempt`` of a run without an ``expiring``
   tombstone is refused by the schema;
8. (PC-06) with ``retention.plans: {keep-last: 1}`` applied, the next
   ``retention.runs`` pass removes the revision only removed runs used and
   keeps the one the retained runs use.

Pauses use the test-only ordering hooks ``--maintenance-hold-file`` and
``--maintenance-hold-step`` and the test-only ``--retention-interval-ms``;
every wait polls a condition, bounded by the processes that can make it
true.
"""

import argparse
import json
import os
import shutil
import signal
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

SCHEMA = "rf_keep"
DATABASE = "retention"
PASSWORD = "rflow-retention-password-never-in-a-plan"
PROJECT = """\
version: 1
name: keep
default-target: dev
targets:
  dev:
    backend: {backend}
maintenance:
  max-items: 4
retention:
  runs: {{keep-last: {keep_last}}}
{plans}"""
DAILY = """\
from rflow.local import task


@task
def first():
    return 1


@task(inputs={{"x": "first"}})
def second(x):
    return x + {step}
"""
# Only an attempt that starts while STALL exists stalls; the journey removes
# it once the holder is killed.
# Its one daily partition is a write scope the attempt reserves while it is
# dispatched and keeps while it is held.
STUCK = """\
import time
from pathlib import Path

from rflow.local import asset, daily, partition_keys, task

STALL = Path({stall!r})
STARTED = Path({started!r})
DAYS = asset("keep:days", partitions=daily(), start="2026-01-01")


@task(assets=["keep:days"], record_assets=True)
def body():
    if STALL.exists():
        STARTED.write_text("started")
        while STALL.exists():
            time.sleep(1)
    return {{key: 1 for key in partition_keys(DAYS)}}
"""
# A checkpoint task that defers for an hour: its run stays deferred while
# the journey runs.
WAITS = """\
from rflow.local import defer, task


@task(deferral="checkpoint_v1")
def later(*, checkpoint):
    if checkpoint is None:
        return defer(delay_ms=3_600_000, checkpoint=b"later")
    return 1
"""
# Retention steps only: these workers claim no task and no other job.
RETAIN = ("--role", "maintenance:retention.runs", "--retention-interval-ms", "1")


class Worker:
    """One ``rflow worker`` process; its JSON events go to its own file."""

    def __init__(self, case, name, *extra):
        self.case, self.name = case, name
        directory = case.root / "workers" / name
        directory.mkdir(parents=True)
        self.output = (directory / "worker.out").open("w+b")
        self.process = subprocess.Popen(
            [case.journey.flow, "worker", "--profile", case.profile, "--logical-id", name,
             "--idle-exit", "1", *extra],
            cwd=directory, env=case.env, stdin=subprocess.DEVNULL,
            stdout=self.output, stderr=subprocess.STDOUT, start_new_session=True,
        )
        case.started.append(self)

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

    def exited(self):
        code = self.process.wait()  # bounded by --idle-exit
        events = [e for e in self.events() if e["event"] == "exited"]
        self.output.seek(0)
        require(code == 0 and len(events) == 1,
                f"{self.name}: exit {code}: {self.output.read()[-2000:]!r}")
        return events[0]

    def kill(self):
        try:
            os.killpg(self.process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass  # the whole group has already exited
        self.process.wait()


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "retention"
        self.project = self.root / "project"
        (self.project / "flows").mkdir(parents=True)
        self.empty = self.root / "empty"
        self.empty.mkdir()
        self.started = []
        self.profile = self.root / "profile.json"
        self.env = {**journey.env, "RFLOW_PASSWORD": PASSWORD}
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            fields = {"backend": "postgres", "url": url, "schema": SCHEMA}
            self.backend = (f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}, "
                            "password: {env: RFLOW_PASSWORD}}}")
        else:
            self.database = self.root / "deployment.db"
            fields = {"backend": "sqlite", "path": str(self.database)}
            # Workers delete on a SQLite target only when it says so.
            self.backend = (f"{{sqlite: {json.dumps(str(self.database))}}}"
                            "\n    auto-maintenance: true")
        self.profile.write_text(json.dumps({"version": 1, "namespace": "keep", **fields}))
        self.profile.chmod(0o600)
        self.started_marker = self.root / "stuck.started"
        self.stall = self.root / "stuck.stall"
        self.daily(1)
        (self.project / "flows" / "stuck.py").write_text(
            STUCK.format(stall=str(self.stall), started=str(self.started_marker)))
        (self.project / "flows" / "waits.py").write_text(WAITS)
        self.plans = 0

    def daily(self, step):
        """Write the `daily` flow; another `step` is another plan revision."""
        (self.project / "flows" / "daily.py").write_text(DAILY.format(step=step))

    def apply(self, keep_last, plans=None):
        (self.project / "rflow_project.yml").write_text(PROJECT.format(
            backend=self.backend, keep_last=keep_last,
            plans=f"  plans: {plans}\n" if plans else ""))
        self.plans += 1
        out = self.root / f"plan-{self.plans}.json"
        self.journey.command("project plan", [self.journey.flow, "project", "plan", "--out", out,
                                              "--json"], cwd=self.project, env=self.env)
        stdout = self.journey.command("project apply", [self.journey.flow, "project", "apply",
                                                        out, "--json"],
                                      cwd=self.project, env=self.env)
        return json.loads(stdout)

    def flow(self, *args, code=0, error=None):
        stdout = self.journey.command(
            f"flow {' '.join(str(a) for a in args[:2])}",
            [self.journey.flow, *args, "--profile", self.profile],
            cwd=self.empty, env=self.env, code=code, error=error)
        return json.loads(stdout) if code == 0 and stdout.strip() else None

    def explain(self, run=None):
        report = self.flow("retention", "explain", *([run] if run else []), "--json")
        require(report["version"] == 1, f"explain: {report}")
        return report if run is None else report["runs"][0]

    def states(self):
        return {row["run"]: (row["state"], row["reasons"]) for row in self.explain()["runs"]}

    def inspect(self, run):
        return self.flow("deploy", "inspect", "--run-id", run)

    def job(self):
        status = self.flow("maintenance", "status", "--json")
        return status["now_ms"], next(job for job in status["jobs"]
                                      if job["kind"] == "retention.runs")

    def wait(self, what, predicate, *processes):
        """Poll `predicate`; fail once every named process has exited."""
        while True:
            ended = bool(processes) and all(p.process.poll() is not None for p in processes)
            value = predicate()
            if value:
                return value
            require(not ended, f"every process exited before {what}")
            time.sleep(0.1)

    def query(self, statement):
        """One row of one SQL query against the deployment."""
        if self.postgres:
            stdout = self.journey.sql(DATABASE, statement.replace("FROM ", f"FROM {SCHEMA}."))
            return tuple(stdout.strip().split("|"))
        connection = sqlite3.connect(self.database)
        try:
            return tuple(str(v) for v in connection.execute(statement).fetchone())
        finally:
            connection.close()

    def forbidden_delete(self, table, run):
        statement = f"DELETE FROM {table} WHERE run = '{run}'"
        if self.postgres:
            self.journey.command(
                f"delete from {table}",
                [*self.journey.docker, "exec", self.journey.name, "psql", "-h", "/run/rustflow",
                 "-U", "postgres", "-d", DATABASE, "-XAt", "-v", "ON_ERROR_STOP=1",
                 "-c", statement.replace("FROM ", f"FROM {SCHEMA}.")],
                code=1, error="delete rejected",
            )
            return
        connection = sqlite3.connect(self.database)
        try:
            connection.execute("PRAGMA busy_timeout = 30000")
            connection.execute(statement)
        except sqlite3.DatabaseError as error:
            require("delete rejected" in str(error), f"delete from {table}: {error}")
        else:
            raise AssertionError(f"the schema allowed DELETE FROM {table}")
        finally:
            connection.close()


def run(journey, postgres):
    case = Case(journey, postgres)
    try:
        steps(case, journey, postgres)
    finally:
        for worker in case.started:
            if worker.process.poll() is None:
                worker.kill()


def steps(case, journey, postgres):
    case.flow("deploy", "init")
    applied = case.apply(2)
    require(applied["generation"] == 1, f"apply: {applied}")

    # Five finished runs of `daily`, then one that cannot finish. r1 to r3
    # run the first revision of `daily`, r4 and r5 a changed one, so only
    # removed runs will use the first.
    for n in range(1, 6):
        if n == 4:
            case.daily(2)
            require(case.apply(2)["generation"] == 2, "the changed flow is applied")
        case.flow("deploy", "submit", "--flow", "daily", "--run-id", f"r{n}")
    old, new = (case.query(f"SELECT revision FROM run WHERE run = '{run_id}'")[0]
                for run_id in ("r1", "r4"))
    require(old != new and case.query("SELECT revision FROM run WHERE run = 'r3'") == (old,)
            and case.query("SELECT revision FROM run WHERE run = 'r5'") == (new,),
            f"the runs' revisions: {old} {new}")
    worker = Worker(case, "tasks", "--no-maintenance")
    require(worker.exited()["succeeded"] == 10, "five runs of two tasks")

    # 2. A killed worker's task is held with an open hold; its partition's
    # write scope stays reserved.
    case.flow("deploy", "submit", "--flow", "stuck", "--run-id", "held", "--partition",
              "2026-01-02")
    case.stall.write_text("")
    holder = Worker(case, "holder", "--no-maintenance", "--lease-ms", "1000")

    def holds():
        return [h for h in case.flow("recovery", "list")["holds"] if h["run"] == "held"]

    # Under load the short lease may lapse before the body starts; the
    # attempt is then held just as if it had been killed inside its body.
    case.wait("the stuck body", lambda: case.started_marker.exists() or holds(), holder)
    # Dispatched (or, under load, already held): the reservation keeps it.
    view = case.explain("held")
    require(view["state"] == "kept" and "active_reservation" in view["reasons"]
            and ("unfinished_task" in view["reasons"] or "held_task" in view["reasons"]),
            f"explain held while dispatched: {view}")
    require(case.query("SELECT count(*) FROM reservation WHERE run = 'held'"
                       " AND state IN ('reserved', 'held')") == ("1",), "no reservation")
    holder.kill()
    case.stall.unlink()
    recovered = []

    def held():
        # A live worker finds the expired lease and holds the task.
        if holds():
            return True
        recovered.append(Worker(case, f"recover{len(recovered)}", "--no-maintenance"))
        recovered[-1].exited()
        return False

    case.wait("the hold", held)
    # A deferred task keeps its run (`waiting` sorts after the daily runs, so
    # each mark page below examines the same runs). The worker runs the first
    # segment, which defers for an hour, and exits idle; `open` is submitted
    # after it, so no worker runs it.
    case.flow("deploy", "submit", "--flow", "waits", "--run-id", "waiting")
    Worker(case, "deferrer", "--no-maintenance").exited()
    require(case.inspect("waiting")["tasks"]["later"]["state"] == "deferred",
            f"the deferral: {case.inspect('waiting')}")
    case.flow("deploy", "submit", "--flow", "daily", "--run-id", "open")
    revisions = case.query("SELECT count(*) FROM plan")

    case.flow("retention", "pin", "r1", "--reason", "audit")

    states = case.states()
    expected = {
        "r1": ("kept", ["pinned"]),
        "r2": ("due", ["keep_last"]),
        "r3": ("due", ["keep_last"]),
        "r4": ("kept", ["keep_last"]),
        "r5": ("kept", ["keep_last"]),
        "open": ("kept", ["unfinished_task"]),
        "held": ("kept", ["held_task", "open_hold", "active_reservation"]),
        "waiting": ("kept", ["deferred_task"]),
    }
    for run_id, want in expected.items():
        require(states.get(run_id) == want, f"explain {run_id}: {states.get(run_id)} != {want}: {states}")

    # 6. Loosened between the claim and the step: nothing is marked.
    hold = case.root / "hold-loosen"
    loosen = Worker(case, "loosen", *RETAIN, "--lease-ms", "600000",
                    "--maintenance-hold-file", hold)
    claim = json.loads(case.wait("the claim", lambda: Path(f"{hold}.claimed").exists()
                                 and Path(f"{hold}.claimed").read_text(), loosen))
    require(claim["kind"] == "retention.runs", f"claim: {claim}")
    case.apply(10)
    hold.touch()
    loosen.exited()
    require(case.explain("r2")["state"] == "kept" and case.query(
        "SELECT count(*) FROM run_tombstone") == ("0",), "a loosened policy removed a run")
    case.apply(2)

    # 7. No tombstone: the schema refuses a direct delete.
    case.forbidden_delete("attempt", "r2")
    case.forbidden_delete("invocation", "r4")

    # 4. Killed mid-removal: a worker bounded to two items marks (claim 1)
    # and takes one bounded delete (claim 2) on the default lease; then a
    # worker is stopped before the third step completes. Only that held
    # claim has the short lease: a step that outlives its lease under load
    # is refused, and the removal would not be under way.
    begun = [(s["kind"], s["refused"]) for s in Worker(case, "begin", *RETAIN, "--max-items",
                                                        "2").exited()["maintenance"]]
    require(begun == [("retention.runs", False)] * 2, f"the first two steps: {begun}")
    hold = case.root / "hold-kill"
    killed = Worker(case, "killed", *RETAIN, "--lease-ms", "1000",
                    "--maintenance-hold-file", hold)
    case.wait("the third claim", lambda: Path(f"{hold}.claimed").exists(), killed)
    killed.kill()
    # A mark step examines one page of `max-items` runs, so r2 (the first
    # removable run in run order) is expiring and r3 may still be due.
    expiring = [run_id for run_id in ("r2", "r3") if case.explain(run_id)["state"] == "expiring"]
    require(expiring[:1] == ["r2"], f"expiring after the kill: {expiring}")
    for run_id in expiring:
        view = case.explain(run_id)
        require(view["tombstone"]["state"] == "expiring", f"explain {run_id}: {view}")
        report = case.inspect(run_id)
        require(report["state"] == "expiring" and "tasks" not in report
                and report["task_count"] == 2, f"inspect {run_id} while expiring: {report}")
    left = case.query("SELECT count(*) FROM attempt WHERE run = 'r2'")
    events = case.query("SELECT count(*) FROM event_outbox WHERE run = 'r2'")
    require(int(events[0]) < 8 or int(left[0]) < 2, f"nothing of r2 was deleted: {left} {events}")
    case.wait("the lease to end", lambda: case.job()[1]["lease"] is None
              or case.job()[1]["lease"]["expired"])
    finisher = Worker(case, "finisher", *RETAIN)
    removed = [item for step in finisher.exited()["maintenance"] for item in step["items"]]
    require(removed == ["r2", "r3"], f"the finisher removed {removed}")

    # 2. Unpinned, the oldest run goes too.
    case.flow("retention", "unpin", "r1")
    last = Worker(case, "last", *RETAIN)
    removed = [item for step in last.exited()["maintenance"] for item in step["items"]]
    require(removed == ["r1"], f"after unpin: {removed}")

    # 1. Two runs and three tombstones of `daily`; the revision survives.
    for run_id in ("r1", "r2", "r3"):
        view = case.explain(run_id)
        tombstone = view["tombstone"]
        require(view["state"] == "removed" and tombstone["outcome"] == "succeeded"
                and tombstone["rule"] == "keep_last" and tombstone["tasks"] == 2
                and tombstone["removed_at_ms"] is not None, f"tombstone {run_id}: {view}")
        require(case.inspect(run_id)["state"] == "removed", f"inspect {run_id}")
        for table in ("run", "invocation", "attempt", "event_outbox"):
            require(case.query(f"SELECT count(*) FROM {table} WHERE run = '{run_id}'")
                    == ("0",), f"{table} rows of {run_id} remain")
    require(case.query("SELECT count(*) FROM run_tombstone WHERE state = 'removed'")
            == ("3",), "three tombstones")
    for run_id in ("r4", "r5"):
        require(case.inspect(run_id)["state"] == "succeeded", f"{run_id} is retained")
    require(case.query("SELECT count(*) FROM plan") == revisions, "a plan revision was removed")
    require(case.query(f"SELECT count(*) FROM plan WHERE revision = '{old}'") == ("1",)
            and case.query(f"SELECT count(*) FROM run WHERE revision = '{old}'") == ("0",),
            "the revision only removed runs used is gone without retention.plans")

    # 5. A removed run id is never reused.
    runs = case.query("SELECT count(*) FROM run")
    case.flow("deploy", "submit", "--flow", "daily", "--run-id", "r2", code=2,
              error="RUN_EXPIRED")
    require(case.query("SELECT count(*) FROM run") == runs, "the resubmission created a run")
    require(case.explain("r2")["state"] == "removed", "the tombstone changed")

    status = case.flow("maintenance", "status", "--json")
    job = next(job for job in status["jobs"] if job["kind"] == "retention.runs")
    require(job["items_removed"] == 3 and job["implemented"], f"the job: {job}")
    # SQLite: the text bytes, at most 8 per integer and a 14-byte record
    # header; PostgreSQL: the stored row.
    size = case.query("SELECT avg(length(run) + coalesce(length(flow), 0) + length(revision)"
                      " + length(outcome) + length(rule) + length(state)"
                      " + coalesce(length(archive_batch), 0) + 7 * 8 + 14)"
                      " FROM run_tombstone") if not postgres else case.query(
        "SELECT avg(pg_column_size(t.*)) FROM run_tombstone t")
    if not postgres:
        linked_parent(case, journey)
    plan_retention(case, old, new, revisions)
    print(f"tombstone size ({'PostgreSQL row' if postgres else 'SQLite record, at most'}): "
          f"{float(size[0]):.0f} bytes")


def linked_parent(case, journey):
    """3. A retained linked rerun binds its parent (`rflow rerun --db`)."""
    journey.command("rflow rerun", [
        journey.flow, "rerun", case.project / "flows" / "daily.py", "--parent", "r5",
        "--run-id", "child", "--from", "second", "--db", case.database],
        cwd=case.empty, env=case.env)
    # The child is the newest run of `daily`: keep-last 2 keeps it and r5,
    # which the guard names first; r4 is now due.
    states = case.states()
    for run_id, want in {"child": ("kept", ["keep_last"]), "r5": ("kept", ["linked_rerun"]),
                         "r4": ("due", ["keep_last"])}.items():
        require(states.get(run_id) == want, f"explain {run_id}: {states.get(run_id)} != {want}")
    removed = [item for step in Worker(case, "linked", *RETAIN).exited()["maintenance"]
               for item in step["items"]]
    require(removed == ["r4"], f"with a linked child: {removed}")
    require(case.inspect("r5")["state"] == "succeeded", "the linked parent was removed")


def plan_retention(case, old, new, revisions):
    """PC-06: under `retention.plans` the revision only removed runs used
    goes; the one retained runs use stays."""
    case.apply(2, plans="{keep-last: 1}")
    removed = [item for step in Worker(case, "plans", *RETAIN).exited()["maintenance"]
               for item in step["items"]]
    require(removed == [old], f"plan retention removed {removed}, not {old}")
    require(case.query(f"SELECT count(*) FROM plan WHERE revision = '{old}'") == ("0",),
            f"{old} is still stored")
    require(case.query(f"SELECT count(*) FROM plan WHERE revision = '{new}'") == ("1",)
            and case.inspect("r5")["state"] == "succeeded", f"{new} was removed")
    require(int(case.query("SELECT count(*) FROM plan")[0]) == int(revisions[0]) - 1,
            "plan retention removed another revision")
    for run_id in ("r1", "r2", "r3"):
        require(case.explain(run_id)["state"] == "removed", f"the tombstone of {run_id}")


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
        with tempfile.TemporaryDirectory(prefix="rf-keep-") as temp:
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
        print(f"FAIL installed run retention ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed run retention ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
