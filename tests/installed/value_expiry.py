"""Value retention and the orphan sweep on a shared deployment, from an
exact installed wheel.

    python3 -B tests/installed/value_expiry.py WHEEL [--postgres]

A fresh venv installs only the wheel. The journey writes a project with a
flow of three tasks: ``small`` returns an inline value that ``consume``
reads, and ``big`` returns a value large enough to be stored in the
deployment's local artifact store (``rflow worker --artifact-root``). It
applies the project to a SQLite deployment or (``--postgres``) a disposable
socket-only PostgreSQL 16.4 deployment. Through the installed ``rflow``:

1. ``rflow project show`` lists the value and orphan settings with their
   conservative defaults: no value rule, ``orphans.sweep: false`` and
   ``orphans.grace: 7d``; with them no value expires and no object goes;
2. with ``retention.values.keep-last: 1``, the older of two runs has its
   values expired by ``retention.values``: the run, its acceptances and
   its output heads stay, an inline value's bytes are gone and each output
   reports ``expired`` with the policy generation;
3. (SQLite) a rerun that needs the expired value is refused with
   ``RERUN_INPUT_EXPIRED`` and the generation (as a dry run and executed,
   writing no run), and with ``--upstream`` it runs the producer: the
   executed linked run re-executes ``small`` and ``consume`` reads its new
   value; ``rflow artifact-restore`` with other bytes is
   refused, with the exact bytes it puts the value back and clears the
   record, after which the rerun binds it;
4. the object both runs' ``big`` outputs name survives the sweep while the
   newer run's value is unexpired, and is condemned once both expired;
5. an unreferenced object older than ``orphans.grace`` is condemned by one
   sweep pass and deleted by the next; a younger one is kept;
6. a task completing with the condemned object is told to store it again;
   its worker confirms and records it, the task succeeds and the object
   stays.

Waits poll a condition, bounded by the processes that can make it true.
The test-only ``--retention-interval-ms`` and ``--sweep-interval-ms`` make
the jobs due at once.
"""

import argparse
import hashlib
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

SCHEMA = "rf_values"
DATABASE = "values_expiry"
PASSWORD = "rflow-values-password-never-in-a-plan"
# Short enough to wait out; the objects the journey makes are older than it
# by the time it sweeps.
GRACE_S = 2
PROJECT = """\
version: 1
name: values
default-target: dev
targets:
  dev:
    backend: {backend}
{retention}"""
RULES = """\
retention:
  values: {values}
  orphans: {{sweep: true, grace: %ds}}
""" % GRACE_S
DAILY = """\
from rflow.local import task


@task
def small():
    return [1, 2, 3]


@task
def big():
    return "x" * 40000


@task(inputs={"x": "small"})
def consume(x):
    return len(x)
"""
VALUES = ("--role", "maintenance:retention.values", "--retention-interval-ms", "1")
# One pass per worker: the job is not due again before the worker idles out.
SWEEP = ("--role", "maintenance:artifacts.sweep", "--sweep-interval-ms", "1500")


class Worker:
    """One ``rflow worker`` process; its JSON events go to its own file."""

    def __init__(self, case, name, *extra):
        self.case, self.name = case, name
        directory = case.root / "workers" / name
        directory.mkdir(parents=True)
        self.output = (directory / "worker.out").open("w+b")
        self.process = subprocess.Popen(
            [case.journey.flow, "worker", "--profile", case.profile, "--logical-id", name,
             "--idle-exit", "1", "--artifact-root", case.cas, *extra],
            cwd=directory, env=case.env, stdin=subprocess.DEVNULL,
            stdout=self.output, stderr=subprocess.STDOUT, start_new_session=True,
        )
        case.started.append(self)

    def exited(self):
        code = self.process.wait()  # bounded by --idle-exit
        self.output.seek(0)
        text = self.output.read().decode("utf-8", errors="replace")
        events = []
        for line in text.splitlines():
            try:
                value = json.loads(line)
            except ValueError:
                continue
            if isinstance(value, dict) and value.get("event") == "exited":
                events.append(value)
        require(code == 0 and len(events) == 1, f"{self.name}: exit {code}: {text[-2000:]!r}")
        return events[0]

    def items(self):
        return [item for step in self.exited().get("maintenance", []) for item in step["items"]]

    def kill(self):
        os.killpg(self.process.pid, signal.SIGKILL)
        self.process.wait()


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "values"
        self.project = self.root / "project"
        (self.project / "flows").mkdir(parents=True)
        (self.project / "flows" / "daily.py").write_text(DAILY)
        self.empty = self.root / "empty"
        self.empty.mkdir()
        self.cas = self.root / "artifacts"
        self.started = []
        self.profile = self.root / "profile.json"
        self.env = {**journey.env, "RFLOW_PASSWORD": PASSWORD}
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            fields = {"backend": "postgres", "url": url, "schema": SCHEMA}
            self.backend = (f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}, "
                            "password: {env: RFLOW_PASSWORD}}}")
            self.prefix = f"{SCHEMA}."
        else:
            self.database = self.root / "deployment.db"
            fields = {"backend": "sqlite", "path": str(self.database)}
            # Workers delete on a SQLite target only when it says so.
            self.backend = (f"{{sqlite: {json.dumps(str(self.database))}}}"
                            "\n    auto-maintenance: true")
            self.prefix = ""
        self.profile.write_text(json.dumps({"version": 1, "namespace": "values", **fields}))
        self.profile.chmod(0o600)
        self.plans = 0

    def write_project(self, values=None):
        retention = RULES.format(values=values) if values else ""
        (self.project / "rflow_project.yml").write_text(
            PROJECT.format(backend=self.backend, retention=retention))

    def show(self):
        stdout = self.journey.command("project show", [self.journey.flow, "project", "show",
                                                       "--json"], cwd=self.project,
                                      env=self.env)
        return json.loads(stdout)

    def apply(self, values):
        self.write_project(values)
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

    def rows(self, statement):
        """Every row of one SQL query; `@` stands for the schema prefix."""
        statement = statement.replace("@", self.prefix)
        if self.postgres:
            stdout = self.journey.sql(DATABASE, statement).strip()
            return [tuple(line.split("|")) for line in stdout.splitlines() if line]
        connection = sqlite3.connect(self.database)
        try:
            return [tuple("" if v is None else str(v) for v in row)
                    for row in connection.execute(statement).fetchall()]
        finally:
            connection.close()

    def outputs(self, run):
        """(task, representation, size, digest, expired, bytes length) per output."""
        return sorted(self.rows(
            "SELECT a.task, o.representation, o.size, o.digest,"
            " CASE WHEN o.expired_at_ms IS NULL THEN 'no' ELSE 'yes' END,"
            " length(o.bytes) FROM @output o JOIN @acceptance a ON a.commit_id = o.commit_id"
            f" WHERE a.run = '{run}'"))

    def faults(self, run):
        return sorted(self.rows(
            "SELECT a.task, u.fault, u.state, coalesce(u.policy_generation, -1)"
            " FROM @input_unavailable u JOIN @acceptance a ON a.commit_id = u.commit_id"
            f" WHERE a.run = '{run}'"))

    def condemned(self):
        return dict(self.rows("SELECT digest, state FROM @artifact_condemned"))

    def job_due(self, kind):
        status = self.flow("maintenance", "status", "--json")
        job = next(job for job in status["jobs"] if job["kind"] == kind)
        return job["due"]

    def wait(self, what, predicate):
        while True:
            value = predicate()
            if value:
                return value
            time.sleep(0.1)

    def object_path(self, digest):
        hexes = digest.removeprefix("sha256:")
        return self.cas / "sha256" / hexes[:2] / hexes[2:]

    def sweep(self, label):
        """One whole sweep pass, once the job is due."""
        self.wait(f"the sweep to be due before {label}", lambda: self.job_due("artifacts.sweep"))
        return Worker(self, label, *SWEEP).items()


def run(journey, postgres):
    case = Case(journey, postgres)
    try:
        steps(case, journey, postgres)
    finally:
        for worker in case.started:
            if worker.process.poll() is None:
                worker.kill()


def steps(case, journey, postgres):
    # 1. Conservative defaults, shown with their origin.
    case.write_project()
    shown = case.show()
    retention = shown["settings"]["retention"]
    for path, value in {("values", "keep-for"): "forever", ("values", "keep-last"): None,
                        ("values", "store-expiry"): None, ("orphans", "sweep"): False,
                        ("orphans", "grace"): "7d"}.items():
        setting = retention[path[0]][path[1]]
        require(setting["value"] == value and setting["origin"] == "default",
                f"retention.{'.'.join(path)}: {setting}")
    case.flow("deploy", "init")
    case.apply(None)
    case.flow("deploy", "submit", "--flow", "daily", "--run-id", "r1")
    require(Worker(case, "tasks1", "--no-maintenance").exited()["succeeded"] == 3, "r1 ran")
    require(not case.job_due("retention.values") and not case.job_due("artifacts.sweep"),
            "a job is due without a rule")
    case.flow("deploy", "submit", "--flow", "daily", "--run-id", "r2")
    require(Worker(case, "tasks2", "--no-maintenance").exited()["succeeded"] == 3, "r2 ran")
    before = {run: case.outputs(run) for run in ("r1", "r2")}
    big = next(row for row in before["r1"] if row[0] == "big")
    require(big[1] == "external" and big in before["r2"],
            f"both runs' big outputs name one object: {before}")
    shared = case.object_path(big[3])
    require(shared.is_file(), "the shared object is stored")
    small = next(row for row in before["r1"] if row[0] == "small")
    require(small[1] == "inline" and small[4] == "no", f"small: {small}")
    if not postgres:
        connection = sqlite3.connect(case.database)
        try:
            (value,) = connection.execute(
                "SELECT o.bytes FROM output o JOIN acceptance a ON a.commit_id = o.commit_id"
                " WHERE a.run = 'r1' AND a.task = 'small'").fetchone()
        finally:
            connection.close()

    # Orphans: one the store wrote an hour ago, and one it wrote "now" on a
    # store clock an hour ahead, so it stays younger than the grace.
    orphans = {}
    for name, age in (("old", 3600), ("young", -3600)):
        data = f"an orphan written {name}".encode()
        digest = "sha256:" + hashlib.sha256(data).hexdigest()
        path = case.object_path(digest)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        written = time.time() - age
        os.utime(path, (written, written))
        orphans[name] = (digest, path)

    # 2. keep-last 1: r1's values go, r2's stay.
    applied = case.apply("{keep-last: 1}")
    generation = applied["generation"]
    expired = Worker(case, "values1", *VALUES).items()
    require(len(expired) == 3, f"r1's three values expire: {expired}")
    after = case.outputs("r1")
    for task, representation, size, digest, flag, length in after:
        head = next(row for row in before["r1"] if row[0] == task)
        require((representation, size, digest) == head[1:4] and flag == "yes",
                f"{task} keeps its head and is expired: {after}")
        require(length == "0", f"{task} keeps no bytes: {after}")
    require(case.faults("r1") == [(task, "expired", "open", str(generation))
                                  for task in ("big", "consume", "small")],
            f"r1 reports expired: {case.faults('r1')}")
    require(case.outputs("r2") == before["r2"], "r2's values stay")
    require(case.flow("deploy", "inspect", "--run-id", "r1")["state"] == "succeeded",
            "the expired run stays")

    # 3. (SQLite) rerun and restore.
    if not postgres:
        rerun_and_restore(case, journey, value, generation)

    # 4 and 5. The sweep: r2 still names the shared object; the old orphan
    # is condemned, the young one is not.
    time.sleep(GRACE_S + 0.5)  # every object the workers wrote is past the grace
    case.sweep("sweep1")
    condemned = case.condemned()
    require(condemned == {orphans["old"][0]: "condemned"}, f"after the first pass: {condemned}")
    deleted = case.sweep("sweep2")
    require(orphans["old"][0] in deleted and not orphans["old"][1].exists(),
            f"the old orphan is deleted: {deleted}")
    require(case.condemned()[orphans["old"][0]] == "deleted", "the delete is recorded")
    require(shared.is_file(), "an object an unexpired value names was removed")
    require(orphans["young"][1].is_file() and orphans["young"][0] not in case.condemned(),
            "an orphan younger than the grace was condemned")

    # Both values of the shared object expire: condemned by the next pass.
    case.apply("{keep-for: 1s}")
    time.sleep(1.5)
    expired = Worker(case, "values2", *VALUES).items()
    require(any(item.startswith(big_commit(case, "r2")) for item in expired),
            f"r2's values expire: {expired}")
    case.sweep("sweep3")
    require(case.condemned().get(big[3]) == "condemned", f"shared: {case.condemned()}")

    # 6. A task completes with the condemned object: stored again, kept.
    case.flow("deploy", "submit", "--flow", "daily", "--run-id", "r3")
    require(Worker(case, "tasks3", "--no-maintenance").exited()["succeeded"] == 3, "r3 ran")
    require(big[3] not in case.condemned(), "the stored-again object is still condemned")
    require(next(row for row in case.outputs("r3") if row[0] == "big")[3] == big[3],
            "r3 names the object")
    case.sweep("sweep4")
    require(shared.is_file() and big[3] not in case.condemned(), "a named object was removed")


def big_commit(case, run):
    (row,) = case.rows(f"SELECT commit_id FROM @acceptance WHERE run = '{run}' AND task = 'big'")
    return row[0]


def rerun_and_restore(case, journey, value, generation):
    source = case.project / "flows" / "daily.py"

    def rerun(*extra, code=0, error=None, dry=True):
        stdout = journey.command("rflow rerun", [
            journey.flow, "rerun", source, "--parent", "r1",
            "--from", "consume", "--db", case.database,
            *(["--dry-run"] if dry else []), *extra],
            cwd=case.empty, env=case.env, code=code, error=error)
        return json.loads(stdout) if code == 0 else None

    rerun(code=2, error="RERUN_INPUT_EXPIRED")
    rerun(code=2, error=f"policy generation {generation}")
    decision = rerun("--upstream")["decision"]
    actions = {task["task"]: task["action"] for task in decision["tasks"]}
    require(actions.get("small") == "run", f"--upstream runs the producer: {decision}")
    # Executed: refused without --upstream and writing no run; with it the
    # producer runs again in the linked run and consume binds its new value.
    runs = case.rows("SELECT count(*) FROM @run")
    rerun("--run-id", "upstream", code=2, error="RERUN_INPUT_EXPIRED", dry=False)
    require(case.rows("SELECT count(*) FROM @run") == runs, "a refused rerun wrote a run")
    executed = rerun("--upstream", "--run-id", "upstream", dry=False)
    actions = {task["task"]: task["action"] for task in executed["decision"]["tasks"]}
    states = {task: row["state"] for task, row in executed["report"]["tasks"].items()}
    require(executed["dry_run"] is False and actions.get("small") == "run"
            and actions.get("consume") == "run" and states.get("small") == "succeeded"
            and states.get("consume") == "succeeded", f"the --upstream rerun: {executed}")
    produced = {row[0]: row for row in case.outputs("upstream")}
    require(produced["small"][4] == "no" and produced["small"][5] == str(len(value))
            and produced["consume"][4] == "no", f"the rerun's own values: {produced}")
    require(case.rows("SELECT count(*) FROM @binding WHERE run = 'upstream'"
                      " AND task IN ('small', 'consume')") == [("0",)],
            "the rerun bound a value instead of running small and consume")
    require(("small", "expired", "open", str(generation)) in case.faults("r1"),
            "the rerun changed the parent's expired value")

    wrong = case.root / "wrong.bin"
    wrong.write_bytes(value + b" ")
    exact = case.root / "exact.bin"
    exact.write_bytes(value)

    def restore(file, code=0, error=None):
        stdout = journey.command("rflow artifact-restore", [
            journey.flow, "artifact-restore", "small", file, "--db", case.database,
            "--run-id", "r1"], cwd=case.empty, env=case.env, code=code, error=error)
        return json.loads(stdout) if code == 0 else None

    restore(wrong, code=2, error="MISMATCH")
    require(("small", "expired", "open", str(generation)) in case.faults("r1"),
            "a refused restore changed the record")
    report = restore(exact)
    require(report["found"] == "expired" and report["output"]["representation"] == "inline",
            f"restore: {report}")
    row = next(row for row in case.outputs("r1") if row[0] == "small")
    require(row[4] == "no" and row[5] == str(len(value)), f"restored: {row}")
    require(("small", "expired", "cleared", str(generation)) in case.faults("r1"),
            f"the record is cleared: {case.faults('r1')}")
    actions = {task["task"]: task["action"] for task in rerun()["decision"]["tasks"]}
    require(actions.get("small") == "bind", f"the restored value binds: {actions}")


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
        with tempfile.TemporaryDirectory(prefix="rf-values-") as temp:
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
        print(f"FAIL installed value expiry ({backend}): {error!r}", file=sys.stderr)
        return 1
    print(f"PASS installed value expiry ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
