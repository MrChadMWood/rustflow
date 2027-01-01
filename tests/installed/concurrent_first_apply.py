"""Simultaneous first ``rflow run --apply`` commands, from an exact installed wheel.

    python3 -B tests/installed/concurrent_first_apply.py WHEEL --postgres

A fresh venv installs only the wheel. A scheduler starts one job on several
hosts at once against a PostgreSQL target nobody has initialised: the
target's profile sets ``create-schema: true`` for an ordinary login,
``rf_job``, and every command is ``rflow run --target shared --apply job
--run-id first``, each released at the same moment from its own FIFO once
all of them wait on it.

Three commands: the fewest that let the command that creates the deployment,
the one that applies the project and one that does neither be three
different processes. The flow ``job`` has three roots and a ``total`` that
sums them: as many tasks ready at once as there are commands, so every
command has one to claim at the same moment, and one task after them that
must still run once.

1. ``missing``: the schema does not exist; ``rf_job`` may create schemas in
   its database (``GRANT CREATE ON DATABASE``).
2. ``premade``: an administrator created the empty schema for ``rf_job``
   (``CREATE SCHEMA ... AUTHORIZATION rf_job``) in a database where
   ``rf_job`` may not create schemas.

In each, every command exits 0; exactly one deployment exists, with one
incarnation every command registered under; ``rf_job`` owns the schema and
its tables; exactly one command creates the deployment and exactly one makes
the changes of applying the project and names them, while each other one
either says that another process already applied that generation or, having
found it applied, says nothing of it; and the one run's work is done once.

That last claim has two witnesses. Each task body appends its name and the
attempt number it read from ``run_context()`` to a log, in one ``O_APPEND``
write: the journey's own record of what executed, which shows a body that two
commands both ran even if the deployment kept one attempt. The deployment's
records must then say the same: ``rflow runs list`` holds the one run
``first``, succeeded; ``rflow deploy inspect`` gives every task ``succeeded``
on attempt 1, the number its body logged, and ``total`` the sum; the
commands' ``exited`` events count each task claimed once between them, none
lost or recovered; and a later ``rflow run`` finds nothing pending.

Every wait is the exit of a process this journey started.
"""

import argparse
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
from pathlib import Path
from urllib.parse import quote

from local_preview import ROOT, require
from postgres_preview import Journey

GATE_LANES = {
    "family": "concurrent first apply",
    "interpreters": "release",
    "summary": (
        "three simultaneous first rflow run --apply commands on PostgreSQL, against a missing "
        "schema with create-schema: true and an administrator-made empty schema owned by a "
        "login without database CREATE: every command succeeds, one deployment is created, "
        "the project is applied once, and each task of the one run is claimed and executed "
        "once, as the bodies' own log, deploy inspect and runs list agree; the lane's "
        "Python plans and applies the project in every command, reports which one applied "
        "it, and runs the bodies."
    ),
    "lanes": {"postgres-concurrent_first_apply": ("--postgres",)},
}

LOGIN = "rf_job"
TARGET = "shared"
COMMANDS = 3
ROOTS = [f"part{n}" for n in range(COMMANDS)]
TASKS = [*ROOTS, "total"]
FLOW = '''\
import os

from rflow.local import run_context, task

infer_inputs = True


def ran(value):
    """Append this body's task and attempt to the log in one write."""
    context = run_context()
    fd = os.open(os.environ["RFLOW_JOURNEY_BODIES"], os.O_WRONLY | os.O_APPEND | os.O_CREAT,
                 0o600)
    try:
        os.write(fd, f"{context.run} {context.task} {context.attempt}\\n".encode())
    finally:
        os.close(fd)
    return value
''' + "".join(f'''

@task
def {name}():
    return ran({n + 1})
''' for n, name in enumerate(ROOTS)) + f'''

@task
def total({", ".join(ROOTS)}):
    return ran({" + ".join(ROOTS)})
'''
IDLE = {"ready": 0, "oldest_ready_at_ms": None, "named_limit": 0, "not_before": 0,
        "waiting": 0, "running": 0, "deferred": 0, "held": 0, "blocked_runs": 0}


class Target:
    """A project whose PostgreSQL target no command has touched yet."""

    def __init__(self, journey, name, schema):
        self.journey, self.name, self.schema = journey, name, schema
        self.root = journey.root / name
        self.project = self.root / "project"
        (self.project / "flows").mkdir(parents=True)
        url = f"postgresql://{LOGIN}@{quote(str(journey.socket), safe='')}/{name}"
        (self.project / "rflow_project.yml").write_text(
            f"version: 1\nname: {name}\ndefault-target: {TARGET}\ntargets:\n"
            f"  {TARGET}:\n    backend: {{postgres: {{url: {json.dumps(url)}, "
            f"schema: {schema}, create-schema: true}}}}\n")
        (self.project / "flows" / "job.py").write_text(FLOW)
        self.bodies = self.root / "bodies.log"
        self.env = {**journey.env, "RFLOW_JOURNEY_BODIES": str(self.bodies)}
        self.started = []

    def sql(self, statement):
        return self.journey.sql(self.name, statement).strip()

    def json(self, *args):
        result = subprocess.run([self.journey.flow, *args, "--target", TARGET],
                                cwd=self.project, env=self.env, capture_output=True,
                                text=True, check=False)
        require(result.returncode == 0,
                f"{self.name}: rflow {' '.join(args)}: exit {result.returncode}\n"
                f"{result.stdout[-2000:]}\n{result.stderr[-2000:]}")
        return result.stdout

    def together(self):
        """The commands, released at once: (exit, stdout, stderr) of each."""
        gates = [self.root / f"gate{n}" for n in range(COMMANDS)]
        command = (f'read _ < "$1"; exec "$2" run --target {TARGET} --apply job '
                   "--run-id first")
        for gate in gates:
            os.mkfifo(gate)
            self.started.append(subprocess.Popen(
                ["sh", "-c", command, "sh", str(gate), str(self.journey.flow)],
                cwd=self.project, env=self.env, stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                start_new_session=True))
        # Opening a FIFO to write waits for its reader: once every one is
        # open, all the commands are at the barrier.
        writers = [open(gate, "w") for gate in gates]
        for writer in writers:
            writer.close()
        outputs = [process.communicate() for process in self.started]
        return [(process.returncode, *output)
                for process, output in zip(self.started, outputs)]

    def stop_started(self):
        for process in self.started:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
                process.communicate()


def events(stdout, kind):
    lines = [json.loads(line) for line in stdout.splitlines() if line.startswith("{")]
    return [line for line in lines if line.get("event") == kind]


def scenario(journey, name, schema, setup):
    journey.sql("postgres", f"CREATE DATABASE {name}")
    target = Target(journey, name, schema)
    for statement in setup:
        target.sql(statement)
    may_create = target.sql(f"SELECT has_database_privilege('{LOGIN}', '{name}', 'CREATE')")
    require(may_create == ("t" if name == "missing" else "f"),
            f"{name}: {LOGIN} CREATE on the database: {may_create}")
    try:
        results = target.together()
        codes = [code for code, _, _ in results]
        require(codes == [0] * COMMANDS, f"{name}: exits {codes}\n" + "\n".join(
            f"--- exit {code}\n{out[-1500:]}\n{err[-1500:]}" for code, out, err in results))
        # One deployment, created once.
        registered = [event for _, out, _ in results for event in events(out, "registered")]
        incarnations = {event["deployment_incarnation"] for event in registered}
        require(len(registered) == COMMANDS and len(incarnations) == 1,
                f"{name}: deployment incarnations {incarnations}")
        errors = [err for _, _, err in results]
        created = [err for err in errors if "created" in err]
        # One command makes the changes of generation 1 and names them; each
        # other one says another process applied it (it planned before the
        # winner committed) or says nothing (it planned after: nothing to do).
        changes = [re.findall(r"applied project generation 1 to target shared \((\d+) changes\)",
                              err) for err in errors]
        applied = [found for found in changes if found]
        require(len(created) == 1 and all(len(found) <= 1 for found in changes)
                and len(applied) == 1 and applied[0] != ["0"],
                f"{name}: {len(created)} created and {len(applied)} applied: {errors}")
        for err, found in zip(errors, changes):
            if found:
                continue
            require("rflow: applied " not in err,
                    f"{name}: a command that applied nothing names changes: {err}")
            require("project generation 1 was already applied by another process" in err
                    or "generation" not in err,
                    f"{name}: a losing command's report: {err}")
        owner = target.sql(f"SELECT pg_get_userbyid(nspowner) FROM pg_namespace "
                           f"WHERE nspname = '{schema}'")
        foreign = target.sql(f"SELECT count(*) FROM pg_tables WHERE schemaname = '{schema}' "
                             f"AND tableowner <> '{LOGIN}'")
        schemas = target.sql(f"SELECT count(*) FROM pg_namespace WHERE nspowner = "
                             f"(SELECT oid FROM pg_roles WHERE rolname = '{LOGIN}')")
        require(owner == LOGIN and foreign == "0" and schemas == "1",
                f"{name}: schema owner {owner}, {foreign} foreign tables, {schemas} schemas")
        # The work was done once. The bodies' own log: each task once, on
        # attempt 1, total after its roots.
        ran = [line.split() for line in target.bodies.read_text().splitlines()]
        require(sorted(ran) == [["first", task, "1"] for task in sorted(TASKS)]
                and ran[-1][1] == "total", f"{name}: the bodies that ran: {ran}")
        # The deployment's records say the same: one run, every task
        # succeeded on the attempt its body logged, each claimed once.
        exits = []
        for _, out, _ in results:
            (exit_,) = events(out, "exited")
            exits.append(exit_)
        claims = [(e["claimed"], e["lost"], e["recovered_held"]) for e in exits]
        require(sum(claimed for claimed, _, _ in claims) == len(TASKS)
                and not any(lost or recovered for _, lost, recovered in claims),
                f"{name}: (claimed, lost, recovered_held) of each command: {claims}")
        listed = json.loads(target.json("runs", "list"))
        require([(run["run"], run["flow"], run["state"]) for run in listed["runs"]]
                == [("first", "job", "succeeded")] and not listed.get("next"),
                f"{name}: runs list {listed}")
        report = json.loads(target.json("deploy", "inspect", "--run-id", "first"))
        logged = {task: int(attempt) for _, task, attempt in ran}
        recorded = {task: entry["attempts"] for task, entry in report["tasks"].items()}
        require(report["state"] == "succeeded" and recorded == logged
                and all(entry["state"] == "succeeded" for entry in report["tasks"].values())
                and report["tasks"]["total"]["value"] == sum(range(1, COMMANDS + 1)),
                f"{name}: recorded attempts {recorded}, logged {logged}: {report}")
        status = json.loads(target.json("deploy", "status"))
        require(status["pending"] == IDLE, f"{name}: deploy status pending {status['pending']}")
        (idle,) = events(target.json("run"), "exited")
        require(idle["claimed"] == 0 and idle["pending"] == IDLE, f"{name} afterwards: {idle}")
        require(len(target.bodies.read_text().splitlines()) == len(TASKS),
                f"{name}: a later run executed a body again")
    finally:
        target.stop_started()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", required=True,
                        help="use the socket-only PostgreSQL fixture (the only backend: a "
                             "SQLite target has no schema to create)")
    parser.add_argument("--image", default="postgres:16.4",
                        help="cached image for the PostgreSQL fixture")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    try:
        with tempfile.TemporaryDirectory(prefix="rf-first-apply-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker")
            require(docker is not None, "the PostgreSQL fixture needs Docker")
            require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                    "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(wheel)
            with journey.server(args.image):
                journey.sql("postgres", f"CREATE ROLE {LOGIN} LOGIN")
                scenario(journey, "missing", "rf_missing",
                         [f"GRANT CREATE ON DATABASE missing TO {LOGIN}"])
                scenario(journey, "premade", "rf_premade",
                         [f"CREATE SCHEMA rf_premade AUTHORIZATION {LOGIN}"])
    except (AssertionError, KeyError, OSError, ValueError, StopIteration,
            subprocess.SubprocessError) as error:
        print(f"FAIL installed concurrent first apply (PostgreSQL): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed concurrent first apply (PostgreSQL): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
