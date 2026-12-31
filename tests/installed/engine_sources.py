"""Sources and their polls on the execution engine, from an exact installed wheel.

    python3 -B tests/installed/engine_sources.py WHEEL [--postgres]

A fresh venv installs only the wheel. On a SQLite deployment or
(``--postgres``) a disposable socket-only PostgreSQL 16.4 deployment, a
project flow ``sales.orders`` is planned and applied. Its task ``extract``
captures from the source ``orders`` (``src=source("orders")``, nothing else
declared): it reads the rows of an inbox file after the source's cursor and
records them as the asset ``raw:orders`` with ``src.batch(rows, cursor=,
range=, schema=)``, or returns ``src.empty(range=, schema=)`` when nothing
is new. ``load`` runs after it, gated on ``extract`` being ``materialized``
(skip otherwise). The journey checks that:

1. a first run lands two rows: one ``batch`` poll at revision 1 with cursor
   ``2``, its range, one landed version and a changed (first) schema;
   ``rflow sources list``, ``show`` and ``polls`` show the source, its
   polls and the ``reported/1`` schema;
2. a run with nothing new is an ``empty`` poll (W01, P23): the run
   succeeds, the cursor and the earlier batch's range and schema stay, the
   empty poll keeps its own range, no materialization is added and ``load``
   is skipped (``gate_unsatisfied``);
3. a schema-only change (W06): the inbox reports another schema and no new
   row; the empty poll records ``schema_changed`` and ``rflow sources show``
   shows the new schema, still without a new materialization;
4. concurrent extraction (W08, P24): two runs submitted together and two
   workers started together; one poll of ``orders`` runs at a time, so each
   poll's range starts at the cursor the previous accepted poll left: no
   row is skipped or landed twice, and the revisions are consecutive;
5. a reset races a running poll: while a body holds revision N, ``rflow
   sources reset orders --cursor 0 --expect-revision N`` is accepted (a
   reset expecting another revision is refused with ``SOURCE_SUPERSEDED``,
   one for an unknown source with ``SOURCE_UNKNOWN``); the held poll's
   completion writes nothing (no poll row, no materialization of its
   commit), its attempt fails ``source_superseded`` and its retry reads the
   reset cursor and lands every row again;
6. the YAML form: a manifest input ``src: {source: orders_yaml}`` (and no
   ``source()`` default in the callable) makes a local ``rflow run --yaml``
   task capture from ``orders_yaml``: the second run's body reads the
   cursor the first run's batch left;
7. malformed command forms (``reset`` with both or neither of ``--cursor``
   and ``--clear``, without ``--expect-revision``, ``show`` with
   ``--polls 0``) are usage errors (exit 2) that write nothing.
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

# This journey's release-gate lanes (tools/qualify_interpreters.py reads them).
GATE_LANES = {
    "family": "sources",
    "interpreters": "3.14",
    "summary": (
        "a capturing task polls its source on the execution engine: batch and empty polls, "
        "a schema-only change, two concurrent runs that never skip or repeat a row, and an "
        "operator reset that supersedes a running poll, on SQLite and on PostgreSQL, driven "
        "through the installed `rflow run`, `rflow worker` and `rflow sources` commands."
    ),
    "lanes": {
        "engine_sources": (),
        "postgres-engine_sources": ("--postgres",),
    },
}

SCHEMA = "flow_native_v2"
DATABASE = "sources"
PROJECT = """\
version: 1
name: sales
default-target: dev
targets:
  dev:
    backend: {backend}
"""
FLOW = """\
import json
import os
import time

from rflow.local import source, task

INBOX = os.environ["SOURCES_INBOX"]


def _read(path):
    with open(path) as text:
        return text.read()


@task(assets=["raw:orders"], record_assets=True, retry={"delay_ms": 1, "max_retries": 1})
def extract(src=source("orders")):
    after = int(src.cursor or 0)
    hold = INBOX + ".hold"
    if os.path.exists(hold):
        # Held: say which revision this poll read, then wait to be released.
        os.remove(hold)
        with open(INBOX + ".held", "w") as held:
            held.write(str(src.revision))
        while not os.path.exists(INBOX + ".release"):
            time.sleep(0.05)
    rows = [json.loads(line) for line in _read(INBOX).splitlines() if line]
    schema = json.loads(_read(INBOX + ".schema"))
    new = [row for row in rows if row["id"] > after]
    if not new:
        return src.empty(range={"after": after}, schema=schema)
    last = max(row["id"] for row in new)
    return src.batch(new, cursor=str(last), range={"after": after, "to": last}, schema=schema)


@task(after=["extract"], gate={"task": "extract", "is": "materialized", "otherwise": "skip"})
def load():
    return "loaded"
"""
FIRST_SCHEMA = {"id": "int64", "amount": "double"}
SECOND_SCHEMA = {"id": "int64", "amount": "decimal(12,2)", "currency": "utf8"}


class Case:
    def __init__(self, journey, postgres):
        self.journey, self.postgres = journey, postgres
        self.root = journey.root / "sources"
        self.project = self.root / "project"
        self.inbox = self.root / "inbox.jsonl"
        self.root.mkdir(parents=True)
        if postgres:
            journey.sql("postgres", f"CREATE DATABASE {DATABASE}")
            url = f"postgresql://postgres@{quote(str(journey.socket), safe='')}/{DATABASE}"
            backend = f"{{postgres: {{url: {json.dumps(url)}, schema: {SCHEMA}}}}}"
            self.env = journey.flow_env(DATABASE)
        else:
            self.db = self.root / "deployment.db"
            backend = f"{{sqlite: {json.dumps(str(self.db))}}}"
            self.env = dict(journey.env)
        self.env["SOURCES_INBOX"] = str(self.inbox)
        self.base = PROJECT.format(backend=backend)
        self.rows = 0

    def command(self, label, *args, code=0, error=None):
        return self.journey.command(label, [self.journey.flow, *map(str, args)],
                                    cwd=self.project, env=self.env, code=code, error=error)

    def json(self, label, *args):
        return json.loads(self.command(label, *args, "--target", "dev"))

    def query(self, statement):
        """Every row of one query on the engine's tables; `@` is the schema prefix."""
        if self.postgres:
            out = self.journey.sql(DATABASE, statement.replace("@", f"{SCHEMA}."))
            return [tuple(line.split("|")) for line in out.strip().splitlines() if line]
        with sqlite3.connect(self.db.as_uri() + "?mode=ro", uri=True) as conn:
            return [tuple("" if v is None else str(v) for v in row)
                    for row in conn.execute(statement.replace("@", ""))]

    def landings(self):
        return self.query("SELECT run, commit_id FROM @materialization"
                          " WHERE asset = 'raw:orders' ORDER BY run, commit_id")

    def polls(self):
        return self.json("sources polls", "sources", "polls", "orders")["polls"]

    def add_rows(self, count):
        with self.inbox.open("a") as inbox:
            for _ in range(count):
                self.rows += 1
                inbox.write(json.dumps({"id": self.rows, "amount": self.rows * 1.5}) + "\n")

    def schema(self, fields):
        Path(f"{self.inbox}.schema").write_text(json.dumps(fields))

    def apply(self):
        path = self.project / "flows" / "sales" / "orders.py"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(FLOW)
        (self.project / "rflow_project.yml").write_text(self.base)
        self.inbox.write_text("")
        self.schema(FIRST_SCHEMA)
        self.command("deploy init", "deploy", "init", "--target", "dev")
        out = self.root / "plan.json"
        self.command("project plan", "project", "plan", "--out", out, "--json")
        self.command("project apply", "project", "apply", out, "--json")

    def run(self, run_id):
        self.command(f"run {run_id}", "run", "--target", "dev", "sales.orders", "--run-id", run_id)
        return self.json(f"inspect {run_id}", "deploy", "inspect", "--run-id", run_id)


def fields(schema):
    return [{"name": name, "type": kind} for name, kind in schema.items()]


def first_batch(case):
    case.add_rows(2)
    run = case.run("batch-1")
    require(run["state"] == "succeeded", f"batch-1: {run}")
    require(run["tasks"]["load"]["state"] == "succeeded", f"batch-1 load: {run['tasks']}")
    listed = case.json("sources list", "sources", "list")["sources"]
    require([(row["name"], row["revision"], row["cursor"], row["flow"], row["task"])
             for row in listed] == [("orders", 1, "2", "sales.orders", "extract")],
            f"sources list: {listed}")
    shown = case.json("sources show", "sources", "show", "orders")
    require(shown["schema"] == {"format": "reported/1", "fields": fields(FIRST_SCHEMA)},
            f"show schema: {shown['schema']}")
    [poll] = shown["polls"]
    require((poll["revision"], poll["coverage"], poll["cursor"], poll["range"], poll["landed"],
             poll["schema_changed"], poll["run"])
            == (1, "batch", "2", {"after": 0, "to": 2}, 1, True, "batch-1"), f"poll: {poll}")
    require([row[0] for row in case.landings()] == ["batch-1"], f"landings: {case.landings()}")
    stored = case.query("SELECT revision, cursor FROM @source WHERE name = 'orders'")
    require(stored == [("1", "2")], f"source row: {stored}")
    return poll


def empty_poll(case, batch):
    run = case.run("empty-1")
    require(run["state"] == "succeeded", f"empty-1: {run}")
    require(run["tasks"]["extract"]["state"] == "succeeded"
            and run["tasks"]["load"]["state"] == "skipped"
            and run["tasks"]["load"].get("failure") == "gate_unsatisfied",
            f"empty-1 tasks: {run['tasks']}")
    newest, older = case.polls()[:2]
    require((newest["revision"], newest["coverage"], newest["cursor"], newest["range"],
             newest["landed"], newest["schema_changed"])
            == (2, "empty", "2", {"after": 2}, 0, False), f"empty poll: {newest}")
    require(older == batch, f"the batch poll changed: {older}")
    require([row[0] for row in case.landings()] == ["batch-1"],
            f"an empty poll landed: {case.landings()}")
    shown = case.json("sources show", "sources", "show", "orders", "--polls", "1")
    require(shown["source"]["cursor"] == "2" and len(shown["polls"]) == 1
            and shown["schema"]["fields"] == fields(FIRST_SCHEMA), f"after empty: {shown}")


def schema_only(case):
    case.schema(SECOND_SCHEMA)
    run = case.run("schema-1")
    require(run["state"] == "succeeded" and run["tasks"]["load"]["state"] == "skipped",
            f"schema-1: {run}")
    newest = case.polls()[0]
    require((newest["revision"], newest["coverage"], newest["schema_changed"], newest["landed"])
            == (3, "empty", True, 0), f"schema-only poll: {newest}")
    shown = case.json("sources show", "sources", "show", "orders")
    require(shown["schema"] == {"format": "reported/1", "fields": fields(SECOND_SCHEMA)},
            f"schema-only show: {shown['schema']}")
    require(shown["source"]["schema_digest"] == newest["schema_digest"]
            and shown["polls"][-1]["schema_digest"] != newest["schema_digest"],
            f"schema digests: {shown}")
    require([row[0] for row in case.landings()] == ["batch-1"],
            f"a schema-only change landed: {case.landings()}")


def worker(case):
    return subprocess.Popen(
        [case.journey.flow, "worker", "--target", "dev", "--idle-exit", "2"],
        cwd=case.project, env=case.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)


def concurrent(case):
    case.add_rows(3)
    for run in ("race-a", "race-b"):
        case.command(f"submit {run}", "deploy", "submit", "--flow", "sales.orders",
                     "--run-id", run, "--target", "dev")
    # Whichever poll runs first lands the three rows; the other starts from
    # the cursor it left and finds nothing.
    workers = [worker(case), worker(case)]
    for job in workers:
        out, err = job.communicate()
        require(job.returncode == 0, f"worker: {job.returncode} {err.decode()}")
    for run in ("race-a", "race-b"):
        shown = case.json(f"inspect {run}", "deploy", "inspect", "--run-id", run)
        require(shown["state"] == "succeeded", f"{run}: {shown}")
    polls = list(reversed(case.polls()))
    raced = polls[3:]
    require([poll["revision"] for poll in polls] == list(range(1, len(polls) + 1)),
            f"revisions: {polls}")
    require(sorted(poll["run"] for poll in raced) == ["race-a", "race-b"], f"raced: {raced}")
    previous = polls[2]["cursor"]
    for poll in raced:
        require(poll["range"]["after"] == int(previous), f"a poll skipped or repeated: {polls}")
        previous = poll["cursor"]
    # Every row was landed exactly once in total, in order.
    landed = [poll for poll in raced if poll["coverage"] == "batch"]
    require([poll["coverage"] for poll in raced] == ["batch", "empty"]
            and int(previous) == case.rows, f"rows landed: {raced}")
    runs = sorted(row[0] for row in case.landings())
    require(runs == sorted(["batch-1", *(poll["run"] for poll in landed)]),
            f"landings after the race: {runs}")


def reset_race(case):
    revision = case.polls()[0]["revision"]
    held, release = Path(f"{case.inbox}.held"), Path(f"{case.inbox}.release")
    Path(f"{case.inbox}.hold").write_text("")
    job = subprocess.Popen(
        [case.journey.flow, "run", "--target", "dev", "sales.orders", "--run-id", "reset-1"],
        cwd=case.project, env=case.env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    try:
        while not held.exists():
            require(job.poll() is None, f"reset-1 exited ({job.returncode}) before the hold")
            time.sleep(0.05)
        require(held.read_text() == str(revision), f"held at {held.read_text()}")
        # Refusals write nothing.
        case.command("reset stale", "sources", "reset", "orders", "--cursor", "0",
                     "--expect-revision", revision - 1, "--target", "dev", code=2,
                     error="SOURCE_SUPERSEDED")
        case.command("reset unknown", "sources", "reset", "ghost", "--clear",
                     "--expect-revision", 0, "--target", "dev", code=2, error="SOURCE_UNKNOWN")
        case.command("show unknown", "sources", "show", "ghost", "--target", "dev", code=2,
                     error="SOURCE_UNKNOWN")
        reset = case.json("reset", "sources", "reset", "orders", "--cursor", "0",
                          "--expect-revision", revision, "--actor", "ops",
                          "--reason", "replay the inbox")["poll"]
        require((reset["revision"], reset["coverage"], reset["cursor"], reset["actor"],
                 reset["reason"], reset["commit"])
                == (revision + 1, "reset", "0", "ops", "replay the inbox", None),
                f"reset poll: {reset}")
        before = case.landings()
        release.write_text("")
        out, err = job.communicate()
    finally:
        if job.poll() is None:
            job.kill()
            job.wait()
    require(job.returncode == 0, f"reset-1 run: {job.returncode} {err.decode()}")
    attempts = case.query("SELECT epoch, state, failure_class, commit_id FROM @attempt"
                          " WHERE run = 'reset-1' AND task = 'extract' ORDER BY epoch")
    require([(a[0], a[1], a[2]) for a in attempts]
            == [("1", "failed", "source_superseded"), ("2", "succeeded", "")],
            f"reset-1 attempts: {attempts}")
    stale = attempts[0][3]
    require(case.query(f"SELECT revision FROM @source_poll WHERE commit_id = '{stale}'") == [],
            "the superseded poll wrote a poll row")
    require(case.query(f"SELECT asset FROM @materialization WHERE commit_id = '{stale}'") == [],
            "the superseded poll landed")
    newest = case.polls()[0]
    require((newest["revision"], newest["coverage"], newest["range"], newest["cursor"],
             newest["run"]) == (revision + 2, "batch", {"after": 0, "to": case.rows},
                                str(case.rows), "reset-1"), f"after the reset: {newest}")
    require(case.landings() == sorted([*before, ("reset-1", attempts[1][3])]),
            f"landings after the reset: {case.landings()}")


def usage(case):
    before = case.polls()
    for label, args in (
        ("reset both", ("reset", "orders", "--cursor", "1", "--clear", "--expect-revision", 1)),
        ("reset neither", ("reset", "orders", "--expect-revision", 1)),
        ("reset no revision", ("reset", "orders", "--cursor", "1")),
        ("show no polls", ("show", "orders", "--polls", "0")),
        ("list extra", ("list", "orders")),
    ):
        case.command(label, "sources", *args, "--target", "dev", code=2)
    require(case.polls() == before, "a usage error wrote")


YAML_TASKS = """\
def extract(src):
    return src.batch([src.cursor], cursor=str(int(src.cursor or 0) + 1))


def downstream(value):
    return value
"""
YAML_DAG = """\
schema_version: 1
dag_id: capture
producers:
  extract:
    callable: tasks.extract
    inputs:
      src: {source: orders_yaml}
  downstream:
    callable: tasks.downstream
    inputs:
      value: {task: extract, output: result}
"""


def yaml_source(case):
    cwd = case.root / "yaml"
    cwd.mkdir()
    (cwd / "tasks.py").write_text(YAML_TASKS)
    (cwd / "dag.yaml").write_text(YAML_DAG)
    if case.postgres:
        case.journey.sql("postgres", "CREATE DATABASE sources_yaml")
        target, env = ["--postgres"], case.journey.flow_env("sources_yaml")
    else:
        target, env = ["--db", str(cwd / "run.sqlite")], case.journey.env
    seen = []
    for run in (1, 2):
        out = case.journey.command(
            f"yaml run {run}",
            [case.journey.flow, "run", "tasks.py", "--yaml", "dag.yaml", *target,
             "--workers", "1"],
            cwd=cwd, env=env,
        )
        value = json.loads(out)
        require(value["state"] == "succeeded", f"yaml run {run}: {value}")
        seen.append(value["tasks"]["downstream"]["value"])
    require(seen == [[None], ["1"]], f"yaml source cursors: {seen}")


def steps(case):
    case.apply()
    batch = first_batch(case)
    empty_poll(case, batch)
    schema_only(case)
    concurrent(case)
    reset_race(case)
    yaml_source(case)
    usage(case)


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
        with tempfile.TemporaryDirectory(prefix="rf-sources-") as temp:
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
                steps(Case(journey, args.postgres))
    except (AssertionError, KeyError, OSError, ValueError, IndexError,
            subprocess.SubprocessError) as error:
        print(f"FAIL installed sources ({backend}): {error!r}", file=sys.stderr)
        return 1
    print(f"PASS installed sources ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
