"""R32-W18: the same ordinary workflows on installed SQLite and PostgreSQL.

One exact wheel runs each scenario below twice through the public ``rflow``
CLI: once on a fresh local SQLite database and once on a fresh database of a
disposable socket-only PostgreSQL 16 server. Each step records the exit code,
the JSON report or acknowledgement, a normalized refusal diagnostic, the task
body effects, and the durable native attempts and acceptances. Run-local
identities (workers, commits, incarnations, wall-clock deadlines) are
replaced by stable placeholders; everything else must be equal.

A difference fails unless ``INTENDED`` lists it as documented backend scope
(docs/reference/current-implementation.md#sqlite-and-postgresql-parity).
Each scenario also asserts its expected logical outcome, so that agreement
cannot hide a shared error.

The once-resolution scenarios resolve held once tasks through ``flow
recovery`` (``--postgres-socket`` on PostgreSQL, so the disposable server runs
as the invoking user behind an owner-private socket): reconcile, a recorded
deliberate repeat run by resume and adopted, a lost replacement reconciled,
release without repeat, run cancellation after a recorded repeat, and rerun.

The export scenarios seal each store's workspace catalog (`rflow catalog
export-workspace` on SQLite; `export-workspace-postgres` through a SELECT-only
login on PostgreSQL) and compare the backend-neutral projection of the
rustflow.read/2 generation (tests/installed/workspace_export.py): input route,
counts, runs with their recorded plan budgets, invocations with their lineage
edges, assets, materializations and check results. They cover recorded asset
outputs beside object passing, a budgeted plan with DATA inputs and a
control-only follower, and a standalone materialization.

``--concurrent-kill`` is PostgreSQL-specific: four installed processes, each
with two workers, contend for one run, and one engine is killed while its
workers hold claims (docs/runbooks/postgres-preview.md).
"""

import argparse
import json
import os
import re
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path
from time import monotonic, sleep, time_ns

from local_preview import ROOT, require
from ordinary_asset_run import PYTHON as ASSET_RUN
from ordinary_objects import PROJECT, fixture_wheel
from postgres_preview import Journey
from preview_matrix import POSTGRES_IMAGE
from workspace_export import export_postgres, export_sqlite, projection

PRELUDE = """\
import os
from pathlib import Path
from time import sleep

from rflow.local import RetryTask, task


def mark(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write("x\\n")
        effect.flush()
        os.fsync(effect.fileno())


def gate(name):
    mark(name)
    # No wall-clock bound: the test always creates the release, and getcwd()
    # fails once the test has removed this work directory.
    while not Path(name + ".release").exists():
        os.getcwd()
        sleep(0.02)
"""

# Branching DAG: a definitive failure blocks its strict consumer, while a
# tolerant join waits for both parents' definitive outcomes and succeeds.
BRANCHING = PRELUDE + """

@task
def root():
    mark("root")
    return 7


@task(inputs={"value": "root"})
def left(value):
    mark("left")
    return value * 6


@task(inputs={"value": "root"})
def right(value):
    mark("right")
    raise ValueError("right fails deliberately")


@task(after=["left", "right"], trigger_rule="all_done")
def join():
    mark("join")
    return None


@task(inputs={"a": "left", "b": "right"})
def strict(a, b):
    mark("strict")
    return a


@task
def flag():
    mark("flag")
    return False
"""

RETRY = PRELUDE + """

@task
def seed():
    mark("seed")
    return 2**63 - 1


@task(inputs={"value": "seed"}, retry={"delay_ms": %d})
def flaky(value):
    first = not Path("flaky.effect").exists()
    mark("flaky")
    if first:
        raise RetryTask()
    return value


@task(inputs={"value": "flaky"})
def tail(value):
    mark("tail")
    return value == 2**63 - 1
"""
RETRY_DELAY_MS = 3000

# Exhaust a non-default retry budget (two retries, three attempts). The delay
# is long enough that each command returns before its retry is due, so both
# stores record the same command-by-command history (a 200 ms delay let one
# loaded store run the next attempt inside the same command).
EXTENDED_RETRY = PRELUDE + """

@task(retry={"delay_ms": %d, "max_retries": 2})
def exhaust():
    mark("exhaust")
    raise RetryTask()
"""

# An ordinary body loses its worker after an observable effect. The default
# policy holds the attempt; resume must not repeat it.
HOLD = PRELUDE + """

@task
def lost():
    mark("lost")
    os._exit(23)


@task(inputs={"value": "lost"})
def dependent(value):
    mark("dependent")
    return value


@task
def independent():
    mark("independent")
    return 3
"""

# The author permits a fresh attempt after an ambiguous loss: the engine
# is killed while the first attempt's body waits at its gate.
LOSS_SAFE = PRELUDE + """

@task(loss_policy="retry_safe")
def lost_safe():
    first = not Path("lost_safe.effect").exists()
    if first:
        gate("lost_safe")
    else:
        mark("lost_safe")
    return 9


@task(inputs={"value": "lost_safe"})
def after_safe(value):
    mark("after_safe")
    return value + 1
"""

RERUN = PRELUDE + """

@task
def a_source():
    mark("a_source")
    return 5


@task(inputs={"value": "a_source"})
def b_transform(value):
    mark("b_transform")
    raise ValueError("original b_transform fails")


@task(inputs={"value": "b_transform"})
def c_load(value):
    mark("c_load")
    return value + 1


@task
def d_sibling():
    mark("d_sibling")
    return True
"""
RERUN_OLD = b'    raise ValueError("original b_transform fails")\n'
RERUN_NEW = b"    return value * 10\n"

# One worker: a_root is accepted, then b_block runs (alphabetical) and blocks
# while c_dep and d_free are still queued.
CANCEL = PRELUDE + """

@task
def a_root():
    mark("a_root")
    return 1


@task(inputs={"value": "a_root"})
def b_block(value):
    gate("b_block")
    mark("b_late")
    return value + 1


@task(inputs={"value": "b_block"})
def c_dep(value):
    mark("c_dep")
    return value


@task(inputs={"value": "a_root"})
def d_free(value):
    mark("d_free")
    return value
"""

OBJECTS = PRELUDE + """

@task(output_codec=%r)
def produce():
    mark("produce")
    return {"rows": [1, 2, 3], "label": "exact"}


@task(inputs={"value": "produce"}, output_codec=%r)
def consume(value):
    mark("consume")
    return {"total": sum(value["rows"]), "label": value["label"]}


@task(inputs={"value": "consume"})
def summary(value):
    mark("summary")
    return value["total"]
"""

# A packaged custom codec, pinned by its installed origin on both stores.
CUSTOM_OBJECTS = PRELUDE + """

@task(output_codec={"id": "custom", "version": 1, "module": "%(project)s.codec", "max_bytes": 1024})
def produce():
    from %(project)s.model import Point
    mark("produce")
    return Point(-7, "exact")


@task(inputs={"value": "produce"})
def summary(value):
    from %(project)s.model import Point
    mark("summary")
    assert type(value) is Point and value.y == "exact"
    return value.x
""" % {"project": PROJECT}

NAMED = PRELUDE + """

@task(outputs={"left": {"id": "json", "max_bytes": 64},
               "right": {"id": "json", "max_bytes": 64}})
def producer():
    mark("producer")
    return {"left": False, "right": {"numbers": [19, 23]}}


@task(inputs={"value": {"task": producer, "output": "right"}})
def consumer(value):
    mark("consumer")
    return sum(value["numbers"])
"""

MATERIALIZE = PRELUDE + """

@task(assets=["example:rows"])
def producer():
    mark("producer")
    return bytes(range(256)) * 4
"""

# Recorded plan budgets with DATA inputs and a control-only follower.
BUDGETED = PRELUDE + """
budgets = {"task_ms": 120000, "exchange_ms": 2000, "staging_ms": 5000}


@task
def a_source():
    return 5


@task(inputs={"value": "a_source"})
def b_transform(value):
    return value * 2


@task(inputs={"value": "b_transform", "base": "a_source"})
def c_load(value, base):
    return value + base


@task(after=["c_load"])
def d_sibling():
    return True
"""

ONCE = PRELUDE + """

@task(once={"asset": "warehouse:orders", "partition": "2026-11-29"})
def load():
    mark("load")
    os._exit(23)
"""

# Manual resolution of held once tasks: reconcile a confirmed result, run one
# recorded deliberate replacement on resume, and release exclusion only.
ONCE_RESOLUTION = PRELUDE + """

@task
def seed():
    mark("seed")
    return 1


@task(inputs={"value": "seed"}, once={"asset": "warehouse:orders", "partition": "2026-12-01"})
def confirmed(value):
    mark("confirmed")
    os._exit(23)


@task(inputs={"value": "seed"}, once={"asset": "warehouse:orders", "partition": "2026-12-02"})
def retried(value):
    mark("retried")
    if Path("lose").exists():
        os._exit(23)
    return value + 10


@task(inputs={"value": "seed"}, once={"asset": "warehouse:orders", "partition": "2026-12-03"})
def released(value):
    mark("released")
    os._exit(23)


@task(inputs={"value": "confirmed"})
def confirmed_child(value):
    mark("confirmed_child")
    return value * 2


@task(inputs={"value": "retried"})
def retried_child(value):
    mark("retried_child")
    return value * 3


@task(inputs={"value": "released"})
def released_child(value):
    mark("released_child")
    return value


@task(inputs={"value": "seed"})
def unrelated(value):
    mark("unrelated")
    return value + 100
"""

# Differences that are documented backend scope, keyed by scenario. Each
# entry names the step labels whose recorded outcome may differ. Every
# compared route currently records identical outcomes on both stores.
INTENDED = {}


def now_ms():
    return time_ns() // 1_000_000


UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
# Run-local identities. A rerun revision and a materialization ID digest
# the store's own commit identities, so they differ between stores.
# A worker incarnation is a SQLite hex token or a PostgreSQL UUID.
# An execution-engine run key and its creation time are run-local too.
VOLATILE_KEYS = {"eligible_at_ms", "incarnation", "commit", "attempt", "revision",
                 "worker_incarnation", "materialization", "run", "created_at_ms"}
# Dispatched-task cancellation outcome of the engine, named as the old route's.
DISPOSITION = {"held_for_recovery": "held"}


def disposition(ack):
    """The cancel outcome of an old-route or execution-engine acknowledgement."""
    outcome = ack["disposition"] if "disposition" in ack else ack["outcome"]
    return DISPOSITION.get(outcome, outcome)


class Normalizer:
    """Map run-local identities to stable placeholders in first-seen order."""

    def __init__(self, paths):
        self.paths = sorted((str(p) for p in paths), key=len, reverse=True)
        self.seen = {}

    def token(self, kind, value):
        key = (kind, value)
        if key not in self.seen:
            self.seen[key] = f"<{kind}{sum(k == kind for k, _ in self.seen)}>"
        return self.seen[key]

    def text(self, value):
        for path in self.paths:
            value = value.replace(path, "<path>")
        value = UUID.sub(lambda m: self.token("id", m.group()), value)
        return value

    def value(self, value, key=None):
        if isinstance(value, dict):
            return {k: self.value(v, k) for k, v in sorted(value.items())}
        if isinstance(value, list):
            return [self.value(v) for v in value]
        if key == "worker" and isinstance(value, str):
            # Which local worker of a cohort claims a task is scheduling, not
            # a logical outcome.
            return "<worker>"
        if key in VOLATILE_KEYS and isinstance(value, (str, int)):
            return self.token(key, value)
        if key == "id" and isinstance(value, str) and value.startswith("materialization:"):
            return self.token("materialization", value)
        if isinstance(value, str):
            return self.text(value)
        return value


def refusal(stderr):
    """The final diagnostic line, without paths or identities."""
    lines = [line.strip() for line in stderr.splitlines() if line.strip()]
    return lines[-1] if lines else ""


class Store:
    """One fresh store of one backend for one scenario."""

    def __init__(self, backend, scenario):
        self.backend = backend
        self.scenario = scenario
        self.cwd = backend.root / backend.name / scenario
        self.cwd.mkdir(parents=True)
        self.cas = self.cwd / "cas"
        self.cas.mkdir(mode=0o700)
        self.steps = []
        self.normal = Normalizer([backend.root])
        backend.open(self)

    @property
    def flow(self):
        return self.backend.flow

    def write(self, source, name="dag.py"):
        path = self.cwd / name
        path.write_text(source, encoding="utf-8") if isinstance(source, str) else path.write_bytes(source)
        return path

    def args(self, verb, *rest, source=True, target=None):
        return self.backend.args(self, verb, *rest, source=source, target=target)

    def invoke(self, label, argv, *, expect, env=None):
        result = subprocess.run(
            argv, cwd=self.cwd, env=env or self.backend.env(self), capture_output=True,
            check=False,
        )
        return self.record(label, result.returncode, result.stdout, result.stderr, expect)

    def record(self, label, code, stdout, stderr, expect):
        stdout = stdout.decode("utf-8", errors="replace")
        stderr = stderr.decode("utf-8", errors="replace")
        require(
            code in (expect if isinstance(expect, tuple) else (expect,)),
            f"{self.backend.name}/{self.scenario}/{label}: exit {code}, expected {expect}\n"
            f"stdout: {stdout}\nstderr: {stderr}",
        )
        try:
            report = json.loads(stdout) if stdout.strip() else None
        except json.JSONDecodeError:
            report = {"unparsed": stdout}
        step = {
            "label": label,
            "exit": code,
            "report": self.normal.value(report),
            "refusal": self.normal.text(refusal(stderr)) if code not in (0, 1) else "",
        }
        self.steps.append(step)
        return report

    def effects(self):
        return {
            path.stem: path.read_text().count("x")
            for path in sorted(self.cwd.glob("*.effect"))
        }

    def checkpoint(self, label):
        """Record body effects and durable native attempts/acceptances."""
        facts = self.backend.facts(self)
        self.steps.append({
            "label": label,
            "effects": self.effects(),
            "attempts": facts[0],
            "accepted": facts[1],
        })
        return facts

    def outcome(self):
        return self.steps


SQLITE_STATES = {"dispatch": "active", "accepted": "complete", "retry_failed": "retry_scheduled"}


class Sqlite:
    name = "sqlite"

    def __init__(self, root, journey):
        self.root = root
        self.journey = journey
        self.flow = journey.flow

    def open(self, store):
        store.db = store.cwd / "run.sqlite"

    def env(self, store, target=None):
        return self.journey.env

    def storage(self, store, target=None):
        return ["--db", target or store.db]

    def args(self, store, verb, *rest, source=True, target=None):
        if verb == "rerun":
            return [self.flow, "rerun", store.cwd / "dag.py", "--from-db", store.db, *rest,
                    "--db", store.cwd / f"{target}.sqlite"]
        src = [store.cwd / "dag.py"] if source else []
        db = store.cwd / f"{target}.sqlite" if target else store.db
        return [self.flow, verb, *src, "--db", db, *rest]

    def target_env(self, store, target):
        return self.journey.env

    def facts(self, store, target=None):
        db = store.cwd / f"{target}.sqlite" if target else store.db
        if not db.exists():
            return [], []
        with closing(sqlite3.connect(f"file:{db}?mode=ro", uri=True)) as conn:
            if conn.execute("SELECT 1 FROM sqlite_master WHERE name = 'acceptance'").fetchone():
                # Execution engine: attempts and acceptances (succeeded or failed).
                # The outcome digest covers the attempt's measured worker report
                # (body times, CPU), so it is attempt-local; accepted values are
                # compared through the run report.
                attempts = sorted(conn.execute("SELECT task, epoch, state FROM attempt"))
                accepted = sorted(conn.execute(
                    "SELECT task, epoch, status = 'succeeded' FROM acceptance"))
                return ([list(a) for a in attempts],
                        [[t, e, bool(ok)] for t, e, ok in accepted])
            attempts = sorted(
                (task, epoch, SQLITE_STATES.get(state, state))
                for task, epoch, state in conn.execute("SELECT task, epoch, state FROM attempt")
            )
            accepted = sorted(
                (task, epoch, bool(ok), digest)
                for task, epoch, ok, digest in conn.execute(
                    "SELECT task, epoch, succeeded, digest FROM accepted")
            )
        return [list(a) for a in attempts], [list(a) for a in accepted]

    def recovery(self, store, read=False):
        return [store.db]

    def export(self, store, directory):
        return export_sqlite(self.flow, store.cwd, self.journey.env, directory, store.db)

    def authority(self, store):
        result = subprocess.run(
            [self.flow, "recovery", "authority", store.db, "--json"], cwd=store.cwd,
            env=self.journey.env, capture_output=True, check=True,
        )
        return json.loads(result.stdout)["data"]


class Postgres:
    name = "postgres"

    def __init__(self, root, journey):
        self.root = root
        self.journey = journey
        self.flow = journey.flow

    def open(self, store):
        store.database = f"parity_{store.scenario}"
        self.journey.sql("postgres", f"CREATE DATABASE {store.database}")

    def env(self, store, target=None):
        return self.journey.flow_env(target and f"{store.database}_{target}" or store.database)

    def args(self, store, verb, *rest, source=True, target=None):
        if verb == "rerun":
            database = f"{store.database}_{target}"
            self.journey.sql("postgres", f"CREATE DATABASE {database}")
            return [self.flow, "rerun", store.cwd / "dag.py", "--postgres", *rest,
                    "--target-database", database]
        src = [store.cwd / "dag.py"] if source else []
        return [self.flow, verb, *src, "--postgres", *rest]

    def target_env(self, store, target):
        return self.env(store, target)

    def facts(self, store, target=None):
        database = f"{store.database}_{target}" if target else store.database
        if self.journey.sql(database, "SELECT to_regnamespace('flow_native_v2') IS NOT NULL").strip() == "t":
            attempts = json.loads(self.journey.sql(database, """
                SELECT coalesce(json_agg(json_build_array(task, epoch, state)
                                         ORDER BY task, epoch), '[]')
                FROM flow_native_v2.attempt""") or "[]")
            accepted = json.loads(self.journey.sql(database, """
                SELECT coalesce(json_agg(json_build_array(task, epoch, status = 'succeeded')
                                         ORDER BY task, epoch), '[]')
                FROM flow_native_v2.acceptance""") or "[]")
            return attempts, accepted
        if self.journey.sql(database, "SELECT to_regnamespace('flow_native_v1') IS NULL").strip() == "t":
            return [], []
        attempts = json.loads(self.journey.sql(database, """
            SELECT coalesce(json_agg(json_build_array(task, epoch, state)
                                     ORDER BY task, epoch), '[]')
            FROM flow_native_v1.attempt""") or "[]")
        accepted = json.loads(self.journey.sql(database, """
            SELECT coalesce(json_agg(json_build_array(c.task, t.epoch, c.succeeded, c.outcome)
                                     ORDER BY c.task), '[]')
            FROM flow_native_v1.acceptance c JOIN flow_native_v1.attempt t ON t.id = c.attempt""")
                              or "[]")
        return attempts, accepted

    def export(self, store, directory):
        return export_postgres(self.journey, store.database, store.cwd, directory)

    def recovery(self, store, read=False):
        target = ["--postgres-socket", self.journey.socket, "5432", store.database, "postgres"]
        if read:
            authority = self.authority(store)
            target += [authority["namespace"], authority["incarnation"]]
        return target

    def authority(self, store):
        namespace, incarnation = self.journey.sql(
            store.database, "SELECT namespace, incarnation FROM flow_native_v1.deployment",
        ).strip().split("|")
        return {"namespace": namespace, "incarnation": incarnation}


def wait_file(path, process):
    # No wall-clock deadline: bounded by the process that must write `path`.
    while not path.exists():
        if process.poll() is not None:
            raise AssertionError(f"process exited before {path.name}: {process.returncode}")
        sleep(0.02)


def tasks(report):
    """Each task's old-route `status`, or its execution-engine `state`."""
    return {name: row["status"] if "status" in row else row["state"]
            for name, row in report["tasks"].items()}


def output_contract(report, task):
    """The codec contract of a task's stored return value."""
    return report["tasks"][task]["outputs"]["return"]["codec_contract"]


def values(report):
    return {name: row.get("value") for name, row in report["tasks"].items() if "value" in row}


# Scenarios ---------------------------------------------------------------


def scenario_branching(store):
    store.write(BRANCHING)
    run = store.invoke("run", store.args("run", "--workers", "2"), expect=1)
    require(tasks(run) == {
        "root": "succeeded", "left": "succeeded", "right": "failed", "join": "succeeded",
        "strict": "upstream_failed", "flag": "succeeded",
    }, f"branching run: {tasks(run)}")
    require(values(run) == {"root": 7, "left": 42, "join": None, "flag": False}, "values")
    store.checkpoint("after run")
    store.invoke("resume", store.args("resume", "--workers", "2"), expect=1)
    store.invoke("inspect", store.args("inspect", source=False), expect=0)
    store.checkpoint("after resume")
    require(store.effects() == dict.fromkeys(("flag", "join", "left", "right", "root"), 1),
            "resume repeated a definitive outcome")


def scenario_retry(store):
    store.write(RETRY % RETRY_DELAY_MS)
    started = now_ms()
    # A run follows its retries to settlement: stop after the first two
    # attempts so the retry stays scheduled across processes.
    run = store.invoke("run", store.args("run", "--workers", "2", "--max-attempts", "2"),
                       expect=1)
    require(tasks(run) == {"seed": "succeeded", "flaky": "retry_wait", "tail": "waiting"},
            f"retry run: {tasks(run)}")
    eligible = run["tasks"]["flaky"]["eligible_at_ms"]
    require(started + RETRY_DELAY_MS <= eligible <= now_ms() + RETRY_DELAY_MS, "deadline")
    store.checkpoint("retry waiting")
    # A resume with no slots verifies the plan and reports without work (exit 0:
    # submitting or verifying without slots is not a settled failure).
    early = store.invoke("early resume", store.args("resume", "--slots", "0"), expect=0)
    require(tasks(early) == tasks(run), "early resume moved the retry")
    sleep(max(0, eligible - now_ms() + 100) / 1000)
    done = store.invoke("resume", store.args("resume", "--workers", "2"), expect=0)
    require(values(done) == {"seed": 2**63 - 1, "flaky": 2**63 - 1, "tail": True}, "retry values")
    store.checkpoint("after resume")
    require(store.effects() == {"flaky": 2, "seed": 1, "tail": 1}, "retry effects")


def scenario_extended_retry(store):
    store.write(EXTENDED_RETRY % RETRY_DELAY_MS)
    # A run follows its retries to settlement: bound the first two commands
    # to one attempt each so the scheduled retry is observed between commands.
    for round in range(3):
        bound = ["--max-attempts", "1"] if round < 2 else []
        report = store.invoke(f"attempt {round}", store.args(
            "run" if round == 0 else "resume", "--workers", "1", *bound), expect=1)
        if round == 2:
            break
        status = tasks(report)["exhaust"]
        require(status == "retry_wait", f"extended retry attempt {round}: {status}")
        sleep(max(0, report["tasks"]["exhaust"]["eligible_at_ms"] - now_ms() + 100) / 1000)
    require(tasks(report) == {"exhaust": "failed"}, f"extended retry: {tasks(report)}")
    store.checkpoint("final")
    require(store.effects() == {"exhaust": 3}, "extended retry attempts")


LOST = {"lost": "failed", "dependent": "upstream_failed", "independent": "succeeded"}


def scenario_hold(store):
    store.write(HOLD)
    # The engine's worker survives a body that exits without a reply: a final
    # `child_protocol` failure in the same run (a lost lease is held; see
    # ordinary_fault_boundaries --paused-worker). Nothing repeats the body.
    run = store.invoke("run", store.args("run", "--workers", "1"), expect=1)
    require(tasks(run) == LOST and run["tasks"]["lost"]["failure"] == "child_protocol",
            f"lost body: {run['tasks']}")
    store.invoke("inspect after loss", store.args("inspect", source=False), expect=0)
    report = store.invoke("resume", store.args("resume", "--workers", "1"), expect=1)
    require(tasks(report) == LOST, f"lost body after resume: {tasks(report)}")
    ack = store.invoke("cancel settled", store.args("cancel", "lost", source=False), expect=0)
    require(disposition(ack) == "already_accepted", f"cancel settled: {ack}")
    again = store.invoke("resume again", store.args("resume", "--workers", "1"), expect=1)
    require(tasks(again) == LOST, "second resume changed the settled failure")
    store.checkpoint("after resume")
    require(store.effects() == {"independent": 1, "lost": 1}, "held body repeated")


def scenario_loss_safe(store):
    store.write(LOSS_SAFE)
    # SIGKILL the run's native engine while the body waits; the body is
    # released after the kill and returns into a dead worker.
    run = subprocess.Popen(store.args("run", "--workers", "1"), cwd=store.cwd,
                           env=store.backend.env(store), stdout=subprocess.DEVNULL,
                           stderr=subprocess.DEVNULL)
    try:
        wait_file(store.cwd / "lost_safe.effect", run)
        [pid] = Path(f"/proc/{run.pid}/task/{run.pid}/children").read_text().split()
        exe = Path(f"/proc/{pid}/exe").resolve(strict=True)
        require(exe.name == "flow-local" and exe.is_relative_to(store.flow.parents[1]),
                "refusing to signal a process outside the installed engine")
        fd = os.pidfd_open(int(pid))
        try:
            signal.pidfd_send_signal(fd, signal.SIGKILL)
        finally:
            os.close(fd)
        require(run.wait() == 137, "the engine did not die by SIGKILL")
    finally:
        (store.cwd / "lost_safe.release").touch()
        if run.poll() is None:
            run.kill()
        run.wait()
    store.checkpoint("after loss")
    # The resume waits out the lost lease and replaces the attempt once.
    report = store.invoke("resume", store.args("resume", "--workers", "1"), expect=0)
    require(values(report) == {"lost_safe": 9, "after_safe": 10}, f"loss safe: {values(report)}")
    store.checkpoint("after recovery")
    require(store.effects() == {"after_safe": 1, "lost_safe": 2}, "retry-safe effects")


def scenario_rerun(store):
    source = store.write(RERUN)
    store.write(RERUN.encode().replace(RERUN_OLD, RERUN_NEW), "edited.py")
    run = store.invoke("run", store.args("run", "--workers", "2"), expect=1)
    require(tasks(run) == {"a_source": "succeeded", "b_transform": "failed",
                           "c_load": "blocked", "d_sibling": "succeeded"}, f"rerun parent: {tasks(run)}")
    selection = ["--task", "b_transform", "--include-downstream",
                 "--repair-task", "b_transform", "--repair-source", store.cwd / "edited.py"]
    dry = [*store.args("rerun", *selection, target="dry")[:-2], "--dry-run"]
    store.invoke("dry run", dry, expect=0)
    child = store.invoke("repaired rerun", store.args("rerun", *selection, target="child"), expect=0)
    require(values(child) == {"b_transform": 50, "c_load": 51},
            f"rerun child values: {values(child)}")
    store.checkpoint("parent after rerun")
    attempts, accepted = store.backend.facts(store, "child")
    store.steps.append({"label": "child facts", "attempts": attempts, "accepted": accepted,
                        "effects": store.effects()})
    source.unlink()
    store.invoke("inspect child", store.backend.args(store, "inspect", source=False, target="child"),
                 expect=0, env=store.backend.target_env(store, "child"))


def blocked_run(store, label, before):
    """Start a one-worker run and stop at b_block's gate, then call before(),
    which holds b_block by cancelling it.

    The gate opens only after the run has exited: a held attempt's next
    lease renewal fails and the worker stops its body, so b_block never
    returns (`b_late` is never written) on either store, under any load.
    Releasing earlier would race the body's return against that renewal."""
    run = store.args("run", "--workers", "1")
    with subprocess.Popen(run, cwd=store.cwd, env=store.backend.env(store),
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
        try:
            wait_file(store.cwd / "b_block.effect", process)
            before()
            stdout, stderr = process.communicate()
        finally:
            (store.cwd / "b_block.release").touch()
            if process.returncode is None:
                process.communicate()
        store.record(label, process.returncode, stdout, stderr, (1, 2))


def scenario_cancel(store):
    store.write(CANCEL)

    def cancel():
        ack = store.invoke("cancel queued", store.args("cancel", "c_dep", source=False), expect=0)
        require(disposition(ack) == "cancelled_before_dispatch", f"queued: {ack}")
        ack = store.invoke("cancel running", store.args("cancel", "b_block", source=False), expect=0)
        require(disposition(ack) == "held", f"running: {ack}")
        ack = store.invoke("cancel accepted", store.args("cancel", "a_root", source=False), expect=0)
        require(disposition(ack) == "already_accepted", f"accepted: {ack}")

    blocked_run(store, "run", cancel)
    # Stopping the held body freed the run's one slot, so d_free ran in the
    # same run on both stores.
    store.invoke("inspect before resume", store.args("inspect", source=False), expect=0)
    store.invoke("repeat cancel", store.args("cancel", "b_block", source=False), expect=0)
    report = store.invoke("resume", store.args("resume", "--workers", "1"), expect=1)
    final = {"a_root": "succeeded", "b_block": "held", "c_dep": "cancelled", "d_free": "succeeded"}
    require(tasks(report) == final, f"cancel: {tasks(report)}")
    store.invoke("inspect", store.args("inspect", source=False), expect=0)
    store.checkpoint("after cancel")
    require(store.effects() == {"a_root": 1, "b_block": 1, "d_free": 1},
            f"cancel effects: {store.effects()}")


def scenario_cancel_run(store):
    store.write(CANCEL)

    def cancel():
        ack = store.invoke("cancel run", store.args("cancel", "--run", source=False), expect=0)
        dispositions = {name: DISPOSITION.get(value, value) for name, value in ack["tasks"].items()}
        require(ack["outcome"] == "unresolved" and dispositions == {
            "a_root": "already_accepted", "b_block": "held",
            "c_dep": "cancelled_before_dispatch", "d_free": "cancelled_before_dispatch",
        }, f"run cancel: {ack}")

    blocked_run(store, "run", cancel)
    require("b_late" not in store.effects(), "the held body returned")
    store.invoke("inspect", store.args("inspect", source=False), expect=0)
    store.invoke("repeat cancel run", store.args("cancel", "--run", source=False), expect=0)
    store.invoke("cancel task after run", store.args("cancel", "d_free", source=False), expect=0)
    store.invoke("resume", store.args("resume", "--workers", "1"), expect=(1, 2))
    store.checkpoint("after run cancel")
    require("d_free" not in store.effects() and "c_dep" not in store.effects(), "cancelled ran")


def objects(codec):
    def scenario(store):
        store.write(OBJECTS % (codec, codec))
        cas = ["--artifact-root", store.cas]
        # Pickle runs only under the trust policy, refused before any write.
        trust = [] if codec == "json" else ["--trust-codecs"]
        if trust:
            store.invoke("untrusted run", store.args("run", *cas, "--workers", "2"), expect=2)
        run = store.args("run", *cas, "--workers", "2", *trust)
        report = store.invoke("run", run, expect=0)
        # A small inline value of the built-in JSON codec is shown as itself;
        # a pickle value is never decoded by a report.
        expected = {"summary": 6}
        if codec == "json":
            expected.update(produce={"rows": [1, 2, 3], "label": "exact"},
                            consume={"total": 6, "label": "exact"})
        require(values(report) == expected, f"objects: {values(report)}")
        require(len({output_contract(report, name) for name in ("produce", "consume")}) == 1
                and output_contract(report, "produce") != output_contract(report, "summary"),
                "object codec")
        store.invoke("inspect", store.args("inspect", source=False), expect=0)
        store.checkpoint("after run")
    return scenario


def objects_custom(store):
    store.write(CUSTOM_OBJECTS)
    report = store.invoke("run", store.args(
        "run", "--artifact-root", store.cas, "--workers", "1", "--trust-codecs"), expect=0)
    require(values(report) == {"summary": -7}, f"custom objects: {values(report)}")
    require(output_contract(report, "produce") != output_contract(report, "summary"),
            "custom codec")
    store.invoke("inspect", store.args("inspect", source=False), expect=0)
    store.checkpoint("after run")
    require(store.effects() == {"produce": 1, "summary": 1}, "custom object effects")


def scenario_named(store):
    store.write(NAMED)
    cas = ["--artifact-root", store.cas]
    report = store.invoke("run", store.args("run", *cas, "--workers", "1"), expect=0)
    require(values(report) == {"consumer": 42}, f"named: {values(report)}")
    store.invoke("inspect", store.args("inspect", source=False), expect=0)
    store.checkpoint("after run")


def scenario_materialize(store):
    store.write(MATERIALIZE)
    cas = ["--artifact-root", store.cas]
    store.invoke("materialize", store.args("materialize", *cas), expect=0)
    store.invoke("inspect", store.args("inspect-materialization", "example:rows", source=False),
                 expect=0)
    store.invoke("repeat", store.args("materialize", *cas), expect=(0, 1, 2))
    store.checkpoint("after materialize")


def export_view(store, label):
    """Export the store's workspace catalog and record its neutral projection."""
    directory = store.cwd / f"catalog-{label}"
    store.backend.export(store, directory)
    view = projection(directory)
    store.record(f"export {label}", 0, json.dumps(view).encode(), b"", 0)
    return view


def scenario_export_assets(store):
    store.write(ASSET_RUN)
    cas = ["--artifact-root", store.cas]
    store.invoke("run", store.args("run", *cas, "--workers", "1"), expect=0)
    view = export_view(store, "assets")
    require(view["input_route"] == "ordinary_inputs", f"assets: {view['input_route']}")
    require(sum(len(a["materializations"]) for a in view["assets"].values()) == 3,
            f"assets: {view['assets']}")


def scenario_export_budgets(store):
    store.write(BUDGETED)
    store.invoke("run", store.args("run", "--workers", "1"), expect=0)
    view = export_view(store, "budgets")
    [run] = view["runs"].values()
    require(run["plan_budgets"] == {"task_ms": 120000, "exchange_ms": 2000, "staging_ms": 5000},
            f"budgets: {run['plan_budgets']}")
    require(run["tasks"]["c_load"]["inputs"]
            and run["tasks"]["d_sibling"]["inputs"] == [], f"budgets: {run['tasks']}")


def scenario_export_materialize(store):
    store.write(MATERIALIZE)
    store.invoke("materialize", store.args("materialize", "--artifact-root", store.cas), expect=0)
    export_view(store, "materialize")


def scenario_once(store):
    store.write(ONCE)
    run = store.args("run", "--workers", "1")
    report = store.invoke("run", run, expect=2)
    require(tasks(report) == {"load": "held"}, f"once: {report}")
    report = store.invoke("resume", store.args("resume", "--workers", "1"), expect=1)
    require(tasks(report) == {"load": "held"}, f"once resume: {report}")
    store.checkpoint("after resume")
    require(store.effects() == {"load": 1}, "once scope repeated")


RECOVERY_SDK = """\
import json
import sys

import rflow

spec = json.loads(sys.argv[1])
target = spec["target"]
if isinstance(target, dict):
    target = rflow.PostgresRecoverySocket(**target)
reads = {key: spec[key] for key in ("namespace", "incarnation") if key in spec}
try:
    if spec["operation"] == "reconcile":
        result = rflow.reconcile_once(target, native_executable=spec["flow"], **spec["request"])
    else:
        result = rflow.once_reconciliation_history(
            target, *spec["invocation"], native_executable=spec["flow"], **reads)
    print(json.dumps(result))
except rflow.NativeCommandError as error:
    print(json.dumps({"code": str(error)}))
    sys.exit(2)
"""


class Recovery:
    """`rflow recovery` on either backend, with exact hold selectors."""

    def __init__(self, store):
        self.store = store
        backend = store.backend
        self.authority = backend.authority(store)
        self.identity = [self.authority["namespace"], self.authority["incarnation"]]
        self.revision = None

    def __call__(self, label, verb, *rest, read=False, expect=0):
        target = self.store.backend.recovery(self.store, read=read)
        return self.store.invoke(
            label, [self.store.flow, "recovery", verb, *target, *rest, "--json"], expect=expect)

    def read(self, label, verb, task, run="local-preview-v1"):
        return self(label, verb, run, self.revision, task, read=True)["data"]

    def sdk(self, label, operation, *, expect=0, **spec):
        """The same recovery through the installed rflow functions."""
        store = self.store
        script = store.write(RECOVERY_SDK, "recovery_sdk.py")
        if isinstance(store.backend, Postgres):
            spec["target"] = {"socket_dir": str(store.backend.journey.socket), "port": 5432,
                              "database": store.database, "role": "postgres"}
            if operation == "history":
                spec.update(self.authority)
        else:
            spec["target"] = str(store.db)
        spec.update(operation=operation, flow=str(store.flow))
        return store.invoke(label, [store.flow.with_name("python"), "-I", script,
                                    json.dumps(spec)], expect=expect)

    def hold(self, task):
        data = self.read(f"hold {task}", "hold", task)
        require(data["found"], f"{task} is not held")
        return data["record"]["summary"]

    def reconcile(self, label, task, summary, value, *, attempt=None, expect=0):
        return self(label, "reconcile-once", *self.identity, "local-preview-v1", self.revision,
                    task, attempt or summary["attempt"], str(summary["generation"]), value,
                    "operator:w18", "destination-confirmed", expect=expect)

    def repeat(self, label, task, summary, replacement, *, expect=0):
        return self(label, "repeat-once", *self.identity, "local-preview-v1", self.revision, task,
                    summary["attempt"], str(summary["generation"]), *replacement,
                    "operator:w18", "retry-accepted", "possible_overlap_and_duplicate_effects",
                    expect=expect)

    def release(self, label, task, summary, *, expect=0):
        return self(label, "release-without-repeat", *self.identity, "local-preview-v1",
                    self.revision, task, summary["attempt"], str(summary["generation"]),
                    "operator:w18", "destination-released", expect=expect)


def held_once_resolution(store):
    """Run ONCE_RESOLUTION until its three once tasks are held."""
    store.write(ONCE_RESOLUTION)
    (store.cwd / "lose").touch()
    run = store.invoke("run", store.args("run", "--workers", "1"), expect=2)
    require(tasks(run) == {
        "seed": "succeeded", "confirmed": "held", "retried": "held", "released": "held",
        "confirmed_child": "blocked", "retried_child": "blocked", "released_child": "blocked",
        "unrelated": "succeeded",
    }, f"once resolution run: {tasks(run)}")
    (store.cwd / "lose").unlink()
    recovery = Recovery(store)
    dry = store.invoke("rerun unrelated dry run",
                       [*store.args("rerun", "--task", "unrelated", target="dry")[:-2],
                        "--dry-run"], expect=0)
    recovery.revision = dry["rerun"]["parent_revision"]
    return recovery


def scenario_once_resolution(store):
    recovery = held_once_resolution(store)
    confirmed, retried, released = map(recovery.hold, ("confirmed", "retried", "released"))
    replacement = ["local-preview-repeat-v1", recovery.revision, "retried"]

    # Reconcile: a stale selector and the wrong task are denied without a
    # record; the exact request records the value once; a changed replay is
    # denied and the exact replay returns the retained record.
    for label, task, attempt in (("stale attempt", "confirmed", "not-the-attempt"),
                                 ("wrong task", "confirmed_child", None),
                                 ("failed value", "confirmed", None)):
        value = "4.5" if label == "failed value" else "41"
        recovery.reconcile(f"reconcile {label}", task, confirmed, value, attempt=attempt,
                           expect=2)
    require(not recovery.read("history before reconcile", "once-reconciliation",
                              "confirmed")["found"], "a refused reconciliation left a record")
    record = recovery.reconcile("reconcile", "confirmed", confirmed, "41")["data"]
    require(record["action"] == "reconcile_completed" and record["value"] == 41,
            f"reconciliation: {record}")
    require(recovery.reconcile("reconcile replay", "confirmed", confirmed, "41")["data"] == record,
            "exact reconciliation replay differs")
    recovery.reconcile("reconcile changed", "confirmed", confirmed, "42", expect=2)
    request = {"namespace": recovery.identity[0], "incarnation": recovery.identity[1],
               "run": "local-preview-v1", "revision": recovery.revision, "task": "confirmed",
               "attempt": confirmed["attempt"], "hold_generation": int(confirmed["generation"]),
               "value": 41, "actor": "operator:w18", "reason": "destination-confirmed"}
    require(recovery.sdk("SDK reconcile replay", "reconcile", request=request) == record,
            "SDK exact replay differs")
    recovery.sdk("SDK reconcile changed", "reconcile", request={**request, "value": 42},
                 expect=2)
    require(recovery.sdk("SDK history", "history", invocation=[
        "local-preview-v1", recovery.revision, "confirmed"]) == record, "SDK history differs")
    recovery.repeat("repeat reconciled", "confirmed", confirmed,
                    ["local-preview-repeat-v1", recovery.revision, "confirmed"], expect=2)

    # Deliberate repeat: only the derived replacement; the decision runs
    # nothing and excludes a reconciliation.
    recovery.repeat("repeat wrong replacement", "retried", retried,
                    ["other-run", recovery.revision, "retried"], expect=2)
    decision = recovery.repeat("repeat", "retried", retried, replacement)["data"]
    require(decision["action"] == "deliberate_repeat", f"decision: {decision}")
    recovery.repeat("repeat replay", "retried", retried, replacement)
    recovery.reconcile("reconcile decided", "retried", retried, "7", expect=2)

    # Release exclusion only; the once guard keeps the original from running.
    recovery.release("release", "released", released)
    recovery.release("release replay", "released", released)
    require(store.effects() == {"seed": 1, "confirmed": 1, "retried": 1, "released": 1,
                                "unrelated": 1}, f"resolution ran a body: {store.effects()}")
    store.checkpoint("before resume")

    report = store.invoke("resume", store.args("resume", "--workers", "1"), expect=(1, 2))
    require({name: status for name, status in tasks(report).items() if name != "released"
             and name != "released_child"} == {
        "seed": "succeeded", "confirmed": "succeeded", "retried": "succeeded",
        "confirmed_child": "succeeded", "retried_child": "succeeded", "unrelated": "succeeded",
    }, f"resume after resolution: {tasks(report)}")
    require({k: v for k, v in values(report).items() if k in (
        "confirmed", "retried", "confirmed_child", "retried_child")} == {
        "confirmed": 41, "retried": 11, "confirmed_child": 82, "retried_child": 33,
    }, f"resolved values: {values(report)}")
    store.invoke("resume again", store.args("resume", "--workers", "1"), expect=(1, 2))
    store.checkpoint("after resume")
    require(store.effects() == {"seed": 1, "confirmed": 1, "retried": 2, "released": 1,
                                "unrelated": 1, "confirmed_child": 1, "retried_child": 1},
            f"resolution repeated or skipped a body: {store.effects()}")
    adopted = recovery.read("history retried", "once-reconciliation", "retried")
    require(adopted["found"] and adopted["record"]["action"] == "adopt_deliberate_repeat"
            and adopted["record"]["value"] == 11, f"adoption: {adopted}")
    recovery.read("history confirmed", "once-reconciliation", "confirmed")
    recovery.read("repeat history", "once-recovery", "retried")
    recovery.read("release history", "exclusion-release", "released")
    recovery.read("hold released", "hold", "released")
    recovery.read("hold retried after adoption", "hold", "retried")
    recovery("list", "list", *(["--limit", "10"]), read=True)
    recovery.repeat("repeat after adoption", "retried", retried, replacement)

    # Rerun: once tasks are refused before any target; unrelated tasks rerun.
    for task in ("confirmed", "retried", "seed"):
        store.invoke(f"rerun {task}", [*store.args("rerun", "--task", task, "--include-downstream",
                                                   target=f"once_{task}")[:-2], "--dry-run"],
                     expect=2)
    store.invoke("rerun unrelated", store.args("rerun", "--task", "unrelated", target="child"),
                 expect=0)
    attempts, accepted = store.backend.facts(store, "child")
    store.steps.append({"label": "child facts", "attempts": attempts, "accepted": accepted,
                        "effects": store.effects()})
    require(store.effects()["unrelated"] == 2 and store.effects()["retried"] == 2,
            f"rerun effects: {store.effects()}")


def scenario_once_lost_replacement(store):
    """A lost replacement is held; reconciling it resolves the original."""
    recovery = held_once_resolution(store)
    retried = recovery.hold("retried")
    replacement = ["local-preview-repeat-v1", recovery.revision, "retried"]
    recovery.repeat("repeat", "retried", retried, replacement)
    (store.cwd / "lose").touch()
    store.invoke("resume losing replacement", store.args("resume", "--workers", "1"),
                 expect=(1, 2))
    (store.cwd / "lose").unlink()
    store.invoke("resume after loss", store.args("resume", "--workers", "1"), expect=(1, 2))
    held = recovery.read("replacement hold", "hold", "retried", run="local-preview-repeat-v1")
    require(held["found"], f"lost replacement is not held: {held}")
    summary = held["record"]["summary"]
    recovery.repeat("repeat replacement", "retried", summary,
                    ["local-preview-repeat-v1", recovery.revision, "retried_child"], expect=2)
    recovery.reconcile("reconcile original decided", "retried", retried, "5", expect=2)
    record = recovery(
        "reconcile replacement", "reconcile-once", *recovery.identity, "local-preview-repeat-v1",
        recovery.revision, "retried", summary["attempt"], str(summary["generation"]), "true",
        "operator:w18", "destination-confirmed")["data"]
    require(record["value"] is True, f"replacement reconciliation: {record}")
    report = store.invoke("resume after reconcile", store.args("resume", "--workers", "1"),
                          expect=(1, 2))
    require(tasks(report)["retried"] == "succeeded"
            and values(report)["retried_child"] == 3, f"lost replacement: {tasks(report)}")
    recovery.read("history original", "once-reconciliation", "retried")
    store.checkpoint("after reconcile")
    require(store.effects()["retried"] == 2, f"replacement repeated: {store.effects()}")


def scenario_once_cancel(store):
    """Run-wide cancellation and a deliberate repeat exclude each other."""
    recovery = held_once_resolution(store)
    retried, released = recovery.hold("retried"), recovery.hold("released")
    replacement = ["local-preview-repeat-v1", recovery.revision, "retried"]
    recovery.repeat("repeat", "retried", retried, replacement)
    store.invoke("cancel run after repeat", store.args("cancel", "--run", source=False),
                 expect=(0, 2))
    store.checkpoint("after cancel attempt")
    recovery.reconcile("reconcile cancelled", "released", recovery.hold("released"), "3")
    store.invoke("resume", store.args("resume", "--workers", "1"), expect=(0, 1, 2))
    store.checkpoint("after resume")
    recovery.read("history released", "once-reconciliation", "released")
    del released


SCENARIOS = {
    "branching": scenario_branching,
    "retry": scenario_retry,
    "extended_retry": scenario_extended_retry,
    "hold": scenario_hold,
    "loss_safe": scenario_loss_safe,
    # `rerun` of an execution-engine run comes with linked runs (stage 5);
    # scenario_rerun is rebound there.
    "cancel": scenario_cancel,
    "cancel_run": scenario_cancel_run,
    "objects_json": objects("json"),
    "objects_pickle": objects("pickle"),
    "objects_custom": objects_custom,
    "named": scenario_named,
    "materialize": scenario_materialize,
    "once": scenario_once,
    "once_resolution": scenario_once_resolution,
    "once_lost_replacement": scenario_once_lost_replacement,
    "once_cancel": scenario_once_cancel,
    "export_assets": scenario_export_assets,
    "export_budgets": scenario_export_budgets,
    "export_materialize": scenario_export_materialize,
}


# PostgreSQL-specific: several installed processes contend for one run --------

RACE_ROOTS = 24
RACE = """\
import os
from pathlib import Path
from time import sleep

from rflow.local import task


def body(index):
    with Path(f"r{index:02d}.effect").open("a", encoding="utf-8") as effect:
        effect.write(f"{os.getpid()}\\n")
        effect.flush()
        os.fsync(effect.fileno())
    # No wall-clock bound: the test always creates the gate, and getcwd()
    # fails once the test has removed this work directory.
    while not Path("go").exists():
        os.getcwd()
        sleep(0.01)
    return index
""" + "".join(f"""

@task(loss_policy="retry_safe")
def r{i:02d}():
    return body({i})
""" for i in range(RACE_ROOTS)) + """

@task(after=[%s])
def sink():
    Path("sink.effect").write_text("x\\n")
    return True
""" % ", ".join(f'"r{i:02d}"' for i in range(RACE_ROOTS))
RACE_PROCESSES = 4


def parent(pid):
    stat = Path(f"/proc/{pid}/stat").read_text()
    return int(stat.rsplit(")", 1)[1].split()[1])


def engine(process, flow, body_pids):
    """The native flow-local child of an installed rflow CLI process that runs
    the given task bodies.

    The CLI launches short-lived children before the engine (`plan check`,
    a forked interpreter before exec), so the engine is named by observable
    state, its claimed bodies' ancestry, never by the first child seen."""
    owners = set()
    for pid in body_pids:
        chain = [pid, *ancestors(pid)]
        owners.update(child for child, up in zip(chain, chain[1:]) if up == process.pid)
    require(len(owners) == 1, f"expected one native engine child of flow, found {owners}")
    [pid] = owners
    exe = Path(f"/proc/{pid}/exe").resolve(strict=True)
    require(exe.name == "flow-local" and exe.is_relative_to(flow.parents[1]),
            "refusing to signal a process outside the installed engine")
    require(parent(pid) == process.pid, "the engine changed before it was named")
    return pid


def ancestors(pid):
    chain = []
    while pid > 1:
        try:
            stat = Path(f"/proc/{pid}/stat").read_text()
        except FileNotFoundError:
            break
        pid = int(stat.rsplit(")", 1)[1].split()[1])
        chain.append(pid)
    return chain


def check_concurrent_kill(journey):
    """SIGKILL one of four contending engines while its workers hold claims."""
    database = "race_concurrent_kill"
    journey.sql("postgres", f"CREATE DATABASE {database}")
    cwd = journey.root / database
    cwd.mkdir()
    source = cwd / "dag.py"
    source.write_text(RACE, encoding="utf-8")
    env = journey.flow_env(database)
    flow = journey.flow
    sql = lambda statement: journey.sql(database, statement)  # noqa: E731

    def effects():
        return {path.stem: path.read_text().split() for path in cwd.glob("r*.effect")}

    processes = []
    try:
        start = lambda verb: subprocess.Popen(  # noqa: E731
            [flow, verb, source, "--postgres", "--workers", "2"], cwd=cwd, env=env,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        processes.append(start("run"))
        # No wall-clock deadlines: every gated body holds its contender live,
        # so each wait ends at its claims or when a contender has exited.
        while not effects():
            require(processes[0].poll() is None, "run never claimed")
            sleep(0.02)
        processes.extend(start("resume") for _ in range(RACE_PROCESSES - 1))
        # Every worker of every process holds one gated claim.
        while len(effects()) < 2 * RACE_PROCESSES:
            require(all(p.poll() is None for p in processes), "a contender exited early")
            sleep(0.02)
        active = int(sql("SELECT count(*) FROM flow_native_v2.attempt WHERE state = 'running'"))
        incarnations = int(sql(
            "SELECT count(DISTINCT worker_incarnation) FROM flow_native_v2.attempt"))
        # One worker incarnation per engine process, each running two slots.
        require(active == 2 * RACE_PROCESSES and incarnations == RACE_PROCESSES,
                f"expected 8 concurrent claims on 4 incarnations, got {active}/{incarnations}")
        bodies = [int(pid) for pids in effects().values() for pid in pids]
        victim = engine(processes[2], flow, bodies)
        victim_tasks = {task for task, pids in effects().items()
                        if any(victim in ancestors(int(pid)) for pid in pids)}
        require(len(victim_tasks) == 2, f"victim does not hold two claims: {victim_tasks}")
        fd = os.pidfd_open(victim)
        try:
            signal.pidfd_send_signal(fd, signal.SIGKILL)
        finally:
            os.close(fd)
        require(processes[2].wait() != 0, "killed contender reported success")
        print(f"killed engine {victim} holding {sorted(victim_tasks)}", flush=True)
        (cwd / "go").touch()
        outputs = []
        for index, process in enumerate(processes):
            if index == 2:
                continue
            stdout, stderr = process.communicate()
            require(process.returncode in (0, 1),
                    f"survivor {index} exit {process.returncode}: {stderr.decode()[-2000:]}")
            outputs.append(json.loads(stdout))
        survivors_report = outputs[0]
        require(all(tasks(report) == tasks(survivors_report) for report in outputs),
                "survivors disagree about the retained outcome")
        stranded = {name for name, status in tasks(survivors_report).items()
                    if status != "succeeded"}
        require(stranded <= victim_tasks | {"sink"},
                f"work other than the victim's claims was stranded: {stranded}")
        # The victim's leases must expire before a retry-safe fresh attempt.
        # The leases end at fixed instants. Only a resume that started after
        # this bound can show they never let the run complete, however slowly
        # each resume ran.
        final, expired = None, False
        deadline = monotonic() + 120
        while final is None or tasks(final)["sink"] != "succeeded":
            require(not expired, f"run never completed: {final}")
            expired = monotonic() >= deadline
            result = subprocess.run(
                [flow, "resume", source, "--postgres", "--workers", "2"], cwd=cwd, env=env,
                capture_output=True, check=False)
            require(result.returncode in (0, 1), f"final resume: {result.stderr.decode()}")
            final = json.loads(result.stdout)
            if tasks(final)["sink"] != "succeeded":
                sleep(1)
        require(values(final) == {**{f"r{i:02d}": i for i in range(RACE_ROOTS)}, "sink": True},
                f"final values: {values(final)}")
    finally:
        (cwd / "go").touch()
        for process in processes:
            if process.poll() is None:
                process.kill()
            process.communicate()
    rows = json.loads(sql("""
        SELECT json_agg(json_build_array(t.task, t.epoch, t.state, t.worker_incarnation,
                                         c.commit_id IS NOT NULL) ORDER BY t.task, t.epoch)
        FROM flow_native_v2.attempt t LEFT JOIN flow_native_v2.acceptance c ON c.attempt = t.id"""))
    by_task = {}
    for task, epoch, state, worker, accepted in rows:
        by_task.setdefault(task, []).append((epoch, state, worker, accepted))
    counts = {task: len(pids) for task, pids in effects().items()}
    for task, history in by_task.items():
        require([row[0] for row in history] == list(range(1, len(history) + 1)),
                f"{task}: non-sequential epochs {history}")
        require([row[3] for row in history].count(True) == 1 and history[-1][3],
                f"{task}: not exactly one acceptance on the final attempt: {history}")
        if task in victim_tasks:
            require(len(history) == 2 and history[0][1] == "expired"
                    and history[1][1] == "succeeded" and history[0][2] != history[1][2],
                    f"{task}: lost claim was not replaced by one fresh fence: {history}")
            require(counts[task] == 2, f"{task}: expected the lost body and one retry")
        else:
            require(len(history) == 1 and history[0][1] == "succeeded",
                    f"{task}: unexpected repeat claim {history}")
            if task != "sink":
                require(counts[task] == 1, f"{task}: body ran {counts[task]} times")
    require(len(by_task) == RACE_ROOTS + 1, "missing task history")
    accepted_by = {row[2] for history in by_task.values() for row in history if row[3]}
    # One incarnation per engine process: each surviving contender accepted
    # its own claims (a survivor or a later resume may replace the victim's).
    require(len(accepted_by) >= RACE_PROCESSES - 1,
            f"acceptance was not spread across contenders: {sorted(accepted_by)}")
    print(f"PostgreSQL concurrent kill: {len(rows)} attempts, {len(accepted_by)} accepting "
          f"incarnations, victim claims {sorted(victim_tasks)} replaced once", flush=True)


def compare(name, left, right):
    """Return the step labels that differ."""
    labels = []
    for index in range(max(len(left), len(right))):
        a = left[index] if index < len(left) else None
        b = right[index] if index < len(right) else None
        if a != b:
            labels.append(((a or b)["label"], a, b))
    return labels


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--image", default=POSTGRES_IMAGE, help="cached PostgreSQL 16 image")
    parser.add_argument("--only", action="append", choices=sorted(SCENARIOS))
    parser.add_argument("--dump", type=Path, help="write both normalized histories as JSON")
    parser.add_argument("--concurrent-kill", action="store_true",
                        help="PostgreSQL only: SIGKILL one of four contending engines mid-claim")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    docker = shutil.which("docker")
    if docker is None:
        parser.error("Docker with a cached PostgreSQL 16 image is required")
    selected = args.only or list(SCENARIOS)
    results, failures = {}, []
    try:
        with tempfile.TemporaryDirectory(prefix="rf-parity-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            journey = Journey(root, Path(docker).resolve())
            journey.install(wheel)
            fixture = fixture_wheel(root)
            journey.command("install the custom codec fixture", [
                journey.flow.with_name("python"), "-I", "-m", "pip", "--isolated",
                "--disable-pip-version-check", "install", "--no-index", fixture])
            fixture.unlink()
            # Owner-private: `rflow recovery --postgres-socket` owner commands
            # require the invoking user's 0700 socket directory and endpoint.
            with journey.server(args.image, owner_private=True) as version:
                if args.concurrent_kill:
                    check_concurrent_kill(journey)
                    print(f"PASS installed PostgreSQL concurrent kill ({version}): {wheel}")
                    return 0
                backends = (Sqlite(root, journey), Postgres(root, journey))
                for name in selected:
                    outcome = {}
                    for backend in backends:
                        store = Store(backend, name)
                        try:
                            SCENARIOS[name](store)
                        except AssertionError as error:
                            store.steps.append({"label": "assertion", "error": str(error)})
                        outcome[backend.name] = store.outcome()
                    results[name] = outcome
                    differences = compare(name, outcome["sqlite"], outcome["postgres"])
                    allowed = INTENDED.get(name, ())
                    unexpected = [d for d in differences if d[0] not in allowed]
                    asserted = [s for b in outcome.values() for s in b if s["label"] == "assertion"]
                    verdict = "same" if not differences else (
                        "intended" if not unexpected else "DIFFERENT")
                    if asserted:
                        verdict = "ASSERTION"
                    print(f"{name}: {verdict}", flush=True)
                    for label, a, b in differences:
                        print(f"  {label}\n    sqlite:   {json.dumps(a, sort_keys=True)}\n"
                              f"    postgres: {json.dumps(b, sort_keys=True)}", flush=True)
                    for step in asserted:
                        print(f"  assertion: {step['error']}", flush=True)
                    if unexpected or asserted:
                        failures.append(name)
    except (AssertionError, OSError, ValueError) as error:
        print(f"FAIL installed backend parity: {error}", file=sys.stderr)
        return 1
    finally:
        if args.dump is not None:
            args.dump.write_text(json.dumps(results, indent=1, sort_keys=True), encoding="utf-8")
    if failures:
        print(f"FAIL installed backend parity: {', '.join(failures)}", file=sys.stderr)
        return 1
    print(f"PASS installed backend parity (SQLite and PostgreSQL {version}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
