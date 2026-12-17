"""R32-W18: the same ordinary workflows on installed SQLite and PostgreSQL.

One exact wheel runs each scenario below twice through the public ``flow``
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
from postgres_preview import Journey
from preview_matrix import POSTGRES_IMAGE

PRELUDE = """\
import os
from pathlib import Path
from time import monotonic, sleep

from flow_sdk.local import RetryTask, task


def mark(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write("x\\n")
        effect.flush()
        os.fsync(effect.fileno())


def gate(name):
    mark(name)
    until = monotonic() + 60
    while not Path(name + ".release").exists():
        assert monotonic() < until, "gate was never released"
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

# Exhaust a non-default retry budget (two retries, three attempts).
EXTENDED_RETRY = PRELUDE + """

@task(retry={"delay_ms": 200, "max_retries": 2})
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

# The author permits a fresh attempt after an ambiguous loss.
LOSS_SAFE = PRELUDE + """

@task(loss_policy="retry_safe")
def lost_safe():
    first = not Path("lost_safe.effect").exists()
    mark("lost_safe")
    if first:
        os._exit(23)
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

PLACED = PRELUDE + """

@task
def a_extract():
    mark("a_extract")
    return 3


@task(inputs={"value": "a_extract"})
def b_write(value):
    mark("b_write")
    return value * 2


@task(inputs={"value": "a_extract"})
def c_read(value):
    mark("c_read")
    return value + 1
"""
PLACEMENT = {
    "groups": {"writes": {"tasks": ["b_write"], "children": []}},
    "group_routes": {"writes": ["writer"]},
    "requires": {"c_read": ["read"]},
    "profiles": {
        "writer": {"capabilities": ["write"]},
        "reader": {"capabilities": ["read"]},
    },
}

MATERIALIZE = PRELUDE + """

@task(assets=["example:rows"])
def producer():
    mark("producer")
    return bytes(range(256)) * 4
"""

ONCE = PRELUDE + """

@task(once={"asset": "warehouse:orders", "partition": "2026-11-29"})
def load():
    mark("load")
    os._exit(23)
"""

# Differences that are documented backend scope, keyed by scenario. Each
# entry names the step labels whose recorded outcome may differ.
INTENDED = {
    # The PostgreSQL acceptance owner retires on an unknown exchange; the run
    # exits without a report and the attempt stays active until its lease
    # expires. Resume then records the same hold.
    "hold": {"run", "inspect after loss"},
    # SQLite replaces a retry-safe loss in the same run; PostgreSQL retires
    # the owner and replaces it on resume after the lease expires.
    "loss_safe": {"run"},
    # A refused late completion retires the only PostgreSQL acceptance owner,
    # so queued independent work waits for resume instead of this run.
    "cancel": {"run", "inspect before resume"},
    # Documented route scope: PostgreSQL refuses these before creating state.
    "extended_retry": {"attempt 0", "attempt 1", "attempt 2", "final"},
    "objects_pickle": {"run", "inspect", "after run"},
    "once": {"run", "resume", "after resume"},
}


def now_ms():
    return time_ns() // 1_000_000


UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
# Run-local identities. A rerun revision and a materialization ID digest
# the store's own commit identities, so they differ between stores.
VOLATILE_KEYS = {"eligible_at_ms", "incarnation", "commit", "attempt", "revision"}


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
            # a logical outcome. Placement routes are compared separately.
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

    def invoke(self, label, argv, *, expect, env=None, timeout=120):
        result = subprocess.run(
            argv, cwd=self.cwd, env=env or self.backend.env(self), capture_output=True,
            timeout=timeout, check=False,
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


def wait_file(path, process=None, seconds=30):
    deadline = monotonic() + seconds
    while not path.exists():
        if process is not None and process.poll() is not None:
            raise AssertionError(f"process exited before {path.name}: {process.returncode}")
        require(monotonic() < deadline, f"timed out waiting for {path.name}")
        sleep(0.02)


def tasks(report):
    return {name: row["status"] for name, row in report["tasks"].items()}


def values(report):
    return {name: row.get("value") for name, row in report["tasks"].items() if "value" in row}


# Scenarios ---------------------------------------------------------------


def scenario_branching(store):
    store.write(BRANCHING)
    run = store.invoke("run", store.args("run", "--workers", "2"), expect=1)
    require(tasks(run) == {
        "root": "succeeded", "left": "succeeded", "right": "failed", "join": "succeeded",
        "strict": "blocked", "flag": "succeeded",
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
    run = store.invoke("run", store.args("run", "--workers", "2"), expect=1)
    require(tasks(run) == {"seed": "succeeded", "flaky": "retry_waiting", "tail": "pending"},
            f"retry run: {tasks(run)}")
    eligible = run["tasks"]["flaky"]["eligible_at_ms"]
    require(started + RETRY_DELAY_MS <= eligible <= now_ms() + RETRY_DELAY_MS, "deadline")
    store.checkpoint("retry waiting")
    early = store.invoke("early resume", store.args("resume", "--workers", "2"), expect=1)
    require(tasks(early) == tasks(run), "early resume moved the retry")
    sleep(max(0, eligible - now_ms() + 100) / 1000)
    done = store.invoke("resume", store.args("resume", "--workers", "2"), expect=0)
    require(values(done) == {"seed": 2**63 - 1, "flaky": 2**63 - 1, "tail": True}, "retry values")
    store.checkpoint("after resume")
    require(store.effects() == {"flaky": 2, "seed": 1, "tail": 1}, "retry effects")


def postgres_refuses(store, label, argv, fragment):
    """Record a documented PostgreSQL route refusal that creates no state."""
    store.invoke(label, argv, expect=2)
    step = store.steps[-1]
    require(fragment in step["refusal"], f"{label}: unexpected refusal {step['refusal']}")
    require(store.backend.facts(store) == ([], []) and not store.effects(),
            f"{label}: refusal left durable state or ran a body")


def scenario_extended_retry(store):
    store.write(EXTENDED_RETRY)
    if store.backend.name == "postgres":
        postgres_refuses(store, "attempt 0", store.args("run", "--workers", "1"),
                         "extended retry requires unconfigured scalar SQLite")
        return
    for round in range(3):
        report = store.invoke(f"attempt {round}", store.args(
            "run" if round == 0 else "resume", "--workers", "1"), expect=1)
        status = report["tasks"]["exhaust"]["status"]
        if status != "retry_waiting":
            break
        sleep(max(0, report["tasks"]["exhaust"]["eligible_at_ms"] - now_ms() + 100) / 1000)
    require(tasks(report) == {"exhaust": "failed"}, f"extended retry: {tasks(report)}")
    store.checkpoint("final")
    require(store.effects() == {"exhaust": 3}, "extended retry attempts")


HELD = {"lost": "held", "dependent": "blocked", "independent": "succeeded"}


def scenario_hold(store):
    store.write(HOLD)
    # SQLite records the loss as a hold in the same run. The PostgreSQL owner
    # retires on the unknown exchange (exit 2, no report) and the lease must
    # expire before resume can record the hold (INTENDED).
    store.invoke("run", store.args("run", "--workers", "1"), expect=2)
    store.invoke("inspect after loss", store.args("inspect", source=False), expect=0)
    report = store.invoke("resume", store.args("resume", "--workers", "1"), expect=1)
    require(tasks(report) == HELD, f"hold after resume: {tasks(report)}")
    ack = store.invoke("cancel held", store.args("cancel", "lost", source=False), expect=0)
    require(ack["disposition"] == "held", f"cancel held: {ack}")
    again = store.invoke("resume again", store.args("resume", "--workers", "1"), expect=1)
    require(tasks(again) == HELD, "second resume changed the hold")
    store.checkpoint("after resume")
    require(store.effects() == {"independent": 1, "lost": 1}, "held body repeated")


def scenario_loss_safe(store):
    store.write(LOSS_SAFE)
    store.invoke("run", store.args("run", "--workers", "1"), expect=(0, 1, 2))
    report = store.invoke("resume", store.args("resume", "--workers", "1"), expect=(0, 1))
    if tasks(report)["lost_safe"] != "succeeded":
        report = store.invoke("resume after expiry", store.args("resume", "--workers", "1"),
                              expect=0)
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
    """Start a one-worker run and stop at b_block's gate, then call before()."""
    run = store.args("run", "--workers", "1")
    with subprocess.Popen(run, cwd=store.cwd, env=store.backend.env(store),
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
        try:
            wait_file(store.cwd / "b_block.effect", process)
            before()
        finally:
            (store.cwd / "b_block.release").touch()
            stdout, stderr = process.communicate(timeout=60)
        store.record(label, process.returncode, stdout, stderr, (1, 2))


def scenario_cancel(store):
    store.write(CANCEL)

    def cancel():
        ack = store.invoke("cancel queued", store.args("cancel", "c_dep", source=False), expect=0)
        require(ack["disposition"] == "cancelled_before_dispatch", f"queued: {ack}")
        ack = store.invoke("cancel running", store.args("cancel", "b_block", source=False), expect=0)
        require(ack["disposition"] == "held", f"running: {ack}")
        ack = store.invoke("cancel accepted", store.args("cancel", "a_root", source=False), expect=0)
        require(ack["disposition"] == "already_accepted", f"accepted: {ack}")

    blocked_run(store, "run", cancel)
    wait_file(store.cwd / "b_late.effect")
    # The refused late completion retires the only PostgreSQL acceptance
    # owner, so d_free waits for resume there (INTENDED); SQLite continues.
    store.invoke("inspect before resume", store.args("inspect", source=False), expect=0)
    store.invoke("repeat cancel", store.args("cancel", "b_block", source=False), expect=0)
    report = store.invoke("resume", store.args("resume", "--workers", "1"), expect=1)
    final = {"a_root": "succeeded", "b_block": "held", "c_dep": "cancelled", "d_free": "succeeded"}
    require(tasks(report) == final, f"cancel: {tasks(report)}")
    store.invoke("inspect", store.args("inspect", source=False), expect=0)
    store.checkpoint("after cancel")
    require(store.effects() == {"a_root": 1, "b_block": 1, "b_late": 1, "d_free": 1},
            "cancel effects")


def scenario_cancel_run(store):
    store.write(CANCEL)

    def cancel():
        ack = store.invoke("cancel run", store.args("cancel", "--run", source=False), expect=0)
        require(ack["outcome"] == "unresolved" and ack["tasks"] == {
            "a_root": "already_accepted", "b_block": "held",
            "c_dep": "cancelled_before_dispatch", "d_free": "cancelled_before_dispatch",
        }, f"run cancel: {ack}")

    blocked_run(store, "run", cancel)
    wait_file(store.cwd / "b_late.effect")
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
        run = store.args("run", *cas, "--workers", "2")
        if codec != "json" and store.backend.name == "postgres":
            postgres_refuses(store, "run", run, "unconfigured route accepts built-in JSON v1")
            return
        report = store.invoke("run", run, expect=0)
        require(values(report) == {"summary": 6}, f"objects: {values(report)}")
        require(all(report["tasks"][name]["object"]["codec"]["id"] == codec
                    for name in ("produce", "consume")), "object codec")
        store.invoke("inspect", store.args("inspect", source=False), expect=0)
        store.checkpoint("after run")
    return scenario


def placed_objects(store):
    """Configured placement accepts trusted pickle on both stores."""
    store.write(OBJECTS % ("pickle", "pickle"))
    policy = store.cwd / "placement.json"
    policy.write_text(json.dumps({"profiles": {"local": {}}}), encoding="utf-8")
    report = store.invoke("run", store.args(
        "run", "--artifact-root", store.cas, "--placement", policy), expect=0)
    require(values(report) == {"summary": 6}, f"placed objects: {values(report)}")
    store.invoke("inspect", store.args("inspect", source=False), expect=0)
    store.checkpoint("after run")


def scenario_named(store):
    store.write(NAMED)
    cas = ["--artifact-root", store.cas]
    report = store.invoke("run", store.args("run", *cas, "--workers", "1"), expect=0)
    require(values(report) == {"consumer": 42}, f"named: {values(report)}")
    store.invoke("inspect", store.args("inspect", source=False), expect=0)
    store.checkpoint("after run")


def scenario_placement(store):
    store.write(PLACED)
    policy = store.cwd / "placement.json"
    policy.write_text(json.dumps(PLACEMENT), encoding="utf-8")
    report = store.invoke("run", store.args("run", "--placement", policy), expect=0)
    require(values(report) == {"a_extract": 3, "b_write": 6, "c_read": 4}, "placement values")
    # Compare the route partition: b_write runs on the writer slot, the
    # read-capable tasks share the other slot.
    raw = {name: row["worker"] for name, row in report["tasks"].items()}
    require(raw["a_extract"] == raw["c_read"] != raw["b_write"], f"placement routes: {raw}")
    store.steps.append({"label": "routes", "partition": sorted(
        sorted(name for name in raw if raw[name] == worker) for worker in set(raw.values()))})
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


def scenario_once(store):
    store.write(ONCE)
    run = store.args("run", "--workers", "1")
    if store.backend.name == "postgres":
        postgres_refuses(store, "run", run, "once requires an unconfigured scalar SQLite run")
        return
    report = store.invoke("run", run, expect=2)
    require(tasks(report) == {"load": "held"}, f"once: {report}")
    report = store.invoke("resume", store.args("resume", "--workers", "1"), expect=1)
    require(tasks(report) == {"load": "held"}, f"once resume: {report}")
    store.checkpoint("after resume")
    require(store.effects() == {"load": 1}, "once scope repeated")


SCENARIOS = {
    "branching": scenario_branching,
    "retry": scenario_retry,
    "extended_retry": scenario_extended_retry,
    "hold": scenario_hold,
    "loss_safe": scenario_loss_safe,
    "rerun": scenario_rerun,
    "cancel": scenario_cancel,
    "cancel_run": scenario_cancel_run,
    "objects_json": objects("json"),
    "objects_pickle": objects("pickle"),
    "placed_pickle": placed_objects,
    "named": scenario_named,
    "placement": scenario_placement,
    "materialize": scenario_materialize,
    "once": scenario_once,
}


# PostgreSQL-specific: several installed processes contend for one run --------

RACE_ROOTS = 24
RACE = """\
import os
from pathlib import Path
from time import monotonic, sleep

from flow_sdk.local import task


def body(index):
    with Path(f"r{index:02d}.effect").open("a", encoding="utf-8") as effect:
        effect.write(f"{os.getpid()}\\n")
        effect.flush()
        os.fsync(effect.fileno())
    until = monotonic() + 90
    while not Path("go").exists():
        assert monotonic() < until, "race gate was never opened"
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


def engine(process, flow):
    """The single native flow-local child of an installed flow CLI process."""
    children = Path(f"/proc/{process.pid}/task/{process.pid}/children")
    deadline = monotonic() + 10
    while not (pids := children.read_text().split()):
        require(monotonic() < deadline and process.poll() is None, "no native engine child")
        sleep(0.01)
    require(len(pids) == 1, "expected one native engine child of flow")
    pid = int(pids[0])
    exe = Path(f"/proc/{pid}/exe").resolve(strict=True)
    require(exe.name == "flow-local" and exe.is_relative_to(flow.parents[1]),
            "refusing to signal a process outside the installed engine")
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
        deadline = monotonic() + 30
        while not effects():
            require(monotonic() < deadline and processes[0].poll() is None, "run never claimed")
            sleep(0.02)
        processes.extend(start("resume") for _ in range(RACE_PROCESSES - 1))
        engines = [engine(process, flow) for process in processes]
        # Every worker of every process holds one gated claim.
        deadline = monotonic() + 60
        while len(effects()) < 2 * RACE_PROCESSES:
            require(monotonic() < deadline, f"only {len(effects())} concurrent claims")
            require(all(p.poll() is None for p in processes), "a contender exited early")
            sleep(0.02)
        active = int(sql("SELECT count(*) FROM flow_native_v1.attempt WHERE state = 'active'"))
        incarnations = int(sql("SELECT count(DISTINCT worker) FROM flow_native_v1.attempt"))
        require(active == 2 * RACE_PROCESSES and incarnations == 2 * RACE_PROCESSES,
                f"expected 8 concurrent claims on 8 incarnations, got {active}/{incarnations}")
        victim = engines[2]
        victim_tasks = {task for task, pids in effects().items()
                        if any(victim in ancestors(int(pid)) for pid in pids)}
        require(len(victim_tasks) == 2, f"victim does not hold two claims: {victim_tasks}")
        fd = os.pidfd_open(victim)
        try:
            signal.pidfd_send_signal(fd, signal.SIGKILL)
        finally:
            os.close(fd)
        require(processes[2].wait(timeout=10) != 0, "killed contender reported success")
        print(f"killed engine {victim} holding {sorted(victim_tasks)}", flush=True)
        (cwd / "go").touch()
        outputs = []
        for index, process in enumerate(processes):
            if index == 2:
                continue
            stdout, stderr = process.communicate(timeout=120)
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
        final = None
        deadline = monotonic() + 120
        while final is None or tasks(final)["sink"] != "succeeded":
            require(monotonic() < deadline, f"run never completed: {final}")
            result = subprocess.run(
                [flow, "resume", source, "--postgres", "--workers", "2"], cwd=cwd, env=env,
                capture_output=True, timeout=120, check=False)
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
            process.communicate(timeout=30)
    rows = json.loads(sql("""
        SELECT json_agg(json_build_array(t.task, t.epoch, t.state, t.worker,
                                         c.commit_id IS NOT NULL) ORDER BY t.task, t.epoch)
        FROM flow_native_v1.attempt t LEFT JOIN flow_native_v1.acceptance c ON c.attempt = t.id"""))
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
                    and history[1][1] == "complete" and history[0][2] != history[1][2],
                    f"{task}: lost claim was not replaced by one fresh fence: {history}")
            require(counts[task] == 2, f"{task}: expected the lost body and one retry")
        else:
            require(len(history) == 1 and history[0][1] == "complete",
                    f"{task}: unexpected repeat claim {history}")
            if task != "sink":
                require(counts[task] == 1, f"{task}: body ran {counts[task]} times")
    require(len(by_task) == RACE_ROOTS + 1, "missing task history")
    accepted_by = {row[2] for history in by_task.values() for row in history if row[3]}
    require(len(accepted_by) >= RACE_PROCESSES, "acceptance was not spread across contenders")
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
            with journey.server(args.image) as version:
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
    except (AssertionError, OSError, ValueError, subprocess.TimeoutExpired) as error:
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
