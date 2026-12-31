"""Attempt-scoped resources on the execution engine, from an exact wheel.

    python3 -B tests/installed/engine_resources.py WHEEL [--postgres [--image IMAGE]]

A fresh venv installs only the wheel. Each case writes one plan whose tasks
bind ``@resource`` factories and runs it with the installed ``rflow run FILE``
on a fresh SQLite database or (``--postgres``) a fresh database of a
disposable socket-only PostgreSQL 16 server:

- ``stages``: the engine worker opens each task's resources in dependency
  order around its body and closes them in reverse, in the body's process.
  A factory that cannot open fails its task with ``failure_class``
  ``resource_setup`` before the body; one that cannot close fails it with
  ``resource_cleanup`` after the body (its visible external write stays,
  once); both together are ``resource_setup_and_cleanup``; a body failure is
  ``task`` even when a context manager would suppress it. Resource failures
  carry no message (it may hold connection details) and are not retried by
  the task's ``retry`` policy. The listing shows the bindings and runs no
  factory; invalid declarations are refused before any state; a resume of
  edited resource configuration is another plan revision and is refused;
  a settled resume and a source-free inspect change nothing and reopen no
  resource;
- ``named``: a producer with two named outputs and a resource feeds a
  consumer with another resource; when the producer's resource cannot close,
  the producer fails with ``resource_cleanup``, no output is accepted and the
  consumer is ``upstream_failed``;
- ``shared``: a compactor and an ingester bind the same factory and run at the
  same time on two slots, with scalar results, one attempt each and no asset
  recorded.
"""

import argparse
import json
import os
import shutil
import sys
import tempfile
from contextlib import nullcontext
from pathlib import Path

from local_preview import ROOT, require
from postgres_preview import Journey

FACTORIES = """\
from contextlib import contextmanager
from pathlib import Path
from rflow.local import RetryTask, resource, task


def record(name):
    with Path("events").open("a") as stream:
        stream.write(name + "\\n")


def managed(name, value, fail_on_close=False):
    record("open-" + name)
    try:
        yield value
    except ValueError:
        pass
    finally:
        record("close-" + name)
        if fail_on_close:
            raise RetryTask()


@resource
def base():
    return contextmanager(managed)("base", [])


@resource
def dependent(base, *, limit: int = 12, label: str = "fixture", enabled: bool = True):
    assert type(limit) is int and limit == 12
    assert label == "fixture" and enabled is True
    return contextmanager(managed)("dependent", base)


@resource
def cannot_open(base):
    record("setup-failed")
    raise RetryTask()


@resource
def cannot_close(base):
    return contextmanager(managed)("cannot-close", base, True)


@resource
def cannot_open_or_close(cannot_close):
    record("setup-after-open-failed")
    raise RetryTask()
"""

STAGES = FACTORIES + """
@task(resources={"connection": "dependent", "shared": "base"})
def a_produce(connection, shared):
    assert connection is shared
    record("produced")
    return 42


@task(inputs={"value": "a_produce"}, resources={"connection": "base"})
def b_consume(value, connection):
    assert value == 42 and not connection
    record("consumed")
    return False


@task(resources={"connection": "cannot_open"}, retry={"delay_ms": 1})
def c_setup_failure(connection):
    record("unexpected-body")


@task(resources={"connection": "cannot_close"}, retry={"delay_ms": 1})
def d_cleanup_failure(connection):
    record("cleanup-body")
    with Path("external-write").open("a") as stream:
        stream.write("partial write\\n")
    return None


@task(resources={"connection": "base"})
def e_body_failure(connection):
    record("failed-body")
    raise ValueError("a resource cannot suppress an ordinary task failure")


@task(resources={"connection": "cannot_open_or_close"}, retry={"delay_ms": 1})
def f_setup_and_cleanup_failure(connection):
    record("unexpected-body")
"""

NAMED = FACTORIES + """
@task(outputs={"left": "json", "right": "json"}, resources={"connection": "dependent"})
def producer(connection):
    record("produced")
    connection.extend([19, 23])
    return {"left": False, "right": {"numbers": connection.copy()}}


@task(inputs={"value": {"task": producer, "output": "right"}}, resources={"connection": "base"})
def consumer(value, connection):
    assert not connection
    record("consumed")
    return sum(value["numbers"])
"""

SHARED = """\
from contextlib import nullcontext
import json
from pathlib import Path
from time import monotonic, sleep
from rflow.local import resource, task


@resource
def journal():
    return nullcontext(Path.cwd())


def rendezvous(root, name, peer):
    # Rendezvous expiry, not a time budget: if the shared factory serialized
    # the two tasks, the peer cannot enter until this body ends, so waiting
    # forever would hang the run. The expiry turns that serialization (the
    # behaviour under test) into a task failure; a correct run meets its peer
    # and never reads the clock against it.
    (root / (name + ".entered")).touch()
    deadline = monotonic() + 10
    while not (root / (peer + ".entered")).is_file():
        if monotonic() >= deadline:
            raise RuntimeError("a shared resource factory serialized two tasks")
        sleep(0.01)


@task(resources={"root": "journal"})
def compact(root):
    rendezvous(root, "compact", "ingest")
    rows = [json.loads(line) for line in (root / "retained.jsonl").read_text().splitlines()]
    records = {row["key"]: row["value"] for row in rows}
    staged = root / "compact.tmp"
    staged.write_text(json.dumps(records, sort_keys=True))
    staged.replace(root / "compacted.json")
    return len(records)


@task(resources={"root": "journal"})
def ingest(root):
    rendezvous(root, "ingest", "compact")
    records = (root / "incoming.jsonl").read_bytes()
    with (root / "new-segment.jsonl").open("ab") as segment:
        segment.write(records)
    return len(records.splitlines())
"""

# Each task's resource events, in order; tasks run one after another on one
# slot, in the engine's claim order.
STAGE_EVENTS = {
    "a_produce": ["open-base", "open-dependent", "produced", "close-dependent", "close-base"],
    "b_consume": ["open-base", "consumed", "close-base"],
    "c_setup_failure": ["open-base", "setup-failed", "close-base"],
    "d_cleanup_failure": ["open-base", "open-cannot-close", "cleanup-body",
                          "close-cannot-close", "close-base"],
    "e_body_failure": ["open-base", "failed-body", "close-base"],
    "f_setup_and_cleanup_failure": ["open-base", "open-cannot-close",
                                    "setup-after-open-failed", "close-cannot-close",
                                    "close-base"],
}


class Case:
    def __init__(self, journey, postgres, name, source):
        self.journey, self.name, self.postgres = journey, name, postgres
        self.cwd = journey.root / name
        self.cwd.mkdir()
        self.source = self.cwd / "dag.py"
        self.source.write_text(source, encoding="utf-8")
        if postgres:
            self.database = f"resources_{name}"
            journey.sql("postgres", f"CREATE DATABASE {self.database}")
            self.target, self.env = ["--postgres"], journey.flow_env(self.database)
        else:
            self.target, self.env = ["--db", self.cwd / "run.sqlite"], journey.env

    def call(self, label, verb, *extra, code=0, error=None, source=True):
        args = [self.journey.flow, verb, *([self.source] if source else []), *self.target, *extra]
        return self.journey.command(f"{self.name}: {label}", args, cwd=self.cwd, env=self.env,
                                    code=code, error=error)

    def events(self):
        path = self.cwd / "events"
        return path.read_text().splitlines() if path.exists() else []

    def untouched(self):
        """No deployment was created."""
        if self.postgres:
            return self.journey.sql(
                self.database,
                "SELECT count(*) FROM pg_namespace WHERE nspname LIKE 'flow_native%'",
            ).strip() == "0"
        return not (self.cwd / "run.sqlite").exists()


def blocks(events):
    """The events split into one block per task, each from `open-base` to
    its matching `close-base`."""
    out, current = [], []
    for event in events:
        current.append(event)
        if event == "close-base":
            out.append(current)
            current = []
    require(not current, f"unclosed resource events {current}")
    return out


def check_stages(journey, postgres):
    case = Case(journey, postgres, "stages", STAGES)
    listing = json.loads(journey.command("stages: listing", [journey.flow, "list", case.source,
                                                             "--json"], cwd=case.cwd,
                                         env=case.env))
    tasks = {task["name"]: task for task in listing["tasks"]}
    require(tasks["a_produce"]["resources"] == {"connection": "dependent", "shared": "base"}
            and tasks["a_produce"]["inputs"] == {} and not case.events(),
            "stages: the listing lost the bindings or ran a factory")
    for before, after, error in (
        ("def base():", "def base(dependent):", "resource dependency graph contains a cycle"),
        ("limit: int = 12", "limit: int = True", "configuration field limit requires int"),
        ('label: str = "fixture"', "label: str = str(1)", "resource config needs a literal default"),
    ):
        case.source.write_text(STAGES.replace(before, after), encoding="utf-8")
        case.call("refuse an invalid declaration", "run", code=2, error=error)
        require(case.untouched() and not case.events(),
                "stages: an invalid declaration wrote state or ran a factory")
    case.source.write_text(STAGES, encoding="utf-8")
    report = json.loads(case.call("run", "run", "--workers", "1", code=1))
    tasks = report["tasks"]
    require(report["route"] == "engine" and report["state"] == "failed", f"stages: {report}")
    require(tasks["a_produce"]["value"] == 42 and tasks["b_consume"]["value"] is False
            and tasks["a_produce"]["state"] == tasks["b_consume"]["state"] == "succeeded",
            f"stages: {tasks}")
    classes = {name: task.get("failure_class") for name, task in tasks.items()
               if task["state"] == "failed"}
    require(classes == {
        "c_setup_failure": "resource_setup",
        "d_cleanup_failure": "resource_cleanup",
        "e_body_failure": "task",
        "f_setup_and_cleanup_failure": "resource_setup_and_cleanup",
    }, f"stages: failure classes {classes}")
    require(all(task["attempts"] == 1 and task["retries_used"] == 0 for task in tasks.values()),
            f"stages: a resource failure was retried {tasks}")
    require("failure_message" not in tasks["c_setup_failure"]
            and "failure_message" not in tasks["d_cleanup_failure"]
            and "failure_message" not in tasks["f_setup_and_cleanup_failure"]
            and tasks["e_body_failure"]["failure_message"]
            == "ValueError: a resource cannot suppress an ordinary task failure",
            f"stages: failure messages {tasks}")
    events = case.events()
    require(sorted(map(tuple, blocks(events))) == sorted(map(tuple, STAGE_EVENTS.values())),
            f"stages: setup or cleanup out of order: {events}")
    require((case.cwd / "external-write").read_text() == "partial write\n",
            "stages: a cleanup failure lost or repeated a visible external write")

    case.source.write_text(STAGES.replace("limit: int = 12", "limit: int = 13"), encoding="utf-8")
    case.call("resume edited resource config", "resume", code=2, error="ENGINE_RESUME_MISMATCH")
    case.source.write_text(STAGES, encoding="utf-8")
    resumed = json.loads(case.call("settled resume", "resume", "--workers", "1", code=1))
    require(resumed["tasks"] == tasks, "stages: a settled resume changed the run")
    case.source.unlink()
    inspected = json.loads(case.call("source-free inspect", "inspect", source=False))
    require(inspected["tasks"] == tasks, "stages: inspect differs from the run")
    require(case.events() == events
            and (case.cwd / "external-write").read_text() == "partial write\n",
            "stages: a resume or inspect reopened a settled resource")


def check_named(journey, postgres):
    case = Case(journey, postgres, "named", NAMED)
    cas = case.cwd / "cas"
    cas.mkdir(mode=0o700)
    report = json.loads(case.call("run", "run", "--artifact-root", cas))
    tasks = report["tasks"]
    require(report["route"] == "engine" and report["state"] == "succeeded"
            and tasks["producer"]["outputs"].keys() == {"left", "right"}
            and tasks["consumer"]["value"] == 42, f"named: {report}")
    require(case.events() == STAGE_EVENTS["a_produce"] + STAGE_EVENTS["b_consume"],
            f"named: resource events {case.events()}")

    failing = Case(journey, postgres, "named_cleanup",
                   NAMED.replace('"connection": "dependent"', '"connection": "cannot_close"'))
    cas = failing.cwd / "cas"
    cas.mkdir(mode=0o700)
    report = json.loads(failing.call("run", "run", "--artifact-root", cas, code=1))
    tasks = report["tasks"]
    require(tasks["producer"]["state"] == "failed"
            and tasks["producer"]["failure_class"] == "resource_cleanup"
            and "outputs" not in tasks["producer"]
            and tasks["consumer"]["state"] == "upstream_failed"
            and tasks["consumer"]["attempts"] == 0, f"named cleanup: {tasks}")
    require(failing.events() == ["open-base", "open-cannot-close", "produced",
                                 "close-cannot-close", "close-base"],
            f"named cleanup: resource events {failing.events()}")


def check_shared(journey, postgres):
    case = Case(journey, postgres, "shared", SHARED)
    retained = b'{"key":"a","value":1}\n{"key":"b","value":2}\n{"key":"a","value":3}\n'
    incoming = b'{"key":"c","value":4}\n'
    (case.cwd / "retained.jsonl").write_bytes(retained)
    (case.cwd / "incoming.jsonl").write_bytes(incoming)
    report = json.loads(case.call("run", "run", "--workers", "2"))
    tasks = report["tasks"]
    require(report["route"] == "engine" and report["state"] == "succeeded"
            and tasks["compact"]["value"] == 2 and tasks["ingest"]["value"] == 1
            and all(task["attempts"] == 1 for task in tasks.values())
            and "assets" not in report, f"shared: {report}")
    resumed = json.loads(case.call("settled resume", "resume", "--workers", "2"))
    require(resumed["tasks"] == tasks, "shared: a settled resume changed the run")
    require(json.loads((case.cwd / "compacted.json").read_bytes()) == {"a": 3, "b": 2}
            and (case.cwd / "retained.jsonl").read_bytes() == retained
            and (case.cwd / "new-segment.jsonl").read_bytes() == incoming,
            "shared: compaction or ingestion lost or repeated an effect")


CASES = (check_stages, check_named, check_shared)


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
        with tempfile.TemporaryDirectory(prefix="rf-resources-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker") if args.postgres else None
            if args.postgres:
                require(docker is not None, "the PostgreSQL fixture needs Docker")
                require(len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                        "set TMPDIR to a shorter path for Unix sockets")
            journey = Journey(root, docker)
            journey.install(wheel)
            server = journey.server(args.image) if args.postgres else nullcontext()
            with server:
                for check in CASES:
                    check(journey, args.postgres)
                    print(f"{backend} {check.__name__[6:]}: ok", flush=True)
    except (AssertionError, KeyError, OSError, ValueError) as error:
        print(f"FAIL installed engine resources ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed engine resources ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
