"""Exercise attempt-local resource setup and cleanup through the wheel."""

import argparse
from contextlib import nullcontext
import json
from pathlib import Path
import shutil
import tempfile

from control_all_done import check_receipts, postgres_receipts, receipts
from control_dag import case, storage_for
from local_preview import NO_VALUE, ROOT, check_report, require
from postgres_preview import Journey


SOURCE = """\
from contextlib import contextmanager
from pathlib import Path
from flow_sdk.local import RetryTask, resource, task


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
def dependent(base):
    return contextmanager(managed)("dependent", base)


@resource
def cannot_open(base):
    record("setup-failed")
    raise RetryTask()


@resource
def cannot_close(base):
    return contextmanager(managed)("cannot-close", base, True)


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
    return None


@task(resources={"connection": "base"})
def e_body_failure(connection):
    record("failed-body")
    raise ValueError("a resource cannot suppress an ordinary task failure")
"""

EXPECTED = {
    "a_produce": ("succeeded", 42),
    "b_consume": ("succeeded", False),
    "c_setup_failure": ("failed", NO_VALUE),
    "d_cleanup_failure": ("failed", NO_VALUE),
    "e_body_failure": ("failed", NO_VALUE),
}


def exercise(journey, postgres):
    cwd, source = case(journey, "attempt_resources")
    storage, env, snapshot = storage_for(journey, cwd, postgres)

    def read():
        if postgres:
            return postgres_receipts(journey, "control_dag_attempt_resources")
        return receipts(storage[1])

    def flow(label, verb, *args, **kwargs):
        return journey.command(label, [journey.flow, verb, *args], cwd=cwd, env=env, **kwargs)

    source.write_text(SOURCE, encoding="utf-8")
    listing = json.loads(flow("resource listing", "list", source, "--json"))
    tasks = {task["name"]: task for task in listing["tasks"]}
    require(tasks["a_produce"]["resources"] == {"connection": "dependent", "shared": "base"},
            "listing lost the resource bindings")
    require(tasks["a_produce"]["inputs"] == {} and not (cwd / "events").exists(),
            "listing ran a factory or declared a task-data dependency")
    before = snapshot()
    source.write_text(SOURCE.replace("def base():", "def base(dependent):"), encoding="utf-8")
    flow("refuse a resource cycle", "run", source, *storage, code=2,
         error="resource dependency graph contains a cycle")
    require(snapshot() == before and not (cwd / "events").exists(),
            "an invalid resource graph opened the store or ran a factory")

    source.write_text(SOURCE, encoding="utf-8")
    result = flow("run ordinary resources", "run", source, *storage, "--workers", "1", code=1)
    check_report(result, EXPECTED)
    accepted = check_receipts(read, {name: status == "succeeded" for name, (status, _) in EXPECTED.items()})
    events = (cwd / "events").read_text().splitlines()
    require(events == [
        "open-base", "open-dependent", "produced", "close-dependent", "close-base",
        "open-base", "consumed", "close-base",
        "open-base", "setup-failed", "close-base",
        "open-base", "open-cannot-close", "cleanup-body", "close-cannot-close", "close-base",
        "open-base", "failed-body", "close-base",
    ], f"incorrect setup or cleanup: {events}")
    replay = flow("exact resume", "resume", source, *storage, "--workers", "1", code=1)
    require(json.loads(replay) == json.loads(result) and read() == accepted,
            "resume changed the accepted results")
    source.unlink()
    before = snapshot()
    inspected = flow("inspect without source", "inspect", *storage)
    require(json.loads(inspected) == json.loads(result) and snapshot() == before,
            "passive inspection changed the retained run")
    require((cwd / "events").read_text().splitlines() == events,
            "resume or inspection reopened a settled resource")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--postgres", action="store_true")
    parser.add_argument("--image", default="postgres:16.4")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if not wheel.is_file() or wheel.suffix != ".whl" or wheel.is_relative_to(ROOT):
        parser.error("provide an external wheel matching this Python interpreter")
    docker = shutil.which("docker") if args.postgres else None
    if args.postgres and docker is None:
        parser.error("PostgreSQL requires Docker with a cached image")
    with tempfile.TemporaryDirectory(prefix="rf-resources-") as temp:
        journey = Journey(Path(temp), docker)
        journey.install(wheel)
        server = journey.server(args.image, expected_major=16) if args.postgres else nullcontext()
        with server:
            exercise(journey, args.postgres)
    print(f"PASS installed attempt-local resources ({'PostgreSQL' if args.postgres else 'SQLite'} Python): {wheel}")


if __name__ == "__main__":
    main()
