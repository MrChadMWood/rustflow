"""Exercise attempt-local resource setup and cleanup through the wheel."""

import argparse
from contextlib import nullcontext
import json
from pathlib import Path
import shutil
import sqlite3
import tempfile

from control_all_done import check_receipts, postgres_receipts, receipts
from control_dag import case, storage_for
from local_preview import NO_VALUE, ROOT, check_report, require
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

SOURCE = FACTORIES + """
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

MAINTENANCE_AND_INGESTION = """\
from contextlib import nullcontext
import json
from pathlib import Path
from time import monotonic, sleep
from rflow.local import resource, task


@resource
def journal():
    return nullcontext(Path.cwd())


def rendezvous(root, name, peer):
    # Rendezvous expiry, not a time budget: if the shared resource key
    # serialized the two tasks, the peer cannot enter until this body ends,
    # so waiting forever would hang the run. The expiry turns that
    # serialization (the behaviour under test) into a task failure; a correct
    # run meets its peer and never reads the clock against it.
    (root / (name + ".entered")).touch()
    deadline = monotonic() + 10
    while not (root / (peer + ".entered")).is_file():
        if monotonic() >= deadline:
            raise RuntimeError("shared resource key serialized two ordinary tasks")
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

EXPECTED = {
    "a_produce": ("succeeded", 42),
    "b_consume": ("succeeded", False),
    "c_setup_failure": ("failed", NO_VALUE),
    "d_cleanup_failure": ("failed", NO_VALUE),
    "e_body_failure": ("failed", NO_VALUE),
    "f_setup_and_cleanup_failure": ("failed", NO_VALUE),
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
    for before_source, after_source, error in (
        ("def base():", "def base(dependent):", "resource dependency graph contains a cycle"),
        ("limit: int = 12", "limit: int = True", "configuration field limit requires int"),
        ("label: str = \"fixture\"", "label: str = str(1)", "resource config needs a literal default"),
    ):
        source.write_text(SOURCE.replace(before_source, after_source), encoding="utf-8")
        flow("refuse invalid resource declaration", "run", source, *storage, code=2, error=error)
        require(snapshot() == before and not (cwd / "events").exists(),
                "an invalid resource declaration opened the store or ran a factory")

    source.write_text(SOURCE, encoding="utf-8")
    result = flow("run ordinary resources", "run", source, *storage, "--workers", "1", code=1)
    report = json.loads(result)
    stages = {
        name: row.pop("stage") for name, row in report["tasks"].items() if "stage" in row
    }
    require(stages == {
        "c_setup_failure": "resource_setup",
        "d_cleanup_failure": "resource_cleanup",
        "f_setup_and_cleanup_failure": "resource_setup_and_cleanup",
    }, f"incorrect failure stages: {stages}")
    check_report(json.dumps(report), EXPECTED)
    accepted = check_receipts(read, {name: status == "succeeded" for name, (status, _) in EXPECTED.items()})
    require(len({accepted[name][1] for name in [*stages, "e_body_failure"]}) == 4,
            "native receipts collapsed distinct failure stages")
    events = (cwd / "events").read_text().splitlines()
    require(events == [
        "open-base", "open-dependent", "produced", "close-dependent", "close-base",
        "open-base", "consumed", "close-base",
        "open-base", "setup-failed", "close-base",
        "open-base", "open-cannot-close", "cleanup-body", "close-cannot-close", "close-base",
        "open-base", "failed-body", "close-base",
        "open-base", "open-cannot-close", "setup-after-open-failed", "close-cannot-close", "close-base",
    ], f"incorrect setup or cleanup: {events}")
    source.write_text(SOURCE.replace("limit: int = 12", "limit: int = 13"), encoding="utf-8")
    before = snapshot()
    flow("reject changed resource config", "resume", source, *storage, code=2,
         error="resume plan does not match the retained DAG")
    require(snapshot() == before and (cwd / "events").read_text().splitlines() == events,
            "changed resource config affected the retained run")
    source.write_text(SOURCE, encoding="utf-8")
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
    require((cwd / "external-write").read_text() == "partial write\n",
            "a cleanup failure lost or repeated a visible external effect")


def exercise_named(journey, postgres, *, failure=None, original_paths=None):
    name = f"named_{failure}" if failure else "named_resource"
    cwd, source = case(journey, name)
    storage, env, snapshot = storage_for(journey, cwd, postgres)
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    execution = [*storage, "--artifact-root", cas]

    def flow(verb, *args, code=0):
        options = storage if verb == "inspect" else execution
        return json.loads(journey.command(
            f"{name}: {verb}", [journey.flow, verb, *args, *options], cwd=cwd, env=env, code=code,
        ))

    authored = NAMED
    if failure == "resource_cleanup":
        authored = NAMED.replace('"connection": "dependent"', '"connection": "cannot_close"')
    if failure == "output_write":
        left, right = (cas / original_paths[slot] for slot in ("left", "right"))
        right.parent.mkdir(mode=0o700)
        right.write_bytes(b"!" * len(b'{"numbers":[19,23]}'))
        right.chmod(0o400)
    source.write_text(authored, encoding="utf-8")
    first = flow("run", source, "--max-attempts", "1", code=1)
    producer = first["tasks"]["producer"]
    if failure:
        require(producer["status"] == "failed" and producer.get("stage") == failure
                and "named_outputs" not in producer,
                "a failed producer accepted named outputs")
        require(first["tasks"]["consumer"] == {"status": "blocked"},
                "a failed producer released the consumer")
        final = flow("resume", source, code=1)
        require(final == first, "resume altered the failed producer")
        if failure == "resource_cleanup":
            require(not list(cas.rglob("blob-*")), "a failed cleanup published bytes")
            expected_events = [
                "open-base", "open-cannot-close", "produced", "close-cannot-close", "close-base",
            ]
        else:
            require(left.read_bytes() == b"false" and right.read_bytes() == b"!" * len(b'{"numbers":[19,23]}'),
                    "the exact first slot or existing conflicting second slot changed")
            expected_events = ["open-base", "open-dependent", "produced", "close-dependent", "close-base"]
    else:
        require(producer["status"] == "succeeded" and producer["named_outputs"].keys() == {"left", "right"},
                "producer did not accept the complete named bundle")
        require(first["tasks"]["consumer"] == {"status": "pending"}, "producer ran the consumer early")
        final = flow("resume", source)
        require(final["tasks"]["producer"] == producer and final["tasks"]["consumer"].get("value") == 42,
                "resume did not use the original named output")
        retained = snapshot()
        require(flow("resume", source) == final and snapshot() == retained,
                "settled named resume changed receipts")
        expected_events = [
            "open-base", "open-dependent", "produced", "close-dependent", "close-base",
            "open-base", "consumed", "close-base",
        ]
    source.unlink()
    cas.rename(cwd / "cas-offline")
    retained = snapshot()
    require(flow("inspect") == final and snapshot() == retained,
            "source-free inspection altered the named result")
    require((cwd / "events").read_text().splitlines() == expected_events,
            "named task opened or closed a resource at the wrong time")
    if not failure:
        paths = {}
        for slot, output in producer["named_outputs"].items():
            ref = output["artifact"]
            paths[slot] = Path(ref["workspace_id"]) / ("blob-" + ref["blob_digest"].removeprefix("sha256:"))
        return paths


def exercise_ordinary_compaction_and_ingestion(journey, postgres):
    cwd, source = case(journey, "compaction_and_ingestion")
    storage, env, snapshot = storage_for(journey, cwd, postgres)
    retained = b'{"key":"a","value":1}\n{"key":"b","value":2}\n{"key":"a","value":3}\n'
    incoming = b'{"key":"c","value":4}\n'
    (cwd / "retained.jsonl").write_bytes(retained)
    (cwd / "incoming.jsonl").write_bytes(incoming)
    source.write_text(MAINTENANCE_AND_INGESTION, encoding="utf-8")

    def flow(verb, *args):
        return journey.command(
            f"ordinary compaction and ingestion: {verb}",
            [journey.flow, verb, *args, *storage, "--workers", "2"],
            cwd=cwd, env=env,
        )

    expected = {"compact": ("succeeded", 2), "ingest": ("succeeded", 1)}
    first = flow("run", source)
    check_report(first, expected)
    tasks = json.loads(first)["tasks"]
    require(tasks["compact"]["worker"] != tasks["ingest"]["worker"],
            "compaction and ingestion did not get independent claims")
    accepted = check_receipts(
        lambda: postgres_receipts(journey, "control_dag_compaction_and_ingestion")
        if postgres else receipts(storage[1]),
        dict.fromkeys(expected, True),
    )
    for accepted_task in accepted.values():
        bundle = json.loads(bytes.fromhex(accepted_task[3]) if postgres else accepted_task[3])
        require(bundle.get("outputs") == [] and bundle.get("checks") == [],
                "ordinary side effects fabricated asset or check evidence")
        if postgres:
            require(accepted_task[4] == "local-preview-v1" and accepted_task[7] == 1,
                    "compaction or ingestion used a special run or repeated an attempt")
    if not postgres:
        db = sqlite3.connect(storage[1].as_uri() + "?mode=ro", uri=True)
        try:
            rows = db.execute("SELECT run, task, epoch FROM invocation ORDER BY task").fetchall()
        finally:
            db.close()
        require(rows == [("local-preview-v1", name, 1) for name in sorted(expected)],
                "compaction or ingestion used a special run or repeated an attempt")

    original = snapshot()
    require(json.loads(flow("resume", source)) == json.loads(first) and snapshot() == original,
            "resume modified the settled ordinary receipts")
    require(json.loads((cwd / "compacted.json").read_bytes()) == {"a": 3, "b": 2}
            and (cwd / "retained.jsonl").read_bytes() == retained
            and (cwd / "new-segment.jsonl").read_bytes() == incoming,
            "compaction or ingestion lost or repeated the original effects")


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
            original_paths = exercise_named(journey, args.postgres)
            exercise_named(journey, args.postgres, failure="resource_cleanup")
            exercise_named(journey, args.postgres, failure="output_write", original_paths=original_paths)
            exercise_ordinary_compaction_and_ingestion(journey, args.postgres)
    print(f"PASS installed attempt-local resources ({'PostgreSQL' if args.postgres else 'SQLite'} Python): {wheel}")


if __name__ == "__main__":
    main()
