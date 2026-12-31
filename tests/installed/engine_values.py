"""Installed task values on the execution engine, on every store combination.

One installed wheel and one packaged fixture project (an importable
dataclass, an enum and a custom codec) run one value DAG on SQLite or a
socket-only PostgreSQL 16, with a local content-addressed directory, an
S3-compatible MinIO bucket, or both:

- the default registry passes nested containers, exact numbers, dates and
  times, a set, a tuple, an enum member and a project dataclass, with no
  declaration and no serialization in task code; module-level constants and
  helpers are allowed;
- a value above the inline limit is stored externally and read back
  verified; without any store it fails with ``output_too_large``;
- one producer has three named outputs (JSON, pickle and the packaged custom
  codec) and one consumer binds four parameters to it, one slot twice;
- pickle and custom codecs are refused with ``TRUST_POLICY_FORBIDS_CODEC``
  before anything is written unless the run passes ``--trust-codecs``;
- ``rflow inspect`` shows each output's stored metadata and only a small
  plain value as itself; resuming the finished run runs no body again.

``--retry-pins`` (S07) instead runs one retry journey on SQLite or
PostgreSQL with a local content-addressed directory: a consumer of a stored
default-codec object raises ``RetryTask`` and its run stops. A newer run
of an edited source then writes a different object for the same producer
under a changed codec (declared JSON, which has no tuples or sets); the
consumer keeps retrying until the journey has seen that run accepted (the
newer run's workers may take an earlier retry). ``rflow resume`` of the
first run decodes the original object under its original codec in every
attempt: the newer pointer and codec reach neither the retry's bytes nor
their interpretation.
"""

import argparse
import json
import shutil
import sqlite3
import sys
import tempfile
import time
from contextlib import closing
from pathlib import Path

from local_preview import ROOT, require
from minio_fixture import Minio, store_config
from ordinary_objects import PIP, PROJECT, fixture_wheel
from postgres_preview import Journey

BUCKET = "rf-values"
CUSTOM = {"id": "custom", "version": 1, "module": f"{PROJECT}.codec"}

MODEL = """\
import dataclasses
import datetime
import enum


class Colour(enum.Enum):
    RED = "red"
    BLUE = (1, 2)


@dataclasses.dataclass(frozen=True)
class Reading:
    sensor: str
    at: datetime.datetime
    values: tuple


class Point:
    def __init__(self, x, y):
        self.x, self.y = x, y
"""

CODEC = """\
from .model import Point


def encode(point, stream, version):
    assert version == 1
    stream.write(f"point:{point.x}:{point.y}".encode("ascii"))


def decode(stream, version):
    assert version == 1
    prefix, x, y = stream.read().decode("ascii").split(":")
    if prefix != "point":
        raise ValueError("unexpected encoding")
    return Point(int(x), int(y))
"""

DAG = f"""\
import datetime
import decimal
import uuid
from pathlib import Path

from rflow.local import task
from {PROJECT}.model import Colour, Point, Reading

REPEAT = 512
AT = datetime.datetime(2026, 12, 21, 9, 30, 15, 250000, tzinfo=datetime.timezone.utc)


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


def blob():
    return bytes(range(256)) * REPEAT


def rich_value():
    return {{
        "readings": [Reading("north", AT, (1.5, -0.0, 2**80))],
        "colour": Colour.BLUE,
        "money": decimal.Decimal("12.3400"),
        "id": uuid.UUID(int=7),
        "seen": {{3, 1, 2}},
        "pair": (1, (2, None)),
        "keys": {{(1, 2): "tuple key", 3: "int key"}},
        "when": AT.date(),
    }}


@task
def rich():
    record("rich")
    return rich_value()


@task
def large():
    record("large")
    return blob()


@task(outputs={{"left": "json", "right": "pickle", "point": {CUSTOM!r}}})
def split():
    record("split")
    return {{"left": [1, 2.5, None], "right": frozenset({{"a", "b"}}), "point": Point(3, 4)}}


@task(inputs={{
    "value": "rich",
    "payload": "large",
    "left": {{"task": "split", "output": "left"}},
    "right": {{"task": "split", "output": "right"}},
    "again": {{"task": "split", "output": "right"}},
    "point": {{"task": "split", "output": "point"}},
}})
def check(value, payload, left, right, again, point):
    record("check")
    assert value == rich_value(), value
    assert type(value["readings"][0]) is Reading and type(value["seen"]) is set
    assert value["colour"] is Colour.BLUE and type(value["pair"]) is tuple
    assert payload == blob()
    assert left == [1, 2.5, None] and right == again == frozenset({{"a", "b"}})
    assert type(point) is Point and (point.x, point.y) == (3, 4)
    return {{"ok": True, "bytes": len(payload)}}
"""

BODIES = ("rich", "large", "split", "check")


def effects(cwd):
    return {name: (cwd / f"{name}.effect").read_text().count("\n")
            for name in BODIES if (cwd / f"{name}.effect").exists()}


def store_args(cwd, stores, minio):
    args = []
    if "cas" in stores:
        root = cwd / "values"
        root.mkdir(mode=0o700)
        args += ["--artifact-root", str(root)]
    if "s3" in stores:
        config = store_config(cwd / "s3.json", minio.endpoint, BUCKET, minio.user, minio.password)
        args += ["--object-store", str(config)]
    return args


def check_combination(journey, backend, stores, minio, postgres):
    label = f"{backend}+{'+'.join(stores) or 'none'}"
    cwd = journey.root / label
    cwd.mkdir()
    (cwd / "dag.py").write_text(DAG, encoding="utf-8")
    if postgres:
        db = "values_" + label.replace("+", "_").lower()
        journey.sql("postgres", f"CREATE DATABASE {db}")
        target, env = ["--postgres"], journey.flow_env(db)
    else:
        target, env = ["--db", str(cwd / "run.sqlite")], journey.env
    flow = journey.flow
    stored = store_args(cwd, stores, minio)

    # The trust policy refuses before anything is written.
    journey.command(f"{label} untrusted", [flow, "run", "dag.py", *target, *stored],
                    cwd=cwd, env=env, code=2, error="TRUST_POLICY_FORBIDS_CODEC")
    require(postgres or not (cwd / "run.sqlite").exists(), f"{label}: refusal wrote a store")
    require(effects(cwd) == {}, f"{label}: a body ran before the refusal")

    if not stores:
        # Without a store a value above the inline limit cannot be accepted.
        report = json.loads(journey.command(
            f"{label} run", [flow, "run", "dag.py", *target, "--trust-codecs"],
            cwd=cwd, env=env, code=1,
        ))
        tasks = report["tasks"]
        require(tasks["large"]["state"] == "failed"
                and tasks["large"]["failure_class"] == "output_too_large", f"{label}: {tasks}")
        require(tasks["check"]["state"] == "upstream_failed", f"{label}: {tasks}")
        require(tasks["rich"]["state"] == tasks["split"]["state"] == "succeeded", f"{label}: {tasks}")
        return

    report = json.loads(journey.command(
        f"{label} run", [flow, "run", "dag.py", *target, *stored, "--trust-codecs"],
        cwd=cwd, env=env,
    ))
    tasks = report["tasks"]
    require(report["state"] == "succeeded" and report["route"] == "engine", f"{label}: {report}")
    require(tasks["check"]["value"] == {"ok": True, "bytes": 256 * 512}, f"{label}: {tasks['check']}")
    large = tasks["large"]["outputs"]["return"]
    require(large["representation"] == "external" and large["size"] > 16 * 1024
            and large["store"], f"{label}: {large}")
    split = tasks["split"]["outputs"]
    require(sorted(split) == ["left", "point", "right"]
            and all(slot["representation"] == "inline" for slot in split.values())
            and len({slot["codec_contract"] for slot in split.values()}) == 3, f"{label}: {split}")
    require("value" not in tasks["rich"] and "value" not in tasks["split"], f"{label}: decoded")
    require(effects(cwd) == dict.fromkeys(BODIES, 1), f"{label}: {effects(cwd)}")
    if "s3" in stores:
        require(large["store"].startswith("s3-"), f"{label}: published to {large['store']}")
    if stores == ("cas",):
        require(any((cwd / "values").rglob("*")), f"{label}: nothing in the local store")

    inspected = json.loads(journey.command(
        f"{label} inspect", [flow, "inspect", *target], cwd=cwd, env=env,
    ))
    require(inspected["tasks"]["large"]["outputs"] == tasks["large"]["outputs"],
            f"{label}: inspect differs")

    journey.command(f"{label} resume", [flow, "resume", "dag.py", *target, *stored, "--trust-codecs"],
                    cwd=cwd, env=env)
    require(effects(cwd) == dict.fromkeys(BODIES, 1), f"{label}: resume ran a body again")


RETRY_DELAY_MS = 1000

PINNED = """\
from pathlib import Path

from rflow.local import RetryTask
from rflow.local import task


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


@task
def latest():
    record("latest")
    # Above the inline limit: a stored object under the default codec.
    return {"tag": "original", "rows": tuple(range(4096)), "seen": {3, 1, 2}}


# Every attempt reads the same pinned input. The retry that succeeds runs
# only after the journey has seen the newer run accepted: the newer run's
# workers share the deployment and may take an earlier retry, which then
# fails again with RetryTask.
@task(inputs={"value": "latest"}, retry={"delay_ms": %d, "max_retries": 10000})
def use(value):
    record("use")
    if value["tag"] != "original" or type(value["rows"]) is not tuple:
        raise AssertionError("the retry read another object")
    if not Path("newer.accepted").exists():
        raise RetryTask()
    return {"tag": value["tag"], "rows": len(value["rows"]),
            "types": [type(value["rows"]).__name__, type(value["seen"]).__name__]}
""" % RETRY_DELAY_MS

# The same tasks, edited: a different object under a declared JSON codec.
NEWER = """\
from pathlib import Path

from rflow.local import task


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


@task(output_codec="json")
def latest():
    record("latest-newer")
    return {"tag": "newer", "rows": list(range(8192)), "seen": [9]}


@task(inputs={"value": "latest"})
def use(value):
    record("use-newer")
    return {"tag": value["tag"], "rows": len(value["rows"]),
            "types": [type(value["rows"]).__name__, type(value["seen"]).__name__]}
"""


def check_retry_pins(journey, postgres):
    label = "retry-pins-" + ("postgres" if postgres else "sqlite")
    cwd = journey.root / label
    cwd.mkdir()
    (cwd / "dag.py").write_text(PINNED, encoding="utf-8")
    (cwd / "newer.py").write_text(NEWER, encoding="utf-8")
    values = cwd / "values"
    values.mkdir(mode=0o700)
    if postgres:
        db = "values_retry_pins"
        journey.sql("postgres", f"CREATE DATABASE {db}")
        target, env = ["--postgres"], journey.flow_env(db)

        def rows(query):
            return [tuple(json.loads(line).values()) for line in journey.sql(
                db, f"SET search_path TO flow_native_v2; SELECT row_to_json(q) FROM ({query}) AS q"
            ).splitlines() if line.startswith("{")]
    else:
        path = cwd / "run.sqlite"
        target, env = ["--db", str(path)], journey.env

        def rows(query):
            with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as conn:
                return conn.execute(query).fetchall()
    flow = journey.flow

    def invoke(name, argv, code=0):
        return json.loads(journey.command(f"{label} {name}", argv, cwd=cwd, env=env, code=code))

    def effects():
        return {path.stem: path.read_text().count("\n") for path in cwd.glob("*.effect")}

    def pins(run):
        # The retry's exact input pins and the producer's accepted receipt.
        return (rows(f"SELECT task, inputs FROM invocation WHERE run = '{run}' ORDER BY task"),
                rows(f"SELECT task, epoch, commit_id, outcome FROM acceptance "
                     f"WHERE run = '{run}' AND task = 'latest'"))

    stored = ["--artifact-root", str(values)]
    started = time.time_ns() // 1_000_000
    first = invoke("first run", [flow, "run", "dag.py", *target, *stored, "--run-id", "first",
                                 "--max-attempts", "2"], code=1)
    tasks = first["tasks"]
    require(tasks["latest"]["state"] == "succeeded" and tasks["use"]["state"] == "retry_wait",
            f"{label}: first run: {first}")
    original = tasks["latest"]["outputs"]["return"]
    require(original["representation"] == "external", f"{label}: not a stored object: {original}")
    deadline = tasks["use"]["eligible_at_ms"]
    require(started + RETRY_DELAY_MS <= deadline, f"{label}: retry deadline {deadline}")
    retained = pins("first")
    require(effects() == {"latest": 1, "use": 1}, f"{label}: {effects()}")

    # Before the retry: a newer run of the edited tasks writes another object
    # for the same producer under another codec.
    newer = invoke("newer run", [flow, "run", "newer.py", *target, *stored, "--run-id", "newer"])
    moved = newer["tasks"]["latest"]["outputs"]["return"]
    require(newer["state"] == "succeeded"
            and newer["tasks"]["use"]["value"] == {"tag": "newer", "rows": 8192,
                                                   "types": ["list", "list"]}, f"{label}: {newer}")
    require(moved["representation"] == "external" and moved["digest"] != original["digest"]
            and moved["codec_contract"] != original["codec_contract"],
            f"{label}: the newer run did not change the object and codec: {original} {moved}")
    early = effects()
    require({**early, "use": 1} == {"latest": 1, "use": 1, "latest-newer": 1, "use-newer": 1}
            and early["use"] >= 1, f"{label}: {early}")
    (cwd / "newer.accepted").touch()

    resumed = invoke("resume", [flow, "resume", "dag.py", *target, *stored, "--run-id", "first"])
    require(resumed["state"] == "succeeded" and resumed["tasks"]["use"]["value"] == {
        "tag": "original", "rows": 4096, "types": ["tuple", "set"]}, f"{label}: retry: {resumed}")
    require(resumed["tasks"]["latest"]["outputs"]["return"] == original,
            f"{label}: the first run's object changed: {resumed['tasks']['latest']}")
    require(pins("first") == retained, f"{label}: the retry's pins changed")
    attempts = rows("SELECT epoch, state FROM attempt WHERE run = 'first' AND task = 'use' "
                    "ORDER BY epoch")
    require(len(attempts) >= 2 and attempts == [
        *((epoch, "failed") for epoch in range(1, len(attempts))), (len(attempts), "succeeded")],
        f"{label}: use attempts: {attempts}")
    require(effects() == {"latest": 1, "use": len(attempts), "latest-newer": 1, "use-newer": 1},
            f"{label}: the producer ran again: {effects()}")
    later = invoke("inspect newer", [flow, "inspect", *target, "--run-id", "newer"])
    require(later["tasks"]["latest"]["outputs"]["return"] == moved, f"{label}: newer changed")
    print(f"{label}: the retry decoded its original object under its original codec after a "
          "newer run moved the producer's object and codec")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", help="use a socket-only PostgreSQL 16 fixture")
    parser.add_argument("--image", default="postgres:16.4", help="cached image for --postgres")
    parser.add_argument("--retry-pins", action="store_true",
                        help="run only the S07 retry journey (local artifact directory)")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    backend = "postgres" if args.postgres else "sqlite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-engine-values-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            docker = shutil.which("docker")
            if args.retry_pins:
                journey = Journey(root, docker)
                journey.install(wheel)
                if args.postgres:
                    require(docker is not None, "Docker with a cached PostgreSQL image is required")
                    with journey.server(args.image, expected_major=16):
                        check_retry_pins(journey, True)
                else:
                    check_retry_pins(journey, False)
                print(f"PASS installed engine retry pins ({backend}): {wheel}")
                return 0
            require(docker is not None, "Docker with cached MinIO (and PostgreSQL) images is required")
            journey = Journey(root, docker)
            journey.install(wheel)
            project = fixture_wheel(root, CODEC, model_source=MODEL)
            journey.command("install fixture project",
                            [journey.flow.with_name("python"), *PIP, "install", "--no-index", project])
            with Minio(root, docker) as minio:
                minio.make_bucket(BUCKET, versioned=False)
                combinations = ((), ("cas",), ("s3",), ("cas", "s3"))
                if args.postgres:
                    with journey.server(args.image, expected_major=16):
                        for stores in combinations:
                            check_combination(journey, backend, stores, minio, True)
                else:
                    for stores in combinations:
                        check_combination(journey, backend, stores, minio, False)
    except (AssertionError, OSError, ValueError) as error:
        print(f"FAIL installed engine values ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed engine values ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
