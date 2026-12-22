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
- ``flow inspect`` shows each output's stored metadata and only a small
  plain value as itself; resuming the finished run runs no body again.
"""

import argparse
import json
import shutil
import subprocess
import sys
import tempfile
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

from flow_sdk.local import task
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", help="use a socket-only PostgreSQL 16 fixture")
    parser.add_argument("--image", default="postgres:16.4", help="cached image for --postgres")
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
    except (AssertionError, OSError, subprocess.TimeoutExpired, ValueError) as error:
        print(f"FAIL installed engine values ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed engine values ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
