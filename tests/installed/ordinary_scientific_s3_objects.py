"""Exchange NumPy, pandas and Polars values through PostgreSQL and versioned S3.

For each library, two separately provisioned runner directories (each with its
own venv provisioned offline from the hash locks, interpreter, store
configuration copy and working directory) share one disposable PostgreSQL 16
database and one disposable MinIO bucket with versioning enabled. Runner A's
slot produces the trusted pickle value; the consumer is routed to an offline
slot. Runner A's working directory is then removed and runner B's separately
installed worker consumes the value after an exact placement replacement,
checking dtype, null, index, schema and timezone fidelity. No local artifact
root exists: the accepted reference pins one exact bucket version whose bytes
exceed the 512 KiB worker control frame, and a source-free reopen from runner
B repeats no body.
"""

import argparse
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path

from local_preview import ROOT, require
from minio_fixture import MINIO_IMAGE, Minio, store_config
from ordinary_postgres_s3_objects import BUCKET, check_s3_object, no_local_blobs
from ordinary_scientific_objects import CASES, CONTROL_FRAME, dag_source, provision_venv
from postgres_preview import Journey
from preview_matrix import POSTGRES_IMAGE, expected_postgres_major

PICKLE = {"id": "pickle", "version": 1, "max_bytes": 16 * 1024 * 1024}


class Host:
    """One separately provisioned scientific runner: venv, interpreter, config, cwd."""

    def __init__(self, journey, root, wheel, wheelhouse, name, case):
        self.journey, self.name = journey, name
        self.root = root / name
        self.cwd = self.root / "work"
        self.cwd.mkdir(parents=True)
        self.python, _ = provision_venv(wheel, wheelhouse, case, self.root / "venv")
        self.flow = self.python.with_name("flow")
        self.config = self.root / "object-store.json"
        self.versions = journey.command(
            f"{name}: installed versions",
            [self.python, "-I", "-c",
             "import platform, sys; from importlib.metadata import version; "
             "print(' '.join([f'CPython {platform.python_version()}'] + "
             "[f'{d} {version(d)}' for d in sys.argv[1:]]))",
             "rustflow-local-preview", case],
        ).strip()

    def env(self, db):
        env = self.journey.flow_env(db)
        env["PATH"] = os.pathsep.join((str(self.flow.parent), os.defpath))
        return env

    def invoke(self, label, action, source, db, policy, *, code=0):
        out = self.journey.command(
            f"{self.name}: {label}",
            [self.flow, action, source, "--postgres", "--object-store", self.config,
             "--placement", policy],
            cwd=self.cwd, env=self.env(db), code=code, timeout=300,
        )
        return json.loads(out)


def effects(cwd):
    return {path.stem: path.read_text() for path in cwd.glob("*.effect")}


def placement(path, profiles, encode, **extra):
    path.write_text(json.dumps({
        "groups": {"encode": {"tasks": ["producer"]}, "decode": {"tasks": ["consumer"]}},
        "group_routes": {"encode": [encode], "decode": ["b"]},
        "profiles": profiles,
        **extra,
    }), encoding="utf-8")
    return path


def check_case(journey, minio, root, wheel, wheelhouse, name):
    db = f"sci_{name}"
    journey.sql("postgres", f"CREATE DATABASE {db}")
    a = Host(journey, root / name, wheel, wheelhouse, "a", name)
    b = Host(journey, root / name, wheel, wheelhouse, "b", name)
    for host in (a, b):
        store_config(host.config, minio.endpoint, BUCKET, minio.user, minio.password)
    source = root / name / "dag.py"
    source.write_text(dag_source(name), encoding="utf-8")
    before_keys = {key for key, _, _ in minio.versions(BUCKET, "rustflow/")}

    first = a.invoke(f"{name} producer on runner A", "run", source, db, placement(
        a.root / "placement.json",
        {"a": {"python": str(a.python)}, "b": {"online": False}}, "a",
        retain_offline=True,
    ), code=1)
    require(first.get("placement_revision") == 1, f"wrong initial placement revision: {first}")
    require(first["tasks"]["consumer"] == {"status": "pending"}, f"consumer ran on A: {first}")
    key, version = check_s3_object(first["tasks"]["producer"], PICKLE, minio)
    ref = first["tasks"]["producer"]["object"]["artifact"]
    size = int(ref["byte_count"])
    require(size > CONTROL_FRAME, f"{name}: S3 payload ({size} bytes) fits the control frame")
    require([(k, v, latest) for k, v, latest in minio.versions(BUCKET, "rustflow/")
             if k not in before_keys] == [(key, version, True)],
            f"{name}: bucket holds versions other than the accepted object")
    require(effects(a.cwd) == {"producer": "producer\n"}, "runner A effects differ")
    no_local_blobs(a.root, b.root)

    # Runner B shares nothing with A but the database and bucket.
    shutil.rmtree(a.cwd)
    policy_b = placement(
        b.root / "placement.json",
        # Every task needs an online compatible slot; the accepted producer
        # is reused, never re-executed, on B.
        {"a": {"online": False}, "b": {"python": str(b.python)}}, "b",
        expected_revision=1,
    )
    finished = b.invoke(f"{name} consumer on runner B", "resume", source, db, policy_b)
    require(finished.get("placement_revision") == 2, f"wrong replacement revision: {finished}")
    require(finished["tasks"]["producer"] == first["tasks"]["producer"],
            "resume replaced the producer's accepted object")
    consumer = finished["tasks"]["consumer"]
    require(consumer.get("status") == "succeeded" and consumer.get("value") is True,
            f"{name}: consumer did not verify the exact value: {consumer}")
    workers = journey.sql(db, """
        SELECT string_agg(a.task || '=' || w.logical_id || ':' || a.epoch, ','
                          ORDER BY a.task)
        FROM flow_native_v1.attempt a JOIN flow_native_v1.worker w ON w.incarnation = a.worker
    """).strip()
    require(workers == "consumer=b:1,producer=a:1", f"unexpected worker assignment: {workers}")
    require(effects(b.cwd) == {"consumer": "consumer\n"}, "runner B reran the producer")

    # A source-free reopen from B repeats no body and writes no new version.
    reopened = json.loads(journey.command(
        f"b: {name} passive reopen", [b.flow, "inspect", "--postgres"],
        cwd=b.cwd, env=b.env(db)))
    require(reopened == finished, f"{name}: passive reopen changed the report")
    require(effects(b.cwd) == {"consumer": "consumer\n"}, "reopen repeated a body")
    require([(k, v, latest) for k, v, latest in minio.versions(BUCKET, "rustflow/")
             if k not in before_keys] == [(key, version, True)],
            "reopen wrote another object version")
    no_local_blobs(a.root, b.root)
    for host in (a, b):
        for path in host.root.rglob("*"):
            if path.is_file() and path != host.config and "venv" not in path.parts:
                require(minio.password.encode() not in path.read_bytes(),
                        f"store secret persisted outside the configuration: {path}")
    print(f"PASS {name}: PostgreSQL + versioned S3 handoff between separately provisioned "
          f"runners ({size} encoded bytes; A: {a.versions}; B: {b.versions})", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("wheelhouse", type=Path, help="local stock wheelhouse")
    parser.add_argument("--case", choices=CASES, action="append",
                        help="library to exchange (repeatable; default: all)")
    parser.add_argument("--image", default=POSTGRES_IMAGE)
    parser.add_argument("--minio-image", default=MINIO_IMAGE)
    args = parser.parse_args()
    wheel, wheelhouse = args.wheel.resolve(), args.wheelhouse.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("expected a built wheel outside this checkout")
    if not wheelhouse.is_dir() or wheelhouse.is_relative_to(ROOT):
        parser.error("provide a local wheelhouse directory outside this checkout")
    cases = list(dict.fromkeys(args.case or CASES))
    docker = shutil.which("docker")
    require(docker is not None and shutil.which("curl"), "local Docker and curl are required")
    with tempfile.TemporaryDirectory(prefix="rf-scis3-") as temp:
        root = Path(temp).resolve()
        require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
        journey = Journey(root, Path(docker).resolve())
        image = journey.command(
            "require cached PostgreSQL image",
            [*journey.docker, "image", "inspect", "--format", "{{.Id}}", "--", args.image],
            timeout=30,
        ).strip()
        with journey.server(image, expected_major=expected_postgres_major()) as version, \
                Minio(root, docker, image=args.minio_image) as minio:
            journey.sentinels = (*journey.sentinels, minio.password)
            minio.make_bucket(BUCKET)
            for name in cases:
                check_case(journey, minio, root, wheel, wheelhouse, name)
    print("isolation: one Linux host; per library two runner processes with separate venvs "
          "provisioned offline from the hash locks, interpreters, working directories and "
          f"store configuration copies; Python {sys.version.split()[0]}; PostgreSQL container "
          f"over a private Unix socket (server_version_num={version}); MinIO {args.minio_image} "
          "on loopback", flush=True)
    print(f"PASS installed scientific objects through PostgreSQL and versioned S3 "
          f"({', '.join(cases)}): {wheel}")


if __name__ == "__main__":
    main()
