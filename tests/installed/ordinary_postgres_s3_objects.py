"""Exchange installed managed objects through a versioned S3-compatible bucket.

Two separately provisioned runner directories (each with its own virtual
environment, interpreter, store configuration copy and working directory)
share one disposable PostgreSQL 16 database and one disposable MinIO bucket
with versioning enabled. No local artifact root exists anywhere: each accepted
reference names an exact provider version, and every read verifies that
version, length and digest.

Faults fail closed with precise codes and no acceptance: an unversioned bucket,
an unreadable, denied or unreachable store, a substituted version and corrupt
bytes (read back by acceptance or by a later runner's
resume preflight), and a refused upload.

An object graph on the same store pins all_done joins, past and
future cutoffs and a classified retry: bounded runs on runner A and a resume on
runner B finish it; the retried producer's accepted reference pins the version
its third attempt uploaded, an upload whose acceptance read fails is never
accepted (and a join still settles after it), and exact resume and source-free
inspection repeat no body and no store I/O.
"""

import argparse
import hashlib
import json
import os
import re
import shutil
import sys
import tempfile
from pathlib import Path
from time import time_ns

from local_preview import ROOT, require
from minio_fixture import MINIO_IMAGE, FaultProxy, Minio, store_config
from ordinary_objects import (
    PAYLOAD, PIP, CODEC, MODEL, fixture_wheel,
)
from postgres_preview import Journey
from preview_matrix import POSTGRES_IMAGE, expected_postgres_major

BUCKET = "rf-objects"
PLAIN = "rf-unversioned"

SIMPLE = """\
from pathlib import Path

from flow_sdk.local import task


def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")


@task(output_codec="json")
def make_json():
    record("make_json")
    return {"seed": Path("input.txt").read_text(encoding="utf-8")}


@task(inputs={"value": "make_json"})
def consume(value):
    record("consume")
    assert value == {"seed": "seed" * 1024}
    return 42
"""


class Host:
    """One separately provisioned runner: venv, interpreter, config, cwd."""

    def __init__(self, journey, wheel, fixture, name):
        self.journey, self.name = journey, name
        self.root = journey.root / name
        self.cwd = self.root / "work"
        self.cwd.mkdir(parents=True)
        venv = self.root / "venv"
        journey.command(f"{name}: fresh venv", [sys.executable, "-I", "-m", "venv", venv])
        self.python = venv / "bin/python"
        self.flow = venv / "bin/flow"
        for package in (wheel, fixture):
            journey.command(f"{name}: offline install",
                            [self.python, *PIP, "install", "--no-index", package])
        self.config = self.root / "object-store.json"

    def configure(self, endpoint, bucket, user, password, **extra):
        store_config(self.config, endpoint, bucket, user, password, **extra)

    def env(self, db):
        env = self.journey.flow_env(db)
        env["PATH"] = os.pathsep.join((str(self.flow.parent), os.defpath))
        return env

    def args(self, action, case, extra=()):
        return [self.flow, action, case.source, "--postgres", "--object-store", self.config,
                *extra]

    def invoke(self, label, action, case, *, code=0, error=None, extra=()):
        out = self.journey.command(
            f"{self.name}: {label}", self.args(action, case, extra), cwd=case.cwd(self),
            env=self.env(case.db), code=code, error=error, timeout=180,
        )
        if code == 2:
            require(not out, f"{label}: refusal emitted a report")
            return None
        return json.loads(out)


class Case:
    def __init__(self, journey, db, source):
        self.journey, self.db = journey, db
        journey.sql("postgres", f"CREATE DATABASE {db}")
        self.source = journey.root / f"{db}.py"
        self.source.write_text(source, encoding="utf-8")

    def cwd(self, host):
        path = host.cwd / self.db
        if not path.exists():
            path.mkdir()
            (path / "input.txt").write_text(
                PAYLOAD if "make_pickle" in self.source.read_text() else "seed" * 1024,
                encoding="utf-8",
            )
        return path

    def fresh(self):
        return self.journey.sql(
            self.db, "SELECT to_regnamespace('flow_native_v1') IS NULL"
        ).strip() == "t"

    def state(self):
        # Durable authority without renewable lease clocks.
        return self.journey.sql(self.db, """
            SELECT json_build_object(
                'attempts', ARRAY(SELECT json_build_array(task, epoch, state, id)
                    FROM flow_native_v1.attempt ORDER BY task, epoch),
                'accepted', ARRAY(SELECT json_build_array(task, attempt, commit_id, outcome, bundle)
                    FROM flow_native_v1.acceptance ORDER BY task),
                'pins', ARRAY(SELECT json_build_array(task, epoch, inputs, output_contract)
                    FROM flow_native_v1.invocation ORDER BY task),
                'plan', (SELECT json_build_array(revision, digest)
                    FROM flow_native_v1.preview_object_plan WHERE singleton))
        """).strip()

    def accepted(self):
        """Tasks with an accepted successful result (failures are recorded too)."""
        return self.journey.sql(
            self.db, "SELECT task FROM flow_native_v1.acceptance WHERE succeeded ORDER BY task"
        ).split()


def check_s3_object(row, codec, minio):
    require(row.keys() == {"status", "worker", "object"} and row["status"] == "succeeded",
            f"producer must report an object: {row}")
    obj = row["object"]
    require(obj.keys() == {"artifact", "codec"} and obj["codec"] == codec,
            f"unexpected codec declaration: {obj}")
    ref = obj["artifact"]
    require(ref.keys() == {"format", "backend", "workspace_id", "blob_digest", "byte_count",
                           "bucket", "version_id"}
            and ref["format"] == "artifact-ref-v1" and ref["backend"] == "s3"
            and ref["bucket"] == BUCKET and ref["version_id"] not in ("", "null"),
            f"reference does not pin an exact versioned S3 object: {ref}")
    workspace = re.fullmatch(r"workspace:r128:([0-9a-f]{32})", ref["workspace_id"]).group(1)
    digest = re.fullmatch(r"sha256:([0-9a-f]{64})", ref["blob_digest"]).group(1)
    key = f"rustflow/artifacts/{workspace}/blob-{digest}"
    _, headers, body = minio.get(BUCKET, key, ref["version_id"])
    require(headers.get("x-amz-version-id") == ref["version_id"]
            and str(len(body)) == ref["byte_count"] and hashlib.sha256(body).hexdigest() == digest,
            f"bucket version does not hold the exact referenced bytes: {headers} {len(body)} "
            f"{hashlib.sha256(body).hexdigest()} {ref} {body[:80]!r}")
    return key, ref["version_id"]


def check_faults(journey, a, minio, proxy):
    """Acceptance never trusts an unverified upload; lost versions refuse resume."""
    simple = Case(journey, "s3_faults", SIMPLE)
    a.configure(proxy.endpoint, BUCKET, minio.user, minio.password)
    results = {}
    for mode, code in (("fail-put", "ARTIFACT_STORE_UNAVAILABLE"),
                       ("unversioned-put", "ARTIFACT_STORE_UNVERSIONED"),
                       ("corrupt-get", "ARTIFACT_DIGEST_MISMATCH"),
                       ("version-get", "ARTIFACT_OBJECT_MISMATCH")):
        proxy.mode = mode
        report = a.invoke(f"{mode} is not accepted", "run", simple, code=1, error=code)
        row = report["tasks"]["make_json"]
        require(row.get("status") == "failed" and row.get("stage") == "output_write"
                and "object" not in row, f"{mode}: unverified upload was accepted: {row}")
        require(report["tasks"]["consume"]["status"] in ("blocked", "pending", "upstream_failed"),
                f"{mode}: consumer ran: {report}")
        require(simple.accepted() == [], f"{mode}: acceptance recorded")
        results[mode] = row
        journey.sql("postgres", "DROP DATABASE s3_faults WITH (FORCE)")
        journey.sql("postgres", "CREATE DATABASE s3_faults")
    proxy.mode = "pass"

    return results


SCHEDULE = """\
from pathlib import Path

from flow_sdk.local import RetryTask, task


def record(name):
    # A test oracle shared by both runners, not product state.
    path = Path(EFFECTS_DIR) / (name + ".effect")
    with path.open("a", encoding="utf-8") as effect:
        effect.write(name + "\\n")
    return path.read_text(encoding="utf-8").count("\\n")


@task(output_codec="pickle", deadline_at_ms=FUTURE)
def produce():
    record("produce")
    return ({"rows": [1, 2, 3]}, b"\\x00\\xff")


@task(output_codec="json", retry={"delay_ms": 1, "max_retries": 2})
def flaky():
    if record("flaky") < 3:
        raise RetryTask()
    return {"attempts": 3}


@task(output_codec="json")
def doomed():
    record("doomed")
    return {"marker": "RF_DOOMED_UPLOAD"}


@task(output_codec="json", deadline_at_ms=PAST)
def late():
    record("late")
    return {"late": True}


@task(inputs={"rows": "produce", "flaky": "flaky"}, output_codec="json")
def total(rows, flaky):
    record("total")
    assert rows[1] == b"\\x00\\xff"
    return {"sum": sum(rows[0]["rows"]) + flaky["attempts"]}


@task(after=["doomed", "flaky", "total"], trigger_rule="all_done", output_codec="json",
      deadline_at_ms=FUTURE)
def summarize():
    record("summarize")
    return {"joined": True}


@task(after=["late", "produce"], trigger_rule="all_done")
def blocked():
    record("blocked")
    return True


@task(inputs={"summary": "summarize", "total": "total"})
def after_join(summary, total):
    record("after_join")
    return summary["joined"] and total["sum"] == 9
"""


def check_schedule(journey, a, b, minio, proxy):
    """Joins, cutoffs and a classified retry on the unplaced S3 route."""
    effects = journey.root / "schedule-effects"
    effects.mkdir()
    start = time_ns() // 1_000_000
    future, past = start + 600_000, start - 1_000
    case = Case(journey, "s3_schedule", SCHEDULE.replace("EFFECTS_DIR", repr(str(effects)))
                .replace("FUTURE", str(future)).replace("PAST", str(past)))
    for host in (a, b):
        host.configure(proxy.endpoint, BUCKET, minio.user, minio.password)

    def seen():
        return {path.stem: path.read_text(encoding="utf-8").count("\n")
                for path in sorted(effects.glob("*.effect"))}

    before_versions = set(minio.versions(BUCKET, "rustflow/"))
    # Only the doomed producer's upload is corrupted on its acceptance read.
    proxy.mode = "corrupt-marked"
    try:
        # Runner A runs one bounded attempt per command; separately
        # provisioned runner B finishes the graph.
        bounded = a.invoke("bounded scheduled run", "run", case, code=1, extra=["--max-attempts", "1"])
        require(sum(seen().values()) == 1, f"bounded run ran {seen()}")
        require(bounded["tasks"]["late"]["status"] == "deadline_expired"
                and bounded["tasks"]["late"].get("deadline_at_ms") == past,
                f"a past cutoff was admitted: {bounded['tasks']['late']}")
        a.invoke("bounded scheduled resume", "resume", case, code=1, extra=["--max-attempts", "1"])
        require(sum(seen().values()) == 2, f"bounded resume ran {seen()}")
        report = b.invoke("runner B finishes the schedule", "resume", case, code=1)
    finally:
        proxy.mode = "pass"
    statuses = {name: task["status"] for name, task in report["tasks"].items()}
    require(statuses == {
        "after_join": "succeeded", "blocked": "blocked", "doomed": "failed",
        "flaky": "succeeded", "late": "deadline_expired", "produce": "succeeded",
        "summarize": "succeeded", "total": "succeeded",
    }, f"unexpected schedule statuses: {statuses}")
    tasks = report["tasks"]
    require(tasks["after_join"]["value"] is True, f"join consumer value: {tasks['after_join']}")
    require(tasks["doomed"].get("stage") == "output_write" and "object" not in tasks["doomed"],
            f"an upload that failed its acceptance read was accepted: {tasks['doomed']}")
    require(seen() == {"after_join": 1, "doomed": 1, "flaky": 3, "produce": 1, "summarize": 1,
                       "total": 1}, f"unexpected body runs: {seen()}")
    accepted = {}
    for name, codec in (("produce", "pickle"), ("flaky", "json"), ("total", "json"),
                        ("summarize", "json")):
        require(tasks[name]["object"]["codec"]["id"] == codec, f"{name}: codec {tasks[name]}")
        accepted[name] = check_s3_object(tasks[name], tasks[name]["object"]["codec"], minio)
    # Exactly one new version per accepted object plus the doomed upload's
    # orphan, which no acceptance names.
    new = set(minio.versions(BUCKET, "rustflow/")) - before_versions
    new_keys = {(key, version) for key, version, _ in new}
    require(len(new) == 5 and set(accepted.values()) <= new_keys,
            f"bucket versions do not match the accepted objects: {new} {accepted}")
    [orphan] = new_keys - set(accepted.values())
    bundles = journey.sql(case.db, "SELECT string_agg(convert_from(bundle, 'UTF8'), ' ') "
                                   "FROM flow_native_v1.acceptance WHERE bundle IS NOT NULL")
    require(orphan[1] not in bundles, "the doomed upload's version was accepted")
    pins = journey.sql(case.db, (
        "SELECT string_agg(concat_ws('|', task, epoch, deadline_at_ms), ',' ORDER BY task) "
        "FROM flow_native_v1.invocation"
    )).strip()
    rows = set(pins.split(","))
    require({"flaky|3", f"late|0|{past}", f"produce|1|{future}", f"summarize|1|{future}"} <= rows,
            f"unexpected epochs or cutoffs: {pins}")
    rules = journey.sql(case.db, "SELECT string_agg(task, ',' ORDER BY task) "
                                 "FROM flow_native_v1.preview_all_done").strip()
    require(rules == "blocked,summarize", f"unexpected join pins: {rules}")
    require(case.accepted() == ["after_join", "flaky", "produce", "summarize", "total"],
            f"unexpected accepted successes: {case.accepted()}")

    # Exact resume on runner A repeats no body and reads no object.
    state, runs, counts = case.state(), seen(), dict(proxy.counts)
    again = a.invoke("exact schedule resume", "resume", case, code=1)
    require(again == report and case.state() == state and seen() == runs,
            "exact resume changed the report, native state or ran a body")
    require(proxy.counts.get(("PUT", False), 0) == counts.get(("PUT", False), 0),
            "exact resume uploaded an object")
    # Source-free inspection with the store unreachable.
    hidden = case.source.with_name(case.source.name + ".offline")
    case.source.rename(hidden)
    proxy.mode = "down"
    try:
        inspected = json.loads(journey.command(
            "b: source-free schedule inspect", [b.flow, "inspect", "--postgres"],
            cwd=case.cwd(b), env=b.env(case.db)))
    finally:
        proxy.mode = "pass"
        hidden.rename(case.source)
    require(inspected == report, "source-free inspection changed the report")
    require(case.state() == state and seen() == runs, "inspection changed state or ran a body")
    return statuses


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--image", default=POSTGRES_IMAGE)
    parser.add_argument("--minio-image", default=MINIO_IMAGE)
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("expected a built wheel outside this checkout")
    docker = shutil.which("docker")
    require(docker is not None and shutil.which("curl"), "local Docker and curl are required")
    with tempfile.TemporaryDirectory(prefix="rf-s3obj-") as temp:
        root = Path(temp).resolve()
        require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
        journey = Journey(root, Path(docker).resolve())
        fixture = fixture_wheel(root, CODEC, model_source=MODEL)
        a = Host(journey, wheel, fixture, "a")
        b = Host(journey, wheel, fixture, "b")
        fixture.unlink()
        image = journey.command(
            "require cached PostgreSQL image",
            [*journey.docker, "image", "inspect", "--format", "{{.Id}}", "--", args.image],
            timeout=30,
        ).strip()
        with journey.server(image, expected_major=expected_postgres_major()) as version, \
                Minio(root, docker, image=args.minio_image) as minio:
            journey.sentinels = (*journey.sentinels, minio.password)
            minio.make_bucket(BUCKET)
            minio.make_bucket(PLAIN, versioned=False)
            proxy = FaultProxy(minio.endpoint)
            try:
                check_faults(journey, a, minio, proxy)
                check_schedule(journey, a, b, minio, proxy)
            finally:
                proxy.close()
            for host in (a, b):
                for path in host.root.rglob("*"):
                    if path.is_file() and path != host.config and "venv" not in path.parts:
                        require(minio.password.encode() not in path.read_bytes(),
                                f"store secret persisted outside the configuration: {path}")
    print("isolation: one Linux host; two runner processes with separate venvs, interpreters, "
          "working directories and store configuration copies; worker children per slot "
          f"interpreter; Python {sys.version.split()[0]}; PostgreSQL container over a private "
          f"Unix socket (server_version_num={version}); MinIO {args.minio_image} on loopback "
          "through a fault-injecting relay", flush=True)
    print("PASS installed PostgreSQL managed objects through a versioned S3 bucket "
          f"(server_version_num={version}, {args.minio_image}): {wheel}")


if __name__ == "__main__":
    main()
