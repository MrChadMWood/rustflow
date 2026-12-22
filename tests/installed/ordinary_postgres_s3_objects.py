"""Exchange installed task values through an S3-compatible bucket on the engine.

Two separately provisioned runner directories (each with its own virtual
environment, interpreter, store configuration copy and working directory)
share one disposable PostgreSQL 16 database and one disposable MinIO bucket.
No local artifact root exists anywhere. The engine's S3 store is content
addressed (`sha256/<aa>/<62 hex>`): a value above the inline limit is one
object whose key is its digest, so an unversioned bucket serves as well as a
versioned one, and every read verifies size and digest.

Faults fail closed with no acceptance: a refused or denied upload fails the producer
(`artifact_store`) and its consumer never runs; bytes read back corrupt are
recorded unavailable (guard 8), the consumer is not dispatched and the run is
blocked until a resume verifies the bytes again.

A value graph on the same store pins all_done joins, past and future cutoffs
and a classified retry: bounded runs on runner A and a resume on runner B
finish it; the retried producer's accepted output is the bytes its third
attempt uploaded, a producer whose upload is refused is never accepted (and
a join still settles after it), and exact resume and source-free inspection
repeat no body and no store I/O.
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
from ordinary_rerun import EngineStore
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
    assert value == {"seed": "seed" * 8192}
    return 42
"""

# 32 KiB: above the engine's inline limit, so the value is one bucket object.
SEED = "seed" * 8192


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
                *case.trust, *extra]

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
    def __init__(self, journey, db, source, *, trust=False):
        self.journey, self.db = journey, db
        journey.sql("postgres", f"CREATE DATABASE {db}")
        self.source = journey.root / f"{db}.py"
        self.source.write_text(source, encoding="utf-8")
        self.trust = ["--trust-codecs"] if trust else []
        self.store = EngineStore(journey.root, {}, postgres=journey, name=db, create=False)

    def cwd(self, host):
        path = host.cwd / self.db
        if not path.exists():
            path.mkdir()
            (path / "input.txt").write_text(SEED, encoding="utf-8")
        return path

    def recreate(self):
        self.journey.sql("postgres", f"DROP DATABASE {self.db} WITH (FORCE)")
        self.journey.sql("postgres", f"CREATE DATABASE {self.db}")

    def state(self):
        # Durable engine rows without renewable lease clocks.
        return self.journey.sql(self.db, """
            SELECT json_build_object(
                'attempts', ARRAY(SELECT json_build_array(task, epoch, state, id, failure_class)
                    FROM flow_native_v2.attempt ORDER BY task, epoch),
                'accepted', ARRAY(SELECT json_build_array(task, attempt, commit_id, outcome, status)
                    FROM flow_native_v2.acceptance ORDER BY task),
                'pins', ARRAY(SELECT json_build_array(task, epoch, inputs, output_contract)
                    FROM flow_native_v2.invocation ORDER BY task),
                'outputs', ARRAY(SELECT json_build_array(commit_id, slot, representation, store,
                                                         size, digest)
                    FROM flow_native_v2.output ORDER BY commit_id, slot))
        """).strip()

    def accepted(self):
        """Tasks with an accepted successful result (failures are recorded too)."""
        return sorted(task for (task,) in self.store.rows(
            "task", "acceptance", "status = ?", "succeeded"))


def object_key(output):
    digest = re.fullmatch(r"sha256:([0-9a-f]{64})", output["digest"]).group(1)
    return f"sha256/{digest[:2]}/{digest[2:]}"


def check_s3_object(row, minio, bucket=BUCKET):
    """The accepted return slot is one bucket object holding exactly the
    recorded bytes. Returns its key."""
    require(row["state"] == "succeeded" and row["outputs"].keys() == {"return"},
            f"producer must report a stored output: {row}")
    output = row["outputs"]["return"]
    require(output["representation"] == "external" and output["store"].startswith("s3-"),
            f"value is not held in the bucket: {output}")
    key = object_key(output)
    _, _, body = minio.request("GET", f"/{bucket}/{key}")
    require(len(body) == output["size"]
            and "sha256:" + hashlib.sha256(body).hexdigest() == output["digest"],
            f"bucket object does not hold the exact recorded bytes: {output} {len(body)}")
    return key


def check_faults(journey, a, minio, proxy):
    """Acceptance never trusts an undurable upload; corrupt reads block, not fail."""
    simple = Case(journey, "s3_faults", SIMPLE)
    a.configure(proxy.endpoint, BUCKET, minio.user, minio.password)
    results = {}

    # A refused upload: the producer fails at its output stage, nothing is
    # accepted and the consumer never runs.
    proxy.mode = "fail-put"
    try:
        report = a.invoke("fail-put is not accepted", "run", simple, code=1)
    finally:
        proxy.mode = "pass"
    row = report["tasks"]["make_json"]
    require(row["state"] == "failed" and row.get("failure_class") == "artifact_store"
            and "outputs" not in row, f"fail-put: undurable upload was accepted: {row}")
    require(report["tasks"]["consume"]["state"] == "upstream_failed", f"fail-put: consumer ran: {report}")
    require(simple.accepted() == [], "fail-put: acceptance recorded")
    results["fail-put"] = row
    simple.recreate()

    # Bytes read back corrupt: the consumer's dispatch returns unstarted, the
    # bytes are recorded unavailable and the run is blocked; once the store
    # serves the right bytes again, a resume verifies them and finishes.
    proxy.mode = "corrupt-any-get"
    try:
        report = a.invoke("corrupt read blocks the consumer", "run", simple, code=1)
    finally:
        proxy.mode = "pass"
    consumer = report["tasks"]["consume"]
    require(report["state"] == "blocked" and consumer["state"] == "ready"
            and consumer.get("failure_class") == "input_unavailable"
            and [entry["fault"] for entry in consumer["input_unavailable"]] == ["corrupt"],
            f"corrupt read did not block the consumer: {report}")
    require(simple.accepted() == ["make_json"], "corrupt read accepted the consumer")
    check_s3_object(report["tasks"]["make_json"], minio)
    results["corrupt-read"] = consumer
    report = a.invoke("resume after the bytes verify", "resume", simple)
    require(report["tasks"]["consume"]["state"] == "succeeded"
            and report["tasks"]["consume"]["value"] == 42, f"resume did not finish: {report}")
    require(simple.accepted() == ["consume", "make_json"], "resumed consumer was not accepted")
    simple.recreate()

    # A content-addressed store needs no bucket versioning.
    a.configure(minio.endpoint, PLAIN, minio.user, minio.password)
    report = a.invoke("unversioned bucket", "run", simple)
    check_s3_object(report["tasks"]["make_json"], minio, PLAIN)
    require(report["tasks"]["consume"]["value"] == 42, f"unversioned bucket: {report}")
    results["unversioned"] = report["tasks"]["make_json"]
    simple.recreate()

    # Credentials the store refuses: the upload is denied, so the producer
    # fails at its output stage and nothing is accepted.
    a.configure(minio.endpoint, BUCKET, minio.user, "wrong-" + minio.password)
    report = a.invoke("denied store", "run", simple, code=1)
    row = report["tasks"]["make_json"]
    require(row["state"] == "failed" and row.get("failure_class") == "artifact_store"
            and report["tasks"]["consume"]["state"] == "upstream_failed",
            f"denied store: {report}")
    require(simple.accepted() == [], "denied store accepted a result")
    results["denied"] = row
    a.configure(proxy.endpoint, BUCKET, minio.user, minio.password)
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


# Each accepted value is above the inline limit: one bucket object.
PAD = "p" * 20000


@task(output_codec="pickle", deadline_at_ms=FUTURE)
def produce():
    record("produce")
    return ({"rows": [1, 2, 3], "pad": PAD}, b"\\x00\\xff")


@task(output_codec="json", retry={"delay_ms": 1, "max_retries": 2})
def flaky():
    if record("flaky") < 3:
        raise RetryTask()
    return {"attempts": 3, "pad": PAD}


@task(output_codec="json")
def doomed():
    record("doomed")
    return {"marker": "RF_DOOMED_UPLOAD", "pad": PAD}


@task(output_codec="json", deadline_at_ms=PAST)
def late():
    record("late")
    return {"late": True}


@task(inputs={"rows": "produce", "flaky": "flaky"}, output_codec="json")
def total(rows, flaky):
    record("total")
    assert rows[1] == b"\\x00\\xff"
    return {"sum": sum(rows[0]["rows"]) + flaky["attempts"], "pad": PAD}


@task(after=["doomed", "flaky", "total"], trigger_rule="all_done", output_codec="json",
      deadline_at_ms=FUTURE)
def summarize():
    record("summarize")
    return {"joined": True, "pad": PAD}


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
    """Joins, cutoffs and a classified retry with values in the bucket."""
    effects = journey.root / "schedule-effects"
    effects.mkdir()
    start = time_ns() // 1_000_000
    future, past = start + 600_000, start - 1_000
    case = Case(journey, "s3_schedule", SCHEDULE.replace("EFFECTS_DIR", repr(str(effects)))
                .replace("FUTURE", str(future)).replace("PAST", str(past)), trust=True)
    for host in (a, b):
        host.configure(proxy.endpoint, BUCKET, minio.user, minio.password)

    def seen():
        return {path.stem: path.read_text(encoding="utf-8").count("\n")
                for path in sorted(effects.glob("*.effect"))}

    before_versions = set(minio.versions(BUCKET, "sha256/"))
    # Only the doomed producer's upload is refused.
    proxy.mode = "fail-marked-put"
    try:
        # Runner A runs one bounded attempt per command; separately
        # provisioned runner B finishes the graph.
        a.invoke("bounded scheduled run", "run", case, code=1, extra=["--max-attempts", "1"])
        require(sum(seen().values()) == 1, f"bounded run ran {seen()}")
        a.invoke("bounded scheduled resume", "resume", case, code=1, extra=["--max-attempts", "1"])
        require(sum(seen().values()) == 2, f"bounded resume ran {seen()}")
        report = b.invoke("runner B finishes the schedule", "resume", case, code=1)
    finally:
        proxy.mode = "pass"
    states = {name: task["state"] for name, task in report["tasks"].items()}
    # A past cutoff fails its task before any attempt (`deadline`); that is
    # a definitive outcome, so the all_done join after it runs.
    require(states == {
        "after_join": "succeeded", "blocked": "succeeded", "doomed": "failed",
        "flaky": "succeeded", "late": "failed", "produce": "succeeded",
        "summarize": "succeeded", "total": "succeeded",
    }, f"unexpected schedule states: {states}")
    tasks = report["tasks"]
    require(tasks["late"].get("failure") == "deadline" and tasks["late"]["attempts"] == 0,
            f"a past cutoff was admitted: {tasks['late']}")
    require(tasks["after_join"]["value"] is True, f"join consumer value: {tasks['after_join']}")
    require(tasks["doomed"].get("failure_class") == "artifact_store" and "outputs" not in tasks["doomed"],
            f"a refused upload was accepted: {tasks['doomed']}")
    require(tasks["flaky"]["attempts"] == 3 and tasks["flaky"]["retries_used"] == 2,
            f"the classified retry did not take three attempts: {tasks['flaky']}")
    require(seen() == {"after_join": 1, "blocked": 1, "doomed": 1, "flaky": 3, "produce": 1,
                       "summarize": 1, "total": 1}, f"unexpected body runs: {seen()}")
    accepted = {name: check_s3_object(tasks[name], minio)
                for name in ("produce", "flaky", "total", "summarize")}
    # Exactly one new object per accepted value; the refused upload left none.
    new = {key for key, _, _ in set(minio.versions(BUCKET, "sha256/")) - before_versions}
    require(new == set(accepted.values()),
            f"bucket objects do not match the accepted values: {new} {accepted}")
    pins = {(task, epoch, deadline) for task, epoch, deadline in case.store.rows(
        "task, epoch, deadline_at_ms", "invocation")}
    require({("flaky", 3, None), ("late", 0, past), ("produce", 1, future),
             ("summarize", 1, future)} <= pins, f"unexpected epochs or cutoffs: {pins}")
    rules = sorted(task for (task,) in case.store.rows(
        "task", "invocation", "trigger_rule = ?", "all_done"))
    require(rules == ["blocked", "summarize"], f"unexpected join pins: {rules}")
    require(case.accepted() == ["after_join", "blocked", "flaky", "produce", "summarize", "total"],
            f"unexpected accepted successes: {case.accepted()}")

    # Exact resume on runner A repeats no body and reads or writes no object.
    state, runs, counts = case.state(), seen(), dict(proxy.counts)
    again = a.invoke("exact schedule resume", "resume", case, code=1)
    require(again == report and case.state() == state and seen() == runs,
            "exact resume changed the report, engine state or ran a body")
    require(proxy.counts == counts, "exact resume touched the object store")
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
    return states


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
    print("PASS installed PostgreSQL engine values through an S3 bucket "
          f"(server_version_num={version}, {args.minio_image}): {wheel}")


if __name__ == "__main__":
    main()
