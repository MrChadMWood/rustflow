"""Restore an object or scalar cut inactive, verify it, activate a fresh incarnation and run new work.

Each lane leaves a never-dispatched consumer queued behind an accepted
producer on the execution engine, fences the source (`flow restore
deactivate`), restores an inactive copy without authoring files (`flow
restore copy`, or an offline dump and load on PostgreSQL), and verifies
retained receipts, history and exact object bytes by digest (`flow restore
validate`). Missing or corrupt bytes, or no store, are validation problems
and refuse activation. A deliberate activation installs a fresh incarnation;
new attempts belong to fresh workers under it. Resume then runs only the
queued consumer, which reads the retained producer object under the new
authority. The activated copy is then fenced and restored again: the
second copy validates its multi-incarnation history, activates under another
fresh incarnation and runs nothing. Lanes cover managed JSON, trusted pickle
and packaged custom codecs and a stock named pair, on SQLite or
(with --postgres) a private
PostgreSQL 16 server over a Unix socket using an offline dump and load.
"""

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import sys
import tempfile
from contextlib import ExitStack, closing, contextmanager
from pathlib import Path

from local_preview import ROOT, command, require
from minio_fixture import MINIO_IMAGE, Minio, store_config
from ordinary_objects import CUSTOM, PIP, PROJECT, fixture_wheel
from ordinary_recovery import copy_postgres
from ordinary_rerun import EngineStore, check_effects, install
from postgres_preview import Journey
from preview_matrix import POSTGRES_IMAGE

HEADER = """\
from pathlib import Path
from flow_sdk.local import task

def record(name):
    with Path(name + ".effect").open("a", encoding="utf-8") as log:
        log.write(name + "\\n")
"""
OBJECT_DAG = HEADER + """
@task(output_codec="json")
def produce():
    record("produce")
    # Padded above the engine's inline limit: a stored object.
    return {"rows": ["ready", 1.25, False, None], "seed": Path("seed").read_text(encoding="utf-8"),
            "pad": "p" * 20000}

@task(inputs={"batch": "produce"})
def count(batch):
    record("count")
    # The retained object, not a recomputation from today's seed.
    assert batch == {"rows": ["ready", 1.25, False, None], "seed": "original", "pad": "p" * 20000}
    return len(batch["rows"])
"""
PICKLE_DAG = HEADER + """
@task(output_codec="pickle")
def produce():
    record("produce")
    seed = Path("seed").read_text(encoding="utf-8")
    return (frozenset({seed}), b"\\x00\\xff" * 10000, {4: [None, False]})

@task(inputs={"batch": "produce"})
def count(batch):
    record("count")
    assert batch == (frozenset({"original"}), b"\\x00\\xff" * 10000, {4: [None, False]})
    return 4
"""
CUSTOM_DAG = HEADER + f"""
@task(output_codec={dict(CUSTOM, max_bytes=65536)!r})
def produce():
    from {PROJECT}.model import Point
    record("produce")
    return Point(4, Path("seed").read_text(encoding="utf-8") + "p" * 20000)

@task(inputs={{"batch": "produce"}})
def count(batch):
    from {PROJECT}.model import Point
    record("count")
    assert type(batch) is Point and batch.x == 4 and batch.y == "original" + "p" * 20000
    return batch.x
"""
NAMED_DAG = HEADER + """
@task(outputs={"left": {"id": "json", "max_bytes": 65536},
               "right": {"id": "json", "max_bytes": 65536}})
def produce():
    record("produce")
    seed = Path("seed").read_text(encoding="utf-8")
    pad = "p" * 20000
    return {"left": {"seed": seed, "n": 19, "pad": pad}, "right": {"seed": seed, "n": 23, "pad": pad}}

@task(inputs={"value": {"task": produce, "output": "left"}})
def left_sum(value):
    record("left_sum")
    assert value == {"seed": "original", "n": 19, "pad": "p" * 20000}
    return value["n"]

@task(inputs={"value": {"task": produce, "output": "right"}})
def right_sum(value):
    record("right_sum")
    assert value == {"seed": "original", "n": 23, "pad": "p" * 20000}
    return value["n"] * 2
"""


RUN = "work"
BOUNDED = ["--workers", "1", "--max-attempts", "1"]
# Pickle and custom codecs run code when a value is read: an explicit trust.
TRUSTED = [*BOUNDED, "--trust-codecs"]
# name: (source, run options, queued consumers, accepted before restore, final values)
LANES = {
    "managed_json": (OBJECT_DAG, BOUNDED,
                     ["count"], [], {"count": 4}),
    "managed_pickle": (PICKLE_DAG, TRUSTED, ["count"], [], {"count": 4}),
    "managed_custom": (CUSTOM_DAG, TRUSTED, ["count"], [], {"count": 4}),
    # PostgreSQL with --s3: accepted objects live in a versioned bucket.
    "s3_json": (OBJECT_DAG, BOUNDED, ["count"], [], {"count": 4}),
    "s3_pickle": (PICKLE_DAG, TRUSTED, ["count"], [], {"count": 4}),
    "named_pair": (NAMED_DAG, BOUNDED,
                   ["left_sum", "right_sum"], [], {"left_sum": 19, "right_sum": 46}),
}


class Backend:
    """SQLite files or databases on one private PostgreSQL server."""

    def __init__(self, root, flow, env, pg, minio=None):
        self.root, self.flow, self.env, self.pg, self.minio = root, flow, env, pg, minio

    def store(self, lane, role, *, create=True):
        cwd = self.root / lane
        return EngineStore(cwd, self.env, postgres=self.pg, name=f"{lane}_{role}",
                           path=cwd / f"{role}.sqlite", create=create)

    @contextmanager
    def isolate(self, store):
        # The activated copy must not depend on a reachable original database.
        if not self.pg:
            yield
            return
        self.pg.sql("postgres", f"ALTER DATABASE {store.db} WITH ALLOW_CONNECTIONS false")
        try:
            yield
        finally:
            self.pg.sql("postgres", f"ALTER DATABASE {store.db} WITH ALLOW_CONNECTIONS true")


def facts(store):
    """Workers, attempts and receipts with their incarnations, from the engine's rows."""
    return {
        "workers": sorted(store.rows("incarnation, deployment_incarnation, logical_id", "worker")),
        "attempts": sorted(store.rows(
            "task, epoch, state, id, worker_incarnation, deployment_incarnation", "attempt")),
        "receipts": sorted(store.rows("task, commit_id, outcome", "acceptance")),
    }


def objects(report):
    """The producer's accepted stored values from the run report, by slot."""
    produce = report["tasks"]["produce"]
    require(produce["state"] == "succeeded", "producer was not accepted")
    outputs = produce["outputs"]
    require(all(ref["representation"] == "external" for ref in outputs.values()),
            "producer value is not a stored object")
    return outputs


BUCKET, EMPTY_BUCKET = "rf-restore", "rf-restore-empty"


def key(ref):
    digest = ref["digest"].removeprefix("sha256:")
    return f"sha256/{digest[:2]}/{digest[2:]}"


def s3_object(minio, ref):
    """The exact bytes a retained reference names, read from the bucket by digest."""
    require(ref["store"].startswith("s3-"), "reference does not name the bucket store")
    _, _, body = minio.request("GET", f"/{BUCKET}/{key(ref)}")
    require(hashlib.sha256(body).hexdigest() == ref["digest"].removeprefix("sha256:"),
            "bucket does not hold the exact referenced bytes")
    return body


def blob(cas, ref):
    require(ref["store"].startswith("local-"), "reference does not name the local store")
    path = cas / key(ref)
    require(hashlib.sha256(path.read_bytes()).hexdigest() == ref["digest"].removeprefix("sha256:"),
            "retained reference does not pin the exact stored bytes")
    return path


def check_lane(backend, lane):
    source_text, options, queued, accepted, values = LANES[lane]
    cwd = backend.root / lane
    cwd.mkdir()
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    dag, seed = cwd / "dag.py", cwd / "seed"
    dag.write_text(source_text, encoding="utf-8")
    seed.write_text("original", encoding="utf-8")
    source = backend.store(lane, "source")
    target = backend.store(lane, "target", create=bool(backend.pg))
    flow = backend.flow
    artifact = ["--artifact-root", cas]
    trust = [option for option in options if option == "--trust-codecs"]
    s3 = lane.startswith("s3_")
    if s3:
        config = store_config(cwd / "object-store.json", backend.minio.endpoint, BUCKET,
                              backend.minio.user, backend.minio.password)
        empty = store_config(cwd / "empty-store.json", backend.minio.endpoint, EMPTY_BUCKET,
                             backend.minio.user, backend.minio.password)
        artifact = ["--object-store", config]

    def restore(verb, store, expected=None, *extra, code=0, error=None):
        args = [flow, "restore", verb, *store.storage]
        if expected is not None:
            args += ["--expect-incarnation", expected]
        out = store.invoke(f"{lane}: restore {verb}", [*args, *extra], code=code, error=error)
        if code == 2:
            require(not out.strip(), f"{lane}: refused restore {verb} emitted a report")
            return None
        report = json.loads(out)
        require(report["route"] == "engine", f"{lane}: not an engine restore report")
        return report

    def validate(store, expected, *extra):
        report = restore("validate", store, expected, *extra)
        require(report["problems"] == [], f"{lane}: validation found problems: {report}")
        return {key: report[key] for key in ("active", "incarnation", "namespace", "route",
                                              "version")}

    def refused(store, expected, *extra):
        """Damaged or unreachable bytes: validation names the producer and
        activation is refused; neither writes."""
        report = restore("validate", store, expected, *extra, code=1)
        require(report["problems"] and all("produce" in problem for problem in report["problems"]),
                f"{lane}: validation did not name the producer: {report}")
        restore("activate", store, expected, *extra, code=2, error="RESTORE_REFERENCE")

    def inspect(store):
        return json.loads(store.invoke(f"{lane}: inspect",
                                       [flow, "inspect", *store.storage, "--run-id", RUN]))

    def resume(store, *, code):
        out = store.invoke(f"{lane}: resume",
                           [flow, "resume", dag, *store.storage, *artifact, *trust,
                            "--run-id", RUN],
                           code=code)
        if code == 2:
            return require(not out.strip(), "refused resume emitted a report")
        return json.loads(out)

    # Seed: the producer (and any online sibling) accepts; consumers stay ready.
    run = [flow, "run", dag, *source.storage, *artifact, *options, "--run-id", RUN]
    report = json.loads(source.invoke(f"{lane}: run until consumers queue", run, code=1))
    require(report["state"] == "active", f"{lane}: the bounded run settled: {report}")
    for task in queued:
        require(report["tasks"][task]["state"] == "ready" and report["tasks"][task]["attempts"] == 0,
                f"{lane}: {task} was not queued")
    for task in accepted:
        require(report["tasks"][task]["value"] == values[task], f"{lane}: {task} not accepted")
    refs = objects(report)
    blobs = {} if s3 else {slot: blob(cas, ref) for slot, ref in refs.items()}
    payload = {slot: path.read_bytes() for slot, path in blobs.items()}
    versions = {slot: s3_object(backend.minio, ref) for slot, ref in refs.items()} if s3 else {}
    effects = {"produce": 1, **{task: 1 for task in accepted}}
    check_effects(cwd, effects)

    active = restore("status", source)
    old = active["incarnation"]
    inactive = {**active, "active": False}
    original_facts = facts(source)
    original_workers = {row[0] for row in original_facts["workers"]}
    require(original_workers and all(row[1] == old for row in original_facts["workers"]),
            f"{lane}: original workers are not attributed to the original incarnation")
    if not backend.pg:
        restore("copy", source, old, "--target-db", target.db, code=2,
                error="ENGINE_RESTORE_COPY")
        require(not target.db.exists(), f"{lane}: copied an active source")
    different = old[:-1] + ("0" if old[-1] != "0" else "1")
    restore("deactivate", source, different, code=2)
    require(restore("deactivate", source, old) == inactive, f"{lane}: deactivation failed")
    source_before = source.snapshot()
    resume(source, code=2)
    require(source.snapshot() == source_before, f"{lane}: inactive resume mutated the source")
    original_view = inspect(source)

    # Restore without the authoring files: restore imports nothing. The copy
    # itself carries no bytes; validation proves them in the store.
    offline = cwd / "offline-authoring"
    offline.mkdir()
    dag.rename(offline / dag.name)
    if backend.pg:
        copy_postgres(backend.pg, source.db, target.db)
    else:
        require(restore("copy", source, old, "--target-db", target.db) == inactive,
                f"{lane}: copy did not keep the original inactive authority")
    require(restore("status", target) == inactive, f"{lane}: restored copy is not inactive")
    refused(target, old)  # Without its store no stored value is proven.
    require(validate(target, old, *artifact) == inactive, f"{lane}: validation failed")
    require(inspect(target) == original_view, f"{lane}: restore changed retained history")
    require(facts(target) == original_facts,
            f"{lane}: restore changed receipts, attempts or worker attribution")
    target_before = target.snapshot()

    def unchanged(message):
        require(target.snapshot() == target_before and restore("status", target) == inactive,
                f"{lane}: {message}")

    # Every retained reference is proven by digest before any authority moves.
    for slot, path in blobs.items():
        aside = cwd / f"aside-{slot}"
        path.rename(aside)
        try:
            for data in (None, bytes([payload[slot][0] ^ 1]) + payload[slot][1:]):
                if data is not None:
                    path.write_bytes(data)
                    path.chmod(0o400)
                refused(target, old, *artifact)
                unchanged(f"missing or corrupt {slot} object changed the copy")
                if data is not None:
                    path.unlink()
        finally:
            aside.rename(path)
    if s3:
        # Each object is read from the configured bucket: a store without
        # it or a local artifact root does not prove it.
        for wrong in (["--object-store", empty], ["--artifact-root", cas]):
            refused(target, old, *wrong)
            unchanged("a store without the retained objects changed the copy")
        require(not any(path.is_file() for path in (cas / "sha256").rglob("*")),
                f"{lane}: S3 objects were written locally")
    elif backend.pg and blobs:
        # A local-store cut never reads a bucket, even one that is configured.
        bucket = store_config(cwd / "unrelated-store.json", "http://127.0.0.1:9", BUCKET,
                              "rf-unused", "RF_UNUSED_" + "0" * 24)
        refused(target, old, "--object-store", bucket)
        unchanged("an object store for a local cut changed the copy")
    restore("activate", target, different, *artifact, code=2, error="ENGINE_RESTORE_INCARNATION")
    unchanged("a wrong expected incarnation changed the copy")
    for path in offline.iterdir():
        path.rename(cwd / path.name)
    resume(target, code=2)
    unchanged("resume on the inactive copy changed it")
    check_effects(cwd, effects)

    with backend.isolate(source):
        fresh = restore("activate", target, old, *artifact)
        require(fresh["active"] and fresh["namespace"] == active["namespace"]
                and fresh["incarnation"] != old and fresh["problems"] == []
                and fresh["recovered"] == [],
                f"{lane}: activation did not install a fresh incarnation")
        current = {**active, "incarnation": fresh["incarnation"]}
        require(restore("status", target) == current, f"{lane}: activation was not durable")
        restore("activate", target, old, *artifact, code=2)
        require(inspect(target) == original_view, f"{lane}: activation changed retained history")
        require(facts(target) == original_facts,
                f"{lane}: activation rewrote receipts, attempts or original workers")

        # New work: the producer must not run again (today's seed differs).
        seed.write_text("changed", encoding="utf-8")
        finished = resume(target, code=0)
    for task, value in values.items():
        require(finished["tasks"][task]["state"] == "succeeded"
                and finished["tasks"][task]["value"] == value, f"{lane}: {task} did not finish")
    require(finished["tasks"]["produce"] == original_view["tasks"]["produce"]
            and objects(finished) == refs, f"{lane}: producer receipt or object reference changed")
    for task in accepted:
        require(finished["tasks"][task] == original_view["tasks"][task],
                f"{lane}: a pre-restore receipt changed")
    effects.update({task: 1 for task in queued})
    check_effects(cwd, effects)
    after = facts(target)
    require(all(row in after["receipts"] for row in original_facts["receipts"])
            and all(row in after["attempts"] for row in original_facts["attempts"])
            and all(row in after["workers"] for row in original_facts["workers"]),
            f"{lane}: new work changed original evidence")
    new_attempts = [row for row in after["attempts"] if row not in original_facts["attempts"]]
    require(sorted(row[0] for row in new_attempts) == sorted(queued)
            and all(row[2] == "succeeded" and row[5] == fresh["incarnation"]
                    and row[4] not in original_workers for row in new_attempts),
            f"{lane}: new work was not admitted to fresh workers under the fresh incarnation")
    require(restore("status", target) == current, f"{lane}: status changed after new work")
    require(all(path.read_bytes() == payload[slot] for slot, path in blobs.items())
            and all(s3_object(backend.minio, refs[slot]) == data for slot, data in versions.items()),
            f"{lane}: restore or new work changed retained bytes")
    require(restore("status", source) == inactive and source.snapshot() == source_before,
            f"{lane}: the original source changed after cutover")
    resume(source, code=2)
    second = restore_activated(backend, lane, restore, validate, inspect, resume, target,
                               current, old, artifact, values, refs, effects, blobs, payload)
    print(f"{lane}: restored inactive copy activated {old[:8]}.. -> {current['incarnation'][:8]}.. "
          f"and ran {', '.join(queued)} on retained objects; its own restore activated "
          f"{second[:8]}..", flush=True)


def restore_activated(backend, lane, restore, validate, inspect, resume, target, current, old,
                      artifact, values, refs, effects, blobs, payload):
    """Restore the activated copy again: another inactive copy, then a further fresh incarnation."""
    cwd = backend.root / lane
    incarnation = current["incarnation"]
    inactive = {**current, "active": False}
    second = backend.store(lane, "second", create=bool(backend.pg))
    require(restore("deactivate", target, incarnation) == inactive,
            f"{lane}: the activated copy was not fenced")
    fenced = target.snapshot()
    view, retained = inspect(target), facts(target)
    if backend.pg:
        copy_postgres(backend.pg, target.db, second.db)
    else:
        require(restore("copy", target, incarnation, "--target-db", second.db) == inactive,
                f"{lane}: the activated copy did not restore under its fenced incarnation")
    require(restore("status", second) == inactive, f"{lane}: the second restore is not inactive")
    require(validate(second, incarnation, *artifact) == inactive,
            f"{lane}: the second restore did not validate")
    require(inspect(second) == view and facts(second) == retained,
            f"{lane}: the second restore changed retained history")
    # The run is settled: an inactive resume dispatches and writes nothing and
    # reports the retained outcome.
    before = second.snapshot()
    require(resume(second, code=0)["tasks"] == view["tasks"] and second.snapshot() == before,
            f"{lane}: a settled inactive resume changed the second copy")
    with backend.isolate(target):
        again = restore("activate", second, incarnation, *artifact)
        require(again["active"] and again["incarnation"] not in {old, incarnation},
                f"{lane}: the second activation reused an incarnation")
        finished = resume(second, code=0)
    for task, value in values.items():
        require(finished["tasks"][task]["value"] == value, f"{lane}: {task} changed")
    require(finished["tasks"] == view["tasks"] and objects(finished) == refs,
            f"{lane}: the second activation ran or changed accepted work")
    check_effects(cwd, effects)
    after = facts(second)
    require(after["attempts"] == retained["attempts"] and after["receipts"] == retained["receipts"],
            f"{lane}: the second activation dispatched work")
    require(all(path.read_bytes() == payload[slot] for slot, path in blobs.items()),
            f"{lane}: the second restore changed retained bytes")
    require(restore("status", target) == inactive and target.snapshot() == fenced,
            f"{lane}: the fenced activated copy changed")
    require(resume(target, code=0)["tasks"] == view["tasks"] and target.snapshot() == fenced,
            f"{lane}: a settled inactive resume changed the fenced copy")
    return again["incarnation"]


def install_codec(root, flow, env):
    """Install the packaged custom codec fixture beside the preview wheel."""
    fixture = fixture_wheel(root)
    command("offline codec fixture install",
            [flow.with_name("python"), *PIP, "install", "--no-index", fixture], root, env)
    fixture.unlink()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--postgres", action="store_true")
    parser.add_argument("--image", default=POSTGRES_IMAGE)
    parser.add_argument("--lane", action="append", choices=sorted(LANES))
    parser.add_argument("--s3", action="store_true",
                        help="with --postgres, run the versioned S3 object-store lanes")
    parser.add_argument("--minio-image", default=MINIO_IMAGE)
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use Linux CPython compatible with the stock wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside the checkout")
    if args.s3 and not args.postgres:
        parser.error("--s3 requires --postgres")
    s3_lanes = [lane for lane in LANES if lane.startswith("s3_")]
    lanes = args.lane or (s3_lanes if args.s3 else [l for l in LANES if l not in s3_lanes])
    if any(lane in s3_lanes for lane in lanes) != args.s3 or (
            args.s3 and not all(lane in s3_lanes for lane in lanes)):
        parser.error("S3 lanes run only, and only, with --postgres --s3")
    with tempfile.TemporaryDirectory(prefix="rf-restore-activation-") as scratch:
        root = Path(scratch).resolve()
        require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
        if args.postgres:
            docker = shutil.which("docker")
            require(docker, "PostgreSQL lanes need Docker with a cached image")
            journey = Journey(root, Path(docker).resolve())
            journey.install(wheel)
            install_codec(root, journey.flow, journey.env)
            with journey.server(args.image) as version, ExitStack() as stack:
                minio = None
                if args.s3:
                    minio = stack.enter_context(Minio(root, docker, image=args.minio_image))
                    journey.sentinels = (*journey.sentinels, minio.password)
                    minio.make_bucket(BUCKET)
                    minio.make_bucket(EMPTY_BUCKET)
                backend = Backend(root, journey.flow, journey.env, journey, minio)
                for lane in lanes:
                    check_lane(backend, lane)
            label = f"PostgreSQL (server_version_num={version})"
        else:
            env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
            flow, _ = install(root, wheel, env)
            install_codec(root, flow, env)
            backend = Backend(root, flow, env, None)
            for lane in lanes:
                check_lane(backend, lane)
            label = "SQLite"
    print(f"PASS installed {label} inactive restore, verification, fresh activation and new work "
          f"({', '.join(lanes)}): {wheel}")


if __name__ == "__main__":
    main()
