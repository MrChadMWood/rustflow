"""Restore an object or scalar cut inactive, verify it, activate a fresh incarnation and run new work.

Each lane leaves a never-dispatched consumer queued behind an accepted
producer, fences the source, restores an inactive copy without authoring
files, and verifies retained receipts, history and exact object bytes by
digest. Missing or corrupt bytes refuse validation and activation. A
deliberate activation installs a fresh incarnation; original workers stay
fenced (checked by an optional native stale-fence probe). Resume then runs
only the queued consumer, which reads the retained producer object under the
new authority. The activated copy is then fenced and restored again: the
second copy validates its multi-incarnation history, activates under another
fresh incarnation and runs nothing. Lanes cover unconfigured managed JSON,
configured JSON, configured trusted pickle and packaged custom codecs, a
configured scalar graph, configured stock named fanout and an unconfigured stock named pair, on SQLite or (with --postgres) a private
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
from ordinary_rerun import check_effects, install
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
    return {"rows": ["ready", 1.25, False, None], "seed": Path("seed").read_text(encoding="utf-8")}

@task(inputs={"batch": "produce"})
def count(batch):
    record("count")
    # The retained object, not a recomputation from today's seed.
    assert batch == {"rows": ["ready", 1.25, False, None], "seed": "original"}
    return len(batch["rows"])
"""
PICKLE_DAG = HEADER + """
@task(output_codec="pickle")
def produce():
    record("produce")
    seed = Path("seed").read_text(encoding="utf-8")
    return (frozenset({seed}), b"\\x00\\xff", {4: [None, False]})

@task(inputs={"batch": "produce"})
def count(batch):
    record("count")
    assert batch == (frozenset({"original"}), b"\\x00\\xff", {4: [None, False]})
    return 4
"""
CUSTOM_DAG = HEADER + f"""
@task(output_codec={CUSTOM!r})
def produce():
    from {PROJECT}.model import Point
    record("produce")
    return Point(4, Path("seed").read_text(encoding="utf-8"))

@task(inputs={{"batch": "produce"}})
def count(batch):
    from {PROJECT}.model import Point
    record("count")
    assert type(batch) is Point and batch.x == 4 and batch.y == "original"
    return batch.x
"""
SCALAR_DAG = HEADER + """
@task()
def produce():
    record("produce")
    return len(Path("seed").read_text(encoding="utf-8"))

@task(after=["produce"])
def count():
    record("count")
    return 4
"""
NAMED_DAG = HEADER + """
@task(outputs={"left": {"id": "json", "max_bytes": 64}, "right": {"id": "json", "max_bytes": 64}})
def produce():
    record("produce")
    seed = Path("seed").read_text(encoding="utf-8")
    return {"left": {"seed": seed, "n": 19}, "right": {"seed": seed, "n": 23}}

@task(inputs={"value": {"task": produce, "output": "left"}})
def left_sum(value):
    record("left_sum")
    assert value == {"seed": "original", "n": 19}
    return value["n"]

@task(inputs={"value": {"task": produce, "output": "right"}})
def right_sum(value):
    record("right_sum")
    assert value == {"seed": "original", "n": 23}
    return value["n"] * 2
"""


def placement(routes, offline, revision=None):
    value = {
        "task_routes": routes,
        "profiles": {"reader": {}, "loader": {"online": False} if offline else {}},
    }
    if offline:
        value["retain_offline"] = True
    if revision is not None:
        value["expected_revision"] = revision
    return value


OBJECT_ROUTES = {"produce": ["reader"], "count": ["loader"]}
NAMED_ROUTES = {"produce": ["reader"], "left_sum": ["reader"], "right_sum": ["loader"]}
# name: (source, run options, routes, queued consumers, accepted before restore, final values)
LANES = {
    "managed_json": (OBJECT_DAG, ["--workers", "1", "--max-attempts", "1"], None,
                     ["count"], [], {"count": 4}),
    "placed_json": (OBJECT_DAG, [], OBJECT_ROUTES, ["count"], [], {"count": 4}),
    "placed_scalar": (SCALAR_DAG, [], OBJECT_ROUTES, ["count"], [], {"count": 4}),
    "placed_pickle": (PICKLE_DAG, [], OBJECT_ROUTES, ["count"], [], {"count": 4}),
    "placed_custom": (CUSTOM_DAG, [], OBJECT_ROUTES, ["count"], [], {"count": 4}),
    # PostgreSQL with --s3: accepted objects live in a versioned bucket.
    "s3_placed_json": (OBJECT_DAG, [], OBJECT_ROUTES, ["count"], [], {"count": 4}),
    "s3_placed_pickle": (PICKLE_DAG, [], OBJECT_ROUTES, ["count"], [], {"count": 4}),
    "placed_named": (NAMED_DAG, [], NAMED_ROUTES, ["right_sum"], ["left_sum"],
                     {"left_sum": 19, "right_sum": 46}),
    "named_pair": (NAMED_DAG, ["--workers", "1", "--max-attempts", "1"], None,
                   ["left_sum", "right_sum"], [], {"left_sum": 19, "right_sum": 46}),
}


class Backend:
    """SQLite files or databases on one private PostgreSQL server."""

    def __init__(self, root, flow, env, pg, minio=None):
        self.root, self.flow, self.env, self.pg, self.minio = root, flow, env, pg, minio

    def name(self, lane, role):
        return f"{lane}_{role}" if self.pg else self.root / lane / f"{role}.sqlite"

    def create(self, db):
        if self.pg:
            self.pg.sql("postgres", f"CREATE DATABASE {db}")

    def storage(self, db):
        return ["--postgres"] if self.pg else ["--db", db]

    def run(self, label, args, cwd, db, *, code=0):
        if self.pg:
            return self.pg.command(label, args, cwd=cwd, env=self.pg.flow_env(db), code=code)
        return command(label, args, cwd, self.env, code=code)

    def rows(self, db, sql):
        if self.pg:
            out = self.pg.sql(db, sql)
            return [tuple(line.split("|")) for line in out.splitlines() if line]
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
            return [tuple("" if v is None else str(v) for v in row) for row in conn.execute(sql)]

    def snapshot(self, db):
        if self.pg:
            return self.pg.snapshot(db)
        with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
            with conn:
                conn.execute("BEGIN")
                return tuple(conn.iterdump())

    def facts(self, db):
        schema = "flow_native_v1." if self.pg else ""
        worker_deployment = "w.deployment" if self.pg else "a.deployment"
        return {
            "workers": self.rows(db, f"SELECT incarnation, deployment, logical_id FROM {schema}worker ORDER BY 1"),
            "attempts": self.rows(
                db,
                f"SELECT a.task, a.epoch, a.state, a.id, a.worker, {worker_deployment} "
                f"FROM {schema}attempt a JOIN {schema}worker w ON w.incarnation = a.worker ORDER BY 1, 2",
            ),
            "receipts": self.rows(
                db,
                f"SELECT task, commit_id, {'outcome' if self.pg else 'digest'} "
                f"FROM {schema}{'acceptance' if self.pg else 'accepted'} ORDER BY 1",
            ),
        }

    def invocation(self, db, task):
        schema = "flow_native_v1." if self.pg else ""
        [(run, revision, name)] = self.rows(
            db, f"SELECT run, revision, task FROM {schema}invocation WHERE task = '{task}'"
        )
        return {"run": run, "revision": revision, "task": name}

    @contextmanager
    def isolate(self, db):
        # The activated copy must not depend on a reachable original database.
        if not self.pg:
            yield
            return
        self.pg.sql("postgres", f"ALTER DATABASE {db} WITH ALLOW_CONNECTIONS false")
        try:
            yield
        finally:
            self.pg.sql("postgres", f"ALTER DATABASE {db} WITH ALLOW_CONNECTIONS true")


def objects(report):
    """Accepted producer object references from the run report, by slot."""
    produce = report["tasks"]["produce"]
    require(produce["status"] == "succeeded", "producer was not accepted")
    if "object" in produce:
        return {"result": produce["object"]["artifact"]}
    if "named_outputs" in produce:
        return {slot: ref["artifact"] for slot, ref in produce["named_outputs"].items()}
    return {}  # A scalar producer retains only its inline receipt.


BUCKET, EMPTY_BUCKET = "rf-restore", "rf-restore-empty"


def s3_version(minio, ref):
    """The exact bucket version a retained reference pins, checked by digest."""
    require(ref["backend"] == "s3" and ref["bucket"] == BUCKET and ref["version_id"],
            "reference does not pin an exact bucket version")
    workspace = ref["workspace_id"].rsplit(":", 1)[1]
    digest = ref["blob_digest"].removeprefix("sha256:")
    _, headers, body = minio.get(BUCKET, f"rustflow/artifacts/{workspace}/blob-{digest}",
                                 ref["version_id"])
    require(headers.get("x-amz-version-id") == ref["version_id"]
            and hashlib.sha256(body).hexdigest() == digest and str(len(body)) == ref["byte_count"],
            "bucket version does not hold the exact referenced bytes")
    return body


def blob(cas, ref):
    path = cas / ref["workspace_id"] / f"blob-{ref['blob_digest'].removeprefix('sha256:')}"
    data = path.read_bytes()
    require(
        ref["blob_digest"] == "sha256:" + hashlib.sha256(data).hexdigest()
        and ref["byte_count"] == str(len(data)),
        "retained reference does not pin the exact stored bytes",
    )
    return path


def check_lane(backend, lane, probe):
    source_text, options, routes, queued, accepted, values = LANES[lane]
    cwd = backend.root / lane
    cwd.mkdir()
    cas = cwd / "cas"
    cas.mkdir(mode=0o700)
    dag, seed = cwd / "dag.py", cwd / "seed"
    dag.write_text(source_text, encoding="utf-8")
    seed.write_text("original", encoding="utf-8")
    p1, p2 = cwd / "placement.json", cwd / "replacement.json"
    placed = []
    if routes:
        p1.write_text(json.dumps(placement(routes, True)), encoding="utf-8")
        p2.write_text(json.dumps(placement(routes, False, revision=1)), encoding="utf-8")
        placed = ["--placement", p2]
    source, target = backend.name(lane, "source"), backend.name(lane, "target")
    for db in (source, target):
        backend.create(db)
    flow, storage = backend.flow, backend.storage
    # A configured scalar graph keeps inline receipts and takes no artifact root.
    artifact = [] if lane == "placed_scalar" else ["--artifact-root", cas]
    s3 = lane.startswith("s3_")
    if s3:
        config = store_config(cwd / "object-store.json", backend.minio.endpoint, BUCKET,
                              backend.minio.user, backend.minio.password)
        empty = store_config(cwd / "empty-store.json", backend.minio.endpoint, EMPTY_BUCKET,
                             backend.minio.user, backend.minio.password)
        artifact = ["--object-store", config]

    def recovery(verb, db, expected=None, *extra, code=0):
        args = [flow, f"recovery-{verb}", *storage(db)]
        if expected is not None:
            args += ["--expect-incarnation", expected]
        out = backend.run(f"{lane}: recovery-{verb}", [*args, *extra], cwd, db, code=code)
        if code:
            require(not out.strip(), f"{lane}: refused recovery-{verb} emitted a report")
            return None
        return json.loads(out)

    def inspect(db):
        return json.loads(backend.run(f"{lane}: inspect", [flow, "inspect", *storage(db)], cwd, db))

    def resume(db, *, code, placement_args=None):
        options = placed if placement_args is None else placement_args
        out = backend.run(f"{lane}: resume", [flow, "resume", dag, *storage(db), *artifact, *options],
                          cwd, db, code=code)
        return json.loads(out) if code != 2 else require(not out.strip(), "refused resume emitted a report")

    # Seed: the producer (and any online sibling) accepts; consumers queue.
    run = [flow, "run", dag, *storage(source), *artifact, *options]
    if routes:
        run += ["--placement", p1]
    report = json.loads(backend.run(f"{lane}: run until consumers queue", run, cwd, source, code=1))
    for task in queued:
        require(report["tasks"][task] == {"status": "pending"}, f"{lane}: {task} was not queued")
    for task in accepted:
        require(report["tasks"][task]["value"] == values[task], f"{lane}: {task} not accepted")
    refs = objects(report)
    blobs = {} if s3 else {slot: blob(cas, ref) for slot, ref in refs.items()}
    payload = {slot: path.read_bytes() for slot, path in blobs.items()}
    versions = {slot: s3_version(backend.minio, ref) for slot, ref in refs.items()} if s3 else {}
    effects = {"produce": 1, **{task: 1 for task in accepted}}
    check_effects(cwd, effects)

    active = recovery("status", source)
    old = active["incarnation"]
    inactive = {**active, "active": False}
    original_facts = backend.facts(source)
    original_workers = {row[0] for row in original_facts["workers"]}
    require(original_workers and all(row[1] == old for row in original_facts["workers"]),
            f"{lane}: original workers are not attributed to the original incarnation")
    queued_ids = {task: backend.invocation(source, task) for task in queued}
    if not backend.pg:
        recovery("copy", source, old, "--target-db", target, *artifact, code=2)
        require(not target.exists(), f"{lane}: copied an active source")
    different = old[:-1] + ("0" if old[-1] != "0" else "1")
    recovery("deactivate", source, different, code=2)
    require(recovery("deactivate", source, old) == inactive, f"{lane}: deactivation failed")
    source_before = backend.snapshot(source)
    resume(source, code=2)
    require(backend.snapshot(source) == source_before, f"{lane}: inactive resume mutated the source")
    original_view = inspect(source)

    # Restore without the authoring files or placement: recovery imports nothing.
    offline = cwd / "offline-authoring"
    offline.mkdir()
    for path in (dag, p1, p2):
        if path.exists():
            path.rename(offline / path.name)
    expected = old
    if backend.pg:
        copy_postgres(backend.pg, source, target)
        if artifact:
            recovery("validate", target, old, code=2)  # Objects need the exact CAS bytes.
        if lane == "named_pair":
            # The rekeyed passive copy gets its own inactive identity first.
            staged = recovery("copy", target, old, *artifact)
            require(staged["incarnation"] != old and not staged["active"]
                    and staged["source_incarnation"] == old, f"{lane}: staging did not rekey")
            expected = staged["incarnation"]
    else:
        if artifact:
            recovery("copy", source, old, "--target-db", target, code=2)
            require(not target.exists(), f"{lane}: copy without the object bytes was published")
        require(recovery("copy", source, old, "--target-db", target, *artifact) == inactive,
                f"{lane}: copy did not keep the original inactive authority")
    copied = {**inactive, "incarnation": expected}
    require(recovery("status", target) == copied, f"{lane}: restored copy is not inactive")
    require(recovery("validate", target, expected, *artifact) == copied, f"{lane}: validation failed")
    require(inspect(target) == original_view, f"{lane}: restore changed retained history")
    require(backend.facts(target) == original_facts,
            f"{lane}: restore changed receipts, attempts or worker attribution")
    target_before = backend.snapshot(target)

    def unchanged(message):
        require(backend.snapshot(target) == target_before and recovery("status", target) == copied,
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
                for verb in ("validate", "activate"):
                    recovery(verb, target, expected, *artifact, code=2)
                    unchanged(f"missing or corrupt {slot} object changed the copy")
                if data is not None:
                    path.unlink()
        finally:
            aside.rename(path)
    if s3:
        # Each exact version is read from the configured bucket: a store
        # without it, a local artifact root or no store at all refuses.
        for wrong in (["--object-store", empty], ["--artifact-root", cas], []):
            for verb in ("validate", "activate"):
                recovery(verb, target, expected, *wrong, code=2)
                unchanged("a store without the retained versions changed the copy")
        require(not any(cas.rglob("blob-*")), f"{lane}: S3 objects were written locally")
    elif backend.pg and blobs:
        # A local-CAS cut never reads a bucket, even one that is configured.
        bucket = store_config(cwd / "unrelated-store.json", "http://127.0.0.1:9", BUCKET,
                              "rf-unused", "RF_UNUSED_" + "0" * 24)
        for verb in ("validate", "activate"):
            recovery(verb, target, expected, "--object-store", bucket, code=2)
            unchanged("an object store for a local cut changed the copy")
    recovery("activate", target, different, *artifact, code=2)
    unchanged("a wrong expected incarnation changed the copy")
    for path in offline.iterdir():
        path.rename(cwd / path.name)
    resume(target, code=2)
    unchanged("resume on the inactive copy changed it")
    check_effects(cwd, effects)

    with backend.isolate(source):
        fresh = recovery("activate", target, expected, *artifact)
        require(fresh["active"] and fresh["namespace"] == active["namespace"]
                and fresh["incarnation"] not in {old, expected},
                f"{lane}: activation did not install a fresh incarnation")
        require(recovery("status", target) == fresh, f"{lane}: activation was not durable")
        recovery("activate", target, expected, *artifact, code=2)
        require(inspect(target) == original_view, f"{lane}: activation changed retained history")
        require(backend.facts(target) == original_facts,
                f"{lane}: activation rewrote receipts, attempts or original workers")
        if probe:
            fence_probe(backend, probe, source, target, active, sorted(original_workers),
                        queued_ids[queued[0]])
            require(inspect(target) == original_view and backend.facts(target) == original_facts,
                    f"{lane}: the stale-fence probe changed the activated copy")

        # New work: the producer must not run again (today's seed differs).
        seed.write_text("changed", encoding="utf-8")
        finished = resume(target, code=0)
    for task, value in values.items():
        require(finished["tasks"][task]["status"] == "succeeded"
                and finished["tasks"][task]["value"] == value, f"{lane}: {task} did not finish")
    require(finished["tasks"]["produce"] == original_view["tasks"]["produce"]
            and objects(finished) == refs, f"{lane}: producer receipt or object reference changed")
    for task in accepted:
        require(finished["tasks"][task] == original_view["tasks"][task],
                f"{lane}: a pre-restore receipt changed")
    effects.update({task: 1 for task in queued})
    check_effects(cwd, effects)
    after = backend.facts(target)
    require(all(row in after["receipts"] for row in original_facts["receipts"])
            and all(row in after["attempts"] for row in original_facts["attempts"])
            and all(row in after["workers"] for row in original_facts["workers"]),
            f"{lane}: new work changed original evidence")
    new_attempts = [row for row in after["attempts"] if row not in original_facts["attempts"]]
    require(sorted(row[0] for row in new_attempts) == sorted(queued)
            and all(row[2] in {"accepted", "complete"} and row[5] == fresh["incarnation"]
                    and row[4] not in original_workers for row in new_attempts),
            f"{lane}: new work was not admitted to fresh workers under the fresh incarnation")
    require(recovery("status", target) == fresh, f"{lane}: status changed after new work")
    require(all(path.read_bytes() == payload[slot] for slot, path in blobs.items())
            and all(s3_version(backend.minio, refs[slot]) == data for slot, data in versions.items()),
            f"{lane}: recovery or new work changed retained bytes")
    require(recovery("status", source) == inactive and backend.snapshot(source) == source_before,
            f"{lane}: the original source changed after cutover")
    resume(source, code=2)
    if routes:
        # The first resume installed the replacement as the next policy revision.
        p3 = cwd / "second-replacement.json"
        p3.write_text(json.dumps(placement(routes, False, revision=2)), encoding="utf-8")
        placed[:] = ["--placement", p3]
    second = restore_activated(backend, lane, cwd, recovery, inspect, resume, target, fresh,
                               {old, expected}, artifact, values, refs, effects, blobs, payload)
    print(f"{lane}: restored inactive copy activated {old[:8]}.. -> {fresh['incarnation'][:8]}.. "
          f"and ran {', '.join(queued)} on retained objects; its own restore activated "
          f"{second[:8]}..", flush=True)


def restore_activated(backend, lane, cwd, recovery, inspect, resume, target, fresh, earlier,
                      artifact, values, refs, effects, blobs, payload):
    """Restore the activated copy again: another inactive copy, then a further fresh incarnation."""
    current = fresh["incarnation"]
    inactive = {**fresh, "active": False}
    second = backend.name(lane, "second")
    backend.create(second)
    require(recovery("deactivate", target, current) == inactive,
            f"{lane}: the activated copy was not fenced")
    fenced = backend.snapshot(target)
    view, facts = inspect(target), backend.facts(target)
    if backend.pg:
        copy_postgres(backend.pg, target, second)
    else:
        require(recovery("copy", target, current, "--target-db", second, *artifact) == inactive,
                f"{lane}: the activated copy did not restore under its fenced incarnation")
    require(recovery("status", second) == inactive, f"{lane}: the second restore is not inactive")
    require(recovery("validate", second, current, *artifact) == inactive,
            f"{lane}: the second restore did not validate")
    require(inspect(second) == view and backend.facts(second) == facts,
            f"{lane}: the second restore changed retained history")
    resume(second, code=2)
    with backend.isolate(target):
        again = recovery("activate", second, current, *artifact)
        require(again["active"] and again["incarnation"] not in {*earlier, current},
                f"{lane}: the second activation reused an incarnation")
        finished = resume(second, code=0)
    for task, value in values.items():
        require(finished["tasks"][task]["value"] == value, f"{lane}: {task} changed")
    require(finished["tasks"] == view["tasks"] and objects(finished) == refs,
            f"{lane}: the second activation ran or changed accepted work")
    check_effects(cwd, effects)
    after = backend.facts(second)
    require(after["attempts"] == facts["attempts"] and after["receipts"] == facts["receipts"],
            f"{lane}: the second activation dispatched work")
    require(all(path.read_bytes() == payload[slot] for slot, path in blobs.items()),
            f"{lane}: the second restore changed retained bytes")
    require(recovery("status", target) == inactive and backend.snapshot(target) == fenced,
            f"{lane}: the fenced activated copy changed")
    resume(target, code=2)
    return again["incarnation"]


def fence_probe(backend, probe, source, target, active, workers, queued):
    if not backend.pg:
        output = command(
            "native original-worker refusal on the activated SQLite copy",
            [probe, "--ignored", "--exact", "--nocapture", "--test-threads=1",
             "native_task::preview_recovery::tests::activated_sqlite_copy_refuses_original_workers"],
            backend.root,
            {
                **backend.env,
                "RUSTFLOW_TEST_I_SOURCE": str(source),
                "RUSTFLOW_TEST_I_TARGET": str(target),
                "RUSTFLOW_TEST_I_ORIGINAL": json.dumps(
                    {"namespace": active["namespace"], "incarnation": active["incarnation"]}),
                "RUSTFLOW_TEST_I_WORKERS": json.dumps(workers),
                "RUSTFLOW_TEST_I_QUEUED": json.dumps(queued),
            },
        )
        marker = "Original workers refused on activated SQLite copy:"
        lines = [line for line in output.splitlines() if marker in line]
        require(lines, "native SQLite probe did not run")
        print(lines[0], flush=True)
        return
    env = backend.pg.flow_env(target)
    output = backend.pg.command(
        "native original-worker refusal on the activated copy",
        [probe, "--ignored", "--exact", "--nocapture", "activated_object_copy_refuses_original_workers"],
        env={
            **backend.pg.env,
            "RUSTFLOW_TEST_P21_TARGET": env["RUSTFLOW_POSTGRES_DSN"],
            "RUSTFLOW_TEST_POSTGRES_SOCKET": str(backend.pg.socket_file),
            "RUSTFLOW_TEST_P21_ORIGINAL": json.dumps(
                {"namespace": active["namespace"], "incarnation": active["incarnation"]}),
            "RUSTFLOW_TEST_P21_WORKERS": json.dumps(workers),
            "RUSTFLOW_TEST_P21_QUEUED": json.dumps(queued),
        },
        timeout=30,
    )
    marker = "Original workers refused on activated JSON copy:"
    lines = [line for line in output.splitlines() if marker in line]
    require(lines, "native probe did not run")
    print(lines[0], flush=True)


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
    parser.add_argument("--stale-fence-probe", type=Path,
                        help="flow-store-postgres local_preview_postgres test executable, or "
                             "without --postgres the flow-store library test executable")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use Linux CPython compatible with the stock wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing wheel outside the checkout")
    probe = args.stale_fence_probe and args.stale_fence_probe.resolve(strict=True)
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
                    check_lane(backend, lane, probe)
            label = f"PostgreSQL (server_version_num={version})"
        else:
            env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
            flow, _ = install(root, wheel, env)
            install_codec(root, flow, env)
            backend = Backend(root, flow, env, None)
            for lane in lanes:
                check_lane(backend, lane, probe)
            label = "SQLite"
    print(f"PASS installed {label} inactive restore, verification, fresh activation and new work "
          f"({', '.join(lanes)}): {wheel}")


if __name__ == "__main__":
    main()
