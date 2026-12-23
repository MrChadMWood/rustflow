"""Restore a cut taken while a checkpoint continuation waits, then activate it.

The first segment of an authored ``checkpoint_v1`` root ends with a retained
checkpoint and its continuation waits. The fenced source is copied inactive
(SQLite ``recovery-copy``, or an offline PostgreSQL dump and load staged with
``recovery-copy``) without authoring files, validated, and deliberately
activated under a fresh incarnation. The ended writer keeps its original
fence as history: resume claims the continuation afresh on a worker of the
new incarnation, which re-enters the body once with the retained checkpoint,
and runs the queued dependent. The activated copy is then fenced and restored
again and runs nothing. A waiting cut with an absolute cutoff restores and
validates but refuses activation. SQLite by default, or PostgreSQL 16 on a
private Unix-socket server with ``--postgres``.
"""

import argparse
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import time
from contextlib import closing, contextmanager
from pathlib import Path

from local_preview import ROOT, command, require
from ordinary_recovery import copy_postgres
from ordinary_rerun import install
from postgres_preview import Journey
from preview_matrix import POSTGRES_IMAGE

class Backend:
    """SQLite files or databases on one private PostgreSQL server (old-route
    checkpoint stores)."""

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


SOURCE = """\
from pathlib import Path
from flow_sdk.local import defer, task


def record(name):
    with Path(f"{name}.effect").open("ab") as calls:
        calls.write(b"once\\n")


@task(deferral="checkpoint_v1"CUTOFF)
def poll(*, checkpoint):
    if checkpoint is None:
        record("first")
        return defer(delay_ms=DELAY_MS, checkpoint=b'{"cursor":7}')
    assert checkpoint == b'{"cursor":7}'
    record("poll")
    return 42


@task(inputs={"value": "poll"})
def dependent(value):
    record("dependent")
    return value + 1


@task
def z_independent():
    return False
"""
DELAY_MS = 3000


def now_ms():
    return time.time_ns() // 1_000_000


def effects(cwd):
    return {path.stem: path.read_bytes().count(b"once\n") for path in sorted(cwd.glob("*.effect"))}


def lane(backend, name, *, cutoff, probe):
    cwd = backend.root / name
    cwd.mkdir()
    dag = cwd / "dag.py"
    option = f", deadline_at_ms={now_ms() + 120_000}" if cutoff else ""
    dag.write_text(SOURCE.replace("CUTOFF", option).replace("DELAY_MS", str(DELAY_MS)),
                   encoding="utf-8")
    source, target, second = (backend.name(name, role) for role in ("source", "target", "second"))
    for db in (source, target, second):
        backend.create(db)
    flow, storage = backend.flow, backend.storage

    def recovery(verb, db, expected=None, *extra, code=0):
        args = [flow, f"recovery-{verb}", *storage(db)]
        if expected is not None:
            args += ["--expect-incarnation", expected]
        out = backend.run(f"{name}: recovery-{verb}", [*args, *extra], cwd, db, code=code)
        if code:
            require(not out.strip(), f"{name}: refused recovery-{verb} emitted a report")
            return None
        return json.loads(out)

    def inspect(db):
        return json.loads(backend.run(f"{name}: inspect", [flow, "inspect", *storage(db)], cwd, db))

    def resume(db, code):
        out = backend.run(f"{name}: resume", [flow, "resume", dag, *storage(db), "--workers", "1"],
                          cwd, db, code=code)
        if code == 2:
            require(not out.strip(), f"{name}: refused resume emitted a report")
            return None
        return json.loads(out)["tasks"]

    report = json.loads(backend.run(f"{name}: run until the checkpoint waits",
                                    [flow, "run", dag, *storage(source), "--workers", "1"],
                                    cwd, source, code=1))["tasks"]
    wake = report["poll"].get("eligible_at_ms")
    require(report["poll"] == {"status": "deferred", "eligible_at_ms": wake} and wake > now_ms(),
            f"{name}: the checkpoint is not waiting: {report['poll']}")
    require(report["dependent"] == {"status": "pending"} and report["z_independent"]["value"] is False,
            f"{name}: unexpected first report {report}")
    require(effects(cwd) == {"first": 1}, f"{name}: first segment effects {effects(cwd)}")

    active = recovery("status", source)
    old = active["incarnation"]
    inactive = {**active, "active": False}
    original = backend.facts(source)
    original_workers = {row[0] for row in original["workers"]}
    require(original_workers and all(row[1] == old for row in original["workers"]),
            f"{name}: original workers are not attributed to the original incarnation")
    require([row[:3] for row in original["attempts"] if row[0] == "poll"] == [("poll", "1", "deferred")],
            f"{name}: the writer did not end deferred")
    queued = backend.invocation(source, "dependent")
    different = old[:-1] + ("0" if old[-1] != "0" else "1")
    recovery("deactivate", source, different, code=2)
    require(recovery("deactivate", source, old) == inactive, f"{name}: deactivation failed")
    source_before = backend.snapshot(source)
    resume(source, 2)
    view = inspect(source)

    # Restore without the authoring file: recovery imports nothing.
    hidden = dag.rename(cwd / "dag.hidden")
    if backend.pg:
        copy_postgres(backend.pg, source, target)
        staged = recovery("copy", target, old)
    else:
        staged = recovery("copy", source, old, "--target-db", target)
    fresh_inactive = staged["incarnation"]
    require(not staged["active"] and fresh_inactive != old and staged["source_incarnation"] == old,
            f"{name}: the copy did not stage a fresh inactive identity")
    copied = {**inactive, "incarnation": fresh_inactive}
    require(recovery("status", target) == copied, f"{name}: restored copy is not inactive")
    require(recovery("validate", target, fresh_inactive) == copied, f"{name}: validation failed")
    recovery("validate", target, old, code=2)
    require(inspect(target) == view, f"{name}: restore changed the waiting view")
    require(backend.facts(target) == original, f"{name}: restore changed history or attribution")
    hidden.rename(dag)
    target_before = backend.snapshot(target)
    resume(target, 2)
    recovery("activate", target, old, code=2)
    require(backend.snapshot(target) == target_before, f"{name}: refusals changed the copy")

    if cutoff:
        # An absolute cutoff is never renewed by restore: the cut stays passive.
        recovery("activate", target, fresh_inactive, code=2)
        require(backend.snapshot(target) == target_before
                and recovery("status", target) == copied, f"{name}: refused activation changed the copy")
        require(backend.snapshot(source) == source_before, f"{name}: the source changed")
        print(f"{name}: waiting checkpoint with an absolute cutoff restored and validated "
              f"{old[:8]}.. -> {fresh_inactive[:8]}.. and stayed passive", flush=True)
        return

    with backend.isolate(source):
        fresh = recovery("activate", target, fresh_inactive)
        require(fresh["active"] and fresh["incarnation"] not in {old, fresh_inactive},
                f"{name}: activation did not install a fresh incarnation")
        require(recovery("status", target) == fresh, f"{name}: activation was not durable")
        require(inspect(target) == view and backend.facts(target) == original,
                f"{name}: activation changed retained history")
        if probe:
            fence_probe(backend, probe, source, target, active, sorted(original_workers), queued)
            require(inspect(target) == view and backend.facts(target) == original,
                    f"{name}: the stale-fence probe changed the activated copy")
        stop = time.monotonic() + 30
        while now_ms() <= wake + 20:
            require(time.monotonic() < stop, f"{name}: clock did not reach the checkpoint wake")
            time.sleep(0.02)
        finished = resume(target, 0)
    require(finished["poll"]["value"] == 42 and finished["dependent"]["value"] == 43
            and finished["z_independent"]["value"] is False, f"{name}: continuation did not finish")
    require(effects(cwd) == {"dependent": 1, "first": 1, "poll": 1},
            f"{name}: a body ran again or not at all: {effects(cwd)}")
    after = backend.facts(target)
    require(all(row in after["attempts"] for row in original["attempts"])
            and all(row in after["workers"] for row in original["workers"])
            and all(row in after["receipts"] for row in original["receipts"]),
            f"{name}: new work changed original evidence")
    added = [row for row in after["attempts"] if row not in original["attempts"]]
    require(sorted(row[:2] for row in added) == [("dependent", "1"), ("poll", "2")]
            and all(row[2] in {"accepted", "complete"} and row[5] == fresh["incarnation"]
                    and row[4] not in original_workers for row in added),
            f"{name}: the continuation was not claimed afresh under the new incarnation: {added}")
    require(recovery("status", source) == inactive and backend.snapshot(source) == source_before,
            f"{name}: the original source changed after cutover")
    resume(source, 2)

    # Restore the activated copy again: it keeps its fenced identity and
    # activates under another fresh one, running nothing.
    current = fresh["incarnation"]
    fenced = {**fresh, "active": False}
    require(recovery("deactivate", target, current) == fenced, f"{name}: the activated copy was not fenced")
    settled_view, settled = inspect(target), backend.facts(target)
    if backend.pg:
        copy_postgres(backend.pg, target, second)
    else:
        require(recovery("copy", target, current, "--target-db", second) == fenced,
                f"{name}: the activated copy did not restore under its fenced incarnation")
    require(recovery("validate", second, current) == fenced, f"{name}: the second restore did not validate")
    with backend.isolate(target):
        again = recovery("activate", second, current)
        require(again["active"] and again["incarnation"] not in {old, fresh_inactive, current},
                f"{name}: the second activation reused an incarnation")
        rerun = resume(second, 0)
    require(rerun == settled_view["tasks"] and backend.facts(second)["attempts"] == settled["attempts"],
            f"{name}: the second activation ran or changed accepted work")
    require(effects(cwd) == {"dependent": 1, "first": 1, "poll": 1}, f"{name}: a body ran again")
    print(f"{name}: waiting checkpoint restored {old[:8]}.. -> {fresh_inactive[:8]}.. (inactive), "
          f"activated {fresh['incarnation'][:8]}.., continued once on a fresh worker; "
          f"its own restore activated {again['incarnation'][:8]}..", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--postgres", action="store_true")
    parser.add_argument("--image", default=POSTGRES_IMAGE)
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
    with tempfile.TemporaryDirectory(prefix="rf-checkpoint-restore-") as scratch:
        root = Path(scratch).resolve()
        require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
        if args.postgres:
            docker = shutil.which("docker")
            require(docker, "PostgreSQL lanes need Docker with a cached image")
            journey = Journey(root, Path(docker).resolve())
            journey.install(wheel)
            with journey.server(args.image) as version:
                backend = Backend(root, journey.flow, journey.env, journey)
                lane(backend, "waiting", cutoff=False, probe=probe)
                lane(backend, "cutoff", cutoff=True, probe=None)
            label = f"PostgreSQL (server_version_num={version})"
        else:
            env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
            flow, _ = install(root, wheel, env)
            backend = Backend(root, flow, env, None)
            lane(backend, "waiting", cutoff=False, probe=probe)
            lane(backend, "cutoff", cutoff=True, probe=None)
            label = "SQLite"
    print(f"PASS installed {label} waiting-checkpoint restore, activation and single continuation: {wheel}")


if __name__ == "__main__":
    main()
