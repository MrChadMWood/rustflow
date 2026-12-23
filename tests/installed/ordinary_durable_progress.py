"""Exercise installed durable task progress across a local queue and outcome loss (WP15).

One installed ordinary runner with a single worker accepts a root, admits a
gated body and leaves two independent ready tasks queued behind it in its
local readiness page. The native coordinator is then suspended, the gated
body returns its result into the suspended runner, and the coordinator is
killed. The fixture checks that

- every body observed its own committed admission before its effect (SQLite
  bodies read the store independently; on PostgreSQL the harness observes the
  committed attempt while the body waits before its effect),
- the locally queued tasks had no attempt or effect at the crash and run once
  after restart,
- the acknowledged root outcome is retained unchanged, and
- the returned but uncommitted result is never reported, used by its consumer
  or accepted: the original attempt is held under the default loss policy.
"""

import argparse
import json
import os
import select
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from local_preview import NO_VALUE, ROOT, check_report, pid_owner, require
from local_preview import wait_until as shared_wait_until
from postgres_preview import Journey
from preview_matrix import POSTGRES_IMAGE

DAG = '''\
import sqlite3
from os import getcwd, getpid
from pathlib import Path
from time import sleep

from flow_sdk.local import task


def admitted(name):
    # On SQLite, observe this body's own admission through an independent
    # read-only connection before any effect. Only committed rows are visible.
    store = Path("store.path")
    if not store.exists():
        return
    uri = Path(store.read_text(encoding="utf-8")).as_uri() + "?mode=ro"
    connection = sqlite3.connect(uri, uri=True, timeout=10)
    try:
        row = connection.execute(
            "SELECT epoch, state FROM attempt WHERE task = ? ORDER BY epoch DESC LIMIT 1",
            (name,),
        ).fetchone()
    finally:
        connection.close()
    if row != (1, "running"):
        raise RuntimeError(f"{name} started without a committed admission: {row!r}")
    Path(name + ".admission").write_text(f"{row[0]} {row[1]}\\n", encoding="ascii")


def record(name):
    admitted(name)
    with Path(name + ".effect").open("ab") as effect:
        effect.write(b"once\\n")


@task
def a_seed():
    record("a_seed")
    return 5


@task(inputs={"seed": "a_seed"})
def b_gate(seed):
    Path("b_gate.pid").write_text(str(getpid()), encoding="ascii")
    Path("b_gate.entered").touch()
    # Held until the test opens it, never for a fixed time; getcwd() raises
    # once the test removed this run's directory.
    while not Path("go").exists():
        getcwd()
        sleep(0.01)
    record("b_gate")
    Path("b_gate.returned").touch()
    return seed + 2


@task(inputs={"value": "b_gate"})
def c_child(value):
    record("c_child")
    return value


@task(inputs={"seed": "a_seed"})
def d_queued_1(seed):
    record("d_queued_1")
    return seed + 6


@task(inputs={"seed": "a_seed"})
def d_queued_2(seed):
    record("d_queued_2")
    return seed + 7
'''

PENDING = ("pending", NO_VALUE)
SEED = ("succeeded", 5)
QUEUED = ("d_queued_1", "d_queued_2")


def sqlite_facts(db):
    # attempts: task -> [id, epoch, deployment, worker, lease, state] by epoch;
    # receipts: task -> exact acceptance row (execution engine tables).
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        conn.execute("BEGIN")
        attempts = {}
        for task, *row in conn.execute(
            "SELECT task, id, epoch, deployment_incarnation, worker_incarnation, "
            "lease_until_ms, state FROM attempt ORDER BY task, epoch"
        ):
            attempts.setdefault(task, []).append(list(row))
        conn.row_factory = sqlite3.Row
        receipts = {
            row["task"]: list(row) for row in conn.execute("SELECT * FROM acceptance")
        }
    return {"attempts": attempts, "receipts": receipts}


def postgres_facts(pg, db):
    return json.loads(pg.sql(db, """
        SELECT json_build_object(
            'attempts', COALESCE((SELECT jsonb_object_agg(task, history) FROM (
                SELECT a.task, jsonb_agg(jsonb_build_array(a.id, a.epoch,
                    a.deployment_incarnation, a.worker_incarnation, a.lease_until_ms, a.state)
                    ORDER BY a.epoch) AS history
                FROM flow_native_v2.attempt a
                GROUP BY a.task) attempts), '{}'::jsonb),
            'receipts', COALESCE((SELECT jsonb_object_agg(task, to_jsonb(c))
                FROM flow_native_v2.acceptance c), '{}'::jsonb))
    """))


def wait_until(predicate, label, owner):
    """Wait with no wall-clock deadline, bounded by the owning process."""
    shared_wait_until(predicate, label, owner)


def coordinator(cli, flow):
    # The console wrapper has exactly one child: the installed native engine.
    children = Path(f"/proc/{cli.pid}/task/{cli.pid}/children")
    pids = children.read_text().split()
    require(len(pids) == 1, "expected one native coordinator child of flow")
    pid = int(pids[0])
    fd = os.pidfd_open(pid)
    try:
        exe = Path(f"/proc/{pid}/exe").resolve(strict=True)
        require(
            exe.name == "flow-local" and exe.is_relative_to(flow.parents[1]),
            "refusing to signal a process outside the installed engine",
        )
        require(children.read_text().split() == pids, "coordinator changed")
    except BaseException:
        os.close(fd)
        raise
    return pid, fd


def body_of(cwd, engine):
    pid = int((cwd / "b_gate.pid").read_text(encoding="ascii"))
    fd = os.pidfd_open(pid)
    try:
        status = Path(f"/proc/{pid}/status").read_text()
        ppid = next(
            int(line.split()[1]) for line in status.splitlines() if line.startswith("PPid:")
        )
        require(ppid == engine, "gated body is not a child of the native coordinator")
    except BaseException:
        os.close(fd)
        raise
    return fd


def process_state(pid):
    stat = Path(f"/proc/{pid}/stat").read_text()
    return stat[stat.rindex(")") + 2]


def check_progress(cwd, flow, storage, env, invoke, facts, states, *, backend):
    active, complete, held = states
    source = cwd / "dag.py"
    source.write_text(DAG, encoding="utf-8")
    if backend == "sqlite":
        (cwd / "store.path").write_text(str(storage[1]), encoding="utf-8")
    run = [flow, "run", source, *storage, "--workers", "1"]
    resume = [flow, "resume", source, *storage, "--workers", "1"]
    inspect = [flow, "inspect", *storage]

    def effects(*names):
        actual = {path.stem: path.read_bytes() for path in cwd.glob("*.effect")}
        require(
            actual == dict.fromkeys(names, b"once\n"),
            f"unexpected or repeated task effects: {sorted(actual)}",
        )

    def admissions(*names):
        if backend != "sqlite":
            return
        actual = {path.stem: path.read_text() for path in cwd.glob("*.admission")}
        require(
            actual == dict.fromkeys(names, "1 running\n"),
            f"bodies did not observe their own committed admission: {actual}",
        )

    def report(label, expected, argv=inspect, code=0):
        return check_report(invoke(label, argv, cwd, code=code), expected)

    engine_fd = body_fd = None
    with subprocess.Popen(
        run, cwd=cwd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
    ) as cli:
        try:
            wait_until((cwd / "b_gate.entered").exists, "the gated body", cli)
            engine, engine_fd = coordinator(cli, flow)
            body_fd = body_of(cwd, engine)
            body_exit = select.poll()
            body_exit.register(body_fd, select.POLLIN)

            # The body is executing, so its admission must already be committed
            # and visible to an independent reader; queued work has none.
            live = facts()
            require(
                live["attempts"].keys() == {"a_seed", "b_gate"}
                and live["receipts"].keys() == {"a_seed"}
                and [row[-1] for row in live["attempts"]["a_seed"]] == [complete]
                and [row[1:2] + row[-1:] for row in live["attempts"]["b_gate"]]
                == [[1, active]],
                f"gated body runs without exactly one committed admission: {live}",
            )
            effects("a_seed")
            admissions("a_seed")
            running = {
                "a_seed": SEED, "b_gate": PENDING, "c_child": PENDING,
                **dict.fromkeys(QUEUED, PENDING),
            }
            report("inspect while the gated body runs", running)

            # Freeze the coordinator, then let the body return its result into
            # the suspended runner. Nothing can commit it.
            signal.pidfd_send_signal(engine_fd, signal.SIGSTOP)
            wait_until(lambda: process_state(engine) == "T", "the stopped coordinator",
                       pid_owner(engine, "the coordinator"))
            frozen = facts()
            require(
                frozen["receipts"] == live["receipts"]
                and frozen["attempts"]["a_seed"] == live["attempts"]["a_seed"]
                and len(frozen["attempts"]["b_gate"]) == 1
                and frozen["attempts"]["b_gate"][0][:-2] == live["attempts"]["b_gate"][0][:-2]
                and frozen["attempts"]["b_gate"][0][-1] == active
                and frozen["attempts"].keys() == live["attempts"].keys(),
                "store changed before the coordinator stopped",
            )
            (cwd / "go").touch()
            # Bounded by the body process itself, not the wall clock.
            require(body_exit.poll(), "gated body did not return while the runner was stopped")
            require((cwd / "b_gate.returned").exists(), "gated body did not reach its return")
            effects("a_seed", "b_gate")
            admissions("a_seed", "b_gate")
            require(facts() == frozen, "a returned result changed the store without its runner")
            report("inspect a returned but unaccepted result", running)
            require(facts() == frozen, "inspection changed the store")

            signal.pidfd_send_signal(engine_fd, signal.SIGKILL)
            require(cli.wait() == 137, "native coordinator did not die by SIGKILL")
        finally:
            (cwd / "go").touch()
            if cli.poll() is None:
                # A failed check must not wait for the runner: end only the
                # verified engine (or the wrapper before it was identified).
                if engine_fd is not None:
                    try:
                        signal.pidfd_send_signal(engine_fd, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                else:
                    cli.kill()
                cli.wait(timeout=30)
            for fd in (engine_fd, body_fd):
                if fd is not None:
                    os.close(fd)

    require(facts() == frozen, "runner loss changed the store")
    effects("a_seed", "b_gate")
    report("source inspect after runner loss", running)
    require(facts() == frozen, "inspection after loss changed the store")

    # Restart waits out the original lease. Queued work is admitted and
    # accepted once; the uncommitted result is held, never accepted.
    expected = {
        "a_seed": SEED,
        "b_gate": ("held", NO_VALUE),
        "c_child": ("blocked", NO_VALUE),
        "d_queued_1": ("succeeded", 11),
        "d_queued_2": ("succeeded", 12),
    }
    finished = report("resume after loss", expected, resume, code=1)
    settled = facts()
    attempts, receipts = settled["attempts"], settled["receipts"]
    original = frozen["attempts"]["b_gate"]
    require(
        attempts.keys() == {"a_seed", "b_gate", *QUEUED}
        and receipts.keys() == {"a_seed", *QUEUED}
        and attempts["a_seed"] == frozen["attempts"]["a_seed"]
        and receipts["a_seed"] == frozen["receipts"]["a_seed"]
        and attempts["b_gate"] == [[*original[0][:-1], held]]
        and all(
            [row[1:2] + row[-1:] for row in attempts[task]] == [[1, complete]]
            for task in QUEUED
        ),
        f"restart lost, replaced or repeated durable progress: {settled}",
    )
    effects("a_seed", "b_gate", *QUEUED)
    admissions("a_seed", "b_gate", *QUEUED)
    require(
        report("inspect settled progress", expected) == finished
        and report("repeat resume", expected, resume, code=1) == finished,
        "settled report changed on reopen",
    )
    require(facts() == settled, "reopen changed settled progress")
    effects("a_seed", "b_gate", *QUEUED)
    print(
        f"{backend}: queued work had no admission at crash and ran once after restart; "
        f"returned uncommitted b_gate result held at epoch {original[0][1]}",
        flush=True,
    )


def check_sqlite(root, wheel):
    journey = Journey(root, None)
    journey.install(wheel)
    cwd = root / "sqlite"
    cwd.mkdir()
    db = cwd / "run.sqlite"

    def invoke(label, argv, cwd, **kwargs):
        return journey.command(label, argv, cwd=cwd, **kwargs)

    check_progress(
        cwd, journey.flow, ["--db", db], journey.env, invoke,
        lambda: sqlite_facts(db), ("running", "succeeded", "held"), backend="sqlite",
    )


def check_postgres(root, wheel, image):
    docker = shutil.which("docker")
    require(docker is not None, "Docker with a cached PostgreSQL 16 image is required")
    require(
        len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
        "set TMPDIR to a shorter path for Unix sockets",
    )
    journey = Journey(root, Path(docker).resolve())
    journey.install(wheel)
    with journey.server(image):
        db = "durable_progress"
        journey.sql("postgres", f"CREATE DATABASE {db}")
        env = journey.flow_env(db)
        cwd = root / "postgres"
        cwd.mkdir()

        def invoke(label, argv, cwd, **kwargs):
            return journey.command(label, argv, cwd=cwd, env=env, **kwargs)

        check_progress(
            cwd, journey.flow, ["--postgres"], env, invoke,
            lambda: postgres_facts(journey, db), ("running", "succeeded", "held"),
            backend="postgres",
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument(
        "--postgres", action="store_true", help="use disposable socket-only PG16"
    )
    parser.add_argument("--image", default=POSTGRES_IMAGE, help="cached PG16 image")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")

    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-durable-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            if args.postgres:
                check_postgres(root, wheel, args.image)
            else:
                check_sqlite(root, wheel)
    except (
        AssertionError, OSError, sqlite3.Error, subprocess.TimeoutExpired, ValueError
    ) as error:
        print(f"FAIL installed durable progress ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed durable progress ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
