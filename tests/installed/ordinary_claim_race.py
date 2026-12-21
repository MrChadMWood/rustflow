"""R32-P01: two installed engine workers claim one task concurrently.

A first run (stopped after one attempt) leaves one task waiting for its
retry. Two `flow resume` processes, each one execution-engine worker with its
own database connection, select the same run and wait for the retry:

* PostgreSQL: the engine claims with ``FOR UPDATE ... SKIP LOCKED``, so the
  losing session skips the row the winner holds.
* SQLite: a separate connection holds the writer lock (``BEGIN IMMEDIATE``)
  from before the retry becomes eligible until both workers have polled the
  eligible task, so both claims contend for the same write.

Exactly one second attempt is admitted and executes the body once. The other
worker exits without an error, and both report the accepted value.
"""

import argparse
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path
from time import monotonic, sleep, time_ns

from local_preview import NO_VALUE, ROOT, check_report, command, require
from postgres_preview import Journey
from preview_matrix import POSTGRES_IMAGE

DELAY_MS = 6000
HOLDER = "r32_p01_claim_holder"

DAG = """\
from pathlib import Path
from time import monotonic, sleep

from flow_sdk.local import RetryTask, task


@task(retry={"delay_ms": %d})
def contended():
    with Path("contended.effect").open("a", encoding="utf-8") as effect:
        effect.write("attempt\\n")
    if Path("contended.effect").read_text(encoding="utf-8").count("attempt") == 1:
        raise RetryTask()
    return 42
%s"""

# SQLite only: a dispatch that outlives its killed engine keeps the resumed
# cohort polling while the contended retry is not yet eligible.
PIN = """

@task
def pin():
    with Path("pin.effect").open("a", encoding="utf-8") as effect:
        effect.write("once\\n")
    deadline = monotonic() + 60
    while not Path("release").exists() and monotonic() < deadline:
        sleep(0.02)
    return True
"""


def now_ms():
    return time_ns() // 1_000_000


def eligible_at(stdout, expected):
    report = json.loads(stdout)
    deadline = report["tasks"]["contended"].pop("eligible_at_ms", None)
    require(type(deadline) is int, "missing persisted retry eligibility")
    check_report(json.dumps(report), expected)
    return deadline


def effects(cwd, attempts):
    require(
        (cwd / "contended.effect").read_text(encoding="utf-8") == "attempt\n" * attempts,
        f"contended body must have executed exactly {attempts} time(s)",
    )


def race(flow, source, storage, cwd, env, read_attempts, read_workers, *, hold_writer=None):
    """Two engine worker processes contend for one retry of one run."""
    first = command(
        "initial classified failure",
        [flow, "run", source, *storage, "--workers", "1", "--max-attempts", "1"],
        cwd, env, code=1,
    )
    deadline = eligible_at(first, {"contended": ("retry_waiting", NO_VALUE)})
    effects(cwd, 1)
    require(now_ms() < deadline - 2000, "first run consumed the pre-eligibility window")
    workers_before = read_workers()
    resume = [flow, "resume", source, *storage, "--workers", "1"]
    # Both processes select the one run and wait in-process for the retry.
    runners = [
        subprocess.Popen(resume, cwd=cwd, env=env, stdout=subprocess.PIPE,
                         stderr=subprocess.PIPE)
        for _ in range(2)
    ]
    try:
        until = monotonic() + 15
        while read_workers() != workers_before + 2:
            require(all(r.poll() is None for r in runners), "a resume exited before registering")
            require(monotonic() < until, "two resumes did not register their workers")
            sleep(0.01)
        if hold_writer is not None:
            hold_writer(deadline, runners)
        outputs = [runner.communicate(timeout=60) for runner in runners]
    finally:
        for runner in runners:
            if runner.poll() is None:
                runner.kill()
                runner.wait()
    for runner, (stdout, stderr) in zip(runners, outputs):
        require(runner.returncode == 0, f"a contending worker failed: {stderr!r}")
        check_report(stdout.decode(), {"contended": ("succeeded", 42)})
    effects(cwd, 2)
    attempts = read_attempts()
    require(
        [tuple(row[:2]) for row in attempts] == [(1, "failed"), (2, "succeeded")],
        f"expected one classified failure and exactly one second attempt: {attempts}",
    )
    return attempts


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
        db = "claim_race"
        journey.sql("postgres", f"CREATE DATABASE {db}")
        env = journey.flow_env(db)
        cwd = root / "work"
        cwd.mkdir()
        source = cwd / "dag.py"
        source.write_text(DAG % (DELAY_MS, ""), encoding="utf-8")
        # The engine claims with FOR UPDATE ... SKIP LOCKED: a contending
        # session skips the row the winner locked instead of waiting on it.
        attempts = race(
            journey.flow, source, ["--postgres"], cwd, env,
            lambda: [tuple(row) for row in json.loads(journey.sql(db, """
                SELECT coalesce(json_agg(json_build_array(epoch, state, worker_incarnation)
                                         ORDER BY epoch), '[]')
                FROM flow_native_v2.attempt WHERE task = 'contended'"""))],
            lambda: int(journey.sql(db, "SELECT count(*) FROM flow_native_v2.worker")),
        )
        print(f"PostgreSQL attempts: {json.dumps(attempts)}", flush=True)


def install_venv(root, wheel):
    env = {"PATH": os.defpath, "HOME": str(root), "TMPDIR": str(root), "LANG": "C.UTF-8"}
    venv = root / "venv"
    command("fresh venv", [sys.executable, "-I", "-m", "venv", venv], root, env)
    bin_dir = venv / "bin"
    env["PATH"] = os.pathsep.join((str(bin_dir), os.defpath))
    pip = [bin_dir / "python", "-I", "-m", "pip", "--isolated", "--disable-pip-version-check"]
    command("install wheel", [*pip, "install", "--no-index", wheel], root, env)
    return bin_dir / "flow", env


def read(db, query):
    with closing(sqlite3.connect(db.as_uri() + "?mode=ro", uri=True)) as conn:
        return conn.execute(query).fetchall()


def kill_engine(cli, flow):
    # Kill only the installed native engine, never an unrelated process.
    children = Path(f"/proc/{cli.pid}/task/{cli.pid}/children")
    pids = children.read_text().split()
    require(len(pids) == 1, "expected one native engine child of flow")
    pid = int(pids[0])
    fd = os.pidfd_open(pid)
    try:
        exe = Path(f"/proc/{pid}/exe").resolve(strict=True)
        require(
            exe.name == "flow-local" and exe.is_relative_to(flow.parents[1]),
            "refusing to signal a process outside the installed engine",
        )
        signal.pidfd_send_signal(fd, signal.SIGKILL)
    finally:
        os.close(fd)
    require(cli.wait(timeout=8) != 0, "native engine survived SIGKILL")


def check_sqlite(root, wheel):
    flow, env = install_venv(root, wheel)
    cwd = root / "work"
    cwd.mkdir()
    source = cwd / "dag.py"
    source.write_text(DAG % (DELAY_MS, ""), encoding="utf-8")
    db = cwd / "run.sqlite"
    held = {}

    def hold_writer(deadline, runners):
        # Take the writer lock shortly before eligibility; keep it well under
        # the 5 s busy timeout of every waiting writer.
        sleep(max(0, deadline - now_ms() - 300) / 1000)
        with closing(sqlite3.connect(db, isolation_level=None, timeout=5)) as lock:
            lock.execute("BEGIN IMMEDIATE")
            held["at"] = now_ms()
            require(held["at"] < deadline, "writer lock was not held before eligibility")
            sleep(max(0, deadline - now_ms() + 1000) / 1000)
            require(
                read(db, "SELECT count(*) FROM attempt WHERE task = 'contended'") == [(1,)],
                "a claim committed while the writer lock was held",
            )
            require(all(r.poll() is None for r in runners),
                    "a worker failed while the claim was withheld")
            lock.execute("ROLLBACK")

    attempts = race(
        flow, source, ["--db", db], cwd, env,
        lambda: read(db, "SELECT epoch, state, worker_incarnation FROM attempt "
                         "WHERE task = 'contended' ORDER BY epoch"),
        lambda: read(db, "SELECT count(*) FROM worker")[0][0],
        hold_writer=hold_writer,
    )
    print(
        f"SQLite writer lock held from {held['at']} ms; attempts {json.dumps(attempts)}",
        flush=True,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="composed wheel outside this checkout")
    parser.add_argument("--postgres", action="store_true", help="use socket-only PG16")
    parser.add_argument("--image", default=POSTGRES_IMAGE, help="cached PG16 image")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    backend = "PostgreSQL" if args.postgres else "SQLite"
    try:
        with tempfile.TemporaryDirectory(prefix="rf-claim-") as temp:
            root = Path(temp).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            if args.postgres:
                check_postgres(root, wheel, args.image)
            else:
                check_sqlite(root, wheel)
    except (AssertionError, OSError, subprocess.TimeoutExpired, ValueError) as error:
        print(f"FAIL installed concurrent claim ({backend}): {error}", file=sys.stderr)
        return 1
    print(f"PASS installed concurrent claim ({backend}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
