"""R32-P01: two installed workers claim one task concurrently.

One installed ``flow`` process runs two local workers, each with its own
database connections. A first run leaves one task waiting for an explicit
retry. The second attempt becomes claimable to both workers at the same time,
while this runner withholds the store's write authority:

* PostgreSQL: a separate session holds the invocation row lock. The runner
  observes both worker claim statements waiting on it in ``pg_blocking_pids``
  before releasing it.
* SQLite: a separate connection holds the writer lock (``BEGIN IMMEDIATE``)
  from before the retry becomes eligible until both idle workers have polled
  the eligible task. A third task's live dispatch from a killed earlier engine
  keeps both workers polling. SQLite does not expose busy waiters, so this
  side cannot observe the losing claim directly; the native fixture does.

Exactly one second attempt is admitted and executes the body once. The other
worker continues without an error, and the run reports the accepted value.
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
        storage = ["--postgres", "--workers", "2"]
        first = journey.command(
            "initial classified failure",
            [journey.flow, "run", source, *storage],
            cwd=cwd,
            env=env,
            code=1,
        )
        deadline = eligible_at(first, {"contended": ("retry_waiting", NO_VALUE)})
        effects(cwd, 1)
        workers_before = int(journey.sql(db, "SELECT count(*) FROM flow_native_v1.worker"))

        # Hold the contended invocation row in a separate session. Release it
        # only once two other sessions wait behind a lock (at most 30 s).
        script = """\
BEGIN;
SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint
  FROM flow_native_v1.invocation WHERE task = 'contended' FOR UPDATE;
DO $$
DECLARE waiting int; started timestamptz := clock_timestamp();
BEGIN
  LOOP
    PERFORM pg_stat_clear_snapshot();
    SELECT count(*) INTO waiting FROM pg_stat_activity
      WHERE datname = current_database() AND pid <> pg_backend_pid()
        AND cardinality(pg_blocking_pids(pid)) > 0;
    EXIT WHEN waiting >= 2;
    IF clock_timestamp() - started > interval '30 seconds' THEN
      RAISE EXCEPTION 'two claimants did not contend';
    END IF;
    PERFORM pg_sleep(0.005);
  END LOOP;
END $$;
SELECT json_agg(json_build_object('pid', pid, 'application', application_name,
                                  'blocked_by', pg_blocking_pids(pid), 'query', query))
  FROM pg_stat_activity
  WHERE datname = current_database() AND pid <> pg_backend_pid()
    AND cardinality(pg_blocking_pids(pid)) > 0;
SELECT pg_backend_pid();
COMMIT;
"""
        holder = subprocess.Popen(
            [
                *journey.docker, "exec", "-i", "--env", f"PGAPPNAME={HOLDER}", journey.name,
                "psql", "-h", "/run/rustflow", "-U", "postgres", "-d", db,
                "-XAtq", "-v", "ON_ERROR_STOP=1",
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=journey.env,
        )
        try:
            holder.stdin.write(script)
            holder.stdin.close()
            until = monotonic() + 15
            # The row lock is held once the session reaches the wait loop.
            while journey.sql(
                db,
                "SELECT count(*) FROM pg_stat_activity "
                f"WHERE application_name = '{HOLDER}' AND query LIKE 'DO $$%'",
            ).strip() != "1":
                require(holder.poll() is None, "lock holder exited early")
                require(monotonic() < until, "lock holder did not take the row lock")
                sleep(0.05)
            sleep(max(0, deadline - now_ms() + 100) / 1000)
            require(now_ms() > deadline, "retry is not yet eligible")
            resumed = journey.command(
                "two-worker contended resume",
                [journey.flow, "resume", source, *storage],
                cwd=cwd,
                env=env,
                timeout=60,
            )
            out, err = holder.communicate(timeout=30)
        finally:
            if holder.poll() is None:
                holder.kill()
                holder.wait()
        require(holder.returncode == 0, f"lock holder failed: {err}")
        lines = out.strip().splitlines()
        require(len(lines) == 3, f"unexpected lock holder output: {out!r}")
        locked_at, waiters, holder_pid = lines
        require(int(locked_at) < deadline, "row lock was not held before eligibility")
        waiters = json.loads(waiters)
        claimants = {
            row["pid"]
            for row in waiters
            if row["blocked_by"]
            and "FOR UPDATE" in row["query"]
            and "flow_native_v1.invocation" in row["query"]
        }
        require(
            len(waiters) == 2
            and len(claimants) == 2
            and int(holder_pid) not in claimants
            and any(int(holder_pid) in row["blocked_by"] for row in waiters),
            f"expected two distinct worker sessions waiting to lock the invocation: {waiters}",
        )
        print(f"PostgreSQL contending sessions: {json.dumps(waiters, sort_keys=True)}", flush=True)

        tasks = check_report(resumed, {"contended": ("succeeded", 42)})
        effects(cwd, 2)
        attempts = json.loads(journey.sql(db, """
            SELECT json_agg(json_build_array(epoch, state, worker) ORDER BY epoch)
            FROM flow_native_v1.attempt WHERE task = 'contended'"""))
        require(
            [row[:2] for row in attempts] == [[1, "retry_scheduled"], [2, "complete"]],
            f"expected one classified failure and exactly one second attempt: {attempts}",
        )
        workers_after = int(journey.sql(db, "SELECT count(*) FROM flow_native_v1.worker"))
        require(workers_after == workers_before + 2, "resume did not register two workers")
        if "worker" in tasks["contended"]:
            require(
                tasks["contended"]["worker"] == attempts[1][2],
                "report names a worker other than the admitted one",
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
    source.write_text(DAG % (DELAY_MS, PIN), encoding="utf-8")
    db = cwd / "run.sqlite"
    storage = ["--db", db, "--workers", "2"]
    with subprocess.Popen(
        [flow, "run", source, *storage],
        cwd=cwd,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    ) as cli:
        try:
            until = monotonic() + 20
            while not (
                (cwd / "pin.effect").is_file()
                and db.is_file()
                and read(db, "SELECT count(*) FROM attempt "
                         "WHERE task = 'contended' AND state = 'retry_failed'") == [(1,)]
            ):
                require(cli.poll() is None, "first run exited before the retry and pin")
                require(monotonic() < until, "first run did not reach the retry and pin")
                sleep(0.02)
            kill_engine(cli, flow)
        finally:
            (cwd / "release").touch()
            if cli.poll() is None:
                cli.kill()
            cli.wait(timeout=35)
    effects(cwd, 1)
    ((deadline,),) = read(
        db, "SELECT eligible_at_ms FROM preview_retry_failure WHERE task = 'contended'"
    )
    require(now_ms() < deadline - 2000, "first run consumed the pre-eligibility window")
    ((workers_before,),) = read(db, "SELECT count(*) FROM worker")

    with subprocess.Popen(
        [flow, "resume", source, *storage],
        cwd=cwd,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ) as cli:
        try:
            until = monotonic() + 15
            while read(db, "SELECT count(*) FROM worker") != [(workers_before + 2,)]:
                require(cli.poll() is None, "resume exited before registering two workers")
                require(monotonic() < until, "resume did not register two workers")
                sleep(0.01)
            # Take the writer lock shortly before eligibility; keep it well
            # under the 5 s busy timeout of every waiting writer.
            sleep(max(0, deadline - now_ms() - 300) / 1000)
            with closing(sqlite3.connect(db, isolation_level=None, timeout=5)) as lock:
                lock.execute("BEGIN IMMEDIATE")
                locked_at = now_ms()
                require(locked_at < deadline, "writer lock was not held before eligibility")
                require(cli.poll() is None, "resume exited before the retry became eligible")
                sleep(max(0, deadline - now_ms() + 1000) / 1000)
                # Both 20 ms pollers saw the eligible task; neither could claim.
                require(
                    read(db, "SELECT count(*) FROM attempt WHERE task = 'contended'")
                    == [(1,)],
                    "a claim committed while the writer lock was held",
                )
                require(cli.poll() is None, "a worker failed while the claim was withheld")
                lock.execute("ROLLBACK")
            stdout, stderr = cli.communicate(timeout=60)
        finally:
            (cwd / "release").touch()
            if cli.poll() is None:
                cli.kill()
                cli.wait()
    # The pin's original lease expires and settles into its default hold.
    require(
        cli.returncode == 1,
        f"expected an incomplete run with the pin held: {cli.returncode} {stderr!r}",
    )
    tasks = check_report(
        stdout.decode(), {"contended": ("succeeded", 42), "pin": ("held", NO_VALUE)}
    )
    effects(cwd, 2)
    require(
        (cwd / "pin.effect").read_text(encoding="utf-8") == "once\n", "pin executed again"
    )
    attempts = read(
        db, "SELECT epoch, state, worker FROM attempt WHERE task = 'contended' ORDER BY epoch"
    )
    require(
        [row[:2] for row in attempts] == [(1, "retry_failed"), (2, "accepted")],
        f"expected one classified failure and exactly one second attempt: {attempts}",
    )
    resumed_workers = {
        row[0]
        for row in read(db, "SELECT incarnation FROM worker")
    } - {row[2] for row in read(db, "SELECT 0, 0, worker FROM attempt WHERE task = 'pin'")}
    require(attempts[1][2] in resumed_workers, "second attempt was not claimed by resume")
    if "worker" in tasks["contended"]:
        require(tasks["contended"]["worker"] == attempts[1][2], "report names another worker")
    print(
        f"SQLite writer lock held from {locked_at} ms; retry eligible at {deadline} ms; "
        f"attempts {json.dumps(attempts)}",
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
