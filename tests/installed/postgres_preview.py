"""Exercise a composed preview wheel on a disposable, socket-only PostgreSQL 16."""

import argparse
import json
import os
import secrets
import select
import shutil
import socket
import subprocess
import sys
import tempfile
import weakref
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from threading import Event, Thread
from urllib.parse import quote

from local_preview import (
    FIXTURES,
    NO_VALUE,
    ROOT,
    SENTINELS,
    WALL_CLOCK_ENV,
    case,
    check_report,
    require,
    wait_until,
)
from preview_matrix import POSTGRES_IMAGE, check_postgres_version, expected_postgres_major

DSN = "RUSTFLOW_POSTGRES_DSN"
MIN_INT = -(2**63)
MAX_INT = 2**63 - 1
# Native renewal exchange budget of the local runner: LEASE_MS (35 s) / 7.
RENEWAL_EXCHANGE_BUDGET_S = 5
# A Unix socket path is at most 107 bytes. Fixture socket directories live
# in private directories under this short parent, not under the journey's
# root, whose length the caller (TMPDIR or --tmp-dir) chooses.
SOCKET_PARENT = Path("/tmp")


def socket_directory(owner, prefix):
    """A fresh private (0700) directory for Unix sockets whose path does
    not depend on the caller's temporary directory. It is removed with
    ``owner`` (or at interpreter exit)."""
    directory = Path(tempfile.mkdtemp(prefix=prefix, dir=SOCKET_PARENT))
    weakref.finalize(owner, shutil.rmtree, str(directory), ignore_errors=True)
    return directory


def untrapped(label, args, *, cwd, env, trap):
    """``(returncode, stdout, stderr)`` of ``args`` run to its exit, failing
    as soon as it connects to the listening socket ``trap``."""
    proc = subprocess.Popen(args, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    output = {proc.stdout: bytearray(), proc.stderr: bytearray()}
    try:
        while not all(stream.closed for stream in output):
            readable, _, _ = select.select([trap, *(f for f in output if not f.closed)], [], [])
            require(trap not in readable, f"{label}: the command attempted TCP")
            for stream in readable:
                data = os.read(stream.fileno(), 65536)
                if data:
                    output[stream].extend(data)
                else:
                    stream.close()
        returncode = proc.wait()
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        for stream in output:
            stream.close()
    return returncode, bytes(output[proc.stdout]), bytes(output[proc.stderr])


class Journey:
    def __init__(self, root, docker):
        self.root = root
        self.env = {
            "PATH": os.defpath,
            "HOME": str(root),
            "TMPDIR": str(root),
            "LANG": "C.UTF-8",
            **WALL_CLOCK_ENV,
        }
        self.docker = [docker, "--host=unix:///var/run/docker.sock"]
        self.secret = "G2_DSN_" + secrets.token_hex(16)
        self.sentinels = (*SENTINELS, self.secret)
        # The server's socket directory, inside a private short directory.
        self.socket = socket_directory(self, "rfpg-") / "sock"
        self.name = root.name
        self.flow = root / "venv/bin/rflow"

    @property
    def socket_file(self):
        return self.socket / ".s.PGSQL.5432"

    def command(
        self, label, args, *, cwd=None, env=None, code=0, error=None,
        trap=None,
    ):
        """Run one command to its exit. With ``trap``, a listening socket the
        command must never connect to: a connection to it ends the command
        and fails the journey at once, so a command waiting on the trap's
        silence cannot hang."""
        if trap is None:
            result = subprocess.run(
                args,
                cwd=cwd or self.root,
                env=self.env if env is None else env,
                capture_output=True,
                check=False,
            )
            returncode, out, err = result.returncode, result.stdout, result.stderr
        else:
            returncode, out, err = untrapped(
                label, args, cwd=cwd or self.root, env=self.env if env is None else env,
                trap=trap,
            )
        stdout, stderr = (
            data.decode("utf-8", errors="replace")
            for data in (out, err)
        )
        # Do not include leaks in this runner's own diagnostics, even on failure.
        require(
            not any(token in stdout or token in stderr for token in self.sentinels),
            f"{label}: secret or task-output sentinel leaked",
        )
        require(
            returncode == code,
            f"{label}: expected exit {code}, got {returncode}\n"
            f"stdout: {stdout}\nstderr: {stderr}",
        )
        if error is not None:
            require(
                error in stderr, f"{label}: unexpected refusal diagnostic: {stderr}"
            )
        return stdout

    def install(self, wheel):
        venv = self.flow.parents[1]
        self.command("fresh venv", [sys.executable, "-I", "-m", "venv", venv])
        self.env["PATH"] = os.pathsep.join((str(self.flow.parent), os.defpath))
        self.command(
            "install wheel",
            [
                self.flow.with_name("python"),
                "-I",
                "-m",
                "pip",
                "--isolated",
                "--disable-pip-version-check",
                "install",
                "--no-index",
                "--find-links", Path(wheel).parent, f"{wheel}[all]",
            ],
        )
        for subcommand in ("run", "inspect"):
            require(
                "--postgres"
                in self.command(
                    f"{subcommand} help", [self.flow, subcommand, "--help"]
                ),
                f"{subcommand}: missing --postgres",
            )

    @contextmanager
    def server(self, image, *, persistent=False, on_disk=False, expected_major=None,
               namespace_loopback=False, owner_private=False):
        # The server user can create the socket; the host's 0700 parent keeps it
        # private. Trust authentication is confined to this throwaway cluster.
        # With owner_private the server runs as the invoking Unix user and its
        # socket directory and endpoint are 0700, as `rflow recovery
        # --postgres-socket` owner commands require.
        self.socket.mkdir()
        self.socket.chmod(0o700 if owner_private else 0o777)
        if owner_private:
            uid, gid = os.getuid(), os.getgid()
            user = f'install -d -m 0700 -o {uid} -g {gid} "$PGDATA"; ' + (
                f"getent passwd {uid} >/dev/null || useradd --no-create-home --uid {uid} rfowner; "
            )
            runas, permissions = f"{uid}:{gid}", "-c unix_socket_permissions=0700 "
        else:
            user = 'install -d -m 0700 -o postgres -g postgres "$PGDATA"; '
            runas, permissions = "postgres", ""
        cid = self.root / "container-id"
        major = expected_postgres_major() if expected_major is None else expected_major
        # The official 18+ images moved their volume up one level. Set PGDATA
        # explicitly under the image's volume so tmpfs and restart cover it.
        volume = "/var/lib/postgresql" if major >= 18 else "/var/lib/postgresql/data"
        data = f"{volume}/rustflow"
        # A persistent cluster must survive `crash_and_reopen`, so its data
        # directory lives on the host, by default in host memory (/dev/shm)
        # rather than on its disk: the server keeps fsync on (the product
        # refuses a cluster without it), and on tmpfs an fsync costs nothing,
        # as it does for every --tmpfs cluster. On the host's disk the old
        # route's first schema install alone took 2.2-3.4 s of its fixed 5 s
        # plan exchange when idle, and failed it under the gate's concurrent
        # disk load ("PostgreSQL control exchange unacknowledged"). A fixture
        # that records disk-backed storage settings asks for `on_disk`: a
        # dedicated local docker volume.
        retained = (
            Path(tempfile.mkdtemp(prefix=f"{self.name}-", dir="/dev/shm"))
            if persistent and not on_disk else None
        )
        if retained:
            retained.chmod(0o711)  # the server's user traverses it to PGDATA
        storage = (
            ["--mount", f"type=bind,src={retained},dst={volume}"] if retained
            else [] if persistent else ["--tmpfs", volume]
        )
        try:
            self.command(
                f"start disposable PostgreSQL {major}",
                [
                    *self.docker,
                    "run",
                    "--detach",
                    "--pull=never",
                    "--network=none",
                    "--name",
                    self.name,
                    "--cidfile",
                    cid,
                    *storage,
                    "--env",
                    f"PGDATA={data}",
                    "--mount",
                    f"type=bind,src={self.socket},dst=/run/rustflow",
                    "--entrypoint=sh",
                    image,
                    "-ec",
                    user
                    + 'if [ ! -s "$PGDATA/PG_VERSION" ]; then '
                    f"gosu {runas} initdb -U postgres --auth-local=trust --auth-host=reject "
                    '-D "$PGDATA"; fi; '
                    f'exec gosu {runas} postgres -D "$PGDATA" '
                    f"-c listen_addresses={'127.0.0.1' if namespace_loopback else ''} "
                    f"{permissions}-c unix_socket_directories=/run/rustflow",
                ],
            )
            self.wait_for_server()
            version = self.sql("postgres", "SHOW server_version_num").strip()
            check_postgres_version(version, major)
            print(f"PostgreSQL fixture: image={image} expected_major={major} server_version_num={version}", flush=True)
            require(
                self.sql("postgres", "SHOW listen_addresses").strip()
                == ("127.0.0.1" if namespace_loopback else ""),
                "unexpected PostgreSQL listen scope",
            )
        except AssertionError as error:
            if cid.is_file():
                # Keep startup failures diagnosable without retaining the cluster.
                logs = self.command(
                    "disposable PostgreSQL logs",
                    [*self.docker, "logs", cid.read_text().strip()],
                )
                raise AssertionError(f"{error}\nPostgreSQL startup: {logs}") from None
            raise
        else:
            yield version
        finally:
            if cid.is_file():
                self.command(
                    "remove disposable cluster",
                    [*self.docker, "rm", "-fv", cid.read_text().strip()],
                )
            if retained:
                # The server's user owns the data directory; remove it as
                # that image's root, then the empty host directory.
                self.command(
                    "remove retained cluster data",
                    [
                        *self.docker, "run", "--rm", "--pull=never", "--network=none",
                        "--mount", f"type=bind,src={retained},dst=/retained",
                        "--entrypoint=rm", image, "-rf", "/retained/rustflow",
                    ],
                )
                retained.rmdir()

    def wait_for_server(self):
        self.command(
            "wait for socket server",
            [
                *self.docker,
                "exec",
                self.name,
                "sh",
                "-ec",
                "until pg_isready -q -h /run/rustflow -U postgres; do sleep .1; done",
            ],
        )

    def crash_and_reopen(self):
        self.command("abruptly stop disposable PostgreSQL", [*self.docker, "kill", self.name])
        self.command("reopen persistent PostgreSQL", [*self.docker, "start", self.name])
        self.wait_for_server()

    # Fixture lifecycle and administration commands wait for completion: a
    # disposable cluster's psql, pg_dump, start, readiness, logs and removal
    # are not product deadlines, and a loaded host can spend any fixed number
    # of seconds on a `docker exec` before its oracle. A dead container ends
    # each of them with an error instead.
    def admin(self, db, executable, *args):
        return self.command(
            f"{executable} ({db})",
            [
                *self.docker,
                "exec",
                self.name,
                executable,
                "-h",
                "/run/rustflow",
                "-U",
                "postgres",
                "-d",
                db,
                *args,
            ],
        )

    def sql(self, db, statement):
        return self.admin(db, "psql", "-XAt", "-v", "ON_ERROR_STOP=1", "-c", statement)

    def snapshot(self, db):
        dump = self.admin(db, "pg_dump", "--no-owner", "--no-privileges")
        # Patched PostgreSQL 16 versions can emit fresh random psql restrict keys.
        return tuple(
            line
            for line in dump.splitlines()
            if not line.startswith(("\\restrict ", "\\unrestrict "))
        )

    def flow_env(self, db, *, address=None):
        if address is None:
            directory = str(self.socket).replace("\\", "\\\\").replace("'", "\\'")
            address = f"host='{directory}'"
        return {
            **self.env,
            DSN: f"{address} dbname={db} user=postgres password={self.secret}",
        }

    def run_args(self, source):
        return [self.flow, "run", source, "--postgres", "--workers", "2"]

    def inspect(self, db, cwd, expected, retained):
        # Force SQL read-only mode server-side as well as comparing durable state.
        # Change only a database connection default, excluded from the dump.
        self.sql(
            "postgres", f"ALTER DATABASE {db} SET default_transaction_read_only = on"
        )
        require(
            self.sql(db, "SHOW transaction_read_only").strip() == "on",
            "read-only inspection precondition not met",
        )
        output = self.command(
            "source-free inspect",
            [self.flow, "inspect", "--postgres"],
            cwd=cwd,
            env=self.flow_env(db),
        )
        check_report(output, expected)
        require(
            self.snapshot(db) == retained, "inspect modified logical database state"
        )


def check_overlap(journey):
    db = "overlap"
    journey.sql("postgres", f"CREATE DATABASE {db}")
    cwd, source, _ = case(journey.root, FIXTURES / "overlap.py")
    dag = source.read_text()
    # Keep the G1 rendezvous and scalar dependencies. Gate completion on the
    # observer so it can sample the DB while *both* bodies are still active.
    needle = "    while not Path(peer).exists():"
    imports = "from pathlib import Path\n"
    require(dag.count(needle) == 1, "shared overlap fixture changed")
    require(dag.count(imports) == 1, "shared overlap fixture imports changed")
    source.write_text(
        dag.replace(imports, "import os\n" + imports, 1).replace(
            needle,
            # A task inherits the worker's environment unchanged, including
            # the user's own engine setting; RustFlow does not filter it.
            f"    if {DSN!r} not in os.environ:\n"
            '        Path("environment-dropped.effect").touch()\n'
            '        raise RuntimeError("the worker environment did not reach a task")\n'
            '    while not (Path(peer).exists() and Path("sessions.checked").exists()):',
        )
        + f"""

@task(inputs={{"total": "combine"}})
def minimum(total):
    if type(total) is not int or total != 42:
        raise ValueError("wrong dependent result")
    return {MIN_INT}


@task(inputs={{"low": "minimum"}})
def maximum(low):
    if type(low) is not int or low != {MIN_INT}:
        raise ValueError("signed integer changed")
    return {MAX_INT}
"""
    )
    expected = {
        "flag": ("succeeded", False),
        "empty": ("succeeded", None),
        "combine": ("succeeded", 42),
        "minimum": ("succeeded", MIN_INT),
        "maximum": ("succeeded", MAX_INT),
    }
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(
            journey.command,
            "two-worker run",
            journey.run_args(source),
            cwd=cwd,
            env=journey.flow_env(db),
        )
        gate = cwd / "sessions.checked"
        try:
            # Bounded by the run: the fixture's own rendezvous detects a
            # serialized pair, and its failure ends the run.
            wait_until(
                lambda: all((cwd / f"{task}.entered").is_file() for task in ("flag", "empty")),
                "both task markers",
                future,
            )
            peers = journey.sql(
                db,
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname=current_database() AND pid<>pg_backend_pid() "
                "AND backend_type='client backend' AND client_addr IS NULL",
            )
            # The engine's one worker serves both slots over its own
            # deployment session (the old route held a coordinator session
            # and one session per worker).
            require(int(peers) >= 1, "expected the worker's DB session")
        finally:
            gate.touch()
        tasks = check_report(future.result(), expected)
    # Two slots of one engine worker ran the two bodies at the same time.
    rows = json.loads(journey.sql(db, """
        SELECT json_object_agg(task, json_build_array(worker_incarnation, started_at_ms,
                                                     ended_at_ms))
        FROM flow_native_v2.attempt WHERE task IN ('flag', 'empty')
    """))
    require(
        rows["flag"][0] == rows["empty"][0]
        and rows["flag"][1] < rows["empty"][2] and rows["empty"][1] < rows["flag"][2],
        f"the two bodies did not overlap on the run's worker: {rows}",
    )
    del tasks
    require(
        not (cwd / "environment-dropped.effect").exists(),
        "the worker environment did not reach a task",
    )
    require(
        journey.sql(
            db,
            "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() "
            "AND pid<>pg_backend_pid()",
        ).strip()
        == "0",
        "worker or coordinator DB session survived run exit",
    )
    retained = journey.snapshot(db)
    source.unlink()
    journey.inspect(db, journey.root, expected, retained)


def check_failure(journey):
    db = "failure"
    journey.sql("postgres", f"CREATE DATABASE {db}")
    cwd, source, _ = case(journey.root, FIXTURES / "failure.py")
    run = journey.run_args(source)
    expected = {
        "upstream": ("succeeded", 7),
        "fails": ("failed", NO_VALUE),
        "blocked": ("blocked", NO_VALUE),
        "independent": ("succeeded", -9),
    }
    env = journey.flow_env(db)
    first = journey.command("failing run", run, cwd=cwd, env=env, code=1)
    check_report(first, expected)
    first_run = json.loads(first)["run"]
    effects = cwd / "effects.txt"
    initial = effects.read_bytes()
    require(
        sorted(initial.splitlines()) == [b"fails:7", b"independent"],
        "wrong task executions",
    )
    retained = journey.snapshot(db)
    check_postgres_failure_retention(journey, db, cwd, env, {"fails": "Error"}, retained)
    source.unlink()
    journey.inspect(db, cwd, expected, retained)
    journey.sql("postgres", f"ALTER DATABASE {db} RESET default_transaction_read_only")
    require(effects.read_bytes() == initial, "inspect repeated task effects")
    shutil.copyfile(FIXTURES / "failure.py", source)
    # A deployment holds any number of runs (stage 2): the same plan submitted
    # again is a second run; the first run's report is unchanged.
    second = journey.command("same database second run", run, cwd=cwd, env=env, code=1)
    check_report(second, expected)
    require(json.loads(second)["run"] != first_run, "the second run reused the first run")
    require(
        sorted(effects.read_bytes().splitlines()) == sorted([b"fails:7", b"independent"] * 2),
        "the second run did not execute each runnable body once",
    )
    require(not (cwd / "blocked.effect").exists(), "blocked task executed")
    retained = journey.snapshot(db)
    journey.command("ambiguous inspect", [journey.flow, "inspect", "--postgres"], cwd=cwd,
                    env=env, code=2, error="ENGINE_RUN_REQUIRED")
    stdout = journey.command(
        "first-run inspect", [journey.flow, "inspect", "--run-id", first_run, "--postgres"],
        cwd=cwd, env=env,
    )
    require(json.loads(stdout) == json.loads(first), "the second run changed the first run")
    require(journey.snapshot(db) == retained, "inspect modified logical database state")


def check_postgres_failure_retention(journey, db, cwd, env, expected, retained=None, *,
                                    source=()):
    """The exception survives only as the redacted attempt failure message.

    `source` names sentinels of the task source itself, which an execution
    engine plan document retains by design (D8)."""
    from failure_retention import (
        check_attempt_failures, check_postgres_retention, failure_message,
    )

    retained = journey.snapshot(db) if retained is None else retained
    # Search bytea values too: pg_dump writes them as hex.
    kept = [token for token in journey.sentinels if token not in source]
    tokens = [*kept, *(token.encode().hex() for token in kept)]
    require(
        not any(token in line for line in retained for token in tokens),
        "task output, a secret or credential-shaped exception text was retained",
    )
    # Both schemas serve the attempt history (the engine's through the
    # shared v2 reader, for a deployment's only run).
    attempts = journey.command(
        "attempt inspect", [journey.flow, "inspect", "--attempts", "--postgres"],
        cwd=cwd, env=env,
    )
    counts = check_attempt_failures(attempts, expected)
    messages = {failure_message(kind) for kind in expected.values()}
    require(
        check_postgres_retention(retained, messages) == sum(counts.values()),
        "the failure messages were not retained exactly once per attempt",
    )
    require(journey.snapshot(db) == retained, "attempt inspection wrote to the run")


def check_bad_endpoint(journey):
    db = "preflight"
    journey.sql("postgres", f"CREATE DATABASE {db}")
    before = journey.snapshot(db)
    control = journey.root / "preflight"
    control.mkdir()
    cwd, source, _ = case(control, FIXTURES / "failure.py")
    # Trap unintended TCP connection attempts without passing the CLI any user
    # database or internet address. This socket never speaks PostgreSQL.
    with socket.socket() as trap:
        trap.bind(("127.0.0.1", 0))
        trap.listen(2)
        port = trap.getsockname()[1]
        env = journey.flow_env(db, address=f"host=127.0.0.1 port={port}")
        journey.command(
            "non-Unix run refusal",
            journey.run_args(source),
            cwd=cwd,
            env=env,
            code=2,
            trap=trap,
        )
        journey.command(
            "non-Unix inspect refusal",
            [journey.flow, "inspect", "--postgres"],
            cwd=cwd,
            env=env,
            code=2,
            trap=trap,
        )
    # A URL whose TLS mode could fall back to plain text is refused before
    # any connection, even for the correct local socket directory.
    address = quote(str(journey.socket), safe="")
    url = f"postgresql://postgres:{journey.secret}@{address}/{db}"
    journey.command(
        "socket URL with a plain-text fallback refusal",
        journey.run_args(source),
        cwd=cwd,
        env={**journey.env, DSN: url + "?sslmode=prefer"},
        code=2,
        error="sslmode=prefer",
    )
    require(journey.snapshot(db) == before, "invalid endpoint changed database state")
    require(
        list(cwd.iterdir()) == [source], "invalid endpoint left task or local state"
    )
    check_socket_url(journey)


def check_socket_url(journey):
    """Execution-engine commands take a postgresql:// URL naming the socket
    directory (stage 4): it reaches the same server as the keyword DSN."""
    db = "socket_url"
    journey.sql("postgres", f"CREATE DATABASE {db}")
    control = journey.root / db
    control.mkdir()
    cwd, source, _ = case(control, FIXTURES / "failure.py")
    address = quote(str(journey.socket), safe="")
    env = {**journey.env, DSN: f"postgresql://postgres:{journey.secret}@{address}/{db}"}
    stdout = journey.command("socket URL run", journey.run_args(source), cwd=cwd, env=env, code=1)
    check_report(stdout, {
        "upstream": ("succeeded", 7),
        "fails": ("failed", NO_VALUE),
        "blocked": ("blocked", NO_VALUE),
        "independent": ("succeeded", -9),
    })
    run = json.loads(stdout)["run"]
    require(run in journey.sql(db, "SELECT run FROM flow_native_v2.run"),
            "the URL run is not in the named database")
    keyword = journey.command("keyword DSN inspect", [journey.flow, "inspect", "--postgres"],
                              cwd=cwd, env=journey.flow_env(db))
    require(json.loads(keyword) == json.loads(stdout), "the URL and keyword DSN differ")


def check_scalar_renewal(journey):
    from ordinary_renewal import SCALAR, now_ms, wait_for

    db = "scalar_renewal"
    journey.sql("postgres", f"CREATE DATABASE {db}")
    cwd = journey.root / db
    cwd.mkdir()
    source = cwd / "dag.py"
    source.write_text(
        SCALAR.replace("@task(deadline_at_ms={cutoff})", "@task")
        .replace("{{", "{")
        .replace("}}", "}")
        + """
@task
def independent():
    # Rendezvous expiry, not a time budget: a serialized producer cannot
    # enter until this body ends, so the expiry is what turns that
    # serialization (the behaviour under test) into a failure instead of a
    # hang. The marker lets the test fail at once instead of waiting on the run.
    from time import monotonic

    until = monotonic() + 8
    while not Path("body.entered").exists():
        if monotonic() >= until:
            Path("independent.failed").touch()
            raise RuntimeError("producer did not overlap")
        sleep(0.02)
    Path("independent.entered").touch()
    return -7
""",
        encoding="utf-8",
    )
    env = journey.flow_env(db)
    # The execution engine renews a 15 s lease (DESIGN.md 4.4); both slots
    # belong to the one engine worker of the run.
    query = """
        SELECT id, epoch, lease_until_ms, worker_incarnation FROM flow_native_v2.attempt
        WHERE task = 'producer'
    """
    run = journey.run_args(source)
    with subprocess.Popen(run, cwd=cwd, env=env, stdout=subprocess.PIPE) as proc:
        try:
            wait_for((cwd / "body.entered").exists, proc, "producer entry")
            attempt, epoch, original, worker = journey.sql(db, query).strip().split("|")
            require(epoch == "1", "expected one original attempt")
            def overlapped():
                require(not (cwd / "independent.failed").exists(), "producer did not overlap")
                return (cwd / "independent.entered").exists()

            wait_for(overlapped, proc, "parallel branch")
            require(
                journey.sql(db, """
                    SELECT worker_incarnation FROM flow_native_v2.attempt
                    WHERE task = 'independent'
                """).strip() == worker,
                "the parallel branch did not run on a second slot of the same worker",
            )
            wait_for(lambda: now_ms() > int(original) + 100, proc, "first lease expiry")
            renewed = journey.sql(db, query).strip().split("|")
            require(
                renewed[:2] == [attempt, epoch]
                and renewed[3] == worker and int(renewed[2]) > now_ms(),
                "original attempt did not retain authority beyond its first lease",
            )
            (cwd / "release").touch()
            stdout, _ = proc.communicate()
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.communicate()
    require(proc.returncode == 0, "renewable scalar run failed")
    expected = {
        "producer": ("succeeded", False), "consumer": ("succeeded", None),
        "independent": ("succeeded", -7),
    }
    result = check_report(stdout, expected)
    accepted = "SELECT task, commit_id FROM flow_native_v2.acceptance ORDER BY task"
    workers = "SELECT count(*) FROM flow_native_v2.worker"
    before = journey.sql(db, accepted)
    worker_count = journey.sql(db, workers)
    resumed = journey.command("resume renewed scalar DAG", [
        journey.flow, "resume", source, "--postgres", "--workers", "2",
    ], cwd=cwd, env=env)
    require(check_report(resumed, expected) == result, "resume changed accepted results")
    require(
        journey.sql(db, accepted) == before
        and (cwd / "body.entered").read_bytes() == b"entered\n",
        "resume repeated a body or replaced its commit",
    )
    require(journey.sql(db, workers) == worker_count,
            "completed scalar resume registered a worker")


def _exact_bytes(stream, length):
    payload = bytearray()
    while len(payload) < length:
        part = stream.recv(length - len(payload))
        if not part:
            raise EOFError
        payload.extend(part)
    return bytes(payload)


class _Retirement:
    """Whether a selected session's client closed after the withheld reply."""

    def __init__(self):
        self.closed = Event()
        self.senders = []

    def wait(self):
        """Wait until every selected session seen so far has ended its
        requests (its client closed or failed), then report whether one closed
        after the reply was withheld. Call it once the client has exited."""
        for sender in list(self.senders):
            sender.join()
        return self.closed.is_set()


@contextmanager
def _hold_worker_commit_ready(journey, role, *, route="scalar", commit_number=2,
                              before_reply=None, withhold=True, idle_timeout=15):
    """Intercept one idle ReadyForQuery on the selected native worker session."""
    ready = Event()
    retired = _Retirement()
    done = Event()
    directory = socket_directory(journey, f"proxy-{role}-")
    address = directory / journey.socket_file.name

    def exchange(client):
        with client, socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as upstream:
            client.settimeout(idle_timeout)
            upstream.settimeout(idle_timeout)
            upstream.connect(str(journey.socket_file))
            header = _exact_bytes(client, 4)
            length = int.from_bytes(header, "big")
            require(8 <= length <= 8192, "unexpected Unix-socket startup size")
            startup = _exact_bytes(client, length - 4)
            selected = f"application_name\0rustflow-{route}-{role}\0".encode() in startup
            if not selected:
                # Relay other sessions without an idle limit: the runner keeps
                # its command, acceptance and readback sessions idle for a whole
                # body, which can exceed the fault window. Cutting them would
                # inject an unintended connection fault; they end at runner exit.
                client.settimeout(None)
                upstream.settimeout(None)
            upstream.sendall(header + startup)

            def requests():
                try:
                    while True:
                        try:
                            data = client.recv(65536)
                        except ConnectionResetError:
                            # The client closed with relayed reply frames
                            # still unread (e.g. ReadyForQuery after an
                            # ErrorResponse). That ends the session too.
                            data = b""
                        if not data:
                            break
                        upstream.sendall(data)
                    if selected and ready.is_set():
                        retired.closed.set()
                except (OSError, EOFError):
                    pass
                finally:
                    try:
                        upstream.shutdown(socket.SHUT_WR)
                    except OSError:
                        pass

            sender = Thread(target=requests)
            sender.start()
            if selected:
                retired.senders.append(sender)
            commits = 0
            try:
                while True:
                    frame = _exact_bytes(upstream, 5)
                    length = int.from_bytes(frame[1:], "big")
                    require(4 <= length <= 8 * 1024 * 1024, "unexpected PostgreSQL frame size")
                    payload = _exact_bytes(upstream, length - 4)
                    if selected and frame[:1] == b"C" and payload == b"COMMIT\0":
                        commits += 1
                    if (selected and commits == commit_number and frame[:1] == b"Z"
                            and payload == b"I" and not ready.is_set()):
                        if before_reply is not None:
                            before_reply()
                        ready.set()
                        if withhold:
                            # Hold the reply until the context exits.
                            done.wait()
                            break
                    client.sendall(frame + payload)
            except (EOFError, BrokenPipeError, ConnectionResetError):
                pass
            finally:
                try:
                    client.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
                sender.join()

    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as listener, \
            ThreadPoolExecutor(max_workers=8) as peers:
        listener.bind(str(address))
        listener.listen(8)
        listener.settimeout(0.1)
        futures = []

        def accept():
            while not done.is_set():
                try:
                    client, _ = listener.accept()
                except TimeoutError:
                    continue
                futures.append(peers.submit(exchange, client))

        thread = Thread(target=accept)
        thread.start()
        try:
            yield directory, ready, retired
        finally:
            done.set()
            thread.join()
            for future in futures:
                future.result()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="preview wheel outside this checkout")
    parser.add_argument(
        "--image", default=POSTGRES_IMAGE, help="cached PostgreSQL Docker image"
    )
    parser.add_argument("--renewal", action="store_true", help="exercise renewable scalar execution and acceptance ACK loss")
    args = parser.parse_args()
    wheel = args.wheel.resolve()
    if sys.platform != "linux" or sys.implementation.name != "cpython":
        parser.error("use a Linux CPython interpreter compatible with the wheel")
    if wheel.suffix != ".whl" or not wheel.is_file() or wheel.is_relative_to(ROOT):
        parser.error("provide an existing .whl file outside this checkout")
    docker = shutil.which("docker")
    if docker is None:
        parser.error("Docker with a cached PostgreSQL 16 image is required")

    try:
        with tempfile.TemporaryDirectory(prefix="rf-pg-") as temporary:
            root = Path(temporary).resolve()
            require(not root.is_relative_to(ROOT), "set TMPDIR outside the checkout")
            journey = Journey(root, Path(docker).resolve())
            require(
                len(os.fsencode(journey.socket_file)) < 108,
                "set TMPDIR to a shorter path for Unix sockets",
            )
            journey.install(wheel)
            with journey.server(args.image) as version:
                if args.renewal:
                    # Plain plans run on the execution engine. The acceptance
                    # ACK, renewal ACK and start-capacity faults are internal
                    # to the old PostgreSQL scalar route's sessions, which only
                    # legacy-facet plans still reach (stage 5); the engine's
                    # lost-reply and backend-loss cases are
                    # ordinary_fault_boundaries --backend-loss and the
                    # flow-engine fault corpus.
                    check_scalar_renewal(journey)
                else:
                    check_bad_endpoint(journey)
                    check_overlap(journey)
                    check_failure(journey)
    except (AssertionError, OSError, ValueError) as error:
        print(f"FAIL installed PostgreSQL preview: {error}", file=sys.stderr)
        return 1
    print(f"PASS installed PostgreSQL preview (server_version_num={version}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
