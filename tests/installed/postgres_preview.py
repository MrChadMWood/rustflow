"""Exercise a composed preview wheel on a disposable, socket-only PostgreSQL 16."""

import argparse
import os
import secrets
import select
import shutil
import socket
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from time import monotonic, sleep
from urllib.parse import quote

from local_preview import (
    FIXTURES,
    NO_VALUE,
    ROOT,
    SENTINELS,
    case,
    check_report,
    require,
)
from preview_matrix import POSTGRES_IMAGE, check_postgres_version, expected_postgres_major

DSN = "RUSTFLOW_POSTGRES_DSN"
MIN_INT = -(2**63)
MAX_INT = 2**63 - 1


class Journey:
    def __init__(self, root, docker):
        self.root = root
        self.env = {
            "PATH": os.defpath,
            "HOME": str(root),
            "TMPDIR": str(root),
            "LANG": "C.UTF-8",
        }
        self.docker = [docker, "--host=unix:///var/run/docker.sock"]
        self.secret = "G2_DSN_" + secrets.token_hex(16)
        self.sentinels = (*SENTINELS, self.secret)
        self.socket = root / "sock"
        self.name = root.name
        self.flow = root / "venv/bin/flow"

    def command(
        self, label, args, *, cwd=None, env=None, code=0, timeout=120, error=None
    ):
        result = subprocess.run(
            args,
            cwd=cwd or self.root,
            env=self.env if env is None else env,
            capture_output=True,
            timeout=timeout,
            check=False,
        )
        stdout, stderr = (
            data.decode("utf-8", errors="replace")
            for data in (result.stdout, result.stderr)
        )
        # Do not include leaks in this runner's own diagnostics, even on failure.
        require(
            not any(token in stdout or token in stderr for token in self.sentinels),
            f"{label}: secret or task-output sentinel leaked",
        )
        require(
            result.returncode == code,
            f"{label}: expected exit {code}, got {result.returncode}\n"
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
                wheel,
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
    def server(self, image, *, persistent=False, expected_major=None, namespace_loopback=False):
        # The server user can create the socket; the host's 0700 parent keeps it
        # private. Trust authentication is confined to this throwaway cluster.
        self.socket.mkdir()
        self.socket.chmod(0o777)
        cid = self.root / "container-id"
        major = expected_postgres_major() if expected_major is None else expected_major
        # The official 18+ images moved their volume up one level. Set PGDATA
        # explicitly under the image's volume so tmpfs and restart cover it.
        volume = "/var/lib/postgresql" if major >= 18 else "/var/lib/postgresql/data"
        data = f"{volume}/rustflow"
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
                    *([] if persistent else ["--tmpfs", volume]),
                    "--env",
                    f"PGDATA={data}",
                    "--mount",
                    f"type=bind,src={self.socket},dst=/run/rustflow",
                    "--entrypoint=sh",
                    image,
                    "-ec",
                    'install -d -m 0700 -o postgres -g postgres "$PGDATA"; '
                    'if [ ! -s "$PGDATA/PG_VERSION" ]; then '
                    'gosu postgres initdb --auth-local=trust --auth-host=reject -D "$PGDATA"; fi; '
                    'exec gosu postgres postgres -D "$PGDATA" '
                    f"-c listen_addresses={'127.0.0.1' if namespace_loopback else ''} "
                    "-c unix_socket_directories=/run/rustflow",
                ],
                timeout=45,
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
        except (AssertionError, subprocess.TimeoutExpired) as error:
            if cid.is_file():
                # Keep startup failures diagnosable without retaining the cluster.
                logs = self.command(
                    "disposable PostgreSQL logs",
                    [*self.docker, "logs", cid.read_text().strip()],
                    timeout=10,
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
                    timeout=30,
                )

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
            timeout=45,
        )

    def crash_and_reopen(self):
        self.command("abruptly stop disposable PostgreSQL", [*self.docker, "kill", self.name])
        self.command("reopen persistent PostgreSQL", [*self.docker, "start", self.name])
        self.wait_for_server()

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
            timeout=10,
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
            f"    if {DSN!r} in os.environ:\n"
            '        Path("dsn-inherited.effect").touch()\n'
            '        raise RuntimeError("database setting reached a task")\n'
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
            timeout=45,
        )
        gate = cwd / "sessions.checked"
        try:
            deadline = monotonic() + 15
            while not all(
                (cwd / f"{task}.entered").is_file() for task in ("flag", "empty")
            ):
                if future.done():
                    future.result()  # Surface safe diagnostics before timeout.
                    raise AssertionError("run finished without both task markers")
                require(monotonic() < deadline, "two tasks did not rendezvous")
                sleep(0.02)
            peers = journey.sql(
                db,
                "SELECT count(*) FROM pg_stat_activity "
                "WHERE datname=current_database() AND pid<>pg_backend_pid() "
                "AND backend_type='client backend' AND client_addr IS NULL",
            )
            # The coordinator retains its session while the two independent
            # worker sessions are waiting for their task results.
            require(int(peers) >= 3, "expected coordinator and two worker DB sessions")
        finally:
            gate.touch()
        tasks = check_report(future.result(), expected)
    workers = [tasks[task].get("worker") for task in ("flag", "empty")]
    require(
        all(workers) and workers[0] != workers[1],
        "different worker identities required",
    )
    require(
        not (cwd / "dsn-inherited.effect").exists(), "DSN reached worker environment"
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
    check_report(
        journey.command("failing run", run, cwd=cwd, env=env, code=1), expected
    )
    effects = cwd / "effects.txt"
    initial = effects.read_bytes()
    require(
        sorted(initial.splitlines()) == [b"fails:7", b"independent"],
        "wrong task executions",
    )
    retained = journey.snapshot(db)
    # Keep valid source for the refused run; a missing source could mask a bug.
    journey.command("same database rerun", run, cwd=cwd, env=env, code=2)
    require(journey.snapshot(db) == retained, "rerun modified an existing database")
    source.unlink()
    journey.inspect(db, cwd, expected, retained)
    require(effects.read_bytes() == initial, "rerun or inspect repeated task effects")
    require(not (cwd / "blocked.effect").exists(), "blocked task executed")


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
            timeout=10,
        )
        journey.command(
            "non-Unix inspect refusal",
            [journey.flow, "inspect", "--postgres"],
            cwd=cwd,
            env=env,
            code=2,
            timeout=10,
        )
        require(
            not select.select([trap], [], [], 0)[0], "invalid endpoint attempted TCP"
        )
    # A URL encoding the correct *local* endpoint still isn't keyword syntax.
    address = quote(str(journey.socket), safe="")
    url = f"postgresql://postgres:{journey.secret}@{address}/{db}"
    journey.command(
        "socket URL refusal",
        journey.run_args(source),
        cwd=cwd,
        env={**journey.env, DSN: url},
        code=2,
    )
    require(journey.snapshot(db) == before, "invalid endpoint changed database state")
    require(
        list(cwd.iterdir()) == [source], "invalid endpoint left task or local state"
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path, help="preview wheel outside this checkout")
    parser.add_argument(
        "--image", default=POSTGRES_IMAGE, help="cached PostgreSQL Docker image"
    )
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
            require(
                len(os.fsencode(root / "sock/.s.PGSQL.5432")) < 108,
                "set TMPDIR to a shorter path for Unix sockets",
            )
            journey = Journey(root, Path(docker).resolve())
            journey.install(wheel)
            with journey.server(args.image) as version:
                check_bad_endpoint(journey)
                check_overlap(journey)
                check_failure(journey)
    except (AssertionError, OSError, ValueError, subprocess.TimeoutExpired) as error:
        print(f"FAIL installed PostgreSQL preview: {error}", file=sys.stderr)
        return 1
    print(f"PASS installed PostgreSQL preview (server_version_num={version}): {wheel}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
