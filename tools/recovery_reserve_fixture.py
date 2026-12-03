"""Plan a disposable stock PostgreSQL 16 recovery-reserve fixture offline."""

import argparse
import json
import os
import re
import secrets
import selectors
import shutil
import signal
import subprocess
import tempfile
from contextlib import contextmanager
from pathlib import Path
from time import monotonic


IMAGE = "postgres:16.4"
SERVER_VERSION = 160004
DATABASE = "postgres"
SOCKET = "/fixture/socket"
PGDATA = "/var/lib/postgresql/data/reserve"
STEP_TIMEOUT = 10
MARKER = b"__fixture_sqlstate__ "
CONTROL_SLOTS = 1
RECOVERY_SLOTS = 2
ADMIN_SLOTS = 1
RESERVED_DENIAL = (
    'remaining connection slots are reserved for roles with privileges of the '
    '"pg_use_reserved_connections" role'
)


def build_plan(ordinary_slots):
    if not 2 <= ordinary_slots <= 12:
        raise ValueError("ordinary slots must be 2–12 (one producer plus ordinary holders)")
    reserved = CONTROL_SLOTS + RECOVERY_SLOTS
    connections = ordinary_slots + reserved + ADMIN_SLOTS
    # Names and SQL are fixed fixture inputs, not a production role generator.
    # The overflow role gets a preflight start, then one expected rejection.
    roles = {
        "producer": ("fixture_producer", "ordinary", 1, 1),
        "holder": ("fixture_holder", "ordinary", ordinary_slots - 1, ordinary_slots - 1),
        "overflow": ("fixture_overflow", "ordinary", 1, 2),
        "control": ("fixture_control", "control", 1, 1),
        "discovery": ("fixture_discovery", "recovery", 1, 1),
        "replay": ("fixture_replay", "recovery", 1, 1),
        "admin": ("postgres", "admin", None, 2),
    }
    steps = []

    def open_session(session, role):
        steps.extend([
            {"open": session, "role": role},
            {"sql": session, "statement": "SELECT session_user = current_user AND session_user = "
             f"'{roles[role][0]}';", "expect": "t"},
        ])

    def sql(session, statement, expect=None, *, sqlstate=None):
        step = {"sql": session, "statement": statement}
        if expect is not None:
            step["expect"] = expect
        if sqlstate is not None:
            step["sqlstate"] = sqlstate
        steps.append(step)

    open_session("overflow-preflight", "overflow")
    steps.append({"close": "overflow-preflight"})
    open_session("producer", "producer")
    for i in range(1, ordinary_slots):
        open_session(f"ordinary-{i}", "holder")
    sql("producer", "BEGIN;", sqlstate="00000")
    sql("producer", "INSERT INTO reserve_fixture.inventory VALUES ('task-1', 'commit-1');", sqlstate="00000")
    sql("producer", "INSERT INTO reserve_fixture.receipt VALUES ('task-1', 'commit-1', 'version-1', 'accepted');",
        sqlstate="00000")
    sql("producer", "COMMIT;", sqlstate="00000")
    open_session("control", "control")
    steps.append({"deny_open": "extra-ordinary", "role": "overflow", "sqlstate": "53300",
                  "diagnostic": RESERVED_DENIAL})
    # Keep all ordinary and control sessions held through both independent
    # recovery operations and the admin check. No session-absence oracle.
    open_session("discovery", "discovery")
    open_session("replay", "replay")
    open_session("admin-observe", "admin")
    sql("producer", "SELECT 1 FROM reserve_fixture.receipt;", sqlstate="42501")
    sql("discovery", "SELECT commit_key FROM reserve_fixture.inventory WHERE invocation = 'task-1';", "commit-1")
    sql("discovery", "SELECT disposition FROM reserve_fixture.receipt;", sqlstate="42501")
    sql("replay", "SELECT disposition || ':' || version_ref FROM reserve_fixture.receipt "
        "WHERE invocation = 'task-1' AND commit_key = 'commit-1';", "accepted:version-1")
    sql("replay", "UPDATE reserve_fixture.receipt SET disposition = 'rewritten';", sqlstate="42501")
    sql("replay", "SELECT commit_key FROM reserve_fixture.inventory;", sqlstate="42501")
    sql("control", "SELECT 1;", "1")
    sql("admin-observe", "SELECT current_setting('server_version_num') || ':' || "
        "current_setting('max_connections') || ':' || current_setting('reserved_connections') || ':' || "
        "current_setting('superuser_reserved_connections');", f"{SERVER_VERSION}:{connections}:{reserved}:{ADMIN_SLOTS}")
    sql("admin-observe", "SELECT count(*) FROM pg_stat_activity WHERE backend_type = 'client backend' AND usename IN "
        "('fixture_producer', 'fixture_holder', 'fixture_control', 'fixture_discovery', 'fixture_replay', 'postgres');",
        str(connections))
    for session in ("producer", *(f"ordinary-{i}" for i in range(1, ordinary_slots))):
        sql(session, "SELECT 1;", "1")
    for session in ("admin-observe", "replay", "discovery", "control",
                    *(f"ordinary-{i}" for i in reversed(range(1, ordinary_slots))), "producer"):
        steps.append({"close": session})

    return {
        "image": IMAGE,
        "server_version_num": SERVER_VERSION,
        "database": DATABASE,
        "socket": SOCKET,
        "container": {"network": "none", "cpus": 1, "memory_mib": 320, "pgdata_tmpfs_mib": 128,
                      "pull": "never"},
        "settings": {"max_connections": connections, "reserved_connections": reserved,
                     "superuser_reserved_connections": ADMIN_SLOTS, "listen_addresses": "",
                     "password_encryption": "scram-sha-256", "fsync": "on", "synchronous_commit": "on"},
        "lanes": {"ordinary": ordinary_slots, "control": CONTROL_SLOTS,
                  "recovery": RECOVERY_SLOTS, "admin": ADMIN_SLOTS},
        "roles": {key: {"name": name, "lane": lane, "connection_limit": limit,
                        "fixture_start_attempts": starts}
                  for key, (name, lane, limit, starts) in roles.items()},
        "hba": ["local postgres postgres peer",
                "local postgres " + ",".join(role[0] for role in roles.values() if role[1] != "admin")
                + " scram-sha-256", "local all all reject", "host all all all reject"],
        "setup_role": "admin",
        "setup": setup_sql(roles),
        "steps": steps,
    }


def setup_sql(roles):
    """Render fixed SQL with psql variables for locally generated fixture secrets."""
    statements = ["REVOKE CONNECT, TEMP ON DATABASE postgres FROM PUBLIC;",
                  "REVOKE CREATE ON SCHEMA public FROM PUBLIC;",
                  "CREATE SCHEMA reserve_fixture;",
                  "CREATE TABLE reserve_fixture.inventory (invocation text PRIMARY KEY, commit_key text NOT NULL);",
                  "CREATE TABLE reserve_fixture.receipt (invocation text PRIMARY KEY, commit_key text NOT NULL, "
                  "version_ref text NOT NULL, disposition text NOT NULL);"]
    for key, (name, lane, limit, _) in roles.items():
        if key == "admin":
            continue
        statements.extend([
            f"CREATE ROLE {name} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION "
            f"NOBYPASSRLS CONNECTION LIMIT {limit} PASSWORD :'{key}_secret';",
            f"GRANT CONNECT ON DATABASE postgres TO {name};",
        ])
        if lane in ("control", "recovery"):
            statements.append(f"GRANT pg_use_reserved_connections TO {name};")
    statements.extend([
        "GRANT USAGE ON SCHEMA reserve_fixture TO fixture_producer, fixture_discovery, fixture_replay;",
        "GRANT INSERT ON reserve_fixture.inventory, reserve_fixture.receipt TO fixture_producer;",
        "GRANT SELECT ON reserve_fixture.inventory TO fixture_discovery;",
        "GRANT SELECT ON reserve_fixture.receipt TO fixture_replay;",
    ])
    return statements


class SessionExit(ValueError):
    def __init__(self, status, stderr):
        super().__init__(f"fixture psql exited before its SQL acknowledgement (exit {status})")
        self.status = status
        self.stderr = stderr


class Psql:
    def __init__(self, command, *, env=None):
        self.stderr = tempfile.TemporaryFile()
        try:
            self.process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                            stderr=self.stderr, env=env)
        except BaseException:
            self.stderr.close()
            raise

    def exchange(self, sql):
        proc = self.process
        try:
            proc.stdin.write(f"{sql}\n\\echo {MARKER.decode()}:SQLSTATE\n".encode())
            proc.stdin.flush()
        except BrokenPipeError:
            pass  # Read the exit and bounded startup diagnostic below.
        buffer = b""
        deadline = monotonic() + STEP_TIMEOUT
        with selectors.DefaultSelector() as selector:
            selector.register(proc.stdout, selectors.EVENT_READ)
            while monotonic() < deadline and selector.select(max(0, deadline - monotonic())):
                data = os.read(proc.stdout.fileno(), 4096)
                if not data:
                    status = proc.wait(timeout=max(0, deadline - monotonic()))
                    self.stderr.seek(0)
                    raise SessionExit(status, self.stderr.read(8192).decode(errors="replace"))
                buffer += data
                if len(buffer) > 4096:
                    raise ValueError("fixture SQL acknowledgement exceeded its output bound")
                match = re.search(rb"(?m)^" + MARKER + rb"([0-9A-Z]{5})\n$", buffer)
                if match:
                    return match[1].decode(), buffer[:match.start()].decode().rstrip("\n")
        raise TimeoutError("fixture SQL acknowledgement timed out")

    def finish(self):
        self.process.stdin.close()
        if self.process.wait(timeout=STEP_TIMEOUT):
            raise ValueError("fixture psql did not exit cleanly")

    def reap(self):
        try:
            if self.process.poll() is None:
                self.process.kill()
            self.process.wait(timeout=STEP_TIMEOUT)
        finally:
            # Broken pipes are possible after a refused startup.
            try:
                self.process.stdin.close()
            except BrokenPipeError:
                pass
            self.process.stdout.close()
            self.stderr.close()


def check_denied(client, step):
    try:
        client.exchange("SELECT 1;")
    except SessionExit as error:
        # psql exits 2 on startup/refused connection and libpq surfaces the
        # server's diagnostic, not its structured startup SQLSTATE.
        if error.status == 2 and re.search(r"FATAL:\s+" + re.escape(step["diagnostic"]) + r"\s*$", error.stderr):
            return
        raise ValueError("extra ordinary startup did not reach the reserved-band denial") from error
    raise ValueError("extra ordinary startup was not denied")


def execute_steps(plan, open_psql, defer):
    sessions = {}
    for step in plan["steps"]:
        if "open" in step or "deny_open" in step:
            client = open_psql(step["role"])
            defer(client.reap)
            if "deny_open" in step:
                check_denied(client, step)
                print(f"{step['deny_open']}: reserved-band startup refusal confirmed", flush=True)
            else:
                sessions[step["open"]] = client
        elif "close" in step:
            sessions.pop(step["close"]).finish()
        else:
            state, output = sessions[step["sql"]].exchange(step["statement"])
            if (state, output) != (step.get("sqlstate", "00000"), step.get("expect", "")):
                raise ValueError(f"{step['sql']}: fixture SQL result differs from plan "
                                 f"(SQLSTATE {state}, expected {step.get('sqlstate', '00000')})")
            if output and output != "t":
                print(f"{step['sql']}: {output}", flush=True)


@contextmanager
def cleanup_scope():
    callbacks = []
    primary = None
    try:
        yield callbacks.append
    except BaseException as error:
        primary = error
        raise
    finally:
        first_cleanup = None
        for cleanup in reversed(callbacks):
            try:
                cleanup()
            except (Exception, KeyboardInterrupt) as error:
                first = primary if primary is not None else first_cleanup
                if first is None:
                    first_cleanup = error
                else:
                    first.add_note(f"fixture cleanup failed: {error}")
        if primary is None and first_cleanup is not None:
            raise first_cleanup


def owned_id(cidfile, name):
    try:
        identity = cidfile.read_text().strip()
    except (OSError, UnicodeError) as error:
        raise ValueError(f"cannot confirm captured ID; reconcile {name} on the local daemon") from error
    if not re.fullmatch(r"[0-9a-f]{64}", identity):
        raise ValueError(f"cannot confirm captured ID; reconcile {name} on the local daemon")
    return identity


def container_commands(plan, docker, root):
    """Bind setup/cleanup to one fresh allocation and one local-daemon ID."""
    profile = plan["container"]
    cidfile = root / "container-id"
    image = subprocess.run([*docker, "image", "inspect", "--format", "{{.Id}}", plan["image"]], check=True,
                           capture_output=True, text=True, timeout=STEP_TIMEOUT).stdout.strip()
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", image):
        raise ValueError("expected a single local stock image ID")
    print(f"fixture allocation: {root}; image: {image}", flush=True)
    start = [*docker, "run", "-d", "--pull=never", "--name", root.name, "--cidfile", cidfile,
             "--network", profile["network"], "--cpus", str(profile["cpus"]),
             "--memory", f"{profile['memory_mib']}m",
             "--tmpfs", f"/var/lib/postgresql/data:rw,size={profile['pgdata_tmpfs_mib']}m",
             "--entrypoint", "sh", image, "-ec", """
install -d -m 0700 -o postgres -g postgres "$1"
install -d -m 0755 -o postgres -g postgres "$2"
install -d -m 0711 /fixture/credentials
gosu postgres initdb -D "$1" --locale=C --auth-local=peer --auth-host=reject >/dev/null
printf '%s\\n' "$3" > "$1/pg_hba.conf"
data=$1 socket=$2
shift 3
exec gosu postgres postgres -D "$data" -k "$socket" "$@"
""", "sh", PGDATA, plan["socket"], "\n".join(plan["hba"])]
    for key, value in plan["settings"].items():
        start.extend(["-c", f"{key}={value}"])
    return cidfile, start


def run_live(plan):
    if any(os.environ.get(key) for key in ("DOCKER_HOST", "DOCKER_CONTEXT")):
        raise ValueError("unset ambient Docker endpoint overrides")
    binary = shutil.which("docker")
    if binary is None:
        raise ValueError("local Docker CLI required")
    docker = [str(Path(binary).resolve()), "--host=unix:///var/run/docker.sock"]
    root = Path(tempfile.mkdtemp(prefix="rf-recovery-reserve-", dir="/tmp/opencode"))
    cidfile, start = container_commands(plan, docker, root)
    cid = None

    def remove():
        subprocess.run([*docker, "rm", "-fv", cid or owned_id(cidfile, root.name)],
                       check=True, timeout=STEP_TIMEOUT)

    with cleanup_scope() as defer:
        defer(remove)
        subprocess.run(start, check=True, timeout=30, stdout=subprocess.DEVNULL)
        cid = owned_id(cidfile, root.name)

        def exec_cmd(*args):
            return [*docker, "exec", "-i", cid, *args]

        subprocess.run(exec_cmd("sh", "-ec", """
for i in $(seq 100); do
    if test -S "$2/.s.PGSQL.5432" && grep -qx 'ready *' "$1/postmaster.pid"; then exit 0; fi
    sleep .2
done
exit 1
""", "sh", PGDATA, plan["socket"]), check=True, timeout=25)
        uids = {role: str(20001 + i) for i, role in enumerate(plan["roles"]) if role != "admin"}

        def psql(role, *, stop):
            role_name = plan["roles"][role]["name"]
            # No credentials cross argv. Each non-admin psql process can read
            # only its own fixture password file inside the disposable container.
            user = "postgres" if role == "admin" else f"{uids[role]}:{uids[role]}"
            return [*docker, "exec", "-i", "--user", user, cid, "env", "LC_ALL=C",
                    f"PGPASSFILE=/fixture/credentials/{role}", "stdbuf", "-oL",
                    "psql", "-XqAtw", "-v", f"ON_ERROR_STOP={stop}",
                    "-h", plan["socket"], "-p", "5432", "-U", role_name, "-d", plan["database"], "-f", "-"]

        setup = []
        for role, uid in uids.items():
            secret = secrets.token_hex(24)
            setup.append(f"\\set {role}_secret {secret}")
            password_line = f"*:5432:{plan['database']}:{plan['roles'][role]['name']}:{secret}\n"
            subprocess.run(exec_cmd("sh", "-ec", 'umask 077; cat > "$1"; chown "$2" "$1"',
                                    "sh", f"/fixture/credentials/{role}", uid),
                           input=password_line, text=True, check=True, timeout=STEP_TIMEOUT)
        setup.extend(plan["setup"])
        result = subprocess.run(psql(plan["setup_role"], stop="on"), input="\n".join(setup) + "\n",
                                text=True, capture_output=True, timeout=STEP_TIMEOUT)
        if result.returncode:
            raise ValueError("fixture PostgreSQL setup failed (secret-bearing output not shown)")
        execute_steps(plan, lambda role: Psql(psql(role, stop="off")), defer)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ordinary-slots", type=int, default=2)
    parser.add_argument("--run-authorized", action="store_true",
                        help="run a fresh local fixture only with coordinator authorization")
    args = parser.parse_args()
    try:
        plan = build_plan(args.ordinary_slots)
    except ValueError as error:
        parser.error(str(error))
    if not args.run_authorized:
        print(json.dumps(plan, indent=2))
        return

    def interrupt(_signum, _frame):
        raise KeyboardInterrupt

    previous = signal.signal(signal.SIGTERM, interrupt)
    try:
        run_live(plan)
    except (ValueError, OSError, subprocess.SubprocessError, KeyboardInterrupt) as error:
        status = 130 if isinstance(error, KeyboardInterrupt) else 2
        notes = "".join(f"{note}\n" for note in getattr(error, "__notes__", ()))
        # Child subprocess exceptions can include commands; no commands use password argv.
        parser.exit(status, f"recovery-reserve fixture failed: {type(error).__name__}: {error}\n{notes}")
    finally:
        signal.signal(signal.SIGTERM, previous)
    print("recovery-reserve fixture probes and captured-container cleanup completed")


if __name__ == "__main__":
    main()
