"""Isolated wheel consumer and PostgreSQL read-snapshot oracle for the ordered fixture."""

from collections import defaultdict
from copy import deepcopy
import ctypes as c
from hashlib import sha256
from importlib.metadata import distribution
import json
import os
from pathlib import Path
import re
import resource
import signal
import socket as unix_socket
import subprocess
import sys
import sysconfig
import time


SELECTOR = "__ordered_postgres_status"
INVALID = "INVALID_ORDERED_STATUS_CONFIG"
SOURCE = "ORDERED_STATUS_SOURCE_REFUSED"
SELECTION = "ORDERED_STATUS_SELECTION_REFUSED"


def installed_native(commit):
    dist = distribution("rustflow-local-preview")
    site = Path(sysconfig.get_path("platlib"))
    assert sys.flags.isolated and sys.prefix != sys.base_prefix
    assert site.is_relative_to(sys.prefix)
    assert dist.version == f"0.1.0.dev0+g{commit}"
    provenance = json.loads(dist.read_text("local-preview-source.json"))
    executable = site / "flow_sdk/_bin/flow-local"
    assert provenance["commit"] == commit and provenance["profile"] == "release"
    assert provenance["native_sha256"] == sha256(executable.read_bytes()).hexdigest()
    assert os.access(executable, os.X_OK) and not executable.is_symlink()
    return executable


def destination_scope(namespace, pins):
    scope = "\0".join((
        "rustflow/consumption-scope/v1", namespace, pins["consumer"],
        pins["target"], pins["target_incarnation"], str(pins["generation"]),
    ))
    return "sha256:" + sha256(scope.encode()).hexdigest()


def sandbox(command):
    """Fail the fixture on any attempt to create a non-Unix socket."""
    # An unprivileged user namespace would remap the root-owned path prefixes
    # to nobody, changing the custody assumptions of the operator under test.
    resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
    lib = c.CDLL("libseccomp.so.2")

    class Arg(c.Structure):
        _fields_ = [("arg", c.c_uint), ("op", c.c_int), ("a", c.c_uint64), ("b", c.c_uint64)]

    lib.seccomp_init.argtypes = [c.c_uint32]
    lib.seccomp_init.restype = c.c_void_p
    lib.seccomp_syscall_resolve_name.argtypes = [c.c_char_p]
    lib.seccomp_rule_add_array.argtypes = [c.c_void_p, c.c_uint32, c.c_int, c.c_uint, c.POINTER(Arg)]
    lib.seccomp_load.argtypes = [c.c_void_p]
    lib.seccomp_release.argtypes = [c.c_void_p]
    lib.seccomp_release.restype = None
    allow, kill_process, not_equal = 0x7FFF0000, 0x80000000, 1
    context = lib.seccomp_init(allow)
    assert context
    for name in (b"socket", b"socketpair", b"io_uring_setup"):
        number = lib.seccomp_syscall_resolve_name(name)
        assert number >= 0
        count = int(name != b"io_uring_setup")
        rule = c.byref(Arg(0, not_equal, unix_socket.AF_UNIX, 0)) if count else None
        assert lib.seccomp_rule_add_array(context, kill_process, number, count, rule) == 0
    assert lib.seccomp_load(context) == 0
    lib.seccomp_release(context)
    os.execv(command[0], command)


def confined(command, **options):
    return subprocess.run(
        [sys.executable, "-I", __file__, "sandbox", *command],
        stdin=subprocess.DEVNULL, capture_output=True, text=True, check=False, **options,
    )


def verify(commit):
    executable = installed_native(commit)
    probe = confined([sys.executable, "-I", "-c", "import socket; socket.socket(socket.AF_INET)"], timeout=5)
    assert probe.returncode == -signal.SIGSYS, probe
    print(f"isolated installed wheel {commit}: {executable}")


def resolve(commit, scratch):
    executable = installed_native(commit)
    assert Path.cwd() == scratch
    socket = scratch / "socket"
    endpoint = socket / ".s.PGSQL.5432"
    assert endpoint.is_socket()
    originals = json.loads((scratch / "originals.json").read_text())
    profiles = {}
    for item in originals:
        p = item["profile"]
        p["source"] = {
            "socket_dir": str(socket),
            "socket_owner_uid": socket.stat().st_uid,
            "port": 5432,
            "database": "ordered_source_db",
            "reader_role": "ordered_status_reader",
        }
        profiles[p["run"]] = (p, item["expected"])
    assert set(profiles) == {"accepted-load", "held-load", "held-alternate"}
    accepted, expected_accepted = profiles["accepted-load"]
    held, expected_held = profiles["held-load"]
    alternate, expected_alternate = profiles["held-alternate"]
    assert expected_accepted["status"] == "accepted"
    assert expected_held["status"] == "held"
    assert expected_alternate is None and alternate["selection"] == held["selection"]
    assert expected_accepted["receipt"]["completion"]["fence"]["epoch"] == 1
    assert expected_held["hold"]["fence"]["epoch"] == 1
    assert accepted["order"] == held["order"] == {
        "kind": "initial", "first": {"revision": 1, "commit": "capture-original"},
    }
    assert accepted["writes"] == held["writes"] == [
        {"kind": "resource", "resource": "fixture-warehouse"},
    ]

    config = scratch / "owner-profile.json"
    # No inherited producer env or usable network. Poison runtime and libpq
    # defaults; provide a real fixture-only password for the fallback refusal.
    env = {
        "PATH": os.defpath,
        "HOME": str(scratch),
        "PGHOST": "192.0.2.1",
        "PGPORT": "1",
        "PGDATABASE": "no_default_database",
        "PGUSER": "no_default_role",
        "PGPASSWORD": (scratch / "pgpass").read_text().strip().rsplit(":", maxsplit=1)[1],
        "PGPASSFILE": str(scratch / "pgpass"),
        "PGSERVICE": "no_default_service",
        "RUSTFLOW_POSTGRES_DSN": "postgresql://ambient@192.0.2.1:1/ambient",
    }

    def run(path, mode="resolve", extra=()):
        return confined([executable, SELECTOR, mode, path, *extra], env=env, timeout=16)

    def call(p, *, mode="resolve", permissions=0o600, extra=()):
        config.write_text(json.dumps(p))
        config.chmod(permissions)
        try:
            return run(config, mode, extra)
        finally:
            config.unlink()

    def assert_refused(result, diagnostic):
        assert result.returncode == 2 and not result.stdout, result
        assert result.stderr.strip() == f"flow-local: {diagnostic}", result

    for p, expected in ((accepted, expected_accepted), (held, expected_held)):
        result = call(p)
        assert result.returncode == 0 and not result.stderr, result
        assert json.loads(result.stdout) == expected, result
        print(f"{p['run']}: exact native {expected['status']} from installed wheel; launch_permitted=false")
    assert_refused(call(alternate), "ORDERED_STATUS_NO_RECEIPT_OR_HOLD")

    for field, value in (
        ("incarnation", "different-source"),
        ("run", "not-the-original"),
        ("revision", "different-revision"),
        ("task", "different-task"),
        ("definition", "sha256:" + "0" * 64),
        ("writes", [{"kind": "resource", "resource": "different-resource"}]),
        ("writes", [*held["writes"], {"kind": "asset_partition", "asset": "orders", "partition": "today"}]),
        ("order", {"kind": "initial", "first": {"revision": 1, "commit": "changed"}}),
        ("order", {"kind": "after", "prior": {"revision": 1, "commit": "capture-elsewhere"},
                   "first": {"revision": 2, "commit": "capture-original"}}),
        # Valid canonical selection, but belongs to another invocation/scope.
        ("run", accepted["run"]),
    ):
        assert_refused(call(held | {field: value}), SELECTION)

    fmt, pin = json.loads(held["selection"])
    for changed in (
        pin | {"exact_inputs": ["materialization:sha256:" + "0" * 64]},
        pin | {"cut": 2},
        pin | {"target_incarnation": "different-destination"},
    ):
        raw = json.dumps([fmt, changed], separators=(",", ":"))
        assert_refused(call(held | {
            "selection": raw, "destination_scope": destination_scope(held["namespace"], changed),
        }), SELECTION)
    changed_namespace = "different-namespace"
    assert_refused(call(held | {
        "namespace": changed_namespace, "destination_scope": destination_scope(changed_namespace, pin),
    }), SELECTION)

    source = held["source"]
    for change, diagnostic in (
        ({"reader_role": "ordered_status_writer"}, SOURCE),
        ({"reader_role": "ordered_status_ungranted"}, SELECTION),
        ({"reader_role": "ordered_status_password"}, SOURCE),
        ({"reader_role": "postgres"}, SOURCE),
        ({"socket_owner_uid": 0}, SOURCE),
        ({"socket_dir": str(scratch / "missing-socket")}, SOURCE),
        ({"socket_dir": "localhost"}, INVALID),
        ({"database": "wrong_database"}, SOURCE),
        ({"password": "not-a-config-field"}, INVALID),
    ):
        assert_refused(call(held | {"source": source | change}), diagnostic)
    for field in ("source", "order", "selection", "writes"):
        missing = deepcopy(held)
        del missing[field]
        assert_refused(call(missing), INVALID)
    assert_refused(call(held | {"destination_scope": "sha256:" + "0" * 64}), INVALID)
    assert_refused(call(held | {"writes": []}), INVALID)
    assert_refused(call(held | {"dsn": "not-a-config-field"}), INVALID)
    assert_refused(call(held, permissions=0o644), INVALID)
    config.symlink_to(scratch / "originals.json")
    assert_refused(run(config), INVALID)
    config.unlink()
    assert_refused(run(config), INVALID)
    for mode in ("run", "reserve", "start", "admit", "release", "observe", "repeat"):
        assert_refused(call(held, mode=mode), "INVALID_ARGUMENTS")
    assert_refused(call(held, extra=("extra",)), "INVALID_ARGUMENTS")
    public = confined(
        [sys.executable, "-I", "-m", "flow_sdk._local_cli", SELECTOR, "resolve", config],
        env=env, timeout=10,
    )
    assert public.returncode == 2 and not public.stdout, public
    assert public.stderr.endswith("flow: error: invalid command arguments; see --help\n"), public
    print("Refused substitutions, unconfirmed alternate, ambient credentials, and non-read modes")

    # A trusted-path endpoint can still stall before PostgreSQL authentication.
    # Listening without replying drives the whole-request limit, not SQL timeout.
    stalled = scratch / "stall"
    stalled.mkdir(mode=0o700)
    address = stalled / ".s.PGSQL.5432"
    with unix_socket.socket(unix_socket.AF_UNIX) as listener:
        listener.bind(str(address))
        address.chmod(0o700)
        listener.listen(1)
        start = time.monotonic()
        assert_refused(call(held | {"source": source | {"socket_dir": str(stalled)}}), SOURCE)
        assert 11 <= time.monotonic() - start < 16
        listener.settimeout(0.25)
        peer, _ = listener.accept()
        peer.close()
    print("Refused a stalled Unix startup at the whole-request deadline")


def audit(log):
    sessions = defaultdict(list)
    for line in log.read_text().splitlines():
        match = re.fullmatch(
            r"rustflow_ordered_status\|ordered_status_reader\|ordered_source_db\|(\d+)\|"
            r"LOG:\s+(?:statement|execute [^:]+): (.*)",
            line,
        )
        if match:
            pid, statement = match.groups()
            sessions[pid].append(statement.upper())

    checked = 0
    start = "START TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
    # The private reader pins its session search path before the role check.
    session_path = "SET SEARCH_PATH TO PG_CATALOG"
    for statements in sessions.values():
        assert statements[0] == session_path and statements.count(session_path) == 1, statements
        statements = statements[1:]
        assert statements[0].startswith("SELECT EXISTS"), statements
        assert statements[1] == start and statements.count(start) == 1, statements
        assert statements[2] == "SET LOCAL SEARCH_PATH TO PG_CATALOG", statements
        assert all(s.startswith("SELECT ") or s in {start, statements[2], "COMMIT", "ROLLBACK"}
                   for s in statements), statements
        if statements[-1] == "COMMIT":
            checked += 1
            assert any("ORDERED_CAPTURE_RECIPE" in s for s in statements), statements
            assert any("CONSUMED_INPUT" in s for s in statements), statements
    # Two exact terminal results and one matched, but still ready, alternate.
    assert checked == 3, (checked, sessions)
    print("SQL audit: one repeatable-read read-only snapshot per matched read, no mutation statements")


if __name__ == "__main__":
    match sys.argv[1:]:
        case ["verify", commit]:
            verify(commit)
        case ["resolve", commit, scratch]:
            resolve(commit, Path(scratch))
        case ["audit", log]:
            audit(Path(log))
        case ["sandbox", *command] if command:
            sandbox(command)
        case _:
            raise SystemExit("expected verify, resolve, audit, or sandbox")
