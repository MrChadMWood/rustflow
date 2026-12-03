"""Fixture-only join of the installed native receipt caller and PG16 reserve."""

import json
import os
import secrets
import shutil
import subprocess
from pathlib import Path

from tools.recovery_reserve_fixture import Psql, RESERVED_DENIAL, check_denied, cleanup_scope

FLAG = "RF_M201_NATIVE_RECOVERY_RESERVE"
SETTINGS = {"max_connections": 6, "reserved_connections": 3, "superuser_reserved_connections": 1}
HOLDERS = ("rf_reserve_ordinary", "rf_reserve_ordinary", "rf_reserve_control")
OVERFLOW = "rf_reserve_overflow"
PROBE_ROLES = (*dict.fromkeys(HOLDERS), OVERFLOW)
WRONG_VERSION = "rf-reserve-wrong-version"
RECOVERY_ROLES = ("rf_discovery", "rf_oracle")


def enabled(env=os.environ):
    value = env.get(FLAG)
    if value is None:
        return False
    if value != "1" or not env.get("RF_M201_INSTALLED_WORKER"):
        raise ValueError(f"{FLAG} requires the installed worker fixture and the exact value 1")
    return True


def plan():
    return {
        "postgres": "16.4",
        "settings": SETTINGS,
        "held_until_both_recovery_cases_finish": HOLDERS,
        "ordinary_start_refused": OVERFLOW,
        "extra_fixture_probe_starts": {"peer_setup": 1, "ordinary": 2, "control": 1,
                                       "overflow_preflight_and_denial": 2},
        "native_start_attempts_per_case": dict.fromkeys(RECOVERY_ROLES, 1),
        "cases": ("exact retained metadata replay", "wrong expected version; no replay or provider fallback"),
        "native_pin": "one accepted installed producer return, original deployment and commit; no raw envelope",
        "recovery_uid": 32,
        "transport": "existing isolated loopback TLS, verified fixture CA and SCRAM",
    }


def psql_path():
    path = shutil.which("psql")
    if path is None:
        raise ValueError("native reserve requires a provisioned stock psql/libpq with TLS")
    return str(Path(path).resolve())


def server_script(script):
    if not script.endswith("-c unix_socket_directories=/run/rustflow") or "-c listen_addresses=127.0.0.1 " not in script:
        raise ValueError("native recovery reserve requires the disposable loopback Journey server")
    return script + "".join(f" -c {key}={value}" for key, value in SETTINGS.items())


def assert_result(result, *, wrong_version=False):
    stdout = result.stdout
    success = "fresh receipt caller: exact pin found and native receipt replayed (metadata only)"
    if not wrong_version:
        if result.returncode != 0 or success not in stdout or "1 passed" not in stdout:
            raise ValueError("exact native recovery did not return a replay receipt")
    elif (result.returncode != 101 or success in stdout
          or "assertion `left == right` failed" not in result.stderr
          or f'right: "{WRONG_VERSION}"' not in result.stderr):
        raise ValueError("wrong expected version did not reach the native pin comparison")


def run(root, pg, tls_port, ca, replay):
    """Run only inside the existing mapped fixture after producer teardown."""
    if not isinstance(tls_port, int) or not 1 <= tls_port <= 65535 or pg[1] != "fenced_0":
        raise ValueError("native reserve requires its original disposable database")
    client = [psql_path(), "-XqAtw", "-d", pg[1], "-f", "-"]
    private = root / "reserve-probes"
    private.mkdir(mode=0o700)
    passwords = {role: secrets.token_hex(24) for role in PROBE_ROLES}
    setup = [
        f"DO $$ BEGIN IF current_setting('{key}') <> '{value}' THEN RAISE EXCEPTION 'wrong fixture {key}'; END IF; END $$;"
        for key, value in SETTINGS.items()
    ]
    setup.extend(["SET password_encryption = 'scram-sha-256';",
                  "SET log_min_error_statement = 'panic';", "SET log_statement = 'none';"])
    for role, secret in passwords.items():
        limit = HOLDERS.count(role) or 1
        setup.extend([
            f"CREATE ROLE {role} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION "
            f"NOBYPASSRLS CONNECTION LIMIT {limit} PASSWORD '{secret}';",
            f"GRANT CONNECT ON DATABASE fenced_0 TO {role};",
        ])
    setup.extend([
        "GRANT pg_use_reserved_connections TO rf_reserve_control, rf_discovery, rf_oracle;",
        "ALTER ROLE rf_discovery CONNECTION LIMIT 1;",
        "ALTER ROLE rf_oracle CONNECTION LIMIT 1;",
        # Only these disposable test logins are added to the existing loopback
        # SCRAM allowlist, before its catch-all reject. No producer grants change.
        "DO $$ BEGIN IF (SELECT count(*) FROM pg_hba_file_rules WHERE type = 'hostssl' "
        "AND 'rf_reserve_ordinary' = ANY(user_name)) <> 1 THEN RAISE EXCEPTION 'missing fixture HBA'; END IF; END $$;",
    ])
    provision = subprocess.run([*client, "-h", f"/proc/self/fd/{pg[0]}", "-p", "5432", "-U", "postgres",
                                "-v", "ON_ERROR_STOP=on"],
                               pass_fds=(pg[0],), input="\n".join(setup) + "\n",
                               env={"LC_ALL": "C"}, capture_output=True, text=True, timeout=8)
    if provision.returncode:
        raise ValueError("native reserve SQL setup failed (secret-bearing output withheld)")

    def open_psql(role, defer):
        path = private / role
        if not path.exists():
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o400)
            with os.fdopen(fd, "w") as out:
                out.write(f"db.fixture.invalid:{tls_port}:fenced_0:{role}:{passwords[role]}\n")
        # These disposable probe credentials are never handed to the native
        # child. libpq's pinned trust and SCRAM require a stock TLS build.
        env = {"LC_ALL": "C", "PGHOST": "db.fixture.invalid", "PGHOSTADDR": "127.0.0.1",
               "PGPORT": str(tls_port), "PGSSLROOTCERT": str(ca), "PGSSLMODE": "verify-full",
               "PGCHANNELBINDING": "require", "PGPASSFILE": str(path), "PGCONNECT_TIMEOUT": "3"}
        owner = Psql(["stdbuf", "-oL", *client, "-U", role], env=env)
        defer(owner.reap)
        return owner

    def ping(owner, role, prior=None):
        # Assert the same physical sessions still respond after recovery.
        state, row = owner.exchange("SELECT session_user || ':' || pg_backend_pid();")
        if state != "00000" or row.split(":")[0] != role or not row.split(":")[-1].isdigit() \
                or (prior is not None and prior != row):
            raise ValueError("fixture saturation owner did not prove its held identity")
        return row

    with cleanup_scope() as defer:
        preflight = open_psql(OVERFLOW, defer)
        ping(preflight, OVERFLOW)
        preflight.finish()
        held = []
        for role in HOLDERS:
            owner = open_psql(role, defer)
            held.append((owner, role, ping(owner, role)))
        check_denied(open_psql(OVERFLOW, defer), {"diagnostic": RESERVED_DENIAL})
        replay(0, False)
        replay(1, True)
        for owner, role, identity in held:
            ping(owner, role, identity)
        for owner, _, _ in held:
            owner.finish()
    print("PASS native reserve fixture: ordinary denial, exact metadata replay, wrong version refusal", flush=True)


if __name__ == "__main__":
    print(json.dumps(plan(), indent=2))
