"""Plan a disposable stock PostgreSQL 16 recovery-reserve fixture offline."""

import argparse
import json


IMAGE = "postgres:16.4"
SERVER_VERSION = 160004
DATABASE = "postgres"
SOCKET = "/fixture/socket"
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ordinary-slots", type=int, default=2)
    args = parser.parse_args()
    try:
        plan = build_plan(args.ordinary_slots)
    except ValueError as error:
        parser.error(str(error))
    print(json.dumps(plan, indent=2))


if __name__ == "__main__":
    main()
