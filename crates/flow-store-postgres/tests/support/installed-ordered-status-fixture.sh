#!/usr/bin/env bash
# The installed consumer phase of run-ordered-s3-handoff.sh, not a launcher.
installed_socket_setup() {
    # Same kernel UID as the caller; neither a password nor a trust HBA rule.
    # Keep the container's account map private rather than mounting host passwd.
    mkdir -m 700 "$scratch/socket" "$scratch/auth"
    local uid gid
    uid=$(id -u) gid=$(id -g)
    [[ $uid != 0 ]]
    printf 'root:x:0:0:root:/root:/bin/sh\nordered_socket_owner:x:%s:%s::/tmp:/bin/sh\n' \
        "$uid" "$gid" >"$scratch/auth/passwd"
    cat >"$scratch/auth/pg_hba.conf" <<'HBA'
local all postgres peer map=ordered_fixture
local ordered_source_db ordered_status_reader,ordered_status_writer,ordered_status_ungranted peer map=ordered_fixture
local ordered_source_db ordered_status_password scram-sha-256
host ordered_source_db ordered_source 0.0.0.0/0 scram-sha-256
host ordered_destination_db ordered_writer,ordered_observer 0.0.0.0/0 scram-sha-256
HBA
    cat >"$scratch/auth/pg_ident.conf" <<'IDENT'
ordered_fixture ordered_socket_owner postgres
ordered_fixture ordered_socket_owner ordered_status_reader
ordered_fixture ordered_socket_owner ordered_status_writer
ordered_fixture ordered_socket_owner ordered_status_ungranted
IDENT
    pg_docker_args=(--user "$uid:$gid" -e PGHOST=/fixture-socket -e PGDATA=/var/lib/postgresql/data/ordered
        --mount "type=bind,src=$scratch/socket,dst=/fixture-socket"
        --mount "type=bind,src=$scratch/auth,dst=/fixture-auth,readonly"
        --mount "type=bind,src=$scratch/auth/passwd,dst=/etc/passwd,readonly")
    pg_server_args=(-c unix_socket_directories=/var/run/postgresql,/fixture-socket -c unix_socket_permissions=0700
        -c hba_file=/fixture-auth/pg_hba.conf -c ident_file=/fixture-auth/pg_ident.conf
        -c 'log_line_prefix=%a|%u|%d|%p|')
}

installed_sql() {
    timeout 15s docker exec -i "$pg" psql -XqAt -U postgres -v ON_ERROR_STOP=1 "$@"
}

dump_data() {
    timeout 15s docker exec "$pg" pg_dump -U postgres --data-only --schema="$1" "$2"
}

run_installed_status() {
    local test="$support/installed_ordered_status.py" password
    password=$(secret)
    # Independently provision a fresh, non-owner role after producer verification.
    # The writer is peer-authenticated too, so the negative must reach its SQL ACL.
    {
        printf '\\set role_password %s\n' "$password"
        cat <<'SQL'
CREATE ROLE ordered_status_reader LOGIN NOINHERIT;
CREATE ROLE ordered_status_writer LOGIN NOINHERIT;
CREATE ROLE ordered_status_ungranted LOGIN NOINHERIT;
CREATE ROLE ordered_status_password LOGIN NOINHERIT PASSWORD :'role_password';
ALTER ROLE ordered_status_reader SET log_statement = 'all';
GRANT CONNECT ON DATABASE ordered_source_db TO ordered_status_reader, ordered_status_writer,
    ordered_status_ungranted, ordered_status_password;
REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA flow_native_v1 FROM PUBLIC;
GRANT USAGE ON SCHEMA flow_native_v1 TO ordered_status_reader, ordered_status_writer;
GRANT SELECT ON flow_native_v1.deployment, flow_native_v1.invocation,
    flow_native_v1.ordered_capture_recipe,
    flow_native_v1.ordered_capture_scope, flow_native_v1.declared_write,
    flow_native_v1.capture_source, flow_native_v1.source_capture, flow_native_v1.acceptance,
    flow_native_v1.consumed_input, flow_native_v1.attempt, flow_native_v1.worker,
    flow_native_v1.write_reservation, flow_native_v1.write_exclusion_release,
    flow_native_v1.deliberate_repeat_use, flow_native_v1.non_start_use, flow_native_v1.protected_key
    TO ordered_status_reader;
GRANT UPDATE (active) ON flow_native_v1.deployment TO ordered_status_writer;
SQL
    } | installed_sql -d ordered_source_db
    printf '*:5432:ordered_source_db:ordered_status_password:%s\n' "$password" >"$scratch/pgpass"
    installed_sql -d ordered_source_db <"$support/installed-ordered-status-originals.sql" >"$scratch/originals.json"
    dump_data flow_native_v1 ordered_source_db >"$scratch/source-before.sql"
    dump_data ordered_fixture ordered_destination_db >"$scratch/destination-before.sql"

    kill "$s3_forward" "$pg_forward"
    wait "$s3_forward" "$pg_forward" || :
    s3_forward= pg_forward=
    docker rm -fv "$s3" >/dev/null
    s3=
    docker network disconnect "$network" "$pg"
    installed_sql -d postgres <<'SQL'
ALTER DATABASE ordered_destination_db ALLOW_CONNECTIONS false;
SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = 'ordered_destination_db';
SQL
    if installed_sql -d ordered_destination_db -c 'SELECT 1' >"$scratch/dest-offline.log" 2>&1; then
        echo "destination database unexpectedly reachable" >&2
        exit 1
    fi
    grep -F 'is not currently accepting connections' "$scratch/dest-offline.log" >/dev/null
    echo 'MinIO removed; PostgreSQL network disconnected; destination database not accepting connections'

    # Clean cwd and isolated installed Python; each native read is restricted
    # to Unix sockets without changing the UIDs used in the custody checks.
    (
        cd -- "$scratch"
        "$installed_python" -I "$test" resolve "$wheel_commit" "$scratch"
    )
    dump_data flow_native_v1 ordered_source_db >"$scratch/source-after.sql"
    cmp "$scratch/source-before.sql" "$scratch/source-after.sql"
    # Reconnect only for the independent post-check, after the operator exited.
    installed_sql -d postgres -c 'ALTER DATABASE ordered_destination_db ALLOW_CONNECTIONS true'
    dump_data ordered_fixture ordered_destination_db >"$scratch/destination-after.sql"
    cmp "$scratch/destination-before.sql" "$scratch/destination-after.sql"
    timeout 12s docker logs "$pg" >"$scratch/status-sql.log" 2>&1
    "$installed_python" -I "$test" audit "$scratch/status-sql.log"
    echo 'Installed status left source and destination logical data/sequence dumps byte-identical'
}
