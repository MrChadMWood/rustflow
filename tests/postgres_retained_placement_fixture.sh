#!/usr/bin/env bash
# Run from the repository root. Use only the cached PG16.4 image.
set -euo pipefail
umask 077
uid=$(id -u)
gid=$(id -g)
test "$uid" != 0
work=$(mktemp -d /tmp/opencode/pg-placement.XXXXXX)
container=
cleanup() {
    if [[ -n $container ]]; then
        docker rm -f "$container" >/dev/null
    fi
    rm -rf -- "$work"
}
trap cleanup EXIT
mkdir -m700 "$work/s"

# Same kernel UID as the source-built reader, but a separate server process.
# No network or host database, and no shared build/qualification state.
container=$(docker run --rm --detach --pull=never --network none \
    --env "FIXTURE_UID=$uid" --env "FIXTURE_GID=$gid" \
    --tmpfs /data --mount "type=bind,source=$work/s,target=/socket" \
    --entrypoint sleep postgres:16.4 infinity)
docker exec "$container" bash -ceu '
    if ! getent passwd "$FIXTURE_UID" >/dev/null; then
        useradd --no-create-home --uid "$FIXTURE_UID" placement_os
    fi
    runner=$(getent passwd "$FIXTURE_UID" | cut -d: -f1)
    install -d -o "$FIXTURE_UID" -g "$FIXTURE_GID" -m 0700 /data/pg
    run() { gosu "$FIXTURE_UID:$FIXTURE_GID" "$@"; }
    run initdb -D /data/pg -U postgres --no-sync --locale=C \
        --auth-local=peer --auth-host=scram-sha-256 >/dev/null
    cat > /data/pg/pg_hba.conf <<EOF
local all postgres peer map=placement
local placement_entry placement_reader,placement_ungranted peer map=placement
local all all reject
EOF
    cat > /data/pg/pg_ident.conf <<EOF
placement $runner postgres
placement $runner placement_reader
placement $runner placement_ungranted
EOF
    cat >> /data/pg/postgresql.conf <<EOF
listen_addresses = '\'''\''
unix_socket_directories = '\''/socket'\''
unix_socket_permissions = 0700
EOF
    run pg_ctl -D /data/pg -l /data/pg/server.log -w -t 10 start >/dev/null
    server_version=$(run psql -XAtw -h /socket -U postgres -d postgres -c "SHOW server_version_num")
    test "$server_version" = 160004
    printf "Fixture PostgreSQL server_version_num=%s\n" "$server_version"
    for db in placement_entry placement_race placement_replacement placement_route_claim; do
        run createdb -h /socket -U postgres "$db"
    done
'

export TMPDIR="$work" CARGO_TARGET_DIR="$work/target"
export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
cargo build --offline --locked -j1 -p flow-store-postgres --example retained_placement
export RUSTFLOW_TEST_RETAINED_PLACEMENT_OPERATOR="$CARGO_TARGET_DIR/debug/examples/retained_placement"
export RUSTFLOW_TEST_RETAINED_PLACEMENT_SOCKET="$work/s"
export RUSTFLOW_TEST_POSTGRES="host=$work/s user=postgres dbname=placement_race"
export RUSTFLOW_TEST_POSTGRES_WORKER_REPLACEMENT="host=$work/s user=postgres dbname=placement_replacement"
cargo test --offline --locked -j1 -p flow-store-postgres --test placement_postgres -- \
    --ignored --test-threads=1 --skip route_claim::
# The route race initializes its own deployment: give it a fresh database.
RUSTFLOW_TEST_POSTGRES="host=$work/s user=postgres dbname=placement_route_claim" \
    cargo test --offline --locked -j1 -p flow-store-postgres --test placement_postgres -- \
    --ignored --exact --test-threads=1 route_claim::route_change_and_capability_exclusion_at_claim
