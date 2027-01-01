#!/usr/bin/env bash
# Run from the repository root with cached PostgreSQL, Cargo and browser inputs.
set -euo pipefail
umask 077
if [[ $# -ne 0 && ( $# -ne 1 || $1 != --archive-only ) ]]; then
    echo "usage: $0 [--archive-only]" >&2
    exit 2
fi
uid=$(id -u)
gid=$(id -g)
test "$uid" != 0
: "${INSTALLED_FLOW:?set INSTALLED_FLOW to the absolute wheel-installed flow}"
[[ $INSTALLED_FLOW = /* && -x $INSTALLED_FLOW ]]
work=$(mktemp -d "${TMPDIR:-/tmp}/static-pg-fixture.XXXXXX")
echo "Fixture evidence: $work"
exec > >(tee "$work/result.log") 2>&1
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$work/target}"
[[ $CARGO_TARGET_DIR = /* ]]
export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0

mkdir -m700 "$work/s" "$work/http" "$work/holds-http" "$work/inputs-http" "$work/archive-http"
if [[ $# -eq 0 ]]; then
    mkdir -m700 "$work/cas"
fi
mkdir -m700 "$work/http/catalog" "$work/holds-http/catalog" "$work/inputs-http/catalog" "$work/archive-http/catalog"
"$INSTALLED_FLOW" --version

# No TCP interface, host port or network pull. The same host UID is allowed
# the operator and seed-only roles on this disposable server via peer maps.
container=
cleanup() {
    if [[ -n $container ]]; then
        docker rm -f "$container" >/dev/null
    fi
}
trap cleanup EXIT
container=$(docker run --rm --detach --pull=never --network none \
    --env "FIXTURE_UID=$uid" --env "FIXTURE_GID=$gid" \
    --tmpfs /data --mount "type=bind,source=$work/s,target=/socket" \
    --entrypoint sleep postgres:16.4 infinity)
docker exec "$container" bash -ceu '
    if ! getent passwd "$FIXTURE_UID" >/dev/null; then
        useradd --no-create-home --uid "$FIXTURE_UID" catalog_os
    fi
    runner=$(getent passwd "$FIXTURE_UID" | cut -d: -f1)
    install -d -o "$FIXTURE_UID" -g "$FIXTURE_GID" -m 0700 /data/pg
    run() { gosu "$FIXTURE_UID:$FIXTURE_GID" "$@"; }
    run initdb -D /data/pg -U postgres --no-sync --locale=C \
        --auth-local=peer --auth-host=scram-sha-256 >/dev/null
    cat > /data/pg/pg_hba.conf <<EOF
local all postgres peer map=static_catalog
local catalog_static catalog_static_reader,catalog_static_ungranted,catalog_static_writer peer map=static_catalog
local catalog_static_holds catalog_static_hold_reader,catalog_static_hold_limited peer map=static_catalog
local catalog_static_inputs,catalog_static_inputs_next catalog_static_input_reader,catalog_static_input_limited peer map=static_catalog
local catalog_static_archive catalog_archive_reader,catalog_archive_limited peer map=static_catalog
local all all reject
EOF
    for role in postgres catalog_static_reader catalog_static_ungranted catalog_static_writer \
        catalog_static_hold_reader catalog_static_hold_limited \
        catalog_static_input_reader catalog_static_input_limited \
        catalog_archive_reader catalog_archive_limited; do
        echo "static_catalog $runner $role"
    done > /data/pg/pg_ident.conf
    run pg_ctl -D /data/pg -l /data/pg/server.log -w -t 10 \
        -o "-c listen_addresses= -c unix_socket_directories=/socket -c unix_socket_permissions=0700 -p 5432" \
        start >/dev/null
    version=$(run psql -XAtw -h /socket -U postgres -d postgres -c "SHOW server_version_num")
    test "$version" = 160004
    echo "Fixture PostgreSQL server_version_num=$version"
    for db in catalog_static catalog_static_holds catalog_static_inputs catalog_static_inputs_next catalog_static_archive; do
        run createdb -h /socket -U postgres "$db"
    done
'

export CATALOG_PG_SOCKET="$work/s" CATALOG_PG_CAS="$work/cas"
export CATALOG_PG_PROFILE="$work/owner.json" CATALOG_PG_FLOW="$INSTALLED_FLOW"
export CATALOG_PG_OUTPUT="$work/http/catalog"
if [[ $# -eq 0 ]]; then
    cargo test --offline --locked -j1 -p flow-cli --bin rflow \
        commands::catalog::postgres_fixture::postgres_static_generation \
        -- --ignored --exact --nocapture | tee "$work/fixture.log"
    CATALOG_PG_OUTPUT="$work/holds-http/catalog" \
        cargo test --offline --locked -j1 -p flow-cli --bin rflow \
        commands::catalog::postgres_fixture::postgres_static_invocation_generations \
        -- --ignored --exact --nocapture | tee "$work/fixture-holds.log"
    CATALOG_PG_OUTPUT="$work/inputs-http/catalog" \
        cargo test --offline --locked -j1 -p flow-cli --bin rflow \
        commands::catalog::postgres_fixture::supplied_inputs::postgres_static_supplied_input_generations \
        -- --ignored --exact --nocapture | tee "$work/fixture-inputs.log"
fi
CATALOG_PG_OUTPUT="$work/archive-http/catalog" \
    cargo test --offline --locked -j1 -p flow-cli --bin rflow \
    commands::catalog::postgres_fixture::acknowledged_archive::postgres_static_acknowledged_archive \
    -- --ignored --exact --nocapture | tee "$work/fixture-archive.log"

docker exec "$container" gosu "$uid:$gid" pg_ctl -D /data/pg -w -t 10 -m fast stop
test ! -e "$work/s/.s.PGSQL.5432"
docker rm -f "$container" >/dev/null
container=
test ! -e "$work/cas"
echo "PostgreSQL stopped and removed; CAS disconnected before Chromium"
test ! -e "$work/catalog_static_inputs-cas" && test ! -e "$work/catalog_static_inputs_next-cas"
test ! -e "$work/enrolled-archive" && test ! -e "$work/archive-cas"
mkdir -m700 "$work/detached" "$work/detached-holds" "$work/detached-inputs" "$work/detached-archive"
cp -a "$work/archive-http/catalog" "$work/detached-archive/catalog"
if [[ $# -eq 0 ]]; then
    cp -a "$work/http/catalog" "$work/detached/catalog"
    cp -a "$work/holds-http/catalog" "$work/detached-holds/catalog"
    cp -a "$work/inputs-http/catalog" "$work/detached-inputs/catalog"
    "${CATALOG_BROWSER_PYTHON:-python3}" -B web/catalog/postgres_browser_test.py \
        "$work/detached" "$work/fixture.log"
    "${CATALOG_BROWSER_PYTHON:-python3}" -B web/catalog/postgres_browser_test.py \
        "$work/detached-holds" "$work/fixture-holds.log" --invocations
    "${CATALOG_BROWSER_PYTHON:-python3}" -B web/catalog/dependent_materialization_browser_test.py \
        --postgres "$work/detached-inputs" "$work/fixture-inputs.log"
fi
"${CATALOG_BROWSER_PYTHON:-python3}" -B web/catalog/postgres_browser_test.py \
    "$work/detached-archive" "$work/fixture-archive.log" --archive
