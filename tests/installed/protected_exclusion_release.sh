#!/usr/bin/env bash
# Exclusion-only release without repeat (R32-P32) and a separately recorded
# deliberate repeat with one explicit replacement run (R32-W20) through an exact
# installed wheel: its `rflow` console script and SDK, on owner-private SQLite
# and on a disposable PostgreSQL 16.4 server reached over an owner-private,
# peer-authenticated Unix socket. Run from the repository root:
#   CARGO_TARGET_DIR=/abs/private/target tests/installed/protected_exclusion_release.sh WHEEL
# WHEEL_PYTHON selects the interpreter matching the wheel ABI (default python3).
set -euo pipefail
umask 077
[[ $# == 1 && $1 = /* && -f $1 ]] || { echo "usage: $0 /absolute/wheel.whl" >&2; exit 2; }
: "${CARGO_TARGET_DIR:?set an absolute private Cargo target}"
wheel=$1
uid=$(id -u)
gid=$(id -g)
test "$uid" != 0
mkdir -p /tmp/opencode
work=$(mktemp -d /tmp/opencode/r32-exclusion-release.XXXXXX)
trap 'rm -rf -- "$work"' EXIT
echo "Fixture scratch: $work"
sha256sum "$wheel"

"${WHEEL_PYTHON:-python3}" -I -m venv "$work/venv"
"$work/venv/bin/python" -I -m pip --isolated --disable-pip-version-check \
    install --no-index --quiet "$wheel"
export RUSTFLOW_RELEASE_PYTHON=$work/venv/bin/python
export RUSTFLOW_RELEASE_FLOW=$work/venv/bin/rflow
"$RUSTFLOW_RELEASE_FLOW" --version
cargo test --offline --locked -j2 -p flow-cli --test exclusion_release --no-run

TMPDIR=$work cargo test --offline --locked -j2 -p flow-cli --test exclusion_release \
    installed_exclusion_release_preserves_once_and_operation_admission \
    -- --ignored --exact --nocapture
# W20: a separately recorded deliberate repeat and its one explicit replacement.
TMPDIR=$work cargo test --offline --locked -j2 -p flow-cli --test exclusion_release \
    installed_deliberate_repeat_runs_one_explicit_replacement \
    -- --ignored --exact --nocapture

mkdir -m700 "$work/s"
container=$(docker run --rm --detach --pull=never --network none \
    --env "FIXTURE_UID=$uid" --env "FIXTURE_GID=$gid" \
    --tmpfs /data --mount "type=bind,source=$work/s,target=/socket" \
    --entrypoint sleep postgres:16.4 infinity)
trap 'docker rm -f "$container" >/dev/null; rm -rf -- "$work"' EXIT
docker image inspect --format 'image: {{.Id}}' postgres:16.4
docker exec "$container" bash -ceu '
    if ! getent passwd "$FIXTURE_UID" >/dev/null; then
        useradd --no-create-home --uid "$FIXTURE_UID" exclusion_os
    fi
    runner=$(getent passwd "$FIXTURE_UID" | cut -d: -f1)
    install -d -o "$FIXTURE_UID" -g "$FIXTURE_GID" -m 0700 /data/pg
    run() { gosu "$FIXTURE_UID:$FIXTURE_GID" "$@"; }
    run initdb -D /data/pg -U postgres --locale=C \
        --auth-local=peer --auth-host=scram-sha-256 >/dev/null
    printf "local all postgres peer map=exclusion\nlocal all all reject\n" >/data/pg/pg_hba.conf
    printf "exclusion %s postgres\n" "$runner" >/data/pg/pg_ident.conf
    run pg_ctl -D /data/pg -l /data/pg/server.log -w -t 10 \
        -o "-c listen_addresses= -c unix_socket_directories=/socket -c unix_socket_permissions=0700 -p 5432" \
        start >/dev/null
    version=$(run psql -XAtw -h /socket -U postgres -d postgres -c "SHOW server_version_num")
    test "$version" = 160004
    echo "server_version_num: $version"
'
export RECOVERY_PG_SOCKET=$work/s
# Matches the installed and the native-CLI PostgreSQL journeys.
TMPDIR=$work cargo test --offline --locked -j2 -p flow-cli --test exclusion_release \
    postgres_exclusion_release_preserves_once_and_operation_admission \
    -- --ignored --nocapture --test-threads 1
TMPDIR=$work cargo test --offline --locked -j2 -p flow-cli --test exclusion_release \
    postgres_deliberate_repeat_runs_one_explicit_replacement \
    -- --ignored --nocapture --test-threads 1
echo "PASS installed exclusion-only release and deliberate repeat on SQLite and PostgreSQL 16.4"
