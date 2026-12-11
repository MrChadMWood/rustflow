#!/usr/bin/env bash
# Run from the repository root against an exact wheel-installed flow.
set -euo pipefail
umask 077
: "${INSTALLED_FLOW:?set INSTALLED_FLOW to the absolute wheel-installed flow}"
[[ $INSTALLED_FLOW = /* && -x $INSTALLED_FLOW ]]
uid=$(id -u)
gid=$(id -g)
test "$uid" != 0
work=$(mktemp -d /tmp/opencode/r32-pg-history.XXXXXX)
echo "Fixture evidence: $work"
mkdir -m700 "$work/s"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$work/target}"
export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
"$INSTALLED_FLOW" --version

container=$(docker run --rm --detach --pull=never --network none \
    --env "FIXTURE_UID=$uid" --env "FIXTURE_GID=$gid" \
    --tmpfs /data --mount "type=bind,source=$work/s,target=/socket" \
    --entrypoint sleep postgres:16.4 infinity)
trap 'docker rm -f "$container" >/dev/null' EXIT
docker exec "$container" bash -ceu '
    if ! getent passwd "$FIXTURE_UID" >/dev/null; then
        useradd --no-create-home --uid "$FIXTURE_UID" history_os
    fi
    runner=$(getent passwd "$FIXTURE_UID" | cut -d: -f1)
    install -d -o "$FIXTURE_UID" -g "$FIXTURE_GID" -m 0700 /data/pg
    run() { gosu "$FIXTURE_UID:$FIXTURE_GID" "$@"; }
    run initdb -D /data/pg -U postgres --locale=C \
        --auth-local=peer --auth-host=scram-sha-256 >/dev/null
    printf "local all postgres peer map=history\nlocal all all reject\n" >/data/pg/pg_hba.conf
    printf "history %s postgres\n" "$runner" >/data/pg/pg_ident.conf
    run pg_ctl -D /data/pg -l /data/pg/server.log -w -t 10 \
        -o "-c listen_addresses= -c unix_socket_directories=/socket -c unix_socket_permissions=0700 -p 5432" \
        start >/dev/null
    version=$(run psql -XAtw -h /socket -U postgres -d postgres -c "SHOW server_version_num")
    test "$version" = 160004
    echo "Fixture PostgreSQL server_version_num=$version"
    run createdb -h /socket -U postgres catalog_static_history
    run createdb -h /socket -U postgres history_outbox
'

RUSTFLOW_TEST_POSTGRES="host=$work/s port=5432 user=postgres dbname=history_outbox sslmode=disable" \
    cargo test --offline --locked -j2 -p flow-store-postgres --test outbox_postgres \
    outbox_commit_order_and_rollback -- --ignored --exact
CATALOG_PG_SOCKET="$work/s" CATALOG_PG_FLOW="$INSTALLED_FLOW" \
    cargo test --offline --locked -j2 -p flow-cli --test postgres_history_operator \
    installed_history_restarts_the_original_bound_batch -- --ignored --exact --nocapture

docker exec "$container" gosu "$uid:$gid" pg_ctl -D /data/pg -w -t 10 -m fast stop
test ! -e "$work/s/.s.PGSQL.5432"
docker rm -f "$container" >/dev/null
trap - EXIT

env -i "$INSTALLED_FLOW" history inspect-batch "$work/history-detached" "$work/history-ack.json" \
    >"$work/detached-report.json"
python3 -B - "$work" <<'PY'
import json
import sys
from pathlib import Path

work = Path(sys.argv[1])
read = lambda name: json.loads((work / name).read_text())
report = read("detached-report.json")
assert report["status"] == "verified", report
assert report["batch_member_count"] == 2, report
assert report["manifest"] == read("history-ack.json"), report
assert report["events"] == read("history-events.json"), report
print("PASS installed dedicated PostgreSQL history: original ACK verified after commit reply loss, exact detached rows")
PY
