#!/usr/bin/env bash
# Run the real-server tests in a disposable local PostgreSQL 16.4 container.
set -euo pipefail
cd -- "$(dirname -- "$0")/.."

cid=$(docker run -d --pull=never -e POSTGRES_PASSWORD=fixture-only \
    -p 127.0.0.1::5432 postgres:16.4 \
    -c fsync=on -c full_page_writes=on -c synchronous_commit=on)
trap 'docker rm -fv "$cid" >/dev/null' EXIT

ready() {
    for ((i = 0; i < 60; i++)); do
        if docker exec "$cid" pg_isready -h 127.0.0.1 -U postgres -q 2>/dev/null; then
            return 0
        fi
        sleep 0.5
    done
    docker logs "$cid" >&2
    return 1
}

run_case() {
    local address
    address=$(docker port "$cid" 5432/tcp)
    RUSTFLOW_TEST_POSTGRES="postgresql://postgres:fixture-only@$address/postgres" \
        cargo test --locked -p flow-store-postgres --test real_postgres "$1" -- --ignored --exact
}

ready
run_case races_recovery_and_replay_on_postgres
docker kill --signal=KILL "$cid" >/dev/null
docker start "$cid" >/dev/null
ready
run_case acknowledged_decisions_after_restart
