#!/usr/bin/env bash
# R32 protected regrouping cases (P33, W25) on native SQLite and a disposable
# loopback-only PostgreSQL 16.4 container from the cached image.
# Set CARGO_TARGET_DIR for a private build cache. Never uses a shared server.
set -euo pipefail
cd -- "$(dirname -- "$0")/.."

cargo test --offline --locked -p flow-runtime --test regroup_cases_sqlite \
    -- --test-threads 2 --nocapture
cargo test --offline --locked -p flow-store-postgres --test regroup_cases_postgres --no-run

cid=$(docker run -d --pull=never --memory=512m --cpus=1 -e POSTGRES_PASSWORD=fixture-only \
    -p 127.0.0.1::5432 postgres:16.4 \
    -c fsync=on -c full_page_writes=on -c synchronous_commit=on)
trap 'docker rm -fv "$cid" >/dev/null' EXIT
docker image inspect --format 'image: {{.Id}}' postgres:16.4

ready() {
    for ((i = 0; i < 80; i++)); do
        if docker exec "$cid" psql -XAtw -h 127.0.0.1 -U postgres -c 'SELECT 1' >/dev/null 2>&1; then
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
    RUSTFLOW_TEST_POSTGRES="postgresql://postgres:fixture-only@$address/$1" \
        cargo test --offline --locked -p flow-store-postgres --test regroup_cases_postgres "$2" \
        -- --ignored --exact --nocapture
}

ready
version=$(docker exec "$cid" psql -XAtw -h 127.0.0.1 -U postgres -c 'SHOW server_version_num')
[[ $version == 160004 ]] || { echo "expected PostgreSQL 16.4, got $version" >&2; exit 1; }
echo "server_version_num: $version"
for db in regroup_held regroup_completed; do
    docker exec "$cid" createdb -h 127.0.0.1 -U postgres "$db"
done
run_case regroup_held held_b1_regrouped_with_b2_is_refused_while_held
run_case regroup_completed completed_b1_regrouped_with_b2_is_refused_and_b2_proceeds
echo "hard restart (SIGKILL) of the PostgreSQL server"
docker kill --signal=KILL "$cid" >/dev/null
docker start "$cid" >/dev/null
ready
run_case regroup_held held_regroup_survives_restart_and_assessed_release
echo "regroup cases passed"
