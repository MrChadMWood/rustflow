#!/usr/bin/env bash
# R32-W13 native cases for competing writers of one target scope: SQLite
# whole-asset and slice producers in different runs, and a PostgreSQL 16.4
# claim race between overlapping declared writes in a disposable
# loopback-only container from the cached image. Set CARGO_TARGET_DIR for a
# private build cache. Never uses a shared server. The installed SQLite
# counterpart is tests/installed/competing_target_writers.py.
set -euo pipefail
cd -- "$(dirname -- "$0")/.."

cargo test --offline --locked -p flow-store --lib native_task::materialization::tests::scope \
    -- --test-threads 1
cargo test --offline --locked -p flow-store-postgres --test write_scope_postgres --no-run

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

ready
version=$(docker exec "$cid" psql -XAtw -h 127.0.0.1 -U postgres -c 'SHOW server_version_num')
[[ $version == 160004 ]] || { echo "expected PostgreSQL 16.4, got $version" >&2; exit 1; }
echo "server_version_num: $version"
docker exec "$cid" createdb -h 127.0.0.1 -U postgres write_scope
address=$(docker port "$cid" 5432/tcp)
RUSTFLOW_TEST_POSTGRES="postgresql://postgres:fixture-only@$address/write_scope" \
    cargo test --offline --locked -p flow-store-postgres --test write_scope_postgres \
    declared_overlap_arbitrates_without_blocking_other_assets -- --ignored --exact --nocapture
echo "target writer cases passed"
