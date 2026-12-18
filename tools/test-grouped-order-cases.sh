#!/usr/bin/env bash
# R32 explicitly grouped ordered consumption (P34/W26, P33/W25) and definite
# ordered declaration refusal codes on native SQLite
# and a disposable loopback-only PostgreSQL 16.4 container from the cached image.
# Set CARGO_TARGET_DIR for a private build cache. Never uses a shared server.
set -euo pipefail
cd -- "$(dirname -- "$0")/.."

for test in grouped_order_waits_across_runs_and_reconciles_only_the_original_group \
    ordered_declaration_refusals_are_classified_before_any_write; do
    cargo test --offline --locked -p flow-store --lib \
        "native_task::capture_order::tests::$test" -- --exact --test-threads 2 --nocapture
done
cargo test --offline --locked -p flow-store-postgres --test grouped_order_postgres --no-run

cid=$(docker run -d --pull=never --memory=512m --cpus=1 -e POSTGRES_PASSWORD=fixture-only \
    -p 127.0.0.1::5432 postgres:16.4 \
    -c fsync=on -c full_page_writes=on -c synchronous_commit=on)
trap 'docker rm -fv "$cid" >/dev/null' EXIT
docker image inspect --format 'image: {{.Id}}' postgres:16.4

for ((i = 0; i < 80; i++)); do
    if docker exec "$cid" psql -XAtw -h 127.0.0.1 -U postgres -c 'SELECT 1' >/dev/null 2>&1; then
        break
    fi
    sleep 0.5
done
version=$(docker exec "$cid" psql -XAtw -h 127.0.0.1 -U postgres -c 'SHOW server_version_num')
[[ $version == 160004 ]] || { echo "expected PostgreSQL 16.4, got $version" >&2; exit 1; }
echo "server_version_num: $version"
address=$(docker port "$cid" 5432/tcp)
for test in grouped_order_waits_across_connections_and_reconciles_only_the_original_group \
    grouped_scope_after_completed_empty_gates_first_group_by_its_predicate \
    ordered_declaration_refusals_are_classified_before_any_write; do
    db=${test:0:40}
    docker exec "$cid" createdb -h 127.0.0.1 -U postgres "$db"
    RUSTFLOW_TEST_POSTGRES="postgresql://postgres:fixture-only@$address/$db" \
        cargo test --offline --locked -p flow-store-postgres --test grouped_order_postgres \
        "$test" -- --ignored --exact --nocapture
done
echo "grouped order cases passed"
