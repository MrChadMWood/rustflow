#!/usr/bin/env bash
# R32 native cases for a resource claim that expires while old work continues
# (P16) and no-repeat recovery across worker, route and regrouping changes
# (WP11): native SQLite and a disposable loopback-only PostgreSQL 16.4
# container from the cached image, including placed protected and write-once
# claims under placement revisions. Set CARGO_TARGET_DIR for a private build
# cache. Never uses a shared server. Installed coverage is separate; see
# docs/runbooks/postgres-preview.md (postgres-ordered-hold-paused,
# postgres-ordered-placed-hold).
set -euo pipefail
cd -- "$(dirname -- "$0")/.."

cargo test --offline --locked -p flow-store --lib \
    native_task::tests::placement::regrouping_held_write_preserves_exact_once_recovery_authority \
    -- --exact --test-threads 1
cargo test --offline --locked -p flow-store-postgres --test protected_postgres --no-run
cargo test --offline --locked -p flow-store-postgres --test no_repeat_recovery_postgres --no-run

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
        cargo test --offline --locked -p flow-store-postgres --test "$2" "$3" \
        -- --ignored --exact --nocapture
}

ready
version=$(docker exec "$cid" psql -XAtw -h 127.0.0.1 -U postgres -c 'SHOW server_version_num')
[[ $version == 160004 ]] || { echo "expected PostgreSQL 16.4, got $version" >&2; exit 1; }
echo "server_version_num: $version"
for db in resource_expiry no_repeat placed_no_repeat; do
    docker exec "$cid" createdb -h 127.0.0.1 -U postgres "$db"
done
run_case resource_expiry protected_postgres resource_hold_survives_live_worker_lease_loss
run_case no_repeat no_repeat_recovery_postgres \
    worker_route_and_regroup_changes_keep_protected_admission_and_holds
run_case placed_no_repeat no_repeat_recovery_postgres \
    placed_protected_claims_obey_placement_and_keep_holds_across_policy_changes
echo "resource expiry and no-repeat recovery cases passed"
