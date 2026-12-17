#!/usr/bin/env bash
# R32 once-only failure-matrix cases (P29-P32, W19, W20) on native SQLite and a
# disposable loopback-only PostgreSQL 16.4 container from the cached image.
# Set CARGO_TARGET_DIR for a private build cache. Never uses a shared server.
set -euo pipefail
cd -- "$(dirname -- "$0")/.."

cargo test --offline --locked -p flow-runtime --test once_only_cases_sqlite \
    -- --test-threads 2 --nocapture
cargo test --offline --locked -p flow-store-postgres --test once_only_cases_postgres --no-run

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
        cargo test --offline --locked -p flow-store-postgres --test once_only_cases_postgres "$2" \
        -- --ignored --exact --nocapture
}

ready
version=$(docker exec "$cid" psql -XAtw -h 127.0.0.1 -U postgres -c 'SHOW server_version_num')
[[ $version == 160004 ]] || { echo "expected PostgreSQL 16.4, got $version" >&2; exit 1; }
echo "server_version_num: $version"
for db in once_lease once_completed once_release once_release_restore; do
    docker exec "$cid" createdb -h 127.0.0.1 -U postgres "$db"
done
run_case once_lease lease_loss_keeps_admission_and_hold_and_new_runs_cannot_bypass_it
run_case once_completed completed_once_scope_is_not_repeated_but_new_logical_operations_follow_policy
run_case once_release exclusion_release_does_not_start_a_queued_repeat_and_override_is_separate
run_case once_release_restore exclusion_release_race_and_inactive_restore_keep_one_decision
echo "hard restart (SIGKILL) of the PostgreSQL server"
docker kill --signal=KILL "$cid" >/dev/null
docker start "$cid" >/dev/null
ready
run_case once_lease lease_loss_held_scope_survives_server_restart
echo "once-only cases passed"
