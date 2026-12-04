#!/usr/bin/env bash
# Run only the private ordered S3 handoff, using cached local images.
set -euo pipefail
umask 077

if [[ ($# != 1 && $# != 3) || ! -x $1 ]]; then
    echo "usage: bash $0 /path/to/s3_bundle_postgres-test-executable [INSTALLED_VENV_PYTHON WHEEL_COMMIT]" >&2
    exit 2
fi
test_executable=$(realpath -- "$1")
support=$(realpath -- "$(dirname -- "$0")")
installed_python=
if [[ $# == 3 ]]; then
    # Resolve the directory, not the venv interpreter's executable symlink.
    installed_python=$(realpath -- "$(dirname -- "$2")")/$(basename -- "$2")
    wheel_commit=$3
    [[ -x $installed_python && $wheel_commit =~ ^[a-f0-9]{40}$ ]]
    # Check the socket filter and exact installed release before allocating services.
    "$installed_python" -I "$support/installed_ordered_status.py" verify "$wheel_commit"
    sha256sum "$test_executable"
    source "$support/installed-ordered-status-fixture.sh"
fi
case_name='ordered_capture::ordered_s3_handoff::private_ordered_s3_handoff_uses_original_version_and_does_not_redispatch'
command -v socat >/dev/null
command -v timeout >/dev/null
if [[ $(timeout 10s "$test_executable" --ignored --exact --list --format terse "$case_name") != "$case_name: test" ]]; then
    echo "test executable does not contain the required ignored ordered S3 case" >&2
    exit 2
fi
docker() { command docker --host unix:///var/run/docker.sock "$@"; }

pg_image='postgres@sha256:e62fbf9d3e2b49816a32c400ed2dba83e3b361e6833e624024309c35d334b412'
minio_image='minio/minio@sha256:6f23072e3e222e64fe6f86b31a7f7aca971e5129e55cbccef649b109b8e651a1'
docker image inspect --format 'cached image {{.Id}} {{json .RepoDigests}}' "$pg_image" "$minio_image"
secret() { openssl rand -hex 16; }
scratch=$(mktemp -d /tmp/opencode/ordered-s3-services.XXXXXX)
network=
pg=
s3=
pg_forward=
s3_forward=
cleanup() {
    local status=$? cleanup_failed=0
    trap - EXIT
    for pid in "$pg_forward" "$s3_forward"; do
        if [[ -n "$pid" ]]; then
            kill "$pid" 2>/dev/null || :
            wait "$pid" 2>/dev/null || :
        fi
    done
    for container in "$s3" "$pg"; do
        if [[ -n "$container" ]]; then
            docker rm -fv "$container" >/dev/null || cleanup_failed=1
        fi
    done
    if [[ -n "$network" ]]; then
        docker network rm "$network" >/dev/null || cleanup_failed=1
    fi
    rm -rf -- "$scratch"
    if (( cleanup_failed )); then
        echo "ordered fixture cleanup failed; network=$network pg=$pg minio=$s3" >&2
        exit 1
    fi
    echo "ordered fixture retired (loopback forwards, containers, volumes, private network)"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

network=$(docker network create --internal "ordered-s3-$(secret)")
pg_docker_args=() pg_server_args=()
if [[ -n "$installed_python" ]]; then installed_socket_setup; fi
pg=$(POSTGRES_PASSWORD=$(secret) docker run -d --pull=never --network "$network" \
    "${pg_docker_args[@]}" -e POSTGRES_PASSWORD "$pg_image" \
    -c fsync=on -c full_page_writes=on -c synchronous_commit=on "${pg_server_args[@]}")
s3=$(MINIO_ROOT_USER=$(secret) MINIO_ROOT_PASSWORD=$(secret) \
    docker run -d --pull=never --network "$network" \
    -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD -e MINIO_UPDATE=off -e MINIO_BROWSER=off \
    "$minio_image" server /data --console-address 127.0.0.1:9001)

# The internal Docker bridge has no external route and no published ports.
# Only this host's loopback sees the two forwarded service sockets.
container_ip() { docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$1"; }
pg_ip=$(container_ip "$pg")
s3_ip=$(container_ip "$s3")
for ip in "$pg_ip" "$s3_ip"; do
    [[ "$ip" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]]
done
socat -d -d TCP4-LISTEN:0,bind=127.0.0.1,reuseaddr,fork "TCP4:$pg_ip:5432,connect-timeout=3" \
    2>"$scratch/pg-forward.log" &
pg_forward=$!
socat -d -d TCP4-LISTEN:0,bind=127.0.0.1,reuseaddr,fork "TCP4:$s3_ip:9000,connect-timeout=3" \
    2>"$scratch/s3-forward.log" &
s3_forward=$!
address() {
    local addr
    for ((i = 0; i < 40; i++)); do
        addr=$(sed -nE 's/^.*listening on AF=2 (127\.0\.0\.1:[0-9]+)$/\1/p' "$1")
        if [[ -n "$addr" ]]; then printf '%s\n' "$addr"; return; fi
        sleep .1
    done
    cat "$1" >&2
    return 1
}
pg_address=$(address "$scratch/pg-forward.log")
s3_address=$(address "$scratch/s3-forward.log")
pg_ready() { docker exec "$pg" sh -c '[ "$(cat /proc/1/comm)" = postgres ] && pg_isready -h 127.0.0.1 -U postgres -q'; }
for ((i = 0; i < 60; i++)); do
    if pg_ready 2>/dev/null; then break; fi
    sleep .5
done
pg_ready
docker exec "$pg" postgres --version
for ((i = 0; i < 60; i++)); do
    if curl -q -fsS --noproxy '*' --max-time 1 "http://$s3_address/minio/health/ready" >/dev/null 2>&1; then break; fi
    sleep .5
done
curl -q -fsS --noproxy '*' --max-time 2 "http://$s3_address/minio/health/ready" >/dev/null
docker exec "$s3" minio --version

source_pass=$(secret)
writer_pass=$(secret)
observer_pass=$(secret)
source_incarnation="source-$(secret)"
target_incarnation="target-$(secret)"
if ! {
    printf '\\set source_pass %s\n' "$source_pass"
    printf '\\set writer_pass %s\n' "$writer_pass"
    printf '\\set observer_pass %s\n' "$observer_pass"
    printf '\\set target_incarnation %s\n' "$target_incarnation"
    cat <<'SQL'
CREATE ROLE ordered_source LOGIN PASSWORD :'source_pass';
CREATE ROLE ordered_writer LOGIN PASSWORD :'writer_pass';
CREATE ROLE ordered_observer LOGIN PASSWORD :'observer_pass';
CREATE DATABASE ordered_source_db OWNER ordered_source;
CREATE DATABASE ordered_destination_db;
REVOKE ALL ON DATABASE postgres, template1, ordered_source_db, ordered_destination_db FROM PUBLIC;
GRANT CONNECT ON DATABASE ordered_destination_db TO ordered_writer, ordered_observer;
\connect ordered_destination_db
CREATE SCHEMA ordered_fixture;
CREATE TABLE ordered_fixture.binding (
    target text PRIMARY KEY CHECK (target = 'fixture-warehouse'),
    incarnation text NOT NULL UNIQUE
);
INSERT INTO ordered_fixture.binding VALUES ('fixture-warehouse', :'target_incarnation');
CREATE TABLE ordered_fixture.effect (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    incarnation text NOT NULL REFERENCES ordered_fixture.binding (incarnation),
    operation text NOT NULL,
    body bytea NOT NULL
);
CREATE TABLE ordered_fixture.receipt (
    effect bigint PRIMARY KEY REFERENCES ordered_fixture.effect (id),
    evidence text NOT NULL
);
GRANT USAGE ON SCHEMA ordered_fixture TO ordered_writer, ordered_observer;
GRANT SELECT ON ordered_fixture.binding TO ordered_writer;
GRANT SELECT (id) ON ordered_fixture.effect TO ordered_writer;
GRANT INSERT ON ordered_fixture.effect, ordered_fixture.receipt TO ordered_writer;
GRANT SELECT ON ALL TABLES IN SCHEMA ordered_fixture TO ordered_observer;
SQL
} | timeout 30s docker exec -i "$pg" psql -X -q -U postgres -v ON_ERROR_STOP=1 >"$scratch/provision-pg.log" 2>&1; then
    echo "disposable PostgreSQL role/database provisioning failed" >&2
    exit 1
fi

publisher_key=$(secret)
publisher_secret=$(secret)
reader_key=$(secret)
reader_secret=$(secret)
timeout 30s docker exec -i "$s3" sh -eu -c '
    read -r publisher_key publisher_secret reader_key reader_secret
    export MC_CONFIG_DIR=$(mktemp -d)
    trap "rm -rf -- \"$MC_CONFIG_DIR\"" EXIT
    mc alias set private http://127.0.0.1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"
    mc mb private/native-fixture
    mc version enable private/native-fixture
    printf "%s\n" '"'"'{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:PutObject","s3:GetObject","s3:GetObjectVersion"],"Resource":"arn:aws:s3:::native-fixture/*"}]}'"'"' >"$MC_CONFIG_DIR/publisher.json"
    printf "%s\n" '"'"'{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObjectVersion"],"Resource":"arn:aws:s3:::native-fixture/*"}]}'"'"' >"$MC_CONFIG_DIR/reader.json"
    mc admin policy create private ordered-publisher "$MC_CONFIG_DIR/publisher.json"
    mc admin policy create private ordered-reader "$MC_CONFIG_DIR/reader.json"
    mc admin user add private "$publisher_key" "$publisher_secret"
    mc admin user add private "$reader_key" "$reader_secret"
    mc admin policy attach private ordered-publisher --user "$publisher_key"
    mc admin policy attach private ordered-reader --user "$reader_key"
' >"$scratch/provision-s3.log" 2>&1 \
    <<<"$publisher_key $publisher_secret $reader_key $reader_secret" || {
    echo "disposable MinIO versioning/user provisioning failed" >&2
    exit 1
}

printf 'ordered fixture provisioned: %s -> %s, versioned MinIO with private publisher and reader\n' \
    "$source_incarnation" "$target_incarnation"
RUSTFLOW_TEST_ORDERED_SOURCE="postgresql://ordered_source:$source_pass@$pg_address/ordered_source_db" \
RUSTFLOW_TEST_ORDERED_DESTINATION="postgresql://ordered_writer:$writer_pass@$pg_address/ordered_destination_db" \
RUSTFLOW_TEST_ORDERED_OBSERVER="postgresql://ordered_observer:$observer_pass@$pg_address/ordered_destination_db" \
RUSTFLOW_TEST_ORDERED_SOURCE_INCARNATION="$source_incarnation" \
RUSTFLOW_TEST_ORDERED_TARGET_INCARNATION="$target_incarnation" \
RUSTFLOW_TEST_ORDERED_MINIO="http://$s3_address" \
RUSTFLOW_TEST_ORDERED_S3_PUBLISHER="$publisher_key:$publisher_secret" \
RUSTFLOW_TEST_ORDERED_S3_READER="$reader_key:$reader_secret" \
    timeout --kill-after=5s 90s "$test_executable" --ignored --exact --nocapture "$case_name"

if [[ -n "$installed_python" ]]; then run_installed_status; fi
