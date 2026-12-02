#!/usr/bin/env bash
# Run from the repository root. Disposable stock PostgreSQL; TCP published
# only on a kernel-assigned host loopback port. Never pull the image.
set -euo pipefail
umask 077
work=$(mktemp -d "${TMPDIR:-/tmp}/rf-m201-rust-pg.XXXXXX")
name=${work##*/}
cleanup() {
    docker rm -f "$name" >/dev/null 2>&1 || true
    docker network rm "$name" >/dev/null 2>&1 || true
    rm -rf -- "$work"
}
trap cleanup EXIT
mkdir "$work/socket"
chmod 0777 "$work/socket"
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=FixtureRoot \
    -keyout "$work/root.key" -out "$work/root.crt" >/dev/null 2>&1
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=UnrelatedRoot \
    -keyout "$work/other.key" -out "$work/other.crt" >/dev/null 2>&1
openssl req -new -newkey rsa:2048 -nodes -subj /CN=db.fixture.invalid \
    -keyout "$work/server.key" -out "$work/server.csr" >/dev/null 2>&1
printf '%s\n' 'subjectAltName=DNS:db.fixture.invalid' 'extendedKeyUsage=serverAuth' > "$work/extensions"
openssl x509 -req -days 1 -in "$work/server.csr" -CA "$work/root.crt" -CAkey "$work/root.key" \
    -CAcreateserial -extfile "$work/extensions" -out "$work/server.crt" >/dev/null 2>&1
openssl x509 -in "$work/root.crt" -outform DER -out "$work/root.der"
openssl x509 -in "$work/other.crt" -outform DER -out "$work/other.der"
for role in worker control acceptance issuer publisher retire discovery oracle; do
    printf '%s' "$(openssl rand -hex 24)" > "$work/$role.secret"
done

container() { docker exec "$name" "$@"; }
admin() {
    docker exec -i "$name" gosu postgres psql -h /fixture/socket -p 5543 -d postgres -XqAtw -v ON_ERROR_STOP=1
}
docker network create "$name" >/dev/null
docker run --detach --pull=never --network "$name" --name "$name" --publish '127.0.0.1::5543' \
    --tmpfs /data --mount "type=bind,source=$work/server.crt,target=/fixture/server.crt,readonly" \
    --mount "type=bind,source=$work/server.key,target=/fixture/server.key,readonly" \
    --mount "type=bind,source=$work/socket,target=/fixture/socket" \
    --entrypoint sleep postgres:16.4 infinity >/dev/null
container bash -ceu '
    install -d -o postgres -g postgres -m 0700 /data/pg
    install -o postgres -g postgres -m 0600 /fixture/server.key /data/server.key
    install -o postgres -g postgres -m 0644 /fixture/server.crt /data/server.crt
    gosu postgres initdb -D /data/pg --no-sync --locale=C --auth-local=trust --auth-host=scram-sha-256 >/dev/null
    cat >> /data/pg/postgresql.conf <<EOF
listen_addresses = '\''*'\''
port = 5543
unix_socket_directories = '\''/fixture/socket'\''
ssl = on
ssl_cert_file = '\''/data/server.crt'\''
ssl_key_file = '\''/data/server.key'\''
ssl_max_protocol_version = '\''TLSv1.2'\''
max_connections = 4
reserved_connections = 1
superuser_reserved_connections = 1
log_min_error_statement = panic
EOF
    cat > /data/pg/pg_hba.conf <<EOF
local   all postgres                                      trust
hostssl all fixture_worker,fixture_control,fixture_acceptance 0.0.0.0/0 scram-sha-256
hostssl fixture_inventory fixture_issuer,fixture_publisher,fixture_retire,fixture_discovery,fixture_oracle 0.0.0.0/0 scram-sha-256
hostssl all fixture_unbound                                0.0.0.0/0 trust
host    all all                                            0.0.0.0/0 reject
EOF
    gosu postgres pg_ctl -D /data/pg -l /dev/null -w -t 10 start >/dev/null
'
admin <<EOF
CREATE ROLE fixture_worker LOGIN PASSWORD '$(cat "$work/worker.secret")';
CREATE ROLE fixture_control LOGIN PASSWORD '$(cat "$work/control.secret")';
CREATE ROLE fixture_acceptance LOGIN PASSWORD '$(cat "$work/acceptance.secret")';
CREATE ROLE fixture_unbound LOGIN;
GRANT pg_use_reserved_connections TO fixture_control;
CREATE DATABASE fixture_inventory;
REVOKE ALL ON DATABASE fixture_inventory FROM PUBLIC;
CREATE ROLE fixture_issuer LOGIN CREATEROLE PASSWORD '$(cat "$work/issuer.secret")';
CREATE ROLE fixture_publisher LOGIN PASSWORD '$(cat "$work/publisher.secret")';
CREATE ROLE fixture_retire LOGIN PASSWORD '$(cat "$work/retire.secret")';
CREATE ROLE fixture_discovery LOGIN PASSWORD '$(cat "$work/discovery.secret")';
CREATE ROLE fixture_oracle LOGIN PASSWORD '$(cat "$work/oracle.secret")';
GRANT CONNECT ON DATABASE fixture_inventory TO fixture_worker, fixture_acceptance,
    fixture_issuer, fixture_publisher, fixture_retire, fixture_discovery, fixture_oracle;
EOF
test "$(admin <<<'SHOW server_version_num')" = 160004
port=$(docker port "$name" 5543/tcp)
[[ $port == 127.0.0.1:* ]]
transport_test() {
    RF_M201_FIXTURE="$work" RF_M201_ADDRESS="$port" \
        PGHOST=ambient.invalid PGHOSTADDR=127.0.0.2 PGPORT=1 PGUSER=ambient PGDATABASE=ambient \
        PGPASSWORD=ambient PGSSLMODE=disable PGCHANNELBINDING=disable PGSSLROOTCERT="$work/other.crt" \
        SSL_CERT_FILE="$work/other.crt" \
        cargo test -p flow-store-postgres --offline --locked --features remote-pg-startup \
        --test rust_tls_startup "$1" -- --ignored --exact --nocapture
}
transport_test authenticated_native_startup
RF_M201_FIXTURE="$work" RF_M201_ADDRESS="$port" \
    PGHOST=ambient.invalid PGUSER=ambient PGPASSWORD=ambient PGSSLMODE=disable PGCHANNELBINDING=disable \
    SSL_CERT_FILE="$work/other.crt" \
    cargo test -p flow-cli --offline --locked --features remote-pg-inventory-test --bin flow-local \
        runner::recovery::prepared_ordinary::inventory::tls_tests::bounded_inventory_tls -- --ignored --exact --nocapture
container bash -ceu 'gosu postgres pg_ctl -D /data/pg -m fast -w -t 10 stop >/dev/null
    printf "ssl = off\n" >> /data/pg/postgresql.conf
    gosu postgres pg_ctl -D /data/pg -l /dev/null -w -t 10 start >/dev/null'
transport_test refuses_real_tls_disabled_listener
container postgres --version
