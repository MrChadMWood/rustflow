#!/usr/bin/env bash
# Disposable PostgreSQL 16.4 for shared deployments: verified TLS on a
# kernel-assigned host loopback port (hostssl + SCRAM only; plaintext TCP is
# rejected) and an owner-private Unix socket for the plain native cases.
# Never pulls the image. Runs "$@" with the fixture environment, then removes
# the container and every generated file.
#
#   RUSTFLOW_TEST_POSTGRES                     socket DSN (superuser, trust)
#   RUSTFLOW_TEST_POSTGRES_TLS_URL             postgresql://rf_shared@127.0.0.1:PORT/rf_shared?...
#   RUSTFLOW_TEST_POSTGRES_TLS_PASSWORD_FILE   rf_shared's password (0600)
#   RUSTFLOW_TEST_POSTGRES_TLS_OTHER_ROOT      an unrelated CA certificate
#   RUSTFLOW_SHARED_FIXTURE                    the fixture directory
#
# RUSTFLOW_SHARED_FIXTURE_SAN (optional, for example IP:10.77.0.10) adds
# subject alternative names to the server certificate, for a lane that
# reaches the TLS port through a relay at another address.
set -euo pipefail
umask 077
mkdir -p /tmp/opencode
work=$(mktemp -d /tmp/opencode/rf-shared.XXXXXX)
name=${work##*/}
cleanup() {
    docker rm -f "$name" >/dev/null 2>&1 || true
    rm -rf -- "$work"
}
trap cleanup EXIT
mkdir "$work/socket"
chmod 0777 "$work/socket"
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=SharedFixtureRoot \
    -keyout "$work/root.key" -out "$work/root.crt" >/dev/null 2>&1
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=UnrelatedRoot \
    -keyout "$work/other.key" -out "$work/other.crt" >/dev/null 2>&1
openssl req -new -newkey rsa:2048 -nodes -subj /CN=localhost \
    -keyout "$work/server.key" -out "$work/server.csr" >/dev/null 2>&1
san="DNS:localhost,IP:127.0.0.1${RUSTFLOW_SHARED_FIXTURE_SAN:+,$RUSTFLOW_SHARED_FIXTURE_SAN}"
[[ $san =~ ^[A-Za-z0-9:.,-]+$ ]]
printf '%s\n' "subjectAltName=$san" 'extendedKeyUsage=serverAuth' > "$work/extensions"
openssl x509 -req -days 1 -in "$work/server.csr" -CA "$work/root.crt" -CAkey "$work/root.key" \
    -CAcreateserial -extfile "$work/extensions" -out "$work/server.crt" >/dev/null 2>&1
chmod 0644 "$work/root.crt" "$work/other.crt" "$work/server.crt"
chmod 0644 "$work/server.key"   # copied with owner postgres and 0600 inside
printf '%s' "$(openssl rand -hex 24)" > "$work/password"

docker run --detach --pull=never --name "$name" --publish '127.0.0.1::5432' \
    --tmpfs /data \
    --mount "type=bind,source=$work/server.crt,target=/fixture/server.crt,readonly" \
    --mount "type=bind,source=$work/server.key,target=/fixture/server.key,readonly" \
    --mount "type=bind,source=$work/socket,target=/fixture/socket" \
    --entrypoint sleep postgres:16.4 infinity >/dev/null
docker exec "$name" bash -ceu '
    install -d -o postgres -g postgres -m 0700 /data/pg
    install -o postgres -g postgres -m 0600 /fixture/server.key /data/server.key
    install -o postgres -g postgres -m 0644 /fixture/server.crt /data/server.crt
    gosu postgres initdb -D /data/pg --no-sync --locale=C --auth-local=trust --auth-host=scram-sha-256 >/dev/null
    cat >> /data/pg/postgresql.conf <<EOF
listen_addresses = '\''*'\''
unix_socket_directories = '\''/fixture/socket'\''
unix_socket_permissions = 0777
ssl = on
ssl_cert_file = '\''/data/server.crt'\''
ssl_key_file = '\''/data/server.key'\''
ssl_min_protocol_version = '\''TLSv1.2'\''
max_connections = 200
fsync = off
EOF
    cat > /data/pg/pg_hba.conf <<EOF
local   all     all                     trust
hostssl rf_shared rf_shared 0.0.0.0/0   scram-sha-256
host    all     all     0.0.0.0/0       reject
EOF
    gosu postgres pg_ctl -D /data/pg -l /data/log -w -t 20 start >/dev/null
'
admin() { docker exec -i "$name" gosu postgres psql -h /fixture/socket -d postgres -XqAtw -v ON_ERROR_STOP=1; }
admin <<EOF
CREATE ROLE rf_shared LOGIN PASSWORD '$(cat "$work/password")';
CREATE DATABASE rf_shared OWNER rf_shared;
REVOKE ALL ON DATABASE rf_shared FROM PUBLIC;
CREATE DATABASE rf_native;
EOF
test "$(admin <<<'SHOW server_version_num')" = 160004
port=$(docker port "$name" 5432/tcp)
[[ $port == 127.0.0.1:* ]]
export RUSTFLOW_SHARED_FIXTURE="$work"
export RUSTFLOW_TEST_POSTGRES="host=$work/socket port=5432 user=postgres dbname=rf_native"
export RUSTFLOW_TEST_POSTGRES_TLS_URL="postgresql://rf_shared@127.0.0.1:${port#127.0.0.1:}/rf_shared?sslmode=verify-full&sslrootcert=$work/root.crt"
export RUSTFLOW_TEST_POSTGRES_TLS_PASSWORD_FILE="$work/password"
export RUSTFLOW_TEST_POSTGRES_TLS_OTHER_ROOT="$work/other.crt"
# Ambient libpq/TLS settings must not matter.
export PGHOST=ambient.invalid PGUSER=ambient PGPASSWORD=ambient PGSSLMODE=disable \
    SSL_CERT_FILE="$work/other.crt"
"$@"
