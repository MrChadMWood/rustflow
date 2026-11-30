#!/usr/bin/env bash
# Run the native recovery CLI against a disposable, socket-only PostgreSQL 16.4.
set -euo pipefail

if [[ $# != 1 || ! -f $1 || ! -x $1 ]]; then
    printf 'Usage: %s /path/to/built/flow\n' "$0" >&2
    exit 2
fi
flow=$(realpath -- "$1")
cd -- "$(dirname -- "$0")/.."

scratch=$(mktemp -d /tmp/rustflow-pg-cli.XXXXXXXX)
cid=
cleanup() {
    local status=$?
    if [[ -n "$cid" ]]; then docker rm -fv "$cid" >/dev/null || status=1; fi
    rm -rf -- "$scratch" || status=1
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# PostgreSQL runs as a different UID in Docker. Only the socket subdirectory
# is mounted; its mode-0700 host parent makes the local trust socket private.
socket=$scratch/socket
mkdir -- "$socket"
chmod 1777 -- "$socket"
cid=$(docker run -d --pull=never --network none -e POSTGRES_HOST_AUTH_METHOD=trust \
    --mount "type=bind,src=$socket,dst=/fixture-socket" postgres:16.4 \
    -c listen_addresses= -c unix_socket_directories=/var/run/postgresql,/fixture-socket \
    -c fsync=on -c full_page_writes=on -c synchronous_commit=on)

ready() {
    for ((i = 0; i < 60; i++)); do
        # Do not mistake the entrypoint's transient init server for the final one.
        if [[ -S $socket/.s.PGSQL.5432 ]] && docker exec "$cid" sh -c \
            '[ "$(cat /proc/1/comm)" = postgres ] && pg_isready -h /fixture-socket -U postgres -q'; then
            return 0
        fi
        sleep 0.5
    done
    docker logs "$cid" >&2
    return 1
}
ready

RUSTFLOW_TEST_POSTGRES="host=$socket port=5432 dbname=postgres user=postgres" \
    cargo test --locked -p flow-store-postgres --test protected_postgres \
    hold_inspection_pages_reservations_without_resolving -- --ignored --exact

admin() {
    docker exec -i "$cid" psql -X -h /fixture-socket -U postgres -d postgres -v ON_ERROR_STOP=1 "$@"
}
admin <<'SQL'
CREATE ROLE recovery_reader LOGIN;
ALTER ROLE recovery_reader SET default_transaction_read_only = on;
REVOKE ALL ON DATABASE postgres FROM PUBLIC;
GRANT CONNECT ON DATABASE postgres TO recovery_reader;
GRANT USAGE ON SCHEMA flow_native_v1 TO recovery_reader;
GRANT SELECT ON flow_native_v1.deployment, flow_native_v1.write_reservation,
    flow_native_v1.invocation, flow_native_v1.attempt, flow_native_v1.acceptance,
    flow_native_v1.declared_write TO recovery_reader;
SQL

# Match the identity and records left by the protected_postgres seed test.
printf -v namespace '%128s' ''
namespace=${namespace// /n}
read_recovery() {
    local action=$1 ns=$2 incarnation=$3
    shift 3
    env -i "$flow" recovery "$action" --postgres-socket "$socket" 5432 postgres \
        recovery_reader "$ns" "$incarnation" "$@" --json
}

read_recovery list "$namespace" original --limit 3 >"$scratch/list.json"
read_recovery hold "$namespace" original run rev failure >"$scratch/hold.json"
read_recovery hold "$namespace" original run rev a-success >"$scratch/missing.json"

# Only toggle the fixture's deployment state; this is not a restore test.
admin -c 'UPDATE flow_native_v1.deployment SET active = false WHERE singleton'
read_recovery list "$namespace" original --limit 3 >"$scratch/inactive-list.json"
read_recovery hold "$namespace" original run rev failure >"$scratch/inactive-hold.json"

if read_recovery list wrong-namespace original --limit 3 >"$scratch/wrong-namespace.json"; then
    echo 'list unexpectedly accepted the wrong namespace' >&2
    exit 1
fi
if read_recovery hold "$namespace" wrong-incarnation run rev failure >"$scratch/wrong-incarnation.json"; then
    echo 'hold unexpectedly accepted the wrong incarnation' >&2
    exit 1
fi

python3 -I - "$scratch" "$namespace" <<'PY'
import json
import sys
from pathlib import Path

scratch = Path(sys.argv[1])


def response(name):
    return json.loads((scratch / f"{name}.json").read_text())


page = response("list")["data"]
assert page == response("inactive-list")["data"]
assert page["scanned"] == 3, page
assert [h["invocation"]["task"] for h in page["holds"]] == ["z-active", "failure", "cancelled"], page
assert page["next"] == page["holds"][-1]["generation"], page

hold = response("hold")["data"]
assert hold == response("inactive-hold")["data"]
assert hold["found"] is True, hold
assert hold["invocation"] == {"run": "run", "revision": "rev", "task": "failure"}, hold
record = hold["record"]
assert record["summary"] == page["holds"][1], record
assert record["summary"]["invocation"] == hold["invocation"], record
assert record["summary"]["reason"] == {"kind": "accepted_failure", "commit": "failed-commit"}, record
assert record["namespace"] == sys.argv[2], record
scopes = record["scopes"]
assert len(scopes) == 3, scopes
assert {tuple(sorted(scope.items())) for scope in scopes} == {
    (("kind", "resource"), ("name", "warehouse")),
    (("asset", "audit"), ("kind", "asset"), ("partition", None)),
    (("asset", "orders"), ("kind", "asset"), ("partition", "daily")),
}, scopes

missing = response("missing")["data"]
assert missing["found"] is False and missing["record"] is None, missing
for case in ("wrong-namespace", "wrong-incarnation"):
    error = response(case)
    assert error["error"]["code"] == "READ_FAILED", error
    assert error.get("data") is None and str(scratch) not in json.dumps(error), error
PY
echo 'PostgreSQL recovery CLI fixture passed'
