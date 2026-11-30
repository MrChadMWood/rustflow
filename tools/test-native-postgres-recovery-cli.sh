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

seed() {
    RUSTFLOW_TEST_POSTGRES="host=$socket port=5432 dbname=$1 user=postgres" \
        cargo test --locked -p flow-store-postgres --test "$2" "$3" -- --ignored --exact
}
seed postgres protected_postgres hold_inspection_pages_reservations_without_resolving
docker exec "$cid" createdb -h /fixture-socket -U postgres repeat_history
seed repeat_history protected_consumption_postgres \
    deliberate_repeat::postgres_audit_is_atomic_and_arbitrates_with_reconciliation
docker exec "$cid" createdb -h /fixture-socket -U postgres held_history
seed held_history protected_consumption_postgres \
    deliberate_repeat::held_resolution::postgres_held_resolution_rolls_back_and_arbitrates

admin() {
    local db=$1
    shift
    docker exec -i "$cid" psql -X -h /fixture-socket -U postgres -d "$db" -v ON_ERROR_STOP=1 "$@"
}
admin postgres <<'SQL'
CREATE ROLE recovery_reader LOGIN;
ALTER ROLE recovery_reader SET default_transaction_read_only = on;
REVOKE ALL ON DATABASE postgres FROM PUBLIC;
GRANT CONNECT ON DATABASE postgres TO recovery_reader;
GRANT USAGE ON SCHEMA flow_native_v1 TO recovery_reader;
GRANT SELECT ON flow_native_v1.deployment, flow_native_v1.write_reservation,
    flow_native_v1.invocation, flow_native_v1.attempt, flow_native_v1.acceptance,
    flow_native_v1.declared_write TO recovery_reader;
SQL
admin repeat_history <<'SQL'
REVOKE ALL ON DATABASE repeat_history FROM PUBLIC;
GRANT CONNECT ON DATABASE repeat_history TO recovery_reader;
GRANT USAGE ON SCHEMA flow_native_v1 TO recovery_reader;
GRANT SELECT ON flow_native_v1.deployment, flow_native_v1.write_reservation,
    flow_native_v1.invocation, flow_native_v1.attempt, flow_native_v1.acceptance,
    flow_native_v1.declared_write, flow_native_v1.deliberate_repeat,
    flow_native_v1.deliberate_repeat_use, flow_native_v1.worker, flow_native_v1.non_start_use,
     flow_native_v1.protected_key TO recovery_reader;
SQL
admin held_history <<'SQL'
REVOKE ALL ON DATABASE held_history FROM PUBLIC;
GRANT CONNECT ON DATABASE held_history TO recovery_reader;
GRANT USAGE ON SCHEMA flow_native_v1 TO recovery_reader;
GRANT SELECT ON flow_native_v1.deployment, flow_native_v1.write_reservation,
    flow_native_v1.invocation, flow_native_v1.attempt, flow_native_v1.acceptance,
    flow_native_v1.declared_write, flow_native_v1.held_resolution,
    flow_native_v1.non_start_use, flow_native_v1.deliberate_repeat_use,
    flow_native_v1.write_exclusion_release, flow_native_v1.consumption_reconciliation TO recovery_reader;
SQL

# Match the identity and records left by the protected_postgres seed test.
printf -v namespace '%128s' ''
namespace=${namespace// /n}
read_recovery() {
    local db=$1 action=$2 ns=$3 incarnation=$4
    shift 4
    env -i "$flow" recovery "$action" --postgres-socket "$socket" 5432 "$db" \
        recovery_reader "$ns" "$incarnation" "$@" --json
}

read_recovery postgres list "$namespace" original --limit 3 >"$scratch/list.json"
read_recovery postgres hold "$namespace" original run rev failure >"$scratch/hold.json"
read_recovery postgres hold "$namespace" original run rev a-success >"$scratch/missing.json"

# Only toggle the fixture's deployment state; this is not a restore test.
deactivate='UPDATE flow_native_v1.deployment SET active = false WHERE singleton'
admin postgres -c "$deactivate"
read_recovery postgres list "$namespace" original --limit 3 >"$scratch/inactive-list.json"
read_recovery postgres hold "$namespace" original run rev failure >"$scratch/inactive-hold.json"

if read_recovery postgres list wrong-namespace original --limit 3 >"$scratch/wrong-namespace.json"; then
    echo 'list unexpectedly accepted the wrong namespace' >&2
    exit 1
fi
if read_recovery postgres hold "$namespace" wrong-incarnation run rev failure >"$scratch/wrong-incarnation.json"; then
    echo 'hold unexpectedly accepted the wrong incarnation' >&2
    exit 1
fi

# The native repeat fixture recorded a real audit while leaving the original
# held. Read both through the same SELECT-only login, never through the seeder.
consumption_ns=workspace:r128:0123456789abcdef0123456789abcdef
repeat_read() {
    read_recovery repeat_history "$1" "$consumption_ns" deliberate-repeat-source "$2" rev root
}
repeat_read hold repeat-still-held >"$scratch/repeat-original-hold.json"
repeat_read deliberate-repeat repeat-still-held >"$scratch/repeat-found.json"
repeat_read hold repeat-never-authorized >"$scratch/repeat-unaudited-hold.json"
repeat_read deliberate-repeat repeat-never-authorized >"$scratch/repeat-missing.json"
repeat_read deliberate-repeat repeat-still-held-replacement >"$scratch/repeat-replacement.json"
repeat_read hold repeat-still-held >"$scratch/repeat-hold-after.json"
admin repeat_history -c "$deactivate"
repeat_read deliberate-repeat repeat-still-held >"$scratch/repeat-inactive.json"

# Read the committed audit pair by original invocation, not the replacement.
# The original remains held, and deactivation must not hide the audit history.
held_read() {
    read_recovery held_history "$1" "$consumption_ns" held-resolution-source "$2" rev root
}
held_read hold resolution-failed >"$scratch/resolution-hold.json"
held_read held-resolutions resolution-failed >"$scratch/resolution-found.json"
held_read held-resolutions resolution-failed-replacement >"$scratch/resolution-missing.json"
held_read hold resolution-failed >"$scratch/resolution-hold-after.json"
admin held_history -c "$deactivate"
held_read held-resolutions resolution-failed >"$scratch/resolution-inactive.json"

python3 -I - "$scratch" "$namespace" "$consumption_ns" <<'PY'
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


def root_id(run):
    return {"run": run, "revision": "rev", "task": "root"}


original = response("repeat-original-hold")["data"]
assert original["found"] is True, original
assert original == response("repeat-hold-after")["data"]
original_id = root_id("repeat-still-held")
hold_details = original["record"]
assert original["invocation"] == hold_details["summary"]["invocation"] == original_id, original
assert hold_details["namespace"] == sys.argv[3], original
assert hold_details["summary"]["reason"] == {"kind": "cancelled_after_admission"}, original
assert hold_details["scopes"] == [
    {"kind": "resource", "name": "repeat-still-held"},
    {"kind": "resource", "name": "repeat-still-held-second-scope"},
], original

repeat = response("repeat-found")["data"]
assert repeat["found"] is True, repeat
assert repeat == response("repeat-inactive")["data"]
assert repeat == {
    "invocation": original_id,
    "found": True,
    "record": {
        "authority": {"namespace": sys.argv[3], "incarnation": "deliberate-repeat-source"},
        "original": hold_details,
        "actor": "repeat-operator",
        "reason": "accept-duplicate-risk",
        "replacement": root_id("repeat-still-held-replacement"),
        "risk": "possible_overlap_and_duplicate_effects",
    },
}, repeat

assert response("repeat-unaudited-hold")["data"]["found"] is True
for case, run in (
    ("repeat-missing", "repeat-never-authorized"),
    ("repeat-replacement", "repeat-still-held-replacement"),
):
    absent = response(case)["data"]
    assert absent["found"] is False, absent
    assert absent == {"invocation": root_id(run), "found": False, "record": None}, absent


original = response("resolution-hold")["data"]
assert original["found"] is True, original
assert original == response("resolution-hold-after")["data"]
original_id = root_id("resolution-failed")
hold_details = original["record"]
summary = hold_details["summary"]
assert original["invocation"] == summary["invocation"] == original_id, original
assert summary["reason"] == {"kind": "accepted_failure", "commit": "resolution-failed"}, original
assert hold_details["namespace"] == sys.argv[3], original
assert hold_details["scopes"] == [
    {"kind": "resource", "name": "resolution-failed"},
    {"kind": "resource", "name": "resolution-failed-second-scope"},
], original

history = response("resolution-found")["data"]
assert history == response("resolution-inactive")["data"]
generations = [record["audit_generation"] for record in history["records"]]
assert len(generations) == 2, history
assert all(isinstance(g, str) and g == str(int(g)) for g in generations), history
assert int(summary["generation"]) < int(generations[0]) < int(generations[1]), history
assert history == {
    "invocation": original_id,
    "records": [
        {
            "authority": {"namespace": sys.argv[3], "incarnation": "held-resolution-source"},
            "hold": hold_details,
            "action": action,
            "actor": "resolution-operator",
            "reason": reason,
            "audit_generation": generation,
        }
        for (action, reason), generation in zip(
            [("keep_held", "await-evidence"), ("abandon", "no-replacement")], generations
        )
    ],
}, history
assert response("resolution-missing")["data"] == {
    "invocation": root_id("resolution-failed-replacement"),
    "records": [],
}
PY
echo 'PostgreSQL recovery CLI fixture passed'
