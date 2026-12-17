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
docker exec "$cid" createdb -h /fixture-socket -U postgres once_history
seed once_history once_recovery_postgres seed_once_recovery_restore_source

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
# Deliberate-repeat history revalidates that neither pinned consumption scope
# is bound to strict ordered capture, so the reader needs that table as well.
admin repeat_history <<'SQL'
REVOKE ALL ON DATABASE repeat_history FROM PUBLIC;
GRANT CONNECT ON DATABASE repeat_history TO recovery_reader;
GRANT USAGE ON SCHEMA flow_native_v1 TO recovery_reader;
GRANT SELECT ON flow_native_v1.deployment, flow_native_v1.write_reservation,
    flow_native_v1.invocation, flow_native_v1.attempt, flow_native_v1.acceptance,
    flow_native_v1.declared_write, flow_native_v1.deliberate_repeat,
    flow_native_v1.deliberate_repeat_use, flow_native_v1.worker, flow_native_v1.non_start_use,
    flow_native_v1.protected_key, flow_native_v1.ordered_capture_scope TO recovery_reader;
SQL
admin held_history <<'SQL'
REVOKE ALL ON DATABASE held_history FROM PUBLIC;
GRANT CONNECT ON DATABASE held_history TO recovery_reader;
GRANT USAGE ON SCHEMA flow_native_v1 TO recovery_reader;
GRANT SELECT ON flow_native_v1.deployment, flow_native_v1.write_reservation,
    flow_native_v1.invocation, flow_native_v1.attempt, flow_native_v1.acceptance,
    flow_native_v1.declared_write, flow_native_v1.held_resolution,
    flow_native_v1.non_start_use, flow_native_v1.deliberate_repeat_use, flow_native_v1.once_recovery_use,
    flow_native_v1.write_exclusion_release, flow_native_v1.consumption_reconciliation TO recovery_reader;
SQL
admin once_history <<'SQL'
REVOKE ALL ON DATABASE once_history FROM PUBLIC;
GRANT CONNECT ON DATABASE once_history TO recovery_reader;
GRANT USAGE ON SCHEMA flow_native_v1 TO recovery_reader;
GRANT SELECT ON flow_native_v1.deployment, flow_native_v1.write_reservation,
    flow_native_v1.invocation, flow_native_v1.attempt, flow_native_v1.acceptance,
    flow_native_v1.declared_write, flow_native_v1.worker, flow_native_v1.once_guard,
    flow_native_v1.dispatch_gate_seal, flow_native_v1.non_start_use,
    flow_native_v1.once_recovery, flow_native_v1.once_recovery_use,
    flow_native_v1.write_exclusion_release TO recovery_reader;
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
# Without the ordered-scope read the audit cannot be validated: a read failure,
# never a successful miss or an unvalidated record.
admin repeat_history -c 'REVOKE SELECT ON flow_native_v1.ordered_capture_scope FROM recovery_reader'
if repeat_read deliberate-repeat repeat-still-held >"$scratch/repeat-read-failed.json"; then
    echo 'deliberate-repeat unexpectedly succeeded without ordered-scope SELECT access' >&2
    exit 1
fi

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

# The seed used both decision types to transfer exclusion and successfully
# complete the replacements. Read the history through the SELECT-only role.
once_ns=once-recovery-fixture
once_inc=once-recovery-source
once_read() {
    read_recovery once_history "$1" "$once_ns" "$once_inc" "$2" "${3:-rev}" "${4:-writer}"
}
settled_once() {
    # Independent oracle for generated attempt IDs and hold generations; the
    # rows only qualify once the original exclusion and replacement have settled.
    admin once_history -At <<'SQL'
SELECT r.run, a.id, r.generation
FROM flow_native_v1.write_reservation r
JOIN flow_native_v1.attempt a USING (run, revision, task, epoch)
JOIN flow_native_v1.once_recovery_use u ON u.hold_generation = r.generation
JOIN flow_native_v1.acceptance c ON c.attempt = u.replacement_attempt
WHERE (r.revision, r.task) = ('rev', 'writer') AND r.released AND c.succeeded
  AND r.run IN ('non-start-use', 'repeat-use')
ORDER BY r.run;
SQL
}
settled_once >"$scratch/once-settled-before.txt"
once_read hold abandoned-without-audit >"$scratch/once-unaudited-hold.json"
for run in non-start-use repeat-use; do
    once_read hold "$run" >"$scratch/once-$run-hold.json"
    once_read once-recovery "$run" >"$scratch/once-$run.json"
    once_read once-recovery "$run-replacement" >"$scratch/once-$run-replacement.json"
done
once_read once-recovery non-start-use wrong-rev >"$scratch/once-wrong-rev.json"
once_read once-recovery non-start-use rev wrong-task >"$scratch/once-wrong-task.json"
once_read once-recovery abandoned-without-audit >"$scratch/once-unaudited.json"
once_read once-recovery released-without-audit >"$scratch/once-released-without-audit.json"
once_read hold abandoned-without-audit >"$scratch/once-unaudited-hold-after.json"
settled_once >"$scratch/once-settled-after.txt"
cmp "$scratch/once-settled-before.txt" "$scratch/once-settled-after.txt"

admin once_history -c "$deactivate"
for run in non-start-use repeat-use; do
    once_read once-recovery "$run" >"$scratch/once-$run-inactive.json"
done

# Connect to the correct deployment without the audit-table SELECT privilege.
# A read failure is not a successful miss, even for a known unaudited invocation.
admin once_history -c 'REVOKE SELECT ON flow_native_v1.once_recovery FROM recovery_reader'
if once_read once-recovery abandoned-without-audit >"$scratch/once-read-failed.json"; then
    echo 'once-recovery unexpectedly succeeded without audit-table SELECT access' >&2
    exit 1
fi

python3 -I - "$scratch" "$namespace" "$consumption_ns" "$once_ns" "$once_inc" <<'PY'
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
error = response("repeat-read-failed")
assert error["error"]["code"] == "READ_FAILED", error
assert error.get("data") is None and str(scratch) not in json.dumps(error), error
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


def once_id(run, revision="rev", task="writer"):
    return {"run": run, "revision": revision, "task": task}


def miss(invocation):
    return {"invocation": invocation, "found": False, "record": None}


authority = {"namespace": sys.argv[4], "incarnation": sys.argv[5]}
settled = {
    run: (attempt, generation)
    for run, attempt, generation in (
        line.split("|") for line in (scratch / "once-settled-before.txt").read_text().splitlines()
    )
}
assert set(settled) == {"non-start-use", "repeat-use"}, settled
for run, action in (("non-start-use", "non_start"), ("repeat-use", "deliberate_repeat")):
    invocation = once_id(run)
    attempt, generation = settled[run]
    original = {
        "summary": {
            "invocation": invocation,
            "attempt": attempt,
            "epoch": 1,
            "generation": generation,
            "reason": {"kind": "cancelled_after_admission"},
        },
        "namespace": authority["namespace"],
        "scopes": [
            {"kind": "asset", "asset": run, "partition": "today"},
            {"kind": "asset", "asset": run, "partition": "tomorrow"},
            {"kind": "resource", "name": run},
        ],
    }
    evidence = (
        {"authority": authority, "original": original, "actor": "seal-operator", "reason": "never-authorized"}
        if action == "non_start"
        else {"risk": "possible_overlap_and_duplicate_effects"}
    )
    found = response(f"once-{run}")["data"]
    assert found["found"] is True, found
    assert found == {
        "invocation": invocation,
        "found": True,
        "record": {
            "authority": authority,
            "original": original,
            "replacement": once_id(f"{run}-replacement"),
            "actor": "recovery-operator",
            "reason": "fixture-recovery",
            "action": action,
            "evidence": evidence,
        },
    }, found
    assert found == response(f"once-{run}-inactive")["data"]
    assert response(f"once-{run}-hold")["data"] == miss(invocation)
    assert response(f"once-{run}-replacement")["data"] == miss(once_id(f"{run}-replacement"))

unaudited = response("once-unaudited-hold")["data"]
assert unaudited["found"] is True, unaudited
assert unaudited == response("once-unaudited-hold-after")["data"]
for case, invocation in (
    ("wrong-rev", once_id("non-start-use", revision="wrong-rev")),
    ("wrong-task", once_id("non-start-use", task="wrong-task")),
    ("unaudited", once_id("abandoned-without-audit")),
    ("released-without-audit", once_id("released-without-audit")),
):
    absent = response(f"once-{case}")["data"]
    assert absent["found"] is False, absent
    assert absent == miss(invocation), absent

error = response("once-read-failed")
assert error["error"]["code"] == "READ_FAILED", error
assert error.get("data") is None and str(scratch) not in json.dumps(error), error
PY
echo 'PostgreSQL recovery CLI fixture passed'
