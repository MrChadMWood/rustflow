#!/usr/bin/env bash
# Only the source-built ignored test, on a fresh disposable local socket.
set -euo pipefail
bin=${1:?absolute path to the flow-local test executable required}
[[ $bin = /* && -x $bin ]]
"$bin" --list | grep 'db_host_registration::native_owner::fixture::live_native_launch_custody: test' >/dev/null
image=postgres:16.4
docker image inspect "$image" --format '{{.Id}}'
base=$(mktemp -d /tmp/opencode/rf-owner.XXXXXX)
cleanup() {
    if [[ -s $base/cid ]]; then
        docker rm -fv "$(cat "$base/cid")" >/dev/null || return
    fi
    rm -rf -- "$base"
}
trap cleanup EXIT
uid=$(id -u)
gid=$(id -g)
[[ $uid != 0 ]]
mkdir -m 700 "$base/wire"
printf 'rf_fixture:x:%s:%s:Disposable fixture:/fixture:/bin/sh\n' "$uid" "$gid" > "$base/passwd"
docker run -d --pull=never --network=none --cpus=1 --memory=320m \
    --user "$uid:$gid" --cap-drop ALL --security-opt=no-new-privileges \
    --cidfile "$base/cid" --tmpfs "/fixture:rw,size=128m,uid=$uid,gid=$gid,mode=0700" \
    --mount "type=bind,src=$base/passwd,dst=/etc/passwd,ro" \
    --mount "type=bind,src=$base/wire,dst=/wire" --entrypoint sh "$image" -ec '
        initdb -U postgres --auth-local=peer --auth-host=reject -D /fixture/db
        printf "local all all peer map=fixture\n" > /fixture/db/pg_hba.conf
        printf "fixture rf_fixture postgres\nfixture rf_fixture rf_register\n" > /fixture/db/pg_ident.conf
        exec postgres -D /fixture/db -c listen_addresses= -c unix_socket_directories=/wire \
            -c "log_line_prefix=%p " -c log_connections=on -c log_statement=all > /wire/server.log 2>&1
    '
cid=$(cat "$base/cid")
if ! timeout 15s bash -c '
    until docker exec "$1" pg_isready -q -h /wire -U postgres; do sleep 0.2; done
' _ "$cid"; then
    docker logs "$cid"
    [[ ! -f $base/wire/server.log ]] || cat "$base/wire/server.log"
    exit 1
fi
RF_NATIVE_OWNER_FIXTURE="$base" "$bin" --ignored --exact \
    runner::db_host_registration::native_owner::fixture::live_native_launch_custody --nocapture

# Existing Python reader computes the exact v1 record bytes and refuses fresh
# admission AND a direct attempt on the native-marked assignment directory.
# Its write path must never be reached.
python3 -B - "$base/postgres" <<'PY'
import json
import sys
from pathlib import Path
from time import monotonic_ns
from unittest.mock import patch

from tools.deployment_assignment import AssignmentError, AssignmentPlan, AssignmentStore, DbHostRegistration, _encode
from tools.deployment_maintenance import ServiceRun, SqlEpochAdmission

root = Path(sys.argv[1])
manifest = json.loads((root / "plan").read_bytes())
assert manifest.pop("launch_owner") == "native-db-host-fixture-v1"
del manifest["format"], manifest["epoch_managed"]
plan = AssignmentPlan(**manifest)
run = ServiceRun(**json.loads((root / "run-0").read_bytes()))
assignments = root / "assignments-0"
admission = SqlEpochAdmission(root, plan, run, epochs=1)
old = admission._store(0, run)
debit = (assignments / "slot-0").read_bytes()
record = json.loads(debit)
registration = DbHostRegistration(**record["registration"])
registration.validate(plan, 0)
assert debit == old._debit_record(old._commit(0), record["cutoff_ns"], registration)
selection = (assignments / "slot-0-selection").read_bytes()
fields = json.loads(selection)
assert selection == _encode(fields)
assert fields["commit"] == record["commit"]
assert fields["cutoff_ns"] == record["cutoff_ns"]
assert fields["invocation"] == registration.invocation
with patch.object(AssignmentStore, "_write", side_effect=AssertionError("Python debit reached write")):
    for issue in (
        admission.current_assignments,
        lambda: AssignmentStore(assignments, plan).debit(0, cutoff_ns=monotonic_ns() + 1_000_000_000),
    ):
        try:
            issue()
        except AssignmentError as exc:
            assert "plan mismatch" in str(exc), exc
        else:
            raise AssertionError("Python acquired native epoch authority")
assert not (assignments / "slot-1").exists()
assert (assignments / "slot-0").read_bytes() == debit
print("Python v1 debit bytes match; Python epoch and direct debit refused")
PY
