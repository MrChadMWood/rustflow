#!/usr/bin/env bash
# Focused same-host restore rehearsal. No shared PostgreSQL or network.
set -euo pipefail
if [[ $# == 1 && $1 == pg-preflight ]]; then
    mode=pg-preflight
elif [[ $# == 3 && $1 == native && -x $2 && -x $3 ]]; then
    mode=native
    test_exe=$(realpath -- "$2")
    operator=$(realpath -- "$3")
else
    echo "usage: $0 pg-preflight | native RESTORE_TEST_EXE FLOW_LOCAL_OR_INSTALLED_FLOW" >&2
    exit 2
fi
root=$(mktemp -d "${TMPDIR:-/tmp}/rf-restore.XXXXXXXX")
containers=()
cleanup() {
    local c
    for c in "${containers[@]}"; do docker rm -fv "$c" >/dev/null; done
    rm -rf -- "$root"
}
trap cleanup EXIT
image=postgres:16.4
docker image inspect "$image" --format 'pg_image={{.Id}}'
start() {
    local side=$1 i
    install -d -m 700 "$root/$side" "$root/$side/socket" "$root/$side/data"
    STARTED=$(docker run -d --pull=never --network none --user "$(id -u):$(id -g)" \
        --mount "type=bind,src=$root/$side,dst=/restore" \
        --mount "type=bind,src=$root/$side/socket,dst=/var/run/postgresql" \
        -e POSTGRES_USER=fixture -e POSTGRES_PASSWORD=fixture-only \
        -e PGDATA=/restore/data "$image" -c listen_addresses= \
        -c unix_socket_directories=/var/run/postgresql -c unix_socket_permissions=0700 \
        -c fsync=on -c full_page_writes=on -c synchronous_commit=on)
    containers+=("$STARTED")
    for ((i = 0; i < 60; i++)); do
        if [[ $(docker exec "$STARTED" cat /proc/1/comm 2>/dev/null) == postgres ]] &&
            docker exec "$STARTED" pg_isready -q -h /var/run/postgresql -U fixture; then
            # The image sets setgid on its socket directory. GNU chmod's
            # three-digit spelling preserves directory setgid; clear it.
            chmod 00700 "$root/$side/socket"
            [[ $(stat -c '%a' "$root/$side/socket") == 700 ]]
            return 0
        fi
        sleep 0.5
    done
    docker logs "$STARTED" >&2
    return 1
}
pg() {
    local container=$1 tool=$2
    shift 2
    docker exec -i "$container" "$tool" -h /var/run/postgresql -U fixture "$@"
}
sql() {
    pg "$1" psql -XAt -v ON_ERROR_STOP=1 -d "${2:-restore_case}" -c "$3"
}
start source; source=$STARTED
start target; target=$STARTED
for server in "$source" "$target"; do
    pg "$server" createdb --template=template0 restore_case
    settings=$(sql "$server" restore_case "SELECT current_setting('server_version_num'),
        current_setting('fsync'), current_setting('full_page_writes'),
        current_setting('synchronous_commit'), inet_server_addr() IS NULL,
        current_setting('listen_addresses') = '';")
    printf 'pg_settings=%s\n' "$settings"
    [[ $settings == '160004|on|on|on|t|t' ]]
done
source_id=$(sql "$source" restore_case 'SELECT system_identifier FROM pg_control_system()')
target_id=$(sql "$target" restore_case 'SELECT system_identifier FROM pg_control_system()')
[[ $source_id != "$target_id" ]]
target_oid=$(sql "$target" restore_case "SELECT oid FROM pg_database WHERE datname = current_database()")

copy_cut() {
    pg "$source" pg_dump --format=custom restore_case > "$root/cut.dump"
    pg "$target" pg_restore --single-transaction --exit-on-error --no-owner --no-privileges \
        --dbname=restore_case < "$root/cut.dump"
}
if [[ $mode == pg-preflight ]]; then
    sql "$source" restore_case 'CREATE TABLE cut_control (id integer PRIMARY KEY); INSERT INTO cut_control VALUES (1);'
    copy_cut
    [[ $(sql "$target" restore_case 'DELETE FROM cut_control RETURNING id') == $'1\nDELETE 1' ]]
    [[ $(sql "$source" restore_case 'SELECT id FROM cut_control') == 1 ]]
    printf 'isolated_sql_dump_restore=PASS (native product behavior NOT_RUN)\n'
    exit 0
fi

source_conn="host=$root/source/socket port=5432 dbname=restore_case user=fixture"
target_conn="host=$root/target/socket port=5432 dbname=restore_case user=fixture"
RUSTFLOW_TEST_POSTGRES="$source_conn" "$test_exe" --ignored --exact seed_restore_source
copy_cut
dump_rows() {
    pg "$1" pg_dump --data-only --no-owner --no-privileges restore_case
}
dump_rows "$source" > "$root/original.rows"
dump_rows "$target" > "$root/copied.rows"
cmp "$root/original.rows" "$root/copied.rows"

profile() {
    local side=$1 oid=$2 role=$3 file=$4
    (umask 077; python3 -B - "$root/$side/socket" "$(id -u)" "$source_id" "$target_id" "$oid" "$role" > "$file" <<'PY'
import json, sys
socket, uid, source, target, oid, role = sys.argv[1:]
print(json.dumps({
    "socket": {"socket_dir": socket, "socket_owner_uid": int(uid), "port": 5432,
               "database": "restore_case", "reader_role": role},
    "source_system_identifier": source,
    "target_system_identifier": target,
    "target_database_oid": int(oid),
}))
PY
    )
}
# A successful socket login with the wrong effective database role must
# reach the role pin check, rather than merely failing SQL authentication.
sql "$target" restore_case "CREATE ROLE restore_login LOGIN; CREATE ROLE different_current;
    GRANT different_current TO restore_login;
    GRANT EXECUTE ON FUNCTION pg_catalog.pg_control_system() TO different_current;
    ALTER ROLE restore_login IN DATABASE restore_case SET role = 'different_current';"
actual_role=$(pg "$target" psql -XqAt -v ON_ERROR_STOP=1 -U restore_login -d restore_case \
    -c 'SELECT session_user, current_user, system_identifier FROM pg_catalog.pg_control_system()')
[[ $actual_role == "restore_login|different_current|$target_id" ]]
profile target "$target_oid" fixture "$root/target.json"
profile source "$target_oid" fixture "$root/wrong-cluster.json"
profile target "$((target_oid + 1))" fixture "$root/wrong-database.json"
profile target "$target_oid" restore_login "$root/wrong-role.json"
for wrong in wrong-cluster wrong-database wrong-role; do
    if "$operator" restore-postgres stage "$root/$wrong.json" \
        workspace:r128:0123456789abcdef0123456789abcdef original-cut \
        > "$root/wrong.out" 2> "$root/wrong.err"; then
        echo "wrong target was accepted: $wrong" >&2
        exit 1
    fi
    [[ ! -s "$root/wrong.out" ]]
    grep -q RESTORE_TARGET_UNVERIFIED "$root/wrong.err"
    printf '%s=refused\n' "$wrong"
done
dump_rows "$target" > "$root/refused.rows"
cmp "$root/copied.rows" "$root/refused.rows"

status=0
RUSTFLOW_TEST_POSTGRES="$target_conn" RUSTFLOW_TEST_RESTORE_COMMAND="$operator" \
    RUSTFLOW_TEST_RESTORE_PROFILE="$root/target.json" \
    "$test_exe" --ignored --exact stage_verify_and_activate_dump || status=$?
dump_rows "$source" > "$root/source-after.rows"
cmp "$root/original.rows" "$root/source-after.rows"
[[ $(sql "$source" restore_case 'SELECT active, incarnation FROM flow_native_v1.deployment') == 't|original-cut' ]]
printf 'source_unchanged=PASS\n'
((status == 0)) || exit "$status"
printf 'operator_restore=PASS\n'
