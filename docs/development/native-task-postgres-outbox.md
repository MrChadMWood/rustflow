# PostgreSQL terminal outcome outbox

PostgreSQL installs the terminal outbox with the native task schema. An insert
of the first immutable acceptance appends one pending event in the same
transaction as the receipt and terminal state changes. Rollback removes all
three effects. Exact completion replay does not insert a receipt or re-enqueue
its event.

For one logical sink, call `PostgresTasks::pending_outcomes(limit)` with
`1..=MAX_DISCOVERY_PAGE`, then look up the receipt for each returned commit ID.
Call `acknowledge_outcome(commit)` only after durable handling. It returns
`true` for a known event, including one previously acknowledged, `false` for
an unknown event, and rejects a malformed commit ID. Acknowledging changes
only delivery state; the receipt remains available. Pending discovery is
passive; acknowledgement requires an active matching deployment.

Each scan starts at the first pending commit ID in binary order, using a
partial pending index. Do not advance a watermark: a smaller commit ID can
become visible after a larger one was delivered and acknowledged. Repeated
delivery is possible; the sink deduplicates by commit ID. This is not
trigger/cursor acceptance, a multi-sink broker, or exactly-once delivery to
external systems.

[Native history export](native-history-export.md) reserves and acknowledges
its own exact batch membership from the same outbox. Delivery acknowledgement
does not remove the event from the history sink.

The [installed dedicated PostgreSQL history operator](../runbooks/local-history.md#export-outcome-history-from-dedicated-local-postgresql)
uses those same reservation and acknowledgement transactions and the same
Parquet publisher. Its opt-in SQL binding is checked under the history lock
before reserve, final file links, and ACK. After enrollment the raw
`HistoryOutbox` reserve and ACK paths refuse; passive batch lookup and the
independent delivery acknowledgement are still available. The bound publisher
uses the archive directory descriptor and the same exclusion marker used to
deny ordinary publication. It holds both locks through publication and ACK.

From the repository root, use the exact wheel-installed executable:

```bash
INSTALLED_FLOW=/absolute/path/to/venv/bin/rflow bash tests/installed/postgres_history.sh
```

The fixture also runs the delayed-commit native check below in a separate
database. It kills the installed exporter after durable publication, before
ACK, then retries with a smaller limit through the test-only Unix socket
relay. The relay sees the ACK `CommandComplete(COMMIT)` and idle
`ReadyForQuery`, verifies the committed pin through a separate session, and
disconnects without delivering either reply. Installed exact ACK readback by
a known member commit ID recovers the original batch and verifies the pin
and typed rows. The original batch-ID form returns the same result. The
fixture compares SQL membership and row versions before and after readback
and checks that the archive files were reused. Pending, unrelated, unknown,
wrong-root, wrong-incarnation and damaged readback evidence refuse. The first
commit still selects the original batch after a second batch acknowledges.
After stopping PostgreSQL the fixture verifies detached rows using the
member readback pin.

## Logical backup of an enrolled archive

The installed PostgreSQL owner reader verifies the active deployment and the
original archive enrollment, including the server system identifier, current
database OID, database and schema owner OIDs, and directory/lock/marker
identity. A logical dump can carry the enrollment row, exact archive ACKs and
outbox assignments; it cannot transfer that owner authority. Do not strip or
rewrite the enrollment to make a load pass the restore gates.

Both verified native staging (`restore-postgres stage` and `verify`) and
installed ordinary recovery reject local archive enrollment. The native
`HistoryOutbox::history_batch` lookup can compare the original SQL ACK and
typed rows of a **quarantined raw load** to a caller-retained archive pin in a
read-only session. This is useful for checking backup fidelity; it does not
establish an inactive restore or permit owner readback, export, or activation.
The raw load can still carry the original active flag and must stay quarantined.
The detached archive reader can verify the same bytes without PostgreSQL.

## Standalone real-server verification

`bash tools/test-native-postgres.sh` runs `outbox_commit_order_and_rollback`
alongside the other native PostgreSQL fixtures, using a separate database.
The standalone command below also runs the Unix-socket lost-reply case.

Use fresh databases in a private container (the tests initialize the native
schema, and the rollback case adds a fault trigger). With cached
`postgres:16.4`, from the repository root:

```bash
(
  set -euo pipefail
  r=$(mktemp -d "${TMPDIR:-/tmp}"/rf-pg-ack.XXXXXX)
  mkdir "$r/socket"
  chmod 1777 "$r/socket"  # The mode-0700 parent keeps the host-side socket private.
  cid=
  cleanup() {
    if [[ -n $cid ]]; then docker rm -fv "$cid" >/dev/null; fi
    rm -rf -- "$r"
  }
  trap cleanup EXIT
  cid=$(docker run -d --pull=never --network none -e POSTGRES_HOST_AUTH_METHOD=trust \
    --mount "type=bind,src=$r/socket,dst=/fixture-socket" postgres:16.4 \
    -c listen_addresses= -c unix_socket_directories=/var/run/postgresql,/fixture-socket \
    -c fsync=on -c full_page_writes=on -c synchronous_commit=on)
  for ((i = 0; i < 60; i++)); do
    if [[ -S $r/socket/.s.PGSQL.5432 ]] && docker exec "$cid" sh -c \
      '[ "$(cat /proc/1/comm)" = postgres ] && pg_isready -h /fixture-socket -U postgres -q'; then
      break
    fi
    sleep 0.5
  done
  docker exec "$cid" psql -X -h /fixture-socket -U postgres -Atc \
    'SHOW server_version; SHOW fsync; SHOW full_page_writes; SHOW synchronous_commit; SHOW listen_addresses;'
  docker exec "$cid" createdb -h /fixture-socket -U postgres history_ack
  docker exec "$cid" createdb -h /fixture-socket -U postgres outbox
  export TMPDIR="$r" CARGO_TARGET_DIR="$r/target"
  export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
  export RUSTFLOW_TEST_POSTGRES="host=$r/socket port=5432 user=postgres dbname=outbox sslmode=disable"
  export RUSTFLOW_TEST_POSTGRES_HISTORY_ACK="host=$r/socket port=5432 user=postgres dbname=history_ack sslmode=disable"
  cargo test --offline --locked -j1 -p flow-store-postgres --test outbox_postgres -- --ignored
)
```

`outbox_commit_order_and_rollback` checks the lock wait while the
lower-sorting completion has inserted its receipt and event but cannot yet
commit. A separate writer
completes the higher-sorting event and a sink acknowledges it before releasing
the lower transaction. A newly attached sink then finds the lower event and
does not rediscover the acknowledged higher one. The test also injects a
failure after enqueue, verifies that neither receipt nor event survives, then
accepts the same request successfully after removing the fault. This fixture
also races two history reservations, verifies publication recovery across a
reconnect, and exports the earlier-sorting commit without a watermark. It does
not make additional durability or failover claims.

### R32-P18: commit before reply loss

`history_ack::history_ack_replays_after_commit_reply_loss` publishes real
Parquet and a manifest for two exact PostgreSQL outbox events while the SQL
batch is still unacknowledged. The existing Unix-socket test relay receives
the server's ACK transaction `CommandComplete(COMMIT)` and idle
`ReadyForQuery`; an independent SQL session sees the exact ACK before the relay
disconnects the caller without delivering either reply. This is a lost reply
after the production ACK committed, not a pre-commit error or a discarded
successful Rust return value.

The test opens a new database session and archive handle, loads the original
logical batch by ID, verifies both retained object pins and the typed Parquet
rows, and repeats the exact ACK. The sole SQL batch row (including its
`xmin`) stays unchanged, and no next export is due. A genuine publisher proof
for changed membership with an unreserved batch ID fails. A separate scratch
archive also yields a valid proof with the same membership and Parquet but
different manifest bytes; PostgreSQL refuses to replace the original pin.

The standalone command passed both tests on PostgreSQL 16.4 with
`fsync`, `full_page_writes`, and `synchronous_commit` enabled. This is native
PostgreSQL client reconnect evidence for R32-P18. It does not test PostgreSQL
restart, host power loss, independent-host archive access, compaction,
reclamation, or an installed exporter route.
