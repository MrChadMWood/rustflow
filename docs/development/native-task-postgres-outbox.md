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

## Standalone real-server verification

`bash tools/test-native-postgres.sh` runs this case alongside the other native
PostgreSQL fixtures, using a separate database.

Use a fresh, disposable local database (the fixture installs schema objects
and intentionally fails one transaction). With local `postgres:16.4`:

```bash
(
  set -e
  cid=$(docker run -d --pull=never -e POSTGRES_PASSWORD=fixture-only \
    -p 127.0.0.1::5432 postgres:16.4)
  trap 'docker rm -fv "$cid" >/dev/null' EXIT
  for attempt in {1..60}; do
    if docker exec "$cid" pg_isready -h 127.0.0.1 -U postgres -q 2>/dev/null; then break; fi
    sleep 0.5
  done
  docker exec "$cid" pg_isready -h 127.0.0.1 -U postgres -q
  address=$(docker port "$cid" 5432/tcp)
  RUSTFLOW_TEST_POSTGRES="postgresql://postgres:fixture-only@$address/postgres" \
    cargo test --locked -p flow-store-postgres --test outbox_postgres -- --ignored
)
```

The test checks the PostgreSQL lock wait while the lower-sorting completion
has inserted its receipt and event but cannot yet commit. A separate writer
completes the higher-sorting event and a sink acknowledges it before releasing
the lower transaction. A newly attached sink then finds the lower event and
does not rediscover the acknowledged higher one. The test also injects a
failure after enqueue, verifies that neither receipt nor event survives, then
accepts the same request successfully after removing the fault. This fixture
also races two history reservations, verifies publication recovery across a
reconnect, and exports the earlier-sorting commit without a watermark. It does
not make additional durability or failover claims.
