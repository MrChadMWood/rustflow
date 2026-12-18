# PostgreSQL local preview store

The PostgreSQL adapter for the ordinary local preview stores one static DAG in
a **dedicated, precreated PostgreSQL 16 or newer database**. It uses the same
native invocation, per-task claim, acceptance, and outbox commands as the rest
of the [PostgreSQL native store](../development/native-task-postgres.md); there
is no separate scheduler or result table. The public local runner supplies an
authenticated Unix-socket connection. The store itself accepts an already
connected `postgres::Client`; endpoint selection and credentials are the
caller's responsibility.

`PostgresTasks::initialize_local_preview` creates `flow_native_v1`, its native
tables, the reserved preview deployment, and `flow_native_v1.local_preview_v1`
in one synchronous transaction. PostgreSQL's `pg_catalog.gen_random_uuid()`
allocates a fresh deployment incarnation. The marker binds this format to
that exact incarnation. An existing `flow_native_v1` schema is refused,
including an empty schema, an ordinary native store, or an earlier preview.
The adapter never creates or drops a database or converts existing data.

Use a separate session per worker. `open_local_preview` checks the marker,
native format, and active deployment in a read-only repeatable-read snapshot;
the returned handle remains bound to that incarnation. Attach is not a claim,
nor is it permission to resume an old run. Inspect uses the same kind of
snapshot, without acquiring deployment or invocation row locks. It checks the
marker and identity again, then the retained rows for the reserved
`local-preview-v1` run: one revision, at most 100,000 tasks (the hard
ceiling behind the configurable plan limit), required-success
predecessors, the inline scalar output contract, hold-on-loss, and no
placement or protected admission. The source-free read validates retained
identity and input digest pins, not the source or bytes behind the input digests.
A successful receipt must match the retained attempt and carry the exact
canonical null, Boolean, or signed 64-bit integer result bundle and digest.
A failed receipt carries only the fixed preview failure digest, not a bundle.

A never-dispatched task is queued. An active, unexpired attempt is in flight;
an expired or durably held attempt is shown as held. The read does not recover,
cancel, or renew the attempt. Held or failed predecessors do not make dependent
tasks ready. A lease is dispatch authority, not proof of physical start, stop,
or external effects. Retry, continuation, preview restore, remote deployment,
and protected operations are outside this preview.

## Focused live regressions

Precreate two empty disposable databases on a local PostgreSQL 16+ server.
Set `RUSTFLOW_TEST_POSTGRES_PREVIEW` and `RUSTFLOW_TEST_POSTGRES_PREVIEW_OTHER`
to their local fixture connection configurations, respectively, then run:

```sh
cargo test --locked -p flow-store-postgres --test local_preview_postgres -- --ignored
```

The fixtures leave both databases populated. They cover concurrent fresh
initializers, refusal to adopt an ordinary native database, independent worker
sessions, exact predecessor evidence and scalar results, hold-on-loss,
read-only reopen under writer row locks, and refusal of malformed retained
evidence. They do not replace the installed public-runner journey.
