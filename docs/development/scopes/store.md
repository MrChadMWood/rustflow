# Store boundary

Read [scope](../../architecture/initial-release.md) and [workflow](../WORKFLOW.md).

Implementation entry points: `crates/flow-store`.

Replace whole-workspace execution ownership with short SQLite/PostgreSQL atomic
commands and independent task claims. Common native rules validate capabilities,
routing/group revisions, predecessor evidence, protected admission and resource
generations. User code never executes in a transaction. Accept result bundles,
materializations/checks, checkpoint/consumption changes and durable events at their
specified boundaries. Retain uncertainty and admission history across retries,
regrouping, restore and worker changes. Keep efficient current indexes and exact
export-batch membership. Do not treat SQL, S3 and an external warehouse as one
transaction. Existing candidate format/owner restrictions are implementation debt,
not invariants to preserve.

See [managed artifact references](../artifact-references.md) for the exact-byte
verification and staging/acceptance boundary.

### Native trigger acceptance

`SqliteTaskStore` reads a trigger cursor before evaluation and compares its
revision in an immediate write transaction. Revision zero has an empty cursor;
each accepted evaluation installs its next cursor, including an empty one or an
evaluation with no requests. The immutable evaluation at the highest revision
is the current cursor. The same transaction retains the ordered request list
and every unique intent. Exact evaluation replay returns its original accepted
cursor even after later progress. A reused evaluation ID with changed content
conflicts; a fresh evaluation at an old revision is stale.

Within a deployment database, `(trigger, request key)` identifies the logical
intent. The caller supplies exact, stable, secret-free payload bytes; identical
bytes reuse that intent even at a later revision, while changed bytes reject
the entire evaluation. Emptying a cursor doesn't clear request identities.
Batches allow at most 64 distinct request keys and 4 KiB each per cursor and
nonempty request payload. `discover_trigger_requests` pages up to 256 retained
intents by insertion position, without requiring a wakeup, claiming delivery,
or treating the pagination token as a logical identity.
The common `flow_model::native_trigger` envelope validates these limits before
entering the store and omits opaque bytes from routine debug output. Callers
must still keep secrets out of persisted cursors and request payloads.

PostgreSQL uses the same trigger envelope and revision predicates, with
per-trigger locking and stable keyset discovery. See the
[PostgreSQL verification notes](../native-task-postgres.md); the page token
is not a committed delivery watermark. Cursor acceptance itself does not
publish catalog changes, create runs, or acknowledge delivery. Catalog-dependent
dispatch needs its own protocol boundary; no legacy route is activated.
