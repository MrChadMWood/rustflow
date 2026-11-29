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
or treating the pagination token as a logical identity. This history read also
includes delivered intents; dispatch uses the pending scan instead.
The common `flow_model::native_trigger` envelope validates these limits before
entering the store and omits opaque bytes from routine debug output. Callers
must still keep secrets out of persisted cursors and request payloads.

PostgreSQL uses the same trigger envelope and revision predicates, with
per-trigger locking and stable keyset discovery. See the
[PostgreSQL verification notes](../native-task-postgres.md); the page token
is not a committed delivery watermark. Cursor acceptance itself does not
publish catalog changes, create runs, or acknowledge delivery. Catalog-dependent
dispatch needs its own protocol boundary; no legacy route is activated.

### Native request delivery

`pending_trigger_requests(limit)` returns a bounded page of
unacknowledged intents, even when their logical run already exists. This is not
a claim. Poll again after processing a page; acknowledgements apply to individual
requests, not to a scan position or cumulative delivery watermark.
SQLite orders by insertion position; PostgreSQL orders by binary intent key.

`create_or_get_trigger_run(trigger, request)` checks the exact accepted payload
and durably records or returns the same logical run. It rejects an unknown
request as stale and changed bytes as a conflict. The run references the immutable
intent. Its ID is `trigger-run-v1:sha256:<lowercase hex>`: hash the ASCII domain
`rustflow/native/trigger-run/v1` followed by one zero byte, then the deployment
namespace, trigger key, and request key in that order, each encoded as one byte
of length followed by the exact ASCII key. Incarnation, evaluation revision,
payload, and insertion order are not inputs. Creation does not accept a plan or
adopt existing tasks under the derived ID. Direct invocation submission cannot
use the reserved trigger-run prefix; future plan admission must tie tasks to the
accepted request and pin any required catalog evidence.

`lookup_trigger_run(trigger, request_key)` recovers the exact binding whether or
not it was acknowledged. `acknowledge_trigger_request(run)` is a separate,
idempotent write that checks the stored run ID and payload before clearing its
pending flag. After a dispatcher stops between the two writes, the next pending
scan still finds the request and creation replay returns the existing run. Later
evaluations reusing the same intent do not requeue acknowledged delivery.

These primitives do not run a sensor or dispatcher, plan or submit invocations,
establish execution or external-effect success, publish catalog changes, or
implement reset or retention. Catalog-dependent acceptance and dispatch still
need their own protocol boundaries. The primitives do not activate the legacy
workspace route. PostgreSQL locks only the individual intent for creation and
acknowledgement; a separate statement reads the run after that lock is acquired.
