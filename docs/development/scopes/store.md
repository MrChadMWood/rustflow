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

### Native executable origin (bounded local SQLite)

`ExecutableOriginPin::validate_local_scalar` consumes the workspace reader's
`RegisteredPortOrigin`, exact captured source text and actual builder
`Invocation`. It reconstructs the builder's v1 singleton/no-input scalar
preimage and compares the full invocation, including the executable revision
derived from the admitted workspace and admission. The versioned canonical pin
binds that invocation in the local native namespace to the registered plan,
definition, port/asset binding, source, callable and portable Python
requirement. It retains no source bytes and does not prove worker compatibility.

Development SQLite format 68 retains the pin and invocation in one native transaction.
`submit_local_executable_origin` permits exact replay only, and
`verify_local_executable_origin` compares the trusted pin and declaration in a
single read snapshot: absent invocation is distinct from missing/wrong retained
pin. An ordinary invocation cannot be retrofitted, and ordinary submission
cannot replay an origin-bound row. Origin-bound rows are not discoverable or
claimable through ordinary dispatch. The private Linux
`claim_local_executable_origin` checks the exact stored pin, empty inputs and
the singleton revision at the normal attempt insert seam, within the same
writer transaction as the first claim. Native lease, cancellation and hold
rules still apply. `verify_local_executable_attempt` joins the same pin to the
live deployment, worker, attempt, epoch and lease in a read snapshot. It
returns the exact origin's source digest, callable and CPython major/minor for
the trusted parent-to-worker frame, not permission to execute unchecked bytes.
The child must verify those fields itself before evaluating the source.
`complete_local_executable_attempt`
can retain an inline scalar or definitive failure through the existing
acceptance transaction. Exact replay checks only retained metadata. Ordinary
completion cannot use this fence.

Restore and activation refuse origin-bound state. Format 67 is not interpreted
as 68; use a fresh database from this development cut to exercise the widened
epoch constraint. Ordered, schedule and named shapes are otherwise unchanged.
PostgreSQL has no producer, reader or dispatch route for this pin. No public
dispatch, actual-worker verification or named/asset acceptance is enabled.

### Ordered capture history reads

`SqliteTaskStore::read_capture_order` feeds the
[sparse-order planner](core.md#sparse-accepted-capture-ordering-r32-m4-04)
from a single passive native snapshot. The trusted caller supplies the
authorized workspace, source, exact source cut, and consumption scope
independently of the exact proposal. From revision zero, the reader checks
contiguous accepted coverage (including completed-empty rows), then uses the
native nonempty history reader to validate and return exact whole batches.
It refuses a cut above 4,096 revisions, a continuation after 32 nonempty
batches, and incomplete coverage. A terminal ordinary page alone is not a
coverage proof.

`read_capture_order_suffix` takes an explicit
`CaptureOrderSuffix`: the exact revision and commit of the left-context batch
and of the first nonempty batch in the suffix. The same snapshot validates
them as the first two accepted nonempty records in the scanned range. It
checks every revision from the anchor through the authorized cut, verifies
completed-empty gaps against their retained outcome digests, and refuses an
intervening nonempty record or missing coverage. The bounds are 4,096 source
revisions and 32 nonempty batches, both including the anchor. The read does
not attest to history before that anchor; the anchor is not selectable and
its consumption still needs independent positive evidence. Later selected
units keep their actual predecessors even when the proposal omits them.

Within the same snapshot the read joins exact in-cut materialization IDs to
the scoped consumed-input index, retained native acceptance, confirmation
payload and invocation pins. It neither contacts the destination nor loads
artifacts. A confirmed no-op is positive evidence; a missing index entry is
unknown. Conflicting retained data fails the read, not the predecessor. The
fixed source cut is not a global watermark: a new passive read at the same
source cut can see a later accepted confirmation. SQLite uses one WAL read
transaction.

The snapshot can explain a prerequisite. It cannot certify current
eligibility, acquire a reservation, establish non-start or authorize work.
No negative outcome, scheduling path, or write/schema change is introduced.

#### SQLite ordered inbox native reservation

`bind_ordered_capture_scope` requires the trusted active deployment and an
independently specified exact consumption scope, source, policy digest and
first singleton capture. The indexed immutable binding does not depend on
run, attempt, cut or grouping. Provision all ordered scopes **before any
consumption declarations**. This deliberately refuses retrofit: old
confirmation-only rows lack an exact scope pin and an existing grant cannot
be fenced retroactively by activating an ordering rule. The first capture
must be verified at a bounded complete source-origin cut. Source selection
cannot be changed within an activated consumption scope.

`submit_ordered_gated_consumption` retains the exact request and either the
registered initial unit or the required exact previous and current batches in
the immutable native gate recipe. Only one whole singleton batch is a unit.
The SQLite `BEGIN IMMEDIATE` claim transaction rechecks the bounded source
coverage, the stable operation and scope, and exact retained confirmation in
that scope; only then can the existing claim reserve its declared write
scopes and repeat keys. Unknown predecessors return `None` without consuming
an attempt, key or scope. A newer confirmation can satisfy the same retained
plan across runs. Reservation still requires a separate fresh dispatch grant.

Unqualified protected consumption and combined claims cannot reserve in an
ordered scope. Legacy confirmation-only claims are refused in an ordered
file because those declarations are unscoped. Ordinary tasks and independently
scoped protected consumption still follow native placement and exclusion.
Ordered rows are omitted from the unqualified gated worker's candidate route;
the trusted caller explicitly selects the ordered reservation. No ordered
hold transfers, restore copy or restored activation, general grouping,
or installed caller is enabled. The builder must provision
the existing inbox from the same deployment-owned scope and writes; the
native store does not choose or write a destination.

#### PostgreSQL ordered capture native reservation

PostgreSQL provides the same three trusted library commands, complete origin
and suffix reads, and strict singleton contract. The scope and recipe are
separate immutable keyed records. Ordered submission creates both the
invocation and its recipe in one transaction; exact replay checks both. Before
any consumption declarations, provisioning takes the existing deployment row
`FOR UPDATE`. All native consumption submissions, claims, and transfers first
hold that row `FOR SHARE`, so the fresh existence check after obtaining the
exclusive lock cannot miss a concurrent consuming declaration. Ordinary work
does not take the provisioning lock in exclusive mode.

At claim, after the invocation lock and declared write anchors, the native
consumption progress lock serializes the predecessor read against confirmation
publication. Under those locks, the normal claim transaction rederives the
exact edge from the fixed accepted source cut, checks the scoped receipt, and
only then reserves repeat keys, attempt and write scopes. The accepted source
prefix is immutable. Missing evidence consumes no attempt or scope. The
passive explanation API instead uses one read-only repeatable-read snapshot.

Unqualified ungated/gated consumption refuses the bound scope, including across
runs; a legacy confirmation-only declaration without a scope cannot claim in an
ordered database. Ordinary and once-only routes cannot claim ordered rows;
once-only transfer requires both rows to be once-only, which the ordered recipe
route is not. Both exact non-start and deliberate-repeat decision/use paths
refuse bound scopes. There is no PostgreSQL combined-consumption reservation
route. Generic and local-preview restore refuse bound state; no restore or
grouping authority is implied by plan, reservation, or a fresh grant.

Focused real fixture (when capacity is available): point the following at a
**fresh disposable** PostgreSQL 16+ database, empty versioned MinIO fixture
on loopback (fixture credentials `fixture-user` / `fixture-password`), and a
private scratch directory for the actual SQLite inboxes. Do not use a shared
database or existing bucket. The test creates `native-fixture` and enables its
versioning; it uses real native claims, MinIO object versions, and inbox receipts.

```sh
RUSTFLOW_TEST_POSTGRES="$disposable_pg_url" \
RUSTFLOW_TEST_MINIO="$disposable_minio_loopback_url" \
RUSTFLOW_TEST_ORDERED_SCRATCH="$private_scratch" \
  cargo test --locked --offline -p flow-store-postgres --test s3_bundle_postgres \
  ordered_capture::strict_order_checks_scoped_confirmation_and_native_write_anchors -- --ignored --exact
```

`artifact_verification::read_configured_s3_version_into` is a trusted store
primitive for future sealed file staging. It uses the deployment-configured
reader to stream one pinned GET into a private, disposable sink, with a fixed
buffer and at most one extra byte for the EOF probe. It returns the sink only
after the exact version, length, EOF and digest checks pass and the sink flushes.
Keep stages inaccessible to tasks and consumers during the read; discard the
entire stage on any error. The transport and sink must bound their blocking I/O.
This does not choose storage or credentials from task data, seal or publish
files, accept inputs, add an upload adapter, or enable installed shared storage.

For an ordinary PostgreSQL graph backed by shared storage,
`PostgresTasks::submit_shared_object_plan` commits the graph and canonical
`ObjectPlan` together. `verify_shared_object_plan` compares the retained graph
and codec pins in an active snapshot without opening payloads. Mapped task
returns require a versioned S3 reference, the retained byte limit, and trusted
verification through `complete_s3_bundle`; other ordinary returns in the same
graph stay inline. Fresh acceptance rechecks the pinned shape under the native
fence. Exact replay and passive inspection use retained metadata, not S3 reads
or decoders. Private CAS, placement, retry, restore, and linked rerun are not
enabled for this route. The installed runner still needs a trusted versioned
upload transport and configured access before it can use this native path.

### Linked local preview asset selection

The shared SQLite/PostgreSQL rerun manifest can pin explicitly requested asset
keys and affected keys mapped to selected producer tasks in the linked revision.
It accepts unpartitioned `namespace:path[/part...]` keys and at most 64 affected
keys, 16 per producer. These declarations describe producer intent, not
materialization, historical asset satisfaction, or a retained input binding.

### Installed SQLite preview recovery (Linux)

The preview-specific native commands require an existing unconfigured preview
graph. Mutating commands compare the expected old incarnation in their SQLite
transaction; configured placement and generic native work are not supported by
this route. Deactivation fences the file without claiming that user code or
external effects have stopped. Copy takes an inactive SQLite snapshot, validates
it privately, and publishes without overwriting a target. Activation revalidates
under the writer lock, retains accepted receipts and explicit retry eligibility,
holds unresolved dispatches, and installs a fresh incarnation. The operator
must ensure that only one target becomes authoritative.

Copy, validation, and activation verify exact required local bytes against a
trusted, immutable CAS that is excluded from collection. This includes accepted
returns and inherited linked predecessor evidence, including control-only
edges; selected tasks' historical recomputation receipts do not require old
bytes. Recovery does not copy or modify the CAS. Status and deactivation check
metadata without requiring artifact availability. The generic native restore
APIs retain their existing metadata-only contract.

### Write-once enforcement boundary

SQLite and PostgreSQL provide trusted `submit_once` and `claim_once` to apply the
[write-once identity model](model.md#write-once-admission-identities) to
prebound scoped invocations. Native admission inserts structured guards
owned by the original attempt in the same transaction as the reservation.
Every native scoped claim checks overlap with retained guards, including
ordinary and operation-scoped work; the exception for transferring a hold
does not waive this check. Whole-asset and slice identities can conflict
even when their digests differ. PostgreSQL checks overlap after acquiring the
ordered per-asset write anchors, so the check sees guards committed by a claim
that held an anchor first.

Successful completion and assessed release can remove exclusion without
removing guards. Inactive restore validates guards and their original
declarations; fresh activation does not rekey them. The route requires a
trusted submitter to bind the complete stable write set. It does not infer
once-only history from earlier ordinary work, and adds no public planner,
worker discovery, or override route.

SQLite and PostgreSQL also provide trusted `submit_gated_once` and `reserve_gated_once`.
The reservation persists guards and the reserved gate together; only a fresh,
acknowledged authorization allows dispatch. Completion before authorization
is refused, including failure. An exact operator seal can establish non-start
for a held reserved gate without releasing any guard or write scope. The
trusted seal command supports this route; the existing consumption seal
endpoint does not. Ungated once attempts cannot supply native seal evidence.

SQLite and PostgreSQL `submit_planned_gated_once` bind a trusted planner's already resolved
input digest, definition and output contract, canonical same-run/revision
required-success predecessors, and complete stable write set atomically.
`recover_planned_gated_once` checks the exact expected pins by invocation ID
against one active-incarnation snapshot after restart. It returns false for a
miss or another route and rejects changed pins on the gated once route. It
does not reconstruct input bytes or report readiness. Required predecessor
acceptance is checked under the existing native reservation transaction;
neither ordinary readiness nor capture-recipe discovery exposes the task.
On both stores, trusted `ready_gated_once` uses a separate partial index to scan
bounded invocation pages in an active deployment snapshot. PostgreSQL reads
the page in a read-only transaction without taking a deployment row lock.
Unmet predecessors and named once-recovery replacements are
filtered after the page cut; continue on `next` even when `ready` is empty.
This is a live hint, not a cross-page snapshot or reservation check. Revisit
earlier keys in a fresh sweep and match the exact trusted planner pins before
attempting reservation. Only a fresh acknowledged gate grant permits execution.
There is no public planner, general worker polling, or dispatch wiring here.

Both stores' trusted `record_once_recovery` records an exact non-start or
risk-accepted deliberate-repeat decision for one named gated once invocation.
The transaction checks the live hold, original guard ownership, unchanged
replacement pins, and any abandon veto. Exact replay acknowledges history;
`lookup_once_recovery` reads it without changing admission, including after
assessed release or on an inactive copy. Neither call transfers exclusion,
spends the decision, or grants dispatch. PostgreSQL locks the original and
replacement invocations in stable order for recording; history uses a
nonlocking read-only snapshot.

Inspect one retained decision by the **original** invocation:

```text
flow recovery once-recovery NATIVE_DB RUN REVISION TASK --json
flow recovery once-recovery --postgres-socket DIR PORT DB ROLE NAMESPACE INCARNATION RUN REVISION TASK --json
```

The PostgreSQL form requires a trusted local Unix socket and read-only role.
The record includes the authority, original hold with its full write scopes,
named replacement, actor, reason, and either the retained non-start seal or
the explicit repeat-risk acknowledgment. A successful `found: false` with
`record: null` means no audit matches; read errors are not misses. History
survives use and is not a claimability check, permission to retry, or evidence
that an external effect has stopped.

In both stores, the separate trusted `reserve_once_recovery` spends an exact audit at
most once. In one transaction it checks live authority and hold, abandonment,
worker readiness, full original guard ownership and other exclusions. It
transfers only the original write exclusion and creates a reserved gate for
the named replacement. The original still owns every once guard. Neither
replay nor a lost acknowledgment provides a new fence, and a returned fence
still needs freshly acknowledged authorization. Restore validates the use link
and retains the decision and original seal as history. Chaining a replacement
and public replacement reservation are not supported. PostgreSQL rechecks guard
ownership and exclusion after acquiring ordered write anchors.

### Protected required materializations

SQLite trusted planners can pin a non-subsettable materialization contract and
protected operation/application keys together with
`submit_protected_materialized_outputs`. The admission write set must match the
whole-asset scopes derived from every required slot. Ordinary claims cannot
take this route. Successful acceptance requires all exact artifact outputs;
uncertainty holds the complete write set. A valid whole-hold stop assessment
can release exclusion, not the original protected repeat keys. This is not the
gated destination-consumption contract or a public multi-output planner.

### Gated protected consumption reservation

SQLite `plan_combined_consumption` reads exact accepted capture metadata and
binds the protected destination intent, including its incarnation, to every
required materialized output slot. This planning subset requires the complete
output-derived whole-asset write set and does not accept additional scopes.
The combined outcome digest requires both exact confirmation and the complete
output bundle. This is a read-only binding: it does not verify the destination
or artifact bytes, submit an invocation, reserve, dispatch, or accept an
outcome. The existing consumption-only route is unchanged.

Trusted `submit_planned_combined_consumption` can stage these pins atomically
with the exact capture recipe, required-success predecessors, and full scope
declaration. Exact replay preserves the same staged invocation. No ordinary or
legacy protected readiness scan or claim can take it. Trusted
`reserve_combined_consumption` matches the exact capture recipe, combined
contract, and full scopes; it rechecks retained pins, predecessor success,
pending inputs and protected keys under the native transaction. A committed
reservation retains all scopes and keys but requires a separate fresh
authorization acknowledgment before effects are permitted.
`complete_local_combined_consumption` requires the authorized fence, exact
destination confirmation and every pinned local output. It verifies the
receipt and durable artifact bytes outside SQL, then atomically accepts both
halves under one composite digest, with consumption progress, outbox event
and release of the complete write set. Exact replay checks both halves and
does not repeat external verification. Inactive restore validates staged and
accepted pins and both evidence halves from retained metadata without calling
the destination or reading artifacts. There is no general worker wiring for
this route; legacy reconciliation and replacement are not enabled.

Trusted `inspect_combined_consumption_hold` reads the exact unresolved attempt,
full scopes, original destination intent, required output contract and retained
gate from one SQLite snapshot, including matching inactive restores. It checks
the original attempt's protected keys without reading destination receipts or
artifact bytes. `Reserved` and `Authorized` are native gate states, not proof
that an effect did or did not occur, and neither grants fresh dispatch. A miss
means no matching combined hold, not permission to release or retry.

SQLite planned submissions also retain a bounded, canonical exact capture
recipe in the invocation transaction. Restore validates that the recipe
reconstructs the retained selection and protected intent from accepted
metadata, without reading destination state or artifact bytes. Recovery of
the worker plan requires an active incarnation and matching deployment-owned
destination binding. A recipe is neither admission nor a dispatch grant.

`ready_planned_gated` uses a separate SQLite partial index to page ready
invocations that have a recipe. Predecessor and replacement checks filter each
bounded page; filtered candidates still count toward its continuation. The
query never reserves work and does not change ordinary readiness.

`submit_gated_consumption` pins the route at native submission in SQLite and
PostgreSQL. An otherwise identical ungated submission conflicts. Only
`reserve_gated_consumption` can claim this route; it checks the exact persisted
intent and full write set and commits `Reserved` with the attempt, repeat keys
and write reservation. Its returned fence is not permission to dispatch.

Both stores authorize gated dispatch against the exact live fence. Only a
fresh committed response grants dispatch, never a replay or an ambiguous
response. An authenticated, authorized operator can seal the exact held
reservation if authorization was never committed. The seal atomically retains
the actor, reason, deployment, attempt and hold generation. It does not
release exclusion or alter protected keys. Restore checks the seal against
its retained attempt and reservation.

The trusted runtime's `dispatch_gated` explicitly selects this route. Only an
authorized gated attempt can enter native completion or held-result
reconciliation. Generic assessed release remains disabled for the route; a
seal does not authorize another attempt. Public submission does not select
this route automatically.

`record_non_start_eligibility` is a trusted native audit command for one exact,
unclaimed gated replacement. It requires active authority, a matching seal and
unreleased hold, unchanged consumption pins, complete write scopes, and intact
protected keys. It changes neither invocation nor reservation state. Exact
replay reports no new decision; conflicting requests are rejected. The audit is
readable through `lookup_non_start_eligibility`, including on inactive restore;
it is not admission authority. The separate `reserve_non_start_replacement`
command rechecks the exact decision under native locks, then atomically consumes
it and transfers exclusion to the named replacement's `Reserved` attempt. The
original keys still block unrelated and regrouped claims. A replay cannot
reserve again, and a transferred reservation does not appear as an assessed
release. The trusted `dispatch_non_start_replacement` route prepares the exact
inputs and passes the resulting intent and full write set to the native claim.
A mismatch does not consume the decision. A lost claim or authorization response
never triggers a destination call. The replacement still needs a fresh,
acknowledged dispatch grant. Ordinary dispatch does not select this claim path,
and no CLI/SDK mutation exposes it.

### Reconciled consumption history

The read-only SQLite operator CLI accepts an explicit native database file:

```sh
flow recovery list native.sqlite --limit 32 --json
flow recovery list native.sqlite --limit 32 --after 128 --json
flow recovery hold native.sqlite RUN REVISION TASK --json
flow recovery release native.sqlite RUN REVISION TASK --json
flow recovery reconciliation native.sqlite RUN REVISION TASK --json
flow recovery seal native.sqlite RUN REVISION TASK --json
flow recovery eligibility native.sqlite RUN REVISION TASK --json
```

`seal` reports a durable non-start seal with its original hold and operator
decision, even after cancellation or restore. It neither releases exclusion
nor grants permission to dispatch. The separate Linux SQLite
[`seal-non-start` command](runtime.md#non-start-seal-authorization) requires a
deployment-owned operator grant.

`eligibility` reads the decision by original invocation. It names the exact
replacement but does not report that it can currently claim or dispatch.

Continue with `next` even when a full page reports no holds: active reservations
can fill the scan. A missing point record has `found: false`. Each command reads
one snapshot; a generation cursor is not an event watermark. Reads can use an
inactive restored database. No legacy workspace discovery, destination calls or
operator mutations are performed. The commands expose stable identifiers and
digests, not raw evidence.

On Unix, replace the SQLite path with an explicit PostgreSQL socket endpoint
and the expected deployment identity:

```sh
flow recovery list --postgres-socket /run/postgresql 5432 rustflow operator NAMESPACE INCARNATION --limit 32 --json
```

Use a trusted local socket directory and a dedicated role with schema usage
and read access to native metadata. Configure passwordless local authentication
such as PostgreSQL peer authentication with an explicit OS-user mapping.
The CLI does not read a DSN, password, or libpq environment configuration, and
does not connect over TCP. It asks for read-only transactions and bounds query
execution; role privileges remain the server-side access boundary. It rejects
an unexpected deployment identity without returning records. The same endpoint
syntax applies to `hold`, `release`, and `reconciliation`.

`lookup_consumption_reconciliation(id)` reads the audited decision for an exact
invocation, including its original attempt, hold, intent, actor and reason,
accepting authority, confirmation and resolution generation. Ordinary completion
and assessed exclusion release are separate records. A matching reader can query
an inactive restore and a newly attached reader can query after activation;
the historical authority does not change. This read neither verifies destination
state again nor grants permission to dispatch, reconcile or release a hold.

### Assessed exclusion release

The stopped-and-assessed command is a trusted native-library boundary, not a
public assertion of physical stop. Its operator adapter must authenticate the
actor and validate a retained assessment for the exact attempt, destination
operation and complete declared write set. The assessment must establish that
neither the old execution nor delayed requests can still write, and account for
partial effects. Lease expiry, a cancellation acknowledgement, or loss of a
launcher is not enough. The SQL store retains a digest and a secret-free reason
code, not external credentials, raw adapter responses, or free-form evidence.

Evidence verification runs outside SQL. The write transaction compares the
current deployment and exact hold, then records the release and removes the
exclusion together. The release generation orders native decisions; it does not
fence destination writes. The attempt, accepted outcome and protected keys stay
unchanged. The command never enqueues work or grants repeat authorization.

### SQLite protected consumption reconciliation

`ProtectedConsumptionReconciliation` accepts the original destination result
for an unreleased held or cancel-held protected attempt. The trusted operator
adapter authenticates the actor and verifies durable confirmation of the exact
pinned intent, without dispatching or requiring the original artifact bytes.
SQLite closes the read snapshot before calling the verifier, then rechecks
active authority, the complete hold and pinned intent under an immediate write
transaction. A prior accepted failure cannot be replaced.

The success receipt, consumed inputs, outbox event, exclusion release and
operator audit commit together. The receipt names the original attempt's
deployment and worker, not the operator's current authority. The audit retains
that authority, actor, reason code, prior hold state, exact referenced hold and
confirmation, and a fresh generation in the shared write allocator. This
generation orders native decisions; it is not a destination fence. The
original attempt identity and protected repeat keys are retained.

Only an exact operator command under the same active authority replays the
decision without verification. Worker completion cannot replay this audit;
ordinary receipt lookup can still read the historical result. Inactive restore
validates the audit, references, generation allocation and authority window;
an assessed release and reconciliation cannot both resolve the same hold.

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
unacknowledged ordinary intents, even when their logical run already exists.
Before applying the limit, it excludes schedule-marked keys or payloads and
all intents under a registered schedule trigger, as generic delivery does.
Those intents remain visible through retained evaluation lookup and history
discovery. This is not a claim. Poll again after processing a page;
acknowledgements apply to individual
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
use the reserved trigger-run prefix. Catalog planning ties tasks to the exact
accepted request and pins the required catalog evidence before making work ready.

`lookup_trigger_run(trigger, request_key)` recovers the exact binding whether or
not it was acknowledged. `acknowledge_trigger_request(run)` is a separate,
idempotent write that checks the stored run ID and payload before clearing its
pending flag. After a dispatcher stops between the two writes, the next pending
scan still finds the request and creation replay returns the existing run. Later
evaluations reusing the same intent do not requeue acknowledged delivery.

These delivery primitives do not run a sensor or dispatcher, establish execution
or external-effect success, or implement reset or retention. They do not activate the legacy
workspace route. PostgreSQL locks only the individual intent for creation and
acknowledgement; a separate statement reads the run after that lock is acquired.

### Catalog-backed trigger planning

An opt-in `TriggerRequest::for_catalog_task` pins one immutable `CatalogTaskCut`.
Trusted catalog publishers use `publish_catalog_task_cut` to retain the exact
task, definition, static input and output-contract pins. `plan_catalog_trigger_task`
on both backends verifies the accepted payload and run binding and inserts one ordinary
root invocation from those pins, with conservative hold-on-loss. There is no
selection of a newer cut if the required cut is missing, and acknowledgement
does not clear the pending request before the matching invocation exists. Exact
planning replay neither changes the invocation nor requeues it.

Cut publication is a metadata-only operation. This bounded slice
does not implement projection rebuilding, semantic output or resource
admission, dynamic graphs, or catalog mutation in the evaluator transaction.

### Deliberate-repeat audit

`record_deliberate_repeat` is a trusted native write command. Both native
stores verify the active incarnation, exact unreleased hold,
retained gate authorization and protected keys, and one unclaimed gated
replacement with identical pins. An exact replay acknowledges history only.
The decision explicitly accepts possible overlap and duplicate effects; it
neither stops the original nor grants admission or releases exclusion.

Passive lookup and inactive restore validate the historical audit independently
of whether the original subsequently reconciled. If reconciliation wins before
the first recording, the missing live hold prevents the new record. If
recording wins first, reconciliation can still proceed without a repeat.
PostgreSQL locks the active deployment and both invocations in native order;
SQLite serializes against the native writer. The [Linux SQLite audit endpoint](runtime.md#deliberate-repeat-operator-grant)
uses a separate operator grant. Recording never reserves a replacement.

The trusted `reserve_deliberate_repeat_exact` command is separate from
recording and from ordinary claims. It rechecks the live hold and prepared
replacement pins, and atomically links one use to a fresh reserved attempt and
write generation. It transfers native exclusion without moving repeat keys or
altering the original outcome. Reconciliation winning first makes the audit
unusable; a committed transfer closes reconciliation against the old hold.
Neither loss nor restore refunds a use. A reservation still requires a fresh
acknowledged dispatch grant. PostgreSQL locks placement and worker authority,
both ordered invocation rows, write anchors, and then the consumption progress
scope. Ordinary claims never spend the audit. Within the runtime, only the
separate trusted deliberate-repeat route uses this reservation port.

Use `flow recovery deliberate-repeat NATIVE_DB RUN REVISION TASK --json` to
read the decision by the original invocation. For PostgreSQL on Unix, use the
same trusted `--postgres-socket` read-only connection as other recovery reads.
The response includes the original hold and scopes, recording authority, actor,
reason, named replacement, and `possible_overlap_and_duplicate_effects` risk.
`found` reports whether the audit exists, not whether any work can claim.

### Keep-held and abandon audits

`record_held_resolution` compares the full live hold in the SQLite writer
transaction or under the PostgreSQL invocation lock. It records an ordered
audit without changing the reservation generation, protected keys, or accepted
outcome. Exact replay returns the
retained audit generation. `lookup_held_resolutions` reads up to two ordered
records, including on inactive restore.

Abandon blocks new non-start and deliberate-repeat decisions and use of
existing decisions under the same native locks. It does not prove physical
stop or block independently justified reconciliation or release. If exclusion
is transferred first, a new abandon against the original hold is stale.
Linux SQLite recording uses the [separate held-resolution endpoint](runtime.md#held-resolution-operator-grant).

`flow recovery held-resolutions NATIVE_DB RUN REVISION TASK --json` reads up
to two records for the original invocation, in audit order. PostgreSQL on Unix
uses the same explicit `--postgres-socket` read path as other recovery reads.
Each record includes the original hold and complete write scopes, actor,
reason, action, and a separate `audit_generation`. An empty list means no
retained decisions for that invocation. History does not describe current
claimability or prove physical stop.
