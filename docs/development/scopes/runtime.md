# Runtime boundary

Read [scope](../../architecture/initial-release.md) and [workflow](../WORKFLOW.md).

Implementation entry points: `crates/flow-runtime/src/exec` (the worker loop) and
`crates/flow-artifacts`; the rest of `flow-runtime` is frozen.
New work goes on the execution-engine path; see [where new work goes](../../../AGENTS.md#where-new-work-goes).

Runtime executes compatible work after committed admission. Support ordinary
interpreters/environments and actual platform facilities rather than exact
candidate machine hashes. Keep resource construction/cleanup, process handling,
timeouts, absolute deadlines, remote continuation and truthful cancellation
separate. Failed renewal or cancellation does not prove an external operation
stopped. Stable destination operations and user/adapter recovery contracts govern
repeat safety. Task/profile/group capability metadata informs native admission;
it is not a sandbox or permission to manufacture accepted outcomes.

### Variable-duration work on the common task path

Required composition: ordinary scalar/object returns and finite microbatch work
use the same installed lifecycle and native authority. Reuse existing renewal,
artifact and recovery commands; a reusable native helper or an embedding test
does not by itself qualify the installed caller. Keep the Python-object contract
and its mapped owners/delivery order intact.

Task/attempt deadlines, renewable claim leases, transport deadlines and
artifact-I/O budgets have separate meanings. Coordinate renewal with child
execution, input/output codec work and staging without resetting a retained
absolute deadline. Bound each I/O operation and keep renewal/cancellation/control
capacity available during saturation. A fixed exchange timeout or lease must not
silently limit every task to that duration. Lease loss or uncertain renewal stops
use of unconfirmed authority; subsequent acceptance still requires a valid fence.
Neither stale acceptance rejection nor process-group cleanup proves arbitrary
external work stopped. State actual platform controls and keep fresh task
processes available; interpreter reuse needs an explicit isolation contract.

Classify known codec/storage failure, known metadata rollback, unknown commit and
lost worker separately. Preserve each exact prepared completion envelope and
stable operation identity for receipt reconciliation or an otherwise authorized
idempotent metadata retry. An absent receipt is not rollback evidence while the
original transaction may still commit. Grouped metadata failure must not rerun
unrelated completed bodies. Any body retry still depends on its configured
effect/recovery contract, including effects of import and codec hooks.

Stage and verify immutable bytes before accepting required references. SQL
acceptance remains atomic for required metadata; file/S3 writes are outside that
transaction. Reclamation must respect accepted reachability, in-flight work and
retention, including unresolved acknowledgements. Preserve exact input reuse,
protected holds and independent eligible progress through all these boundaries.

### Protected destination dispatch

On Linux with SQLite, `rflow protected-plan submit CONFIG --json` pins a gated
write-once plan. `rflow protected-plan check CONFIG --json` opens the database
read-only and compares the complete expected pins. Neither command reserves,
authorizes, dispatches, or makes a readiness decision. The deployment-owned
private JSON file (mode `0600`, at most 64 KiB) contains `version: 1`, absolute
`native_db`, `namespace`, `incarnation`, `run`, `revision`, `task`, `definition`,
`inputs`, `output_contract`, `predecessors`, and `writes`. The three pin fields
are digests resolved by the trusted submitter, not artifact locations. Writes
are objects with `kind: "asset"`, `name`, and optional `partition`, or
`kind: "resource"` and `name`. The caller must supply the complete write set.

`check` reports `matched: false` for a missing invocation or another route;
changed pins for a gated write-once plan report `PLAN_CONFLICT`. After an
unconfirmed submission, use `check` rather than treating the failed reply
as proof of non-commit. The dedicated runner still requires fresh reservation
and dispatch-authorization acknowledgments. This route cannot bypass an
active worker policy. Deployment routing must
not register the same protected body as ordinary unscoped work under another
invocation ID.

Trusted Rust workers can use `gated_once_worker::run_registered_once` with a
deployment-owned `GatedOnceBinding` and its registered `GatedOnceBody`. The
request selects an invocation ID only. The worker matches the configured
deployment and exact plan (including predecessor and write pins) before
loading inputs. The body receives the same verified immutable input handles
or bytes loaded during preflight, and runs only after fresh reservation and
dispatch-authorization acknowledgments. The registration must bind the actual
implementation and output encoder to the planner's definition and contract;
the Rust API is not a sandbox or a way to attest arbitrary code. A miss or
ambiguous reply never falls back to ordinary or replacement execution. This
is an embedding entry point, not a generic CLI worker or a combined
destination-and-output runner.

`flow_model::once_completion` defines the structural binding for a future
held write-once completion: the original invocation and fence, full hold,
authorized gate, retained once guards, proposed success, and independent
finality evidence identifier. The trusted SQLite producer can explicitly call
`record_once_completion_provenance` with its prepared successful digest-only
completion under the original live authorized fence. This is a bounded,
immutable attribution record, not acceptance or a proof of finality. The
store rejects a different completion once the record exists, and a read-only
handle can recover the original completion for the exact unresolved hold.
The registered SQLite runner records it after preparation and requires a
fresh acknowledgment before acceptance. `ProvenanceUnconfirmed` means the
body ran, the record may exist, and the runner did not send acceptance. Do
not redispatch or retry the write automatically. No reconciliation writer or
CLI/SDK completion command uses it yet. The inbox's finality guarantee does
not apply to arbitrary write-once bodies.

Trusted SQLite planners can use `combined_consumption::CombinedPlannerBinding`
to submit or check an exact combined destination-and-local-output plan. The
binding includes the deployment, invocation, definition, required-success
predecessors, exact capture recipe, destination operation, required output
slots, and complete write set. A read-only check uses one active native
snapshot and distinguishes a missing or differently routed invocation from
changed pins on a combined plan. It does not verify artifact availability,
reserve work, or grant dispatch. Generic and write-once claims are not a
fallback for the dedicated combined route.

Trusted workers can use `combined_consumption::run_registered_combined` with
a deployment-owned `CombinedWorkerBinding` and registered destination adapter
and output producer. The selector is only the invocation ID. The runner
matches the full planner binding before input preflight, then checks that the
resolved contract and deployment still match before attempting reservation.
It uses the same fresh reservation, authorization, provenance, and atomic
acceptance path as `dispatch_combined`. A miss or ambiguous reply does not
fall back or grant repeat authority. This is a Rust embedding interface, not
a generic worker command or a guarantee of finality for other destinations.

Linux SQLite's trusted `combined_consumption::dispatch_combined` checks exact
input availability before reservation. Only a fresh acknowledged reservation
and a separate fresh gate acknowledgment allow one destination apply. Output
preparation runs only after matching confirmation; it may stage immutable local
artifacts, not perform another destination write. An ambiguous apply or invalid
output bundle leaves exclusion in place, with no fallback lookup or reapply.
Before acceptance the runner records the complete original bundle under the
live authorized fence. It stops if the record is not freshly acknowledged;
an unconfirmed reply does not prove the record is absent. It does not retry
the write, query the evidence, or dispatch again. Native acceptance verifies
the confirmation and all required artifacts. If the acceptance reply is
unconfirmed, the runner returns the commit ID. Inspect the
exact native receipt separately; the runner does not read it or resubmit.
This is not a general worker or operator recovery route.

`observe_combined_hold` is a separate read-only path. It looks up the original
destination operation only for an authorized combined hold whose exact intent
and full write set match the trusted adapter binding. A reserved gate, binding
mismatch, missing receipt, or failed verification leaves the observation
unresolved. A verified receipt describes destination consumption only, not
native output completeness or finality against late effects. No observation
releases scopes or grants permission to rerun the operation.

The combined reconciliation model separately binds an exact hold and
authorized gate to the original confirmation, complete local output bundle,
operator identity, reason, and finality evidence digest. It refuses prior
accepted failures. The trusted Linux SQLite command
`reconcile_combined_consumption` requires caller authentication and exact
authorization on every call, including replay. For a fresh decision the
read-only verifier must independently establish destination finality and
original output provenance; a verified consumption receipt alone is not
enough. The store verifies the local artifacts outside SQL, then rechecks
the exact hold and native progress before committing both evidence halves,
the audit, and full scope release together. Exact replay does not repeat
external verification. Reconciliation does not authorize repeat or dispatch.

The trusted Linux `operator_recovery::unix_combined::reconcile_selected`
adapter checks the accepted stream's kernel UID and exact hold selector
against a deployment-owned grant before native arbitration, even on replay.
The grant supplies the actor, reason, commit, complete scopes, and evidence;
none comes from the selector. A separate deployment-provisioned read-only
verifier must establish original output provenance and destination finality
for a fresh decision. This adapter does not provision a listener. After an
unconfirmed response, inspect passive history without retrying automatically.

Deployment code can use `operator_recovery::unix_combined::wire::serve_one`
with a private Unix listener and a server-owned grant, verifier, and artifact
store. The v8 request is a flat JSON object of at most 1024 bytes containing
`version`, `namespace`, `incarnation`, `run`, `revision`, `task`, `attempt`, and
`hold_generation`, followed by a write half-close. No evidence or policy is
accepted on the wire. The reply is one byte and a write half-close: 18 confirms
the decision (fresh or exact replay), 19 denies, and 20 means unconfirmed.
The client checks the endpoint and server UID and sends only once. A missing or
invalid reply is unconfirmed; inspect `rflow recovery combined-reconciliation`
instead of inferring non-commit or repeating dispatch.

On Linux, deployment code can launch the service, and the separate client
sends one request without opening a writable database:

```text
rflow recovery serve-combined-once CONFIG --json
rflow recovery reconcile-combined SOCKET SERVER_UID NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION --json
```

`CONFIG` is a deployment-owned private regular JSON file (use mode `0600`),
with these required fields and no others:

- `version`: `1`; `socket`, `native_db`, `inbox_db`, and `artifact_root`:
  absolute paths to the endpoint or existing resources; `peer_uid`: allowed
  kernel UID.
- `namespace`, `incarnation`, `run`, `revision`, `task`, `attempt`,
  `hold_generation`, and `contract_digest`: exact native target and contract.
- `actor`, `reason`, and `commit`: deployment-owned decision identifiers.
- `intent` and `bundle`: canonical retained JSON **strings**;
  `receipt_digest` and `changed_rows`: exact expected inbox result.
- `byte_limit`: positive aggregate local-artifact verification budget.

The launcher checks the config against native state before binding. The
endpoint directory must be deployment-owned (`0700`, or `2710` for a
group-accessible socket); existing entries are not adopted or replaced. It
waits up to 30 seconds for one connection and uses a 15-second verification
deadline starting after accept. Fresh decisions verify the actual read-only
inbox receipt, native provenance, and local artifacts; configuration alone is
not proof. The server's `served` flag reports transport completion, not
reconciliation success.

The success data is `{"schema":1,"confirmed":true}`. `OPERATOR_DENIED` is a
refusal; `DECISION_UNCONFIRMED` is not proof that no commit occurred.

`InboxCombinedVerifier` implements this verification for the dedicated SQLite
inbox only. It compares the exact configured intent, scopes and confirmation
with the inbox's read-only terminal evidence and checks the bound finality
digest. A separate trusted `OriginalOutputProvenance` reader must authenticate
the original attempt's recorded canonical bundle digest for the exact hold and
contract. The verifier refuses missing or substituted provenance even when the
proposed artifacts exist. `SqliteOutputProvenance` reads the trusted runner's
record for the exact hold and contract after restart. Recording does not accept
outputs or verify artifact durability; once recorded, a different bundle cannot
be accepted for that attempt. The operator cannot create provenance after the
hold begins. RustFlow does not infer attribution from the artifact store or
extend inbox finality to writes outside the dedicated inbox protocol.

`lookup_combined_reconciliation` reads the retained decision by exact original
invocation, including on an inactive SQLite copy. It verifies the audit,
full accepted bundle and confirmation, and the exact consumed-input links in
one matching-incarnation snapshot. An exact miss is distinct from invalid
retained history. This does not read artifact bytes or the destination, replay
the decision, or grant authority. Legacy reconciliation lookup stays separate.

On Linux, use the read-only SQLite CLI projection:

```text
rflow recovery combined-reconciliation NATIVE_DB RUN REVISION TASK --json
```

Select the original invocation. A successful `found: false` with `record: null`
is a confirmed miss, not a read error. A hit includes the original hold and
scopes, decision authority, actor and reason, commit and resolution generation,
the retained destination confirmation and local output bundle metadata, and
the contract, finality, and outcome digests. No destination credentials or
artifact bytes are returned. This command does not support PostgreSQL or mutate
the hold or decision.

For a first-attempt write-once task on SQLite or PostgreSQL, trusted workers use
`GatedOncePlan::recover` to match the expected invocation pins, predecessor
keys and write scopes after restart. `run_gated_once` checks pinned input
availability through a read-only caller callback, then requires both a fresh
reservation and a separately acknowledged dispatch grant before running the
body or preparing its ordinary outcome. The native reservation rechecks
predecessors and excludes named recovery replacements. Missing acknowledgments
do not prove non-commit and cause no retry or fallback. This seam does not
construct task bodies, fetch input bytes, or provide a public worker route.
The worker must use the same exact input identities during execution; the
availability check does not pin external storage or guarantee its retention.

The trusted native worker's `run_once_replacement` takes an exact retained
write-once recovery decision. It runs neither the task body nor outcome
preparation unless it receives both a fresh reservation fence for the named
replacement and a separate fresh dispatch grant. Errors and nonfresh replies
never trigger a retry or fallback. The caller supplies the independently
selected body and pinned inputs; this seam does not resolve definitions,
authenticate operators, or establish external finality.

The SQLite protected required-materialization route is separate from
destination consumption. It pins a whole output contract and uses explicit
native `claim_protected`, not `GatedTaskPlan` or the inbox. A partial artifact
bundle cannot stand in for a completed producer invocation, and a recovery
decision cannot narrow the original hold to one sibling output. Local artifact
verification is not verification of an external effect.

For the native SQLite worker seam, a trusted planner can submit a declared
operation via `native_worker::GatedTaskPlan::submit`. The store derives the
input and completion pins from exact accepted materializations, requires
`Hold` on loss, and persists the native predecessor set with the protected
binding. The registered worker uses `GatedTaskPlan::run`, which goes through
the existing reservation and one-shot grant. A protected task is never run
as an ordinary task, and a ready predecessor alone grants no authority.

After restart, `GatedTaskPlan::recover` can reconstruct this route by exact
invocation ID on an active SQLite deployment. The recipe pins the capture
cut, exact input IDs and reader policy; recovery checks the reconstructed
selection against the retained intent rather than scanning pending inputs.
The worker supplies the expected operation, scope digest and full writes from
the same trusted configuration that provisions its destination adapter. The
database does not supply destination connection settings or credentials.
Missing recipes and mismatches do not authorize ordinary or replacement
execution. An inactive copy must be validated and freshly activated before
recovery. This does not expose public planner declarations, change ordinary
polling, or add PostgreSQL planner wiring or protected routing metadata.

`native_worker::discover_gated_tasks` scans a separate bounded SQLite candidate
page in invocation order. Pass `next` back even when `ready` is empty; start
again without a cursor for a fresh sweep. The page omits tasks with unfinished
predecessors and tasks named in either replacement audit. It is a hint, not a
snapshot or an admission result: configuration, input verification, protected
keys and write exclusion must still pass the recovery and dispatch checks.

`flow_runtime::protected_consumption::dispatch` is a trusted, preplanned
library entry point. It reads the explicit exact accepted selection, checks
artifact availability through a required caller-provided verifier, and obtains
an acknowledged native claim for the exact persisted consumption intent before
calling the destination. A plain protected claim, ordinary task, different
selection, or failed/ambiguous native claim does not grant this authority.

The trusted destination adapter binds the stable operation to the exact
selection in its own durable system. `apply_once` must not hide retry of an
ambiguous write. If the acknowledgement is missing or does not match, the
runner makes at most one read-only lookup of that same operation. If there is
still no matching confirmation, it leaves the reservation unresolved. It does
not accept failure as proof that the destination did not act. A matching
confirmation still passes the adapter's read-only verification and the native
fenced acceptance checks. If native acceptance returns an error, an exact
native receipt read can resolve an already-committed acceptance without a
second destination call.

The caller owns authorization for consumer, generation, operation and the
complete canonical scopes. An availability check is not a retention pin.
This entry point is not a global policy gate for ordinary submissions and does
not reconcile a held attempt after lease expiry, process loss or restore. It
does not fence a destination that ignores the stable operation or can still
accept a delayed write. Public planner wiring and production adapters are
separate work.

`lookup_held` reads a retained, unresolved protected consumption attempt and
looks up its original destination operation using a read-only adapter. It
checks the exact intent and verifies any returned confirmation. A missing,
mismatched, or unverifiable receipt leaves the observation unresolved. This
path does not need retained artifact bytes and does not apply, accept, or
release anything. Even verified evidence is only an observation: a later
reconciliation command must recheck the exact hold in its write transaction.
In particular, a later reconciled-completion command must compare the active
deployment, original attempt and reservation generation, and exact pinned
intent. It must not renew the attempt or turn the observation into a worker
completion permit. An assessed release that wins the race must make the
reconciliation stale rather than allowing it to overwrite the decision.

`reconcile_held` uses that separate operator command, not worker completion.
The trusted caller authenticates the actor; for a new decision it authorizes
resolution of the exact hold and the lookup adapter verifies that the original
operation is durably complete for all held scopes, including that it cannot
produce later effects. A receipt by itself is not that guarantee. Exact replay
can return the existing receipt without querying the destination again.

### Recording a write-once recovery audit

On Linux, `operator_recovery::unix_once::record_selected` binds one exact
write-once audit to the kernel UID of the accepted Unix connection and a
separate deployment-owned grant. The selector names the original attempt,
hold generation and replacement; the grant supplies the action, actor,
reason, complete scopes and seal or repeat-risk acceptance. A live hold
comparison is followed by the native transactional audit check. An
unconfirmed recording is not proof of non-commit; consult passive history.
The adapter cannot reserve or dispatch work. The separate Linux SQLite CLI
endpoint below uses this adapter; there is no PostgreSQL mutation listener.

```text
rflow recovery serve-once-recovery-once CONFIG --json
rflow recovery record-once-recovery SOCKET SERVER_UID NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION REPLACEMENT_RUN REPLACEMENT_REVISION REPLACEMENT_TASK --json
rflow recovery once-recovery NATIVE_DB RUN REVISION TASK --json
```

Use a separate owner-only version-1 config with `socket`, `native_db`,
`peer_uid`, `namespace`, `incarnation`, the original `run`, `revision`, `task`,
`actor`, `reason`, and the complete `writes` (use `name` for configured asset
and resource names). Use the same file and directory rules as the inbox
service below, but omit its inbox, destination and action grants. Include a
single `once_recovery` object, for example:

```json
{
  "attempt": "original-attempt",
  "hold_generation": 42,
  "epoch": 1,
  "hold_reason": "cancelled_after_admission",
  "replacement_run": "replacement-run",
  "replacement_revision": "revision",
  "replacement_task": "task",
  "action": {
    "kind": "deliberate_repeat",
    "risk": "possible_overlap_and_duplicate_effects"
  }
}
```

Use the live hold's exact reason: `prior_dispatch_unresolved`,
`cancelled_after_admission`, or `accepted_failure` (the last requires the
exact `failure_commit`). For established non-start, use an `action` with
`kind: "non_start"`, and the exact `seal_incarnation`, `seal_hold_reason`,
`seal_actor`, and `seal_reason` from retained seal history. The seal's
namespace, invocation, attempt, epoch, generation, and scopes must match the
hold. Missing authorization or a missing receipt is not non-start evidence.

The endpoint handles one connection, refuses other protocol modes, and checks
both the peer UID and the full selector. `once_recovery_recorded: true`
acknowledges a fresh record (`retained: false`) or an exact replay while the
hold still matches (`retained: true`). Neither transfers exclusion nor
authorizes dispatch. After a lost reply or
`ONCE_RECOVERY_UNKNOWN_CHECK_HISTORY`, use `once-recovery` on the original
invocation and compare the retained decision. An unconfirmed reply does not
establish non-commit; do not retry automatically. After the hold changes or
resolves, use passive history rather than this recording endpoint.

The Linux source fixture (`cargo test --offline --locked -p flow-cli --test
once_recovery`) allocates and removes a separate mode-0700 directory per
journey under the platform temp directory. To relocate it, set `TMPDIR` to
an existing trusted, writable directory with a short absolute path. The
canonical paths for both the service and lost-reply proxy sockets must fit
Linux's Unix socket address; a path that is too long fails before creating
fixture state, without falling back to another location. The optional
ignored SDK cases also require `RUSTFLOW_TEST_PYTHON` to point to CPython 3.13.

### Operator service boundary

`operator_recovery::reconcile_selected` is the transport-facing orchestration
seam, not a deployed authentication service or a CLI mutation. An operator
selects the expected deployment, invocation, attempt and hold generation, with
stable reason and commit identifiers. The deploying service supplies the actor
from its authenticated session, authorizes inspection and every scope of the
retained hold, and provisions the read-only adapter for the pinned destination
incarnation. The service never accepts caller-provided destination evidence or
credentials. Reason codes and identifiers must not contain secrets.

The seam checks active authority before destination I/O and verifies finality
before entering the native replay boundary. The write transaction rechecks
authority and the entire retained hold. An inactive restore remains inspectable
but cannot begin resolution. After an ambiguous response, use authorized passive
history and match the exact commit and original hold; do not reconstruct a
mutation from a completed decision. Production session and adapter wiring remain
separate work.

On Linux, `operator_recovery::unix_peer::UnixPeerAccess` implements the session
policy seam using kernel credentials from an accepted Unix stream. The service
must supply the grant from trusted configuration, use that same connection to
receive requests, and restrict the listener and UID namespace. A grant matches
the expected deployment, invocation, full write set, pinned destination scope
(including its incarnation), and reason code. The audit actor comes from the
grant, not the request. This adapter does not start a listener or verify
destination effects; it does not enable a public mutation command.

### SQLite materialization inbox destination

The internal Linux wheel binary supports
`flow-local operator-inbox-delivery bind|submit|run|resolve|observe CONFIG`.
Run it only as the deployment account. The owner-only version-1 JSON config
names the pre-existing `native_db`, `inbox_db`, and `artifact_root` by absolute
path, the native `namespace` and `incarnation`, invocation `revision` and
`task`, the exact canonical `selection` as a JSON string, the provisioned
`destination_scope` digest, the single complete `resource` write declaration,
and `byte_limit` (1–1048576). It does not provision either database, discover
work, or expose a Python/public runner route.

Omit `order` for the existing unordered route. For ordered singleton
consumption, `bind` requires `"order":{"kind":"initial","first":PIN}`
on a fresh consumption domain; a `PIN` is `{"revision":N,"commit":"KEY"}`.
For each successor, retain `"order":{"kind":"after","prior":PIN,"first":PIN}`
with the exact adjacent nonempty acceptances. Submit each plan before `run`.
For a [dense-calendar scope](store.md#native-dense-calendar-gate-r32-w23),
add the same `"calendar":{"windows":[...]}` to the `initial` and every
`after` order. `bind` then requires the selection `policy` to be that
calendar's digest. A dense successor returns `not_admitted` until each
calendar slot between it and its prior batch has an exact completed-empty
capture (see `capture` below).
To root a strict scope at an accepted completed-empty poll instead, `bind`
and submit the first nonempty successor with
`"order":{"kind":"after_completed_empty","empty":PIN,"first":PIN,"prior_window":DIGEST,"next_window":DIGEST,"condition":"task_success"|"materialization"}`.
The selection `policy` must be the digest of that
[completed-empty order](store.md#postgresql-completed-empty-ordered-boundary-r32-p28--w22),
so the predicate is fixed for the scope. Under `task_success` the exact empty
receipt satisfies the boundary. Under `materialization` the successor stays
`not_admitted` (R32-W02). Later units use ordinary `after` orders.
An ordered run lacking predecessor confirmation returns `not_admitted`
without spending a native attempt or application key. The ordered reservation
does not grant dispatch; the common dispatch gate still must acknowledge a
fresh grant before the inbox writer can act. A separate read-only connection
checks exact destination delivery before native acceptance.

`resolve` returns an accepted commit only for the exact retained invocation.
Ordered recovery matches the exact invocation, definition, capture recipe and
declared writes in one read-only native snapshot. `resolve` does not replay
submission or open the inbox or artifact store. `observe` may report verified
delivery on the original hold but never accepts or releases it. Absence or an
unconfirmed response is not permission to retry or replace. `observe` and
`run` use the same native pre-read;
only `run` can proceed to fresh reservation and dispatch. Grouped ordered
delivery, transfers and ordered restore remain unsupported. This integration
does not select any public activation path.
See the [exact-wheel operator checks](../schedule-preparation.md#exact-wheel-checks-for-schedule-restart-manual-wakes-and-ordered-inboxes)
for the independent SQLite fixture and read-only resolution controls.

The inbox is a narrowly scoped destination: its effect is durable delivery of
exact materialization IDs into an append-only table, not a merge of artifact
contents. Deployment configuration pins one destination scope (including target
incarnation) and one complete write set to a dedicated database. The worker
passes its admitted write set to the adapter. The inbox commits the delivery
rows and terminal record together and refuses conflicting operations. An exact
duplicate reads the original receipt without adding delivery rows. This
replay is **not** a new no-op consumption. The inbox has no zero-change merge
outcome and refuses caller-supplied `changed_rows` or success evidence.

#### Private completed-poll handoff

`flow-local operator-inbox-delivery capture CONFIG` is the producer entry
for the local inbox. Run it only as the deployment account on a dedicated
capture SQLite store. It accepts a poll that a trusted producer has already
observed; it does not execute a query, authenticate a source's cursor or
schema, infer an empty interval, provision storage, or run a Python/DAG task.
The producer is responsible for complete source intervals and truthful schema
observation. Keep credentials and secrets out of the config and landing data.

The owner-only version-1 JSON file (absolute path, at most 96 KiB) takes the
pre-existing `native_db` absolute path, its `namespace` and `incarnation`,
the `source` key, integer `expected_revision` (initially zero), SHA-256
identities `next_cursor`, `window`, and `schema` (as `sha256:` plus 64
lowercase hex digits), and exactly one of:

```json
{"poll":{"kind":"empty"}}
```

```json
{"poll":{"kind":"batch","artifact_root":"/absolute/provisioned/cas","utf8":"{\"order\":1}"}}
```

`batch` takes 1–65536 UTF-8 bytes after JSON decoding and retains those exact
bytes as one local materialization. The CAS and namespace must already exist;
the deployment must keep using its custodied root. `empty` does not open a
CAS and accepts no payload. The native fenced acceptance commits the cursor,
window, schema and exact outcome together. The response reports `commit`,
accepted `revision`, `schema` and `materializations` (empty or singleton).
The source and expected revision derive a stable invocation and commit.
Keep the original descriptor to recover a lost acknowledgement: an exact
replay returns the original result even if the checkpoint has advanced.
Batch replay still opens the configured CAS namespace but does not reinstall
bytes. Changed evidence and stale fresh proposals refuse. An unconfirmed
in-flight attempt is not proof of non-acceptance; this route supplies no
hold release. CAS installation can leave an unreferenced object if native
acceptance fails.

The capture response describes source progress, not consumer progress or an
application grant. The missing handoff for confirmed no-ops is a trusted
merge destination with an atomic apply/deduplicate receipt for the fixed
destination scope and exact `ProtectedConsumptionIntent` (including input
IDs and the complete write set), plus independent lookup/verification of
that original receipt after acknowledgement loss. That adapter may confirm
`changed_rows == 0` in `ConsumptionConfirmation`; native acceptance then
records exact consumption without inventing a target materialization. Do
not map generic task success or an absent receipt onto this interface.

#### Private pending capture read

`flow-local operator-inbox-delivery pending CONFIG` reads one page using
`plan_pending_capture_inputs`. Use the same trusted deployment account and
owner-only JSON file rules as `capture`. The version-1 descriptor requires the
absolute `native_db` path, `namespace` and `incarnation`, explicit `source`
and fixed accepted `cut`, exclusive `after` (zero to start), and `limit`
(1–32 nonempty batches examined before filtering). Select `consumer`, `target`,
`target_incarnation`, positive `generation`, and the `policy` digest
independently of capture. Supply `readers` as a list of at most 256
`{"schema":"<digest>","reader":"<digest>"}` pins. Duplicate schema keys and
missing pins for selected schemas refuse the whole read. These are
operator-supplied exact reader identities, not reader registration or
execution. `exact_inputs`, destination paths, and delivery arguments are not
accepted by this mode.

`pending_page` reports `source`, `cut`, `after`, `next_after`, the scoped
consumer `scope` digest, the native pending selection `digest`, and ordered
`batches` with `revision`, `commit`, `schema`, `reader`, and exact
`materializations` (IDs). Continue with `next_after` at the same source and
cut even if a page contained only confirmed inputs and returned no batches.
`next_after: null` ends that scan. This is a page position, not a consumer
watermark: the fixed cut bounds accepted source history, while each page uses
confirmations from its own read snapshot. Changing policy changes the
selection pin, not the consumer confirmation scope.

The read opens existing SQLite in read-only mode and does not open the CAS
or destination, write native progress, register workers, submit work, or
claim or grant dispatch. SQLite can still maintain WAL coordination
sidecars. The response does not verify artifact availability, expiry gaps,
destination readiness, or permission to repeat a held input. For an explicit
delivery, the trusted planner separately builds the existing exact `selection`
for `submit`, which checks the ordered IDs against the retained history page.
The pending digest is not a delivery recipe. There is no public selector or
automatic dispatch.

#### Private observed-source fixture (R32-J)

The [source reader fixture](../../../crates/flow-cli/tests/local_capture_inbox/poll_observation.rs)
deploys disposable, content-pinned `sample-orders-v1` source snapshots. It
reads one bounded regular file, checks its independently selected digest and
sealed change sequence, observes its column declaration, and selects changes
in `(after, through]`. `after` must match the native checkpoint's cursor
(or the initial checkpoint). A source sequence is not a native revision or
an order ID. The completed result supplies the existing capture descriptor;
there is no second cursor store. Only a successful read of a sealed interval
can produce `poll.kind=empty`: a missing source or valid-but-substituted
snapshot does not produce any descriptor.

The first poll captures an order; the second reads a source schema change
but finds no new rows; the third sees a higher-sequence correction to that
same order. A larger, genuinely read window prepared at the second poll's
predecessor refuses at ingress after the empty poll wins. Both read refusals
and the stale ingress attempt leave native durable bytes unchanged. After
reopen and removal of the source snapshots, the fixture verifies the exact
capture receipts, reads the original and corrected landing bytes by their
retained artifact references, and checks that the installed pending pages
at cuts 1 and 2 still contain the original while cut 3 pins both accepted
identities and their respective schemas and readers. This fixture uses the
one existing schema field; it is not independent source, landing and target
schema evidence.

With a private absolute Cargo target and TMPDIR, use the
[verified wheel-installed engine](../schedule-preparation.md#exact-wheel-checks-for-schedule-restart-manual-wakes-and-ordered-inboxes)
as `RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE` for the second command:

```sh
cargo test --offline --locked -j1 -p flow-cli --test local_capture_inbox \
  poll_observation::observed_source_capture_and_backlog -- --exact
cargo test --offline --locked -j1 -p flow-cli --test local_capture_inbox \
  poll_observation::wheel_installed_observed_source_capture_and_backlog -- --ignored --exact
```

#### Private capture checkpoint race (R32-J / W08 / P24)

The [checkpoint-race fixture](../../../crates/flow-cli/tests/local_capture_inbox/poll_observation/checkpoint_race.rs)
uses two independently pinned, sealed source files to observe `(0, 1]` and
`(0, 3]` at the same checkpoint. A launch barrier releases two producer
processes with different owner-only descriptors. The operator derives **one**
invocation and commit key per source and expected revision, so the barrier does
not establish two installed claims or choose which proposal wins. The process
loser can meet the ingress checkpoint, submission conflict, or retained-receipt
mismatch guard.

To exercise the transactional checkpoint guard deterministically on the same
store, the fixture also prepares an independently admitted native attempt for
the longer observation before either process starts, holds it before
completion, and submits it only after the installed winner commits. Its still
active fence and verified bytes are not authority to advance the old
checkpoint: completion returns native `Stale` without a receipt, outbox entry
or landing. No production pause hook or schema change is involved.

At the contested revision there is exactly one accepted receipt, outbox entry
and landing. After removing the source files, the fixture reopens SQLite and
reads the exact original receipt and capture with the CAS path absent. It
restores the CAS path for installed replay: the original descriptor recovers
the same reply, the losing descriptor and substituted bytes refuse. The
winning landing must contain its complete interval. If the shorter interval
wins, the longer file is re-observed from the actual winning cursor and only
the remaining change is accepted at the next revision. This is private
ordinary capture evidence, not scheduled admission, destination application
or a guarantee that a losing attempt leaves no unreferenced CAS bytes.

Use the same exact-wheel provenance procedure linked above, with the fixture
checkout and wheel from the same full commit. Run in one private offline
single-job lane:

```sh
cargo test --offline --locked -j1 -p flow-cli --test local_capture_inbox \
  poll_observation::checkpoint_race::observed_source_checkpoint_race -- --exact
cargo test --offline --locked -j1 -p flow-cli --test local_capture_inbox \
  poll_observation::checkpoint_race::wheel_installed_observed_source_checkpoint_race -- --ignored --exact
```

#### Ordinary-attempt capture (R32-J)

The [ordinary-attempt fixture](../../../crates/flow-cli/tests/local_capture_inbox/poll_observation/ordinary_binding.rs)
uses the same checked `sample-orders-v1` reader with a regular SQLite
`ready`/`claim` admission. The issued inputs bind the expected observation:
source revision, sealed window (interval and independently selected snapshot),
next cursor and schema. The invocation separately retains the stock reader
definition and required completion contract. After claim, the fixture checks
the admission before reading. It binds the
completed observation to the returned attempt fence; `complete_local_capture_batch`
then accepts the exact output bundle, window, schema, next cursor and receipt in
the existing native transaction. The source read is outside that transaction.
The case accepts one nonempty batch for `(0, 1]` on a disposable Linux SQLite
store and local CAS; the source read and artifact verification are each bounded
to 4 KiB. This is not a hard I/O deadline on general filesystems.

Changed bytes at the same interval, an attempt to re-pin those bytes, and a
missing source do not produce a completion. A second ordinary attempt on a
separate landing scope is cancelled through the native hold path; its stale
fence cannot publish even when it returns the exact source observation.
A different active attempt with the already-advanced source predecessor also refuses.
The refusals leave the native database and WAL durable bytes unchanged.
After the source is removed and SQLite is reopened, exact replay returns the
original receipt; swapping the fence or window does not. Read-only lookup
joins that receipt and bundle with the exact batch at its original cut, and
the retained artifact verifies against the landed bytes. Neither replay nor
lookup re-reads the source or advances progress.

```sh
cargo test --offline --locked -j1 -p flow-cli --test local_capture_inbox \
  poll_observation::ordinary_binding::admitted_ordinary_attempt_accepts_exact_observation -- --exact
```

The [installed owner-issued orders poll](../../runbooks/local-captures.md#run-an-owner-issued-orders-poll)
retains the original plan under a stable invocation identity for this
workspace and source predecessor. Only the trusted stock reader runs under
that ordinary claim. Native completion requires the exact issued observation
and the original fence; a plain successful return cannot satisfy either
batch or empty capture. If source or artifact preparation fails, the
admitted task is held. After an uncertain completion, an exact stopped read
can resolve the original receipt; there is no replay of the task or fresh
source read for an unsettled identity.

The mapped `--ordinary-capture-consumers-static` variant of
`tools.tests.orders_merge_split_roles` uses the installed `rflow` console to
produce all four capture windows, then reuses the existing two ordered
consumers and detached static inspection. The initial and corrected landings
retain exact inputs across empty polls, producer restart and independent
consumer progress. The existing scheduled variant remains a separate control.
For the [standalone Python declaration](../../runbooks/local-captures.md#declare-the-owner-issued-poll-in-python),
the installed CLI lowers exactly the stock reader marker. The version-2
private plan binds the declaration bytes into the native definition while
retaining the original source-position invocation identity and capture inputs.
The native claim and completion have the same authority in both plan
versions. Stopped receipt resolution needs only the original owner plan.
The separate installed check drops the acknowledgement and reopens from a
fresh installation without Python, source, or CAS; it also checks a held
source and refuses declaration replacement or a version-1 downgrade.

```sh
python3 -B tests/installed/ordinary_capture_declaration.py "$wheel"
```

On SQLite, [an ordinary DAG can link an accepted landing](../../runbooks/local-capture-freshness.md#supply-an-accepted-landing-to-a-dag)
using the owner plan and exact materialization. It seals the native capture
bundle and original receipt in the existing linked DATA record, stages the
verified bytes under the target CAS namespace, and runs only the downstream
ordinary graph. Resume reuses the same proof with no producer workspace. The
installed `tests/installed/ordinary_capture_link.py` checks stopped inspection,
missing exact bytes, and empty or crossed source evidence. Reading a DATA
input here does not confirm a protected destination.

The [sealed JSON rows declaration](../../runbooks/local-captures.md#capture-a-sealed-json-rows-file-under-an-owner-plan)
uses the same native one-shot capture lifecycle for a separate owner-issued
SQLite source. The reader verifies the file and checks the declared row types
before publishing the original bytes or explicit empty coverage. The
`sealed_json_capture_reopens_and_feeds_exact_inbox` fixture discards the source
acknowledgement, reopens without the source and CAS, and hands the older
landing to the existing exact inbox. Ordered and independent scopes confirm
separately across an empty poll. The wheel-installed variant is
`sealed_json::wheel_installed_sealed_json_capture_feeds_exact_inbox` in
`flow-cli`'s `local_capture_inbox` integration test.

The [explicit schedule route](../../runbooks/local-captures.md#schedule-one-sealed-json-capture)
joins an immutable canonical occurrence to the same file reader and capture
recorder. Manual submission and scheduled admission arbitrate the source
position in native SQLite writes; an admitted but unclaimed scheduled root
does not enter ordinary readiness. The source fixture
`scheduled_sealed_json_capture_reopens_and_feeds_exact_inbox` covers wake replay,
manual/scheduled races, held reads, source-offline original receipts, and
independent inbox confirmation after empty coverage.

General Python extraction bodies, shared workers, restore/activation of this
deployment, and independent target-schema observations remain outside this
installed route.

The [dedicated PostgreSQL stock poll](../../runbooks/postgres-preview.md#capture-an-owner-issued-orders-window)
uses the same issued stock reader, one-shot native claim and closed source
evidence. Its local-CAS proof is accepted only for that stock invocation
and exact predecessor; the existing transactional source lock covers the
cursor and revision check. The original receipt is recovered by exact
metadata on a read-only Unix-socket connection. The existing shared S3
capture command still uses independently verified versioned-object proof;
the dedicated local journey makes no shared storage or replacement claim.

With the same-cut `local_merge_binding` fixture, `orders_merge_operator` and
wheel-installed `rflow`, run:

```sh
unshare --user --map-root-user --map-auto --mount --propagation private \
  --pid --fork --kill-child --net -- python3 -B -m tools.tests.orders_merge_split_roles \
  "$fixture" "$installed_merge" --ordinary-capture-consumers-static \
  "$INSTALLED_FLOW" "$detached"
"$CATALOG_BROWSER_PYTHON" -B web/catalog/independent_delivery_browser_test.py "$detached/catalog"
```

#### Read-only schema and normalization evidence for one observed batch

The [joined stock stopped catalog](../../../web/catalog/README.md#export-a-capture-window-with-a-confirmed-delivery-and-a-recovery-hold)
can verify the initial scheduled v1 source and accepted landing projection
in the existing capture-and-delivery export. It uses the confirmed consumer's
retained ordered recipe and Definition to identify that consumption, while
the target observation and declared transform remain Unknown. Those would
require an independently retained historical target version/schema and
an authenticated declaration bound to this exact consumer Definition.

The [schema-lineage fixture](../../../crates/flow-cli/tests/local_capture_inbox/poll_observation/schema_lineage.rs)
reuses the observed source journey. Before the empty poll and correction it
pins the cut-1 request and producing receipt in a native catalog read. After
reopen at head 3 it resolves that same deployment, accepted producer run and
singleton capture selection in one read-only catalog transaction. It never
uses the head as the requested cut or reads a consumption report as part of
that projection. The fixture reads three independent schema observations:

| Boundary | Consumed evidence |
| --- | --- |
| Source | The retained sealed export is reopened for `(0, 1]`; its byte digest, schema and capture window must agree with the original native selection. |
| Landing | The original accepted commit and materialization supply the CAS pin. Verified bytes must also match the source reader's encoded rows. The JSON observation has a string and two integer fields; its encoding does not declare the source's integer widths. |
| Target | A separately authorized, retained SQLite image for the exact target incarnation. Its verified byte version is the image digest, not its `PRAGMA table_xinfo` schema identity. The target independently describes `order_id`, `units`, and `warehouse_note`. |

The exact capture producer is
[`inbox_capture::accept`](../../../crates/flow-cli/src/bin/local_preview/inbox_capture.rs):
the retained invocation's definition identifies the inbox capture implementation,
and the exact receipt's outcome binds the capture and landing-only bundle.
Changing just the caller's policy digest to one derived from a later valid
declaration still resolves the **same** native producer, cut and landing batch
through
[`read_catalog_export_with_capture`](../../../crates/flow-store/src/native_task/catalog_read/exact_consumption.rs),
under a different selection digest. That capture-only read does not authorize
either declaration.

The [sample consumer Definition](../../../crates/flow-cli/tests/local_capture_inbox/poll_observation/schema_lineage/consumer_definition.rs)
fills that gap for one private ordered invocation. The trusted fixture issuer
stages the OpenLineage `JobEvent` in the owner-provisioned CAS, then stages a bounded,
canonical adapter Definition preimage containing the normalization identity and
the full declaration `ArtifactRef`. It submits the Definition blob digest as
the native invocation's definition with the existing
[ordered recipe](#sqlite-materialization-inbox-destination). This is not a
portable graph Definition or a new native registration format.

After matching that immutable consumer to the exact producer read, the
[fixture custody owner](../../../crates/flow-cli/tests/local_capture_inbox/poll_observation/schema_lineage/owner_retention.rs)
fence-accepts the two full references as required slots of an existing native
named-return result. Acceptance verifies both objects in the owner's dedicated
local CAS, separate from landing storage. The fixture operator independently
pins the owner's original admission fence, commit and outcome, the recipient
invocation and the CAS root. The owner invocation revision binds the recipient
and original capture point. A caller's offered commit is not the source of
those trusted pins. The accepted result is the record for the pair; there is
no additional registry, and neither artifact reference is carried from staging
into the reopened reader.

After reopening SQLite read-only at head 3, the reader matches the exact owner
receipt and slot contract and recovers both references from native history.
It checks the retained consumer invocation digest, recipe, scope and producer
commit with the native ordered matcher before reading the Definition and
declaration. The Definition must name the **full** retained declaration
reference, and the selection policy must derive from the normalization
identity and declaration digest. It then verifies and parses the declaration
bytes. A different owner receipt with the **same bundle bytes**, a bare digest,
and an equal-digest declaration locator with a different backend/version do not
substitute. Neither do cut 2 for the **same** materialization and receipt as
cut 1, a real cut-3 correction, an unbound policy or a substituted Definition.
If either original object is removed, inspection refuses even though the
native receipt can still name it and a later valid event with identical parsed
lineage remains available. There is no latest-pointer or digest fallback.

The Definition does not authorize a target read. A separate
[fixture warehouse owner](../../../crates/flow-cli/tests/local_capture_inbox/poll_observation/schema_lineage/historical_target.rs)
holds a self-contained SQLite image under a full local `ArtifactRef` in its
own CAS. A separate fenced native named result retains the canonical
descriptor. Its subject binds the target and incarnation, fixed schema
reader, original capture cut, and verified consumer invocation, Definition
and declaration. The operator provisions the target reader with that owner's
exact fence, commit, outcome and CAS root independently of transform custody. The
read-only inspector resolves the descriptor from accepted native history;
it does not take a target path, version guess or owner decision from the
request. It verifies the held byte count and digest before giving those
same bytes to an isolated query-only SQLite connection through a sealed
anonymous file, with no reopen of the original target path and no WAL.

The original image remains readable with the live target path offline. A
genuine owner result for a different target incarnation, a substituted
descriptor, a different cut, or same-schema replacement image bytes at the
original locator all refuse. Missing descriptor or image bytes leave the
target schema, version and attached transform Unknown, without weakening
the independently verified source, landing or declaration. The positive
sample preview converts `A-17` to `order_id = 17` and copies `quantity = 2` to
`units`. The fixture checks the query-only write refusal and that inspection
leaves the native database and both target databases unchanged. No ordered
consumer attempt is dispatched; none of this proves a target write, row
causality, destination finality or consumption.

With a private absolute Cargo target and TMPDIR and an explicit absolute
path to `sqlite3` (with JSON and `-deserialize` support), run the Linux
source-built fixture:

```sh
export RUSTFLOW_TEST_SCHEMA_SQLITE3="$(command -v sqlite3)"
cargo test --offline --locked -j1 -p flow-cli --test local_capture_inbox \
  poll_observation::schema_lineage::exact_observed_schema_lineage_and_refusal \
  -- --ignored --exact --nocapture --test-threads=1
```

The test-only handoff also feeds the
[stopped static transform fixture](../../../web/catalog/README.md#private-stopped-schema-and-transform-fixture).
The publisher test verifies the digest over the native cut and its allowlisted
asset details before writing a generation. Substituting the cut-2 digest into
the cut-1 projection cannot switch the published root.

This is bounded R32-J/R32-W07/R32-W17 evidence, not an installed path, a
supported catalog selector or a target application receipt. One trusted
fixture UID provisions the separate grants and keeps both CAS roots out of
collection. The existing managed retention roots do not follow the ordered
row or the opaque snapshot descriptor. The remaining deployment contract
must establish who may attest an immutable image for a specific target
incarnation and version, how a read-only grantee is bound to that exact
version (without latest or write access), and who keeps the version,
descriptor and native joins reachable through retirement and restore.
Neither the native receipt alone nor a schema fingerprint supplies that
version custody or reader authorization.
The fixture owns its disposable target file and grants no DDL authority.
Applying a transform and recording consumption still needs separate
destination authority and an exact effect receipt.

#### Private timer-admitted empty capture (R32-J)

The [scheduled capture regression](../../../crates/flow-cli/tests/schedule_operator/scheduled_capture.rs)
uses the existing one-shot Linux timer owner with a source-built
`flow-local` schedule operator. It discards the timer response and resolves
the retained evaluation and admitted root before claiming that same native
invocation. The fixture's catalog cut pins the checked `sample-orders-v1`
reader, the original run and task, the source predecessor and sealed
interval, and the independently selected snapshot digest. Its output
contract is the existing explicit-empty contract for that source revision.
The fixture reads the actual snapshot after claim, outside SQLite's
transaction. Only the verified empty result reaches `complete_empty_capture`
with the original fence; there is no inbox capture submission, second run
or ordinary scalar result on the capture path.

After discarding the completion response and removing the source, the test
reopens SQLite and resolves the exact completed-empty receipt by commit,
revision and window. The original prepared completion replays without
another claim or source read. A substituted snapshot and changed replay
window are refused, the latter without changing durable SQLite bytes.
A separate one-run control pins a noncurrent source predecessor and reaches
native `Stale` without advancing it. A scalar `False` control on that root
has an ordinary success receipt, but no exact empty-capture evidence; the
receipt cannot be replaced with capture. In the positive case, trigger and
source each advance once, and there is one task, one attempt and no
landing materialization or consumption.

```sh
RF_M405_TIMER_PYTHON=/absolute/path/to/python3.14 \
  cargo test --offline --locked -j1 -p flow-cli --test schedule_operator \
  scheduled_capture::timer_admitted_attempt_accepts_exact_empty_capture -- --ignored --exact
```

This source-built regression is not matching-wheel evidence. The separate
[matching-wheel completed-empty handoff](../trigger-launch-binding.md#matching-wheel-completed-empty-handoff)
uses the existing private installed fixture and the same retained admission,
with a fixed initial source poll instead of executing the scalar Python body.
Its owning test verifies that the original receipt still resolves after
source removal and that a scalar receipt cannot stand in for capture.
No public capture is enabled. A general Python-worker handoff still needs
trusted output issuance and a fail-closed completion selector; the raw cut's
opaque output digest does not guard other native writers. A nonempty batch
would additionally need native admission to retain the exact materialized-output
contract, source-revision pin and write scopes on the scheduled root.
The [matching-wheel prerequisite](../trigger-launch-binding.md#matching-wheel-prerequisite-for-a-nonempty-scheduled-batch)
exercises this gap with one original admitted root and verified nonempty bytes:
native completion refuses the raw root even with the exact CAS object present.
Neither fixture retains a prepared envelope across process death before
acceptance, exercises loss during commit, or qualifies sensor/load,
destination, or independent schema evidence.

#### Private shared ordered S3 handoff

The Linux Rust embedding `capture_inbox::ordered_s3` is separate from the
SQLite `InboxDelivery` operator. For PostgreSQL, configure its native ports
with `PostgresTasks::matches_ordered_gated_consumption` and
`PostgresTasks::reserve_ordered_gated_consumption` directly. The deployment
supplies the exact invocation, definition, consumption scope (including target
incarnation and generation), capture recipe and boundary, and full writes.
For a suffix, `first` identifies the selected batch, not the scope's origin.
`inspect` checks those native pins only, even for a waiting or completed
invocation. It performs no artifact or destination I/O and never authorizes
an attempt. Do not cache its result as a dispatch input.

The trusted caller of `run` separately supplies worker identity, lease,
deployment-bound exact-version S3 reader, artifact byte limit and absolute
read deadline, and a destination adapter for that scope and write set. The
handoff matches the retained recipe afresh, then reads one selected S3
materialization at its original version. The payload limit bounds the
in-memory body; the reader must also allow the one-byte EOF probe and bound
blocking I/O. Only the bytes from that verified GET are passed to the adapter
after a fresh ordered reservation and a separately acknowledged dispatch
grant. The destination must not reopen the reference or hide retries. Native
acceptance still requires exact destination confirmation; an uncertain result
never authorizes a new attempt.

No installed CLI, SDK, shared worker, or DB-host launcher selects the
delivery embedding. The deterministic Runtime test exercises the Rust composition at
the native command and exact-version reader ports. A separate
[disposable live fixture](../../../crates/flow-store-postgres/tests/support/ordered-s3-handoff-fixture.md)
joins the real PostgreSQL ordered commands and versioned MinIO to a
separately provisioned PostgreSQL destination with independent receipt
verification. The native retained match itself remains metadata-only evidence,
not evidence of byte availability or destination finality.

The installed Linux wheel's private binary supports
`flow-local __ordered_postgres_status resolve /absolute/private/profile.json`.
This is a different route from delivery and from SQLite inbox `resolve`.
It does not use a DSN, artifact adapter, destination adapter or ordinary
worker. A separate owner-provisioned source role authenticates on an explicit
custodied Unix socket; the exact deployment, declaration and native status
are read in one active, repeatable-read, read-only snapshot. A native accepted
receipt or unreleased original hold is returned with `launch_permitted:false`.
A matching declaration alone is not a result and a held response does not
verify any destination outcome. See the [private profile and installed
fixture](../../../crates/flow-store-postgres/tests/support/ordered-s3-handoff-fixture.md#installed-resolve-only).

#### Worked example: an accepted capture and its selected consumer

The [ordered inbox fixture](../../../crates/flow-cli/tests/local_capture_inbox.rs)
uses `orders` and an unpartitioned `warehouse`. It hands completed observations
to `capture`, which uses native `complete_local_capture_batch` or
`complete_empty_capture`. The table uses `capture-N` as names for returned
commit keys; callers retain the actual keys, not these aliases.

| Commit | Expected → accepted checkpoint revision | Landing output |
| --- | --- | --- |
| `capture-0` | 0 → 1 | `M1` |
| `capture-1` | 1 → 2 | Explicit completed-empty, no materialization |
| `capture-2` | 2 → 3 | `M3` |
| `capture-3` | 3 → 4 | `M4` |
| `capture-4` | 4 → 5 | Explicit completed-empty with a new source schema, no materialization |

`M1`, `M3`, and `M4` stand for the exact IDs read from accepted batch metadata,
not task names or payload digests. `M1` and `M3` have the same stored bytes
but are different materializations with different pinned schemas. The
`capture-2` receipt names the original fence and outcome; its acceptance
transaction binds cursor, window, schema, and `M3`. Replaying that exact
completion at head 5 returns the original receipt and leaves the head
unchanged. A *new* completion expecting revision 2 at head 5 is stale; the
native compare is not relaxed by historical replay
(see the [checkpoint race fixture](../../../crates/flow-store/src/native_task/checkpoint/tests.rs)).

For **R32-P25**, the fixture records a pending scan at cut 4, then accepts
`capture-4` before any delivery. After reopening SQLite, the scan at cut 4
still finds the same exact inputs, and a scan at head 5 finds those inputs
and nothing new. The empty acceptance has its own receipt but no result
bundle, no landing materialization and no need for a reader for the new
schema. A separate native trigger evaluation for the same key `orders`
retains its own cursor at revision 1; neither source nor consumer progress
moves it. The fixture supplies this evaluation and uses the private installed
read for discovery, with native results as an oracle. It checks that a page
still advances past a consumed-only batch and that delivery in the
`independent` scope does not hide those inputs from `ordered`. It moves the
CAS away from its configured path and checks unchanged native and destination
durable bytes across read commands. Neither operator mode evaluates triggers
or schedules work.

The fixture pins the first pending materialization `M1` in
`first-run/deliver` at the retained cut 4. After native and destination
reopen, inbox lookup verifies that exact input against its delivery row.
The destination confirmation digest matches the accepted native outcome,
and the scoped consumer record points to that commit. A fresh `run` with
the same descriptor returns the same receipt without a second application;
substituting cut 5 is refused even though it can select the same input.

The `next-run/deliver` invocation uses `ExactCaptureRequest` with source
`orders`, cut `4`, exclusive `after: 1`, limit `1`, and `exact_inputs: [M3]`.
It pins consumer `ordered`, target `warehouse`, target incarnation
`warehouse-v1`, generation `1`, `blob_digest(b"policy")`, and the accepted
schema-to-reader mapping for the first and second schemas. The caller sends
`ExactCaptureRequest::canonical_json()`
as the config's `selection` string. The separate `order` object is:

```json
{"kind":"after","prior":{"revision":1,"commit":"capture-0"},"first":{"revision":3,"commit":"capture-2"}}
```

`prior` must be the adjacent accepted nonempty capture in the checked source
history. `capture-1` proves empty coverage, not an extra batch. The producer
receipt answers **which input exists**; it does not confirm its application.
Even with source head 5 and another consumer having confirmed `M1`, `run`
for `next-run` reports `not_admitted` until `first-run/deliver` confirms `M1`
in the `ordered` scope. The native transaction checks that scoped predecessor
and reserves the successor together. The first admitted `next-run` attempt
is epoch 1, and its consumer receipt is the recorded consumption of `M3`.

An unknown prior commit, omitted `prior` field, or missing reader for the
selected batch's pinned schema refuses ordered submission. A real but stale
predecessor is also refused: `capture-0` cannot
be used as the predecessor of `capture-3` because it skips `capture-2`.
Dropping `order` cannot recover an existing ordered invocation as unordered.
With the original pins, both `resolve` and `run` return the accepted
`next-run` receipt even when the inbox and CAS paths are unavailable.
They leave the databases and inbox effect count unchanged.

For `lost-run`, select `M4` at cut 4 after revision 3 with `capture-2` as
prior. The fixture applies the inbox delivery, then loses the attempt before
native acceptance. The original attempt stays held: `resolve` reports
`unconfirmed`, read-only `observe` reports `held_delivery_verified`, and
`run` is `not_admitted` both for the original and for a differently named
invocation with the same pins. The latter can still cancel before dispatch.
Neither run adds an effect or advances consumer progress; the source checkpoint
also stays unchanged. This fault models a lost native acceptance boundary,
not a power-loss test or an adapter for arbitrary writes.

This is a bounded example for R32-M4-03/M4-04 (notably W04, W09, W10, W23
and P25), not the full exits. With no installed-engine override,
`cargo test --offline --locked -j 1 -p flow-cli --test local_capture_inbox`
runs the source-built operator. The ignored
`wheel_installed_ordered_capture_and_read_only_resolution` case runs the same
fixture against an independently verified matching wheel's `flow-local`
specified by `RUSTFLOW_TEST_INSTALLED_LOCAL_ENGINE`; the source-built check
is not an installed pass. The [native PostgreSQL fixture](store.md#postgresql-ordered-capture-native-reservation)
contains assertions for the original accepted successor receipt and for a
separate held successor with verified inbox evidence but no native acceptance.
Neither case grants a new attempt. The fixture uses direct PostgreSQL native
commands and shared runtime inbox adapters; it is not a packaged PostgreSQL
consumer. The native exact retained match is read-only and is not a replay or
start grant. Installed parity still needs a trusted shared caller joining
configured versioned reads, ordered reservation, and passive accepted/held
replay, followed by a live installed check. Neither fixture establishes grouped
acceptance or restore.

#### Inbox recovery and stop

`InboxRecovery` opens a separately provisioned read-only connection and checks
the retained intent, receipt, deliveries and full write set. This is finality
only for destinations where **all** writes use this inbox protocol and the
deployment keeps the database and target incarnation bound together. Replacing
or rolling back the database, or making out-of-band writes, is not supported as
continuation under the same destination identity. This does not provide finality
for arbitrary task side effects.

The inbox also has a trusted store-level stop operation. It competes with
delivery for the same terminal operation key in one SQLite write transaction.
If delivery already committed, stop returns the verified delivery receipt; if
stop wins, it records no delivery and every later apply of that operation is
rejected. A read-only lookup can distinguish the two outcomes and verify the
retained evidence. Absence alone proves neither.

This stop covers only the exact operation in the pinned inbox. It does not
prove non-start, stop the worker process, or assess effects outside the inbox.
The stop by itself does not release native holds or permit regrouping or repeat
execution. The trusted Linux `stop_and_release_selected` adapter uses a separate
deployment grant tied to kernel UID, exact attempt and hold generation, inbox
incarnation and complete write set. Only after authorization may it write a stop.
It independently reads the committed stop from the pinned inbox before the
native SQLite command atomically audits and releases exclusion. If delivery won,
use a separate reconciliation decision. An interrupted native release cannot undo
a durable inbox stop; inspect release history and do not assume success.

The private Linux `operator_recovery::unix_inbox::serve_once` handler takes a
stream accepted by a deployment-owned listener, an exact grant, the native
store, and a pre-opened `InboxRecovery`. It checks the kernel UID on the same
connection, then reads one version-1 JSON request (maximum 1024 bytes, with a
two-second read deadline and a write half-close). The selector contains only
`version`, `namespace`, `incarnation`, `run`, `revision`, `task`, `attempt`, and
`hold_generation`. Actor, reason and destination binding come from the grant;
the server derives the commit key. The response is a status byte, not a receipt
or a raw database error. After an ambiguous response, inspect reconciliation
history rather than treating a retry as permission to act again. This handler
does not provision a listener or load deployment configuration itself.

On Linux, a deployment account provisions a one-request listener with
`rflow recovery serve-inbox-once CONFIG`. Use an absolute path to an owner-only
regular JSON file, for example:

```json
{
  "version": 1,
  "socket": "/run/flow-recovery/operator.sock",
  "native_db": "/srv/flow/native.sqlite",
  "inbox_db": "/srv/flow/inbox.sqlite",
  "peer_uid": 1001,
  "actor": "primary-operator",
  "reason": "inbox-committed",
  "namespace": "orders",
  "incarnation": "current-incarnation",
  "run": "run-42",
  "revision": "rev-3",
  "task": "load",
  "destination_scope": "sha256:1234567890abcdef1234567890abcdef1234567890abcdef1234567890abcdef",
  "writes": [{"kind": "resource", "name": "warehouse"}]
}
```

The values must match the active deployment, invocation, destination and full
write set. Asset scopes use `{"kind":"asset","name":"orders","partition":null}`
for a whole asset, or a stable partition key. Both database files must already
exist, be owner-only, and be in service-owned directories not writable by other
accounts. Keep SQLite sidecars and backups private too. Do not put credentials in
the config. Never replace an inbox under the same destination identity.

Use a service-owned `0700` socket directory for same-UID access, or a service-owned
setgid `2710` directory whose group permits traversal by the authorized peer. The
socket is `0600` or `0660`, respectively. The kernel UID must still match `peer_uid`.
Parent paths must not contain symlinks or permit untrusted replacement. Start the
listener as the service account, then use the following from the operator account
in the same trusted UID namespace:

```sh
rflow recovery reconcile-inbox SOCKET SERVER_UID NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION --json
```

The stock local preview wheel's `rflow` console provides `serve-inbox-once`,
`reconcile-inbox`, `serve-seal-once`, `seal-non-start` and the passive
`reconciliation` and `seal` reads, with the same services, grant checks and
private-path rules. The other socket services stay in the source-built CLI.

Use `rflow recovery hold` through an authorized read path to identify the attempt
and generation. The client opens only the explicit socket and checks the server
UID before sending the request. The listener exits after one connection, including
a refusal; successful service exit means it sent a status, not necessarily that
it reconciled the hold. It never adopts an existing socket. After a forced stop,
the service owner must verify a remaining socket is stale before removing it.
For a lost response or store error, check `rflow recovery reconciliation` through
an authorized read path; don't infer failure or grant repeat authority. No other
resolution actions are exposed by this command. The Python SDK uses the same
native socket client; see [the Python boundary](python.md#inbox-reconciliation).

### Assessed inbox stop and exclusion release

Use a separate owner-only config and socket. The stop config uses the same
deployment fields described above, plus `"stop": {"attempt": "ATTEMPT",
"hold_generation": 42}`. Set its actor, peer UID and reason for the stop grant.
`ATTEMPT` and the numeric generation must match the exact retained hold. This
config is refused by the read-only inbox reconciliation listener; the stop
listener refuses configs without an exact stop selector.

```sh
rflow recovery serve-inbox-stop-once CONFIG --json
rflow recovery stop-and-release-inbox SOCKET SERVER_UID NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION --json
```

The listener only accepts stop requests. The client sends no proof, outcome,
actor or destination address. If it reports `INBOX_DELIVERY_WON_RECONCILE_SEPARATELY`,
the hold is unchanged; use the reconciliation service under a separate grant.
`INBOX_RELEASE_ROUTE_REFUSED` is a definite refusal decided before any write:
the store never takes an assessed release for this hold's route (a gated
original, such as the stock append inbox). No inbox stop record or native
decision exists, so the original delivery can still be reconciled; otherwise
use a non-start seal or a held-resolution decision.
For `INBOX_RELEASE_UNKNOWN_CHECK_HISTORY` or a lost reply, use `rflow recovery
release` through an authorized read path and compare the original attempt and
generation. An absent audit is not proof that the destination stop failed. An
assessed release permits distinct work, not a repeated operation. See the
[Python SDK equivalent](python.md#assessed-inbox-stop).

### Non-start seal authorization

The trusted Linux `operator_recovery::unix_seal::seal_selected` adapter uses a
distinct deployment-owned grant. It authenticates the kernel UID on the stream
that supplied the selector, checks the exact deployment, invocation, attempt
and generation, and compares all retained hold details with the grant. The
native command rechecks active authority and the full hold before mutating.
No inbox or destination credentials are involved. If the result is unclear,
inspect `rflow recovery seal` rather than inferring that no seal committed.
On Linux, provision a separate private configuration and endpoint for SQLite:

```sh
rflow recovery serve-seal-once CONFIG --json
rflow recovery seal-non-start SOCKET SERVER_UID NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION --json
```

Use the same owner, socket and native database requirements as above. Omit
`inbox_db`, `destination_scope`, and `stop`. Include the exact hold's complete
`writes` and a `seal` object such as `{"attempt":"ATTEMPT","hold_generation":42,
"epoch":1,"hold_reason":"cancelled_after_admission"}`. The other accepted hold
reason is `prior_dispatch_unresolved`. The wire selector contains neither the
grant nor evidence. Other action frames are rejected. The native seal command
classifies its refusals inside the write transaction, before the gate advance
or seal insert, and rolls back. The service replies `13`
(`DISPATCH_SEAL_REFUSED_GATE_AUTHORIZED`: the gate was authorized, so
non-start cannot be proven) or `12` (`DISPATCH_SEAL_REFUSED`: route, plan,
inactive deployment or a different retained seal). Both are definite: no seal
was written. A store mismatch found by the command is `STALE_RECOVERY_SELECTION`.
A lost reply or `DISPATCH_SEAL_UNKNOWN_CHECK_HISTORY` (an unconfirmed native
outcome) calls for a passive `rflow recovery seal` read, not an automatic
retry. Neither sealing nor reading its audit releases
exclusion or permits another attempt. PostgreSQL listener provisioning is not
included. See the [Python SDK equivalent](python.md#sealing-a-dispatch-gate).

### Non-start replacement decision authorization

The trusted Linux `unix_eligibility::record_selected` adapter requires a
separate deployment-owned grant for the complete retained seal (including all
original write scopes) and one named replacement. The operator selector does
not supply an actor, reason, scopes, or proof. The adapter binds it to the
accepted stream's kernel UID and compares the seal; the native transaction
rechecks the seal, current authority and retained replacement pins. Recording
or replaying a decision never transfers exclusion or grants dispatch. On an
ambiguous response, consult passive eligibility history. No listener or
destination access is needed to inspect that history.

On Linux with a native SQLite database:

```text
rflow recovery serve-eligibility-once CONFIG --json
rflow recovery record-eligibility SOCKET SERVER_UID NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION REPLACEMENT_RUN REPLACEMENT_REVISION REPLACEMENT_TASK --json
rflow recovery eligibility NATIVE_DB RUN REVISION TASK --json
```

Use an owner-only version-1 config with `socket`, `native_db`, `peer_uid`,
`namespace`, `incarnation`, the original `run`, `revision`, `task`, the full
`writes`, and eligibility `actor` and `reason`. Instead of `seal`, provision a
distinct `eligibility` object with `attempt`, `hold_generation`, `epoch`,
`hold_reason`, `seal_actor`, `seal_reason`, `replacement_run`,
`replacement_revision`, and `replacement_task`. Use the exact original hold
and audit values from retained seal history. Encode `hold_generation` as a
JSON integer and use `name` for asset names in configured `writes` (history
reports them as `asset`). The sealing actor and reason are not the eligibility
actor and reason. Do not include an inbox, destination scope, or stop grant.
The listener handles one accepted connection, using the same private directory
and peer checks as the seal listener. Other recovery actions are refused.

`eligibility_recorded: true` acknowledges either a new decision or an exact
retained decision. `ELIGIBILITY_UNKNOWN_CHECK_HISTORY` is not proof of failure;
inspect `rflow recovery eligibility` and compare the authority, original
attempt, hold generation, and named replacement. An absent record is not
authorization to retry. This endpoint does not transfer exclusion, dispatch
a replacement, or authorize repeat after possible execution. PostgreSQL
listener provisioning is not exposed. See the
[Python SDK equivalent](python.md#recording-non-start-replacement-eligibility).

### Deliberate-repeat operator grant

The trusted Linux `unix_repeat::record_selected` adapter records only an audit.
Its own deployment-owned grant pins the full live hold, one named replacement,
the operator and reason, and explicit acceptance of possible overlap and
duplicate effects. The selector carries none of that policy or evidence. The
adapter checks the Unix peer UID and the retained hold; the native transaction
rechecks active authority and the exact hold and pins before a fresh record.

Recording or acknowledging a prior record does not transfer exclusion, prove
the original stopped, or authorize a claim. After an ambiguous response or a
resolved hold, use passive `rflow recovery deliberate-repeat` history without
automatically retrying.

The separate trusted `protected_consumption::dispatch_deliberate_repeat` route
prepares the exact capture selection and checks input availability before
requesting the one-shot reservation with the full intent and write set. A
lost reservation or grant response permits no destination call, including
lookup. Only a separately acknowledged fresh gate grant allows dispatch.
The route preserves the original operation identity and does not establish
physical stop or prevent duplicate effects at an independent destination.
Ordinary dispatch and the public audit endpoint do not select this route.

On Linux with native SQLite:

```text
rflow recovery serve-repeat-once CONFIG --json
rflow recovery record-deliberate-repeat SOCKET SERVER_UID NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION REPLACEMENT_RUN REPLACEMENT_REVISION REPLACEMENT_TASK --json
rflow recovery deliberate-repeat NATIVE_DB RUN REVISION TASK --json
```

Use a separate owner-only version-1 config with the same common fields and
full `writes` as the eligibility service. Supply a `repeat` object containing
`attempt`, `hold_generation`, `epoch`, `hold_reason`, `replacement_run`,
`replacement_revision`, `replacement_task`, and explicit `risk` set to
`possible_overlap_and_duplicate_effects`. For `accepted_failure` include the
exact `failure_commit`; omit it for `prior_dispatch_unresolved` or
`cancelled_after_admission`. Do not include an eligibility, seal, stop, or
inbox grant. The listener accepts one connection and rejects other modes.

`deliberate_repeat_recorded: true` acknowledges a new or exact retained audit,
not a permit. `DELIBERATE_REPEAT_UNKNOWN_CHECK_HISTORY` calls for a passive
read, not a retry. The acknowledgment does not stop an old process, release
exclusion, or enable dispatch. PostgreSQL listening is not provided. See the
[Python SDK equivalent](python.md#recording-and-inspecting-deliberate-repeat).

### Held-resolution operator grant

Keeping a hold does not veto a separately authorized, exact replacement.
Abandon does: the original exclusion stays in place and the trusted runtime
cannot spend the retained decision or call the destination. The retained
decision remains visible in passive history in either case; its presence does
not indicate whether a replacement can claim.

The trusted Linux `unix_held_resolution::record_selected` adapter checks the
kernel UID of the connection that carried the exact hold selector. A distinct
deployment-owned grant pins the complete hold, action, actor, and reason;
the selector supplies none of those policy fields. The native transaction
checks active authority and the full hold for a fresh decision, or acknowledges
an exact retained decision without changing it. The audit generation is not a
reservation or dispatch grant. After an uncertain result, read passive
`rflow recovery held-resolutions` history instead of retrying automatically.

On Linux with SQLite, use a separately provisioned one-shot listener:

```text
rflow recovery serve-held-resolution-once CONFIG --json
rflow recovery record-held-resolution SOCKET SERVER_UID NAMESPACE INCARNATION RUN REVISION TASK ATTEMPT GENERATION --json
rflow recovery held-resolutions NATIVE_DB RUN REVISION TASK --json
```

The owner-only version-1 config uses the common identity, socket, native
database, peer UID, actor, reason, and full `writes` fields. Set
`held_resolution` to an object with `attempt`, integer `hold_generation`,
`epoch`, `hold_reason`, and `action` (`keep_held` or `abandon`). Include
`failure_commit` only when the hold reason is `accepted_failure`; other reasons
are `prior_dispatch_unresolved` and `cancelled_after_admission`. Omit all
other recovery grants, the inbox database, and destination scope.

The listener accepts one connection and refuses other modes.
`held_resolution_recorded: true` acknowledges a new or exact retained audit.
On `HELD_RESOLUTION_UNKNOWN_CHECK_HISTORY`, use the passive history command
and compare the recorded authority, action, attempt, hold generation, and
scopes to the grant. An absent audit is not permission to retry. Neither
action releases write exclusion, stops an external process, or authorizes
dispatch. PostgreSQL listener provisioning is not provided. See the
[Python SDK equivalent](python.md#recording-and-inspecting-keep-held-and-abandon-decisions).

The Linux `unix_inbox::serve_held_resolution_once` handler accepts only v6,
with the same flat selector fields as sealing and a 1024-byte frame limit.
The client half-closes its write end; request and reply I/O each have a
two-second service deadline. No action, actor, reason, scopes or proof travel
in the request. The reply is a status byte (`11` for a new or exact retained
audit), not a permit or an audit generation. The matching socket client checks
the endpoint and server UID before sending; on
`HELD_RESOLUTION_UNKNOWN_CHECK_HISTORY` or a lost reply, consult passive history.
