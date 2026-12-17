# Native task commands — M1 coordination boundary

`flow_model::native_task::TaskCommands` is the SQLite/PostgreSQL command seam.
One coordination database represents one deployment namespace. A deployment
incarnation fences writers; a logical run, immutable revision and invocation
form the task key. A worker registration allocates a fresh process incarnation
even for the same logical worker. Each successful claim allocates an attempt
and advances the invocation epoch. Commit IDs are unique in the namespace.

| Command | Atomic condition and effect |
| --- | --- |
| Submit | Insert immutable definition/input/output-contract digests, loss policy and optional same-revision required predecessors; exact resubmission is a no-op, different content conflicts. |
| Discover | Read one indexed page of queued candidates, then check predecessors within that bounded window. Continue by the last candidate examined even if no eligible task was returned. Start a new sweep from the beginning; polling does not grant authority. |
| Discover expired | Read a bounded oldest-first page of candidates from a dispatch deadline index. Apply `recover_expired` separately to recheck each candidate under its task's write arbitration. |
| Claim | Check active deployment, registered worker in that incarnation, READY, successful required predecessors and [accepted hard placement](worker-policy.md) when configured. Allocate attempt, increment epoch, write deadline and durable dispatch intent together. Not READY returns no admission. Dispatch only after confirmed commit. |
| Renew | Match deployment, invocation, worker incarnation, attempt and epoch, with an unexpired active claim; extend without shrinking the deadline. |
| Recover | An expired active claim ends the old attempt. Only explicitly retry-safe work returns to READY; otherwise preserve the attempt and set a nonexpiring hold. Recovery is not evidence the old process stopped. |
| Cancel | Arbitrate one invocation against its claim/completion. Unclaimed epoch-zero work is cancelled before dispatch. Active or formerly dispatched work retains its history and a nonexpiring hold. An already accepted receipt is unchanged. |
| Complete | In active deployment, look for commit first: exact fenced envelope and outcome digest/status returns the original receipt, differing content conflicts. Otherwise require current unexpired fence then atomically end the attempt and insert one immutable outcome. A stale attempt with a new commit ID is rejected. |
| Lookup | Read the original receipt by commit ID; check its full identity against the request after a lost response. No inferred new attempt. |

Time is milliseconds from the coordination database's host clock, sampled
after writer/row lock acquisition. `now >= deadline` expires a claim. Time is a
recovery condition, not a substitute for the identity predicate. Hosts need
sensible clocks; the native fence does not make physical effects atomic.
The caller executes tasks and prepares outcome bytes outside transactions. SQL
stores bounded control identifiers and SHA-256 digests and, for the SQLite
inline slice, canonical null/false bundles, not arbitrary task payloads,
credentials or raw errors. Plain function return values are not truth tests.

SQLite serializes short writes with `BEGIN IMMEDIATE`. PostgreSQL should use
READ COMMITTED with deterministic lock order: deployment (shared for ordinary
commands; exclusive for deployment activation), placement head (shared for
claims, exclusive for policy activation), worker registration when needed,
invocation, then attempt and acceptance. Re-read mutable predicates after
acquiring locks.
Use binary ordering for keyset discovery. Uniqueness of commit ID and accepted
invocation arbitrates concurrent completion; resolve uniqueness losers through
the original committed receipt without publishing a partial outcome. Ordinary
commands must not take an exclusive deployment or run lock. Future protected
scope records need a documented lock/revision order before admission.

An I/O exception, lost connection or commit timeout is not a domain rejection or
proof of rollback; check the receipt, and do not dispatch on ambiguous claim
acknowledgement. Inspect/recover conservatively instead. Backend-specific
durability, server restart and PostgreSQL HA need their own verification.

Bounded conformance: two connections/processes race for one task (one winner);
two separate tasks in one run execute without an open transaction across either
body; discard acknowledgement and replay lookup/exact completion; conflict on
changed content; expire and recover an attempt, then reject its late completion;
restart discovery without hints and progress unrelated work while a hold remains.
Test these against actual SQLite and PostgreSQL separately.

### Two workers claim one task (R32-P01)

One claim wins; the loser refreshes. A losing claim is `Ok(None)`, not an
error. It creates no attempt and changes no epoch. The worker then rereads
`ready`, which no longer offers the admitted task, and continues with other
work. The checks below exercise the actual contention point on each backend:

- SQLite, native: `native_task::tests::claim_race::concurrent_claims_of_one_invocation_have_one_winner_and_the_loser_refreshes`.
  Two independently opened connections register two workers, and both read
  the task as ready. The winner's real claim pauses at commit while it holds
  the writer lock. The fixture releases the winner only after the loser's
  claim reports `SQLITE_BUSY` to its busy handler. The test runs this race in
  both orders. Each order produces one epoch-1 attempt. The loser
  claims and completes the independent task.
- PostgreSQL, native: `real_postgres::races_recovery_and_replay_on_postgres`
  ([fixture](native-task-postgres.md)). A separate session holds the invocation
  row lock until both claim sessions are waiting in `pg_blocking_pids`. The
  test checks for one winner and one attempt. The loser's next `ready` read omits the
  task, and its repeated claim admits nothing.
- Installed, both backends: `tests/installed/ordinary_claim_race.py <wheel>`
  and `... --postgres`. One `flow resume --workers 2` process runs two workers
  with separate connections. A task's explicit retry becomes eligible to both
  workers at the same time. On PostgreSQL, a separate session holds the
  invocation row until both workers' claim statements are observed waiting
  on it. On SQLite, a separate connection holds the writer lock from before
  eligibility until both 20 ms pollers have had the task offered. A dispatch from
  a killed earlier engine keeps both workers polling. SQLite does not expose
  busy waiters, so this installed side infers both claims; the native fixture
  observes them. Both backends admit exactly one second attempt and execute
  the body once. The run reports the accepted value without a worker error.

These are local checks: one host, one PostgreSQL server, and processes or
connections on that host. They do not cover independent hosts or failover.

This seam accepts prebound task invocations. `submit_after` on each backend
supports required-success dependencies within one run and revision. Register
the parents before children; each immutable edge list has at most 64 distinct
task keys. Both discovery and claim use accepted success, not a separate hint.
The admission carries exact predecessor commit IDs and outcome digests in task
order, in addition to the independent static input digest. Required failures
leave dependents blocked; richer trigger rules and input resolution are not
implemented. Each `ready` call examines at most the requested number of queued
candidates and at most 64 predecessor keys per candidate. `scanned` counts the
candidate window and `ready` contains its eligible subset. Use `next` rather than
the last ready task to continue. A full window can have no eligible tasks; a
short window ends this sweep. Start another sweep from the beginning to discover
changes behind the token. Each page is a new snapshot, not a durable cursor or
a consistent whole-run view. Claim still rechecks admission.

The SQLite `ready_sweep_claims_past_a_held_frontier_and_revisits_without_hint`
regression claims and completes independent tasks after two fully blocked
pages, including a mixed page whose cursor ends on a blocked candidate. A
predecessor commits behind that cursor; the next pass from the beginning after
reopen claims the newly eligible child using its accepted predecessor evidence,
without consuming a wake hint or releasing the unrelated hold. This checks
bounded native command progress, not scheduling latency or cross-workload
resource fairness.

`cancel` is task-scoped. When it wins over completion it fences late publication
and renewal, but it does not stop the body or prove anything about its external
effects. Even explicitly retry-safe work with a prior dispatch is held rather
than labelled never started. Cancellation replay returns the retained disposition;
unknown tasks do not create tombstones. Dependency success still requires an
accepted successful outcome. Run-wide intent and physical cancellation are separate:
the ordinary preview's run-wide intent (`cancel_local_preview_run` on both
backends) is a durable record committed with every task's per-task decision in
one transaction; it never relabels an accepted or dispatched task.

### Private SQLite outcome hook

The Linux `flow-runtime` example `outcome_hook` is a source-built, one-shot
operator for one independently configured ordinary producer invocation and one
no-input notification. It is not a general classifier for arbitrary accepted
tasks. Use it on a fresh, private stock native SQLite deployment. The trusted
deployment owner selects the ordinary producer and owns the trigger slot; the
trusted catalog owner publishes the cut separately using
`SqliteTaskStore::publish_catalog_task_cut`. Submit the producer separately;
both tasks run through ordinary native claims and completion. The operator does
not submit the producer, publish a cut, claim tasks or execute bodies.

Provision a version-1 JSON object with these exact fields:

| Fields | Provisioned values |
| --- | --- |
| `version`, `native_db` | `1` and the absolute path of the existing native database |
| `namespace`, `incarnation` | The expected active `Deployment` from trusted provisioning |
| `producer_run`, `producer_revision`, `producer_task` | The complete, independently selected ordinary `InvocationId` submitted by the owner |
| `trigger` | `outcome-hook-v1:sha256:` followed by lowercase SHA-256 hex of the exact producer keys, in the order above, joined by one NUL byte between keys (no trailing NUL) |
| `target_task`, `target_definition`, `target_inputs`, `target_output_contract` | The exact `CatalogTaskCut` metadata; the input pin must hash the two bytes `[]`, and the task key must differ from the producer's |

The JSON file is limited to 4096 bytes. Its path and the database path must
have trusted directory prefixes, immediate parents owned by the operator UID
with mode `0700`, and regular files owned by that UID with mode `0600`. The
owner controls the profile, storage and process invocation. Do not let worker
code supply the profile path or write the profile, database, or their
directories; code sharing the owner's filesystem authority is not an untrusted
caller boundary. The entry accepts no request, receipt, or invocation override
on stdin, the command line, or through an environment variable.

```sh
# One private scratch/target, using already-provisioned locked dependencies.
scratch=$(mktemp -d /tmp/opencode/r32-outcome-hook.XXXXXX)
export TMPDIR="$scratch" CARGO_TARGET_DIR="$scratch/target"
export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
cargo build --offline --locked -j1 -p flow-runtime --example outcome_hook
operator="$CARGO_TARGET_DIR/debug/examples/outcome_hook"

# Use the same absolute path to the owner-provisioned profile in each process.
"$operator" observe-once "$OWNER_CONFIG"
"$operator" deliver-once "$OWNER_CONFIG"
```

`observe-once` uses the native read-only invocation point lookup, then records
one exact evaluation on success.
An unavailable invocation, an uncommitted attempt, a recovery hold or a
committed failure returns `no_success` and cannot create a request. The exact
committed success envelope and one ordinary catalog request are retained by
the existing trigger evaluation command. The slot is stable per producer; the receipt
commit is the request key, and the target cut digest is pinned in the request.
An exact replay returns the same `recorded` result, trigger and request key. A
changed target cannot fork a second request. No producer acknowledgment, wake
hint or history-outbox acknowledgment is required.

`deliver-once` rechecks the point lookup and exact retained evaluation before
calling ordinary trigger delivery. It creates or recovers the same logical
run, plans an ordinary root from the exact provisioned cut and acknowledges
delivery only after the plan exists. It reports `not_delivered` if there is no
eligible retained observation or the cut is absent. In the latter case the
request remains pending even if a logical run ID exists. A mismatching retained
evaluation is an error, not alternate authority. Repeat either operation with
the unchanged profile if the response is lost. An exact replay of delivery
reports `delivered` and the same invocation without moving it back to ready.
The ordinary worker claim governs execution; delivery is not a claim or
permission to repeat an external effect. Failed notification acceptance
belongs to the notification's own run and task, not the producer's. This path
does not use ordered capture delivery or destination confirmation: there is no
captured data or external consumption checkpoint.

To exercise the real entry on a disposable deployment with the build above:
```sh
RUSTFLOW_TEST_OUTCOME_HOOK_EXAMPLE="$operator" \
  cargo test --offline --locked -j1 -p flow-runtime --test committed_outcome_hook \
  -- --include-ignored --test-threads=1
```

The tests share the operator's checked adapter. They cover real native SQLite
acceptance (including a `false` return), read-before-commit, held and failed
producer refusal, and concurrent record replay. The process tests force output
failure after record and delivery, then reopen in new processes. They verify
that another published cut does not satisfy a missing cut, a retained mismatched
offer cannot admit work, and a failed notification leaves both tasks' separate
receipts and one attempt each. There is no schema change, background observer,
second queue, public selector, installed entry, nesting, or
restore/shared-backend support.

The commands do not yet perform artifact/output-scope admission,
remote reconciliation, retry budgeting, or cross-run protected admissions.
Do not route protected external operations through it until those predicates
exist. Copying a live coordination database is not a supported restore procedure.
See [native SQLite metadata restore](native-task-restore.md) for inactive copy
and deliberate activation.

The SQLite implementation uses `flow_store::native_task::SqliteTaskStore`.
Initialize a new file with `initialize` and use `open` from separate processes.
The file format is marked independently of the older candidate workspace. SQLite
format 22 includes durable protected consumption intent, audited stopped-and-assessed release, bounded hold inspection, protected admission keys, retention-gap evidence, destination-confirmed consumption, nonempty local capture batches, required local materializations, required empty output coverage, declared write reservations, local artifact-backed returns, completed-empty checkpoints, incarnation history, scoped cancellation, same-revision required-success predecessors, trigger acceptance,
replay-safe request delivery, exact catalog cuts, and [inline result bundles](result-bundles.md).
It uses local SQLite WAL with full synchronous writes; do not share the file
across hosts. The deployment guard is checked at every write. Reads including
receipt lookup are passive, even when the deployment is inactive.
SQLite and PostgreSQL both implement `expired(limit)` on the shared command
interface, so a recovery caller need not retain prior task IDs or depend on
backend-specific discovery APIs. PostgreSQL has its own server fixture.

### Completion outbox

Every new acceptance appends one pending completion event in its transaction;
rollback removes both effects and exact replay cannot append a second event.
For one logical sink, `pending_outcomes(limit)` returns bounded pending commit
IDs; look up each immutable receipt and handle it durably before calling
`acknowledge_outcome(commit)`. Repeated acknowledgements of known events are
safe. Delivery can repeat, and commit IDs are deduplication keys, not a time
watermark. Acknowledgement does not delete or mutate a receipt. This slice is
available on SQLite and [PostgreSQL](native-task-postgres-outbox.md). It is
not trigger/cursor acceptance or a multi-sink broker.

### Completed-empty source checkpoints

An ordinary task return does not advance capture progress. The explicit
`complete_empty_capture` command checks a current task fence, the invocation's
pinned source/revision contract, and the expected source checkpoint revision.
Use `EmptyCapture::contract_for` to pin the source and revision before the
resulting cursor and evidence are known. Store digests, not raw cursor or schema
payloads; the source key must not contain secrets.
The next cursor digest, window and schema pins, receipt and completion event are
accepted together. Exact replay reads retained evidence before comparing the
current revision; the digest-only completion command is not an exact replay.
This slice does not accept nonempty artifacts or imply destination consumption.
Inactive restore validates contiguous revisions and rejects missing or altered
capture evidence before activation.

### Retained worker checkpoints

An embedding can use `commit_worker_checkpoint` to pin one immutable
artifact reference from the live first attempt of a plain native `RetrySafe`
invocation. This is worker state, not a source cursor or a terminal outcome.
The store verifies the durable object outside SQL, then rechecks the fence
before inserting the pin. The pin creates no receipt, materialization, or
outbox event. In the original active deployment, an exact replay returns the
original pin without object I/O; a changed reference cannot replace it.

Register the exact invocation and its predecessors with `ReplacementWorker`.
After a fresh claim, it reads the accepted predecessor bundles and the retained
checkpoint, verifies the exact artifact bytes, and checks the live fence again
before handing them to the body. A replacement never falls back to a cold start
if the checkpoint is missing or unverified. The checkpoint limit is 64 KiB;
artifact inputs and checkpoint reads share a 1 MiB budget, including EOF probes,
and one deadline.

The Linux SQLite `flow-runtime` `replacement_worker` test exercises one
private typed checkpoint. The first worker uses the ordinary SDK JSON v1
encoder, then installs and commits the bytes under its own fence. After
expiry and native recovery, a separately registered worker passes the
runner's verified bytes directly to the same SDK codec's decoder before
entering the continuation. Only the fresh fence accepts the result. The
fixture pins the complete codec descriptor in its invocation inputs and
refuses a missing or changed worker configuration before claim. The
checkpoint record itself carries no decoder contract: an embedder needs a
trusted descriptor bound to the exact invocation and to the writer and
reader implementations. Neither artifact bytes nor a worker's current
default codec can supply that authority.

The embedding supplies the configured local CAS on SQLite or a trusted
exact-version reader on PostgreSQL. Both workers must be able to reach the
retained objects. Inactive restore validates metadata and preserves the
original writer attribution without granting a new dispatch or write right.
This does not add installed CLI/SDK checkpoint authoring, production S3 transport,
retention enforcement, or permission to retry an uncertain external effect.

### Declared write reservations

Trusted native callers can use `submit_scoped` to pin a nonempty `WriteSet`
for a prebound root invocation with hold-on-loss. Use stable, canonical names
within the deployment namespace and declare every affected scope before claim.
An exact resubmit keeps the original declaration; changing or omitting it
conflicts. A whole asset conflicts with all of its slices, different slices can
run concurrently, and resource keys conflict on exact equality.

Claim checks the entire set and reserves it atomically with the dispatch
permit. A conflicting task remains queued; ready discovery is only a hint.
The store retains a monotonic reservation generation bound to that attempt.
Successful fenced acceptance checks and releases the matching reservation in
the same transaction as the receipt and outbox. Use success only when this
native write is complete and has no unresolved effects. Failure, cancellation,
lease loss and restore do not release an unresolved reservation. Exact replay
does not release any later attempt's reservation.

This is opt-in native coordination, not resource alias discovery, an external
fence token, or proof that any process stopped. Unscoped work does not assert
or check a write set and must not be used to write these targets. Reservation,
protected operation/application admission, and resolution are separate decisions.

### Explicit protected admission (SQLite)

`submit_protected` pins a trusted planner's operation, exact consumer/input
application bindings and complete write set with hold-on-loss. The caller is
responsible for resolving canonical identities, authenticating accepted input
references and authorizing any processing-generation change. The store does not
infer those decisions from run IDs, artifact bytes or a planning result.

Only `claim_protected`, with the matching declaration, can claim this work.
Ordinary ready discovery and claim do not offer it to workers. The native
transaction commits the attempt, write reservation, and all operation and
application keys together. A conflict on even one key refuses the entire claim.
Success may release the write reservation, but cannot erase those keys. Loss,
failure, cancellation and restore do not grant repeat permission. This API does
not dispatch external work, authenticate a destination receipt, or resolve holds.

`submit_protected_consumption` pins both contracts for an explicit exact input
selection. Only `claim_protected` can admit it, and only verified
`complete_consumption` can accept success. Repeat keys use the selected accepted
materialization IDs, stable logical consumer and authorized processing generation;
a new group, policy or destination incarnation does not reset them. A trusted
planner must supply canonical destination scopes and identities. This is a
native command composition, not an external dispatcher or a policy gate on
ordinary submissions. Historical consumption confirmed without protected
admission does not retroactively create protected keys. At claim, the store
checks the persisted exact IDs against confirmed progress for the pinned scope.
A single previously consumed input refuses the whole claim before any attempt
or key is retained. A confirmation-only completion in that same progress scope
cannot take over inputs already admitted under protected consumption. These
checks arbitrate native state, not external destination effects.

### Native hold inspection and assessed release (SQLite)

`list_holds(after, limit)` scans up to 256 unreleased scoped reservations in
generation order. It emits only unresolved prior dispatch holds, post-admission
cancellation holds and accepted failures with an unreleased reservation. Live
attempts (including expired leases not yet processed by recovery) count toward
the scan but do not appear as holds. Follow `next` even for an empty page and
restart from the beginning for a fresh sweep; the cursor is not a change
watermark. Successful completions and unscoped invocations do not appear.

`inspect_hold(id)` returns the same reason and exact attempt, epoch and
reservation generation, plus the full declared write set in one read snapshot.
These reads work on an inactive restore. They do not establish that external
work stopped, release exclusion, or grant repeat authority. They are native
library calls, not yet CLI/SDK commands.

`lookup_hold_release(id)` reads a retained stopped-and-assessed record by
exact invocation. It returns the original hold and complete scope set, the
release generation and accepting deployment identity, and the actor, reason
code and assessment digest. Successful completion alone does not create this
record. The same lookup works after reopen or restore with the matching
deployment identity, even while inactive. Reopen after fresh activation; the
old handle is fenced. Lookup neither replays the decision nor calls a verifier.

`release_stopped_and_assessed(request, authorize)` is for a trusted operator
adapter, not direct operator input. The adapter must authenticate the actor,
verify that the exact historical operation and delayed requests cannot affect
any pinned scope, and verify assessment of partial effects. It binds its
retained evidence digest to the full request. The store calls it outside SQL
and checks the active authority and full hold (including reason and scopes)
again in the write transaction.

One transaction records the actor, reason code, evidence digest, current
authority and historical reservation binding, allocates a generation from the
reservation allocator, and releases the entire write set. An exact replay in the
same active incarnation returns the original receipt without requiring a new
authorization. A changed decision conflicts; a stale hold or authority is not a
release permit. The historical state, protected keys, and accepted outcome (if
any) are unchanged. Recovery of a released hold reports `ExclusionReleased`,
as does cancellation unless the invocation already has an accepted outcome.
Distinct work can acquire overlapping scopes, but neither the original
invocation nor a regrouped protected input gains repeat permission.
