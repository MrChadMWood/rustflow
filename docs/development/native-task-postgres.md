# PostgreSQL native task commands — M1 slice

`flow-store-postgres::PostgresTasks` implements the [native task command
boundary](native-task-commands.md). Initialize a **dedicated fresh database**
with a newly allocated namespace/incarnation pair, then attach independent
authenticated sessions using that expected identity. The caller supplies the
connected Rust `postgres::Client` (including transport security and timeouts).
Attach, READY, expiry discovery and receipt lookup use read-only snapshots and
require the expected namespace and incarnation, even when inactive. They don't
authorize writes or dispatch. A previously attached handle is rejected once the
current incarnation changes.
There is no peer discovery, leader, inbound worker RPC or broker in this slice.

`READ COMMITTED` writers share-lock deployment. Claims then share-lock the
placement head and registered worker before locking the invocation. Renewal,
recovery, and completion use the invocation/attempt fence, not the latest
placement head. Neither a deployment-wide exclusive lock nor a run lock is
taken by ordinary commands. The deployment predicate is rechecked
on every write, and the deadline uses `clock_timestamp()` after row lock
acquisition. A committed attempt row is durable dispatch intent, not proof that
execution started or stopped. Dispatch only after a confirmed claim; execute
outside the transaction. READY is durable, prebound, and paged with binary key
ordering. Claim rechecks READY and the format of all three persisted pins under
the invocation lock, before writing an attempt or advancing the epoch. This
does not establish the content or availability of bytes behind a digest. No
`SKIP LOCKED` is used.

The [prebound placement API](worker-policy.md) uses a singleton head row even
before first activation. Only policy activation takes the head exclusively,
verifies its expected revision and approved registrations, and publishes the new
immutable snapshot and head in one commit. A waiting claim reads the current head
under a shared lock, then reads that immutable snapshot in a new statement. This
matters in `READ COMMITTED` because the new snapshot may have committed during the
lock wait. A successful attempt records the accepted revision. Earlier prototype
schemas without the placement head are refused on attach; initialize a fresh
dedicated database.

`expired(limit)` uses a partial index over active dispatches to find the oldest
expired deadlines first, breaking ties by the binary invocation key. It needs
no process-local IDs or hints. The bounded page is advisory: call
`recover_expired` for each candidate to recheck the deadline under lock and
record READY or a hold, then sweep again. Renewal can make a candidate ineligible.

Acceptance records and terminal task/attempt updates commit together. Same-task
completion rereads the receipt after the invocation lock; cross-task commit-ID
collisions leave the losing task unchanged. A transport/database error is not a
domain rejection or proof of rollback. Reconnect, look up the commit ID, and
verify the full completion envelope. Don't redispatch on an ambiguous claim.

## Task cancellation

`cancel` takes the same invocation row lock as claim, renewal, recovery, and
new completion. It does not take a run lock. Unknown invocations return
`NotFound`; an accepted success or failure returns `AlreadyAccepted` without
changing its receipt. A queued task with no dispatch returns
`CancelledBeforeDispatch` and is no longer claimable or discoverable as READY.
A task with any dispatch history instead returns `HeldForRecovery`. Cancellation
retains the attempt and epoch, marking an active attempt held without rewriting
attempt history already ended by loss recovery. Even retry-safe tasks cannot be
reclaimed after cancellation. Renewal and new completion are fenced;
`recover_expired` returns `Held` for a cancellation hold. Reissuing cancellation
returns the stored disposition, and exact accepted completion replay is unchanged.

A hold records uncertainty, not confirmation of process or remote stop, and
does not authorize repeat execution. Attach refuses prototype schemas without
the cancellation state constraint; initialize a fresh dedicated database.

The `cancellation_postgres` fixture observes real lock waits in both orders
between cancellation and completion, with an independent task of the same run
claiming and committing in each order before the winner commits. It also checks
queued cancellation and that ordinary loss recovery cannot erase the earlier
dispatch or let cancellation release it for reuse.

## Trigger cursors and request intents

`trigger_cursor` initially returns revision zero and empty bytes. Evaluate
outside the transaction, then pass the observed revision and the ordered
proposal to `accept_trigger_evaluation`. Acceptance advances the head and
retains the exact proposal and its request intents in one synchronous commit,
including when the next cursor or the request list is empty. Writers lock only
the corresponding trigger head (created on first use) in addition to the
shared deployment identity lock. After waiting for that head, a new
`READ COMMITTED` statement checks for replay before comparing revisions.
Exact replay returns the original revision and cursor even after later
progress; a changed envelope at the same evaluation ID conflicts, and a new
ID at the wrong revision is stale. `lookup_trigger_evaluation` recovers the
accepted envelope if the commit response is ambiguous.

Within the deployment database, `(trigger, request key)` is the logical
request identity. Identical payload bytes reuse the retained intent even at a
later revision. Changed bytes reject the entire evaluation, including any new
intents in that batch. As on SQLite, proposals allow up to 64 distinct request
keys, and the opaque cursor and nonempty payloads allow up to 4 KiB each. The
caller supplies stable, secret-free bytes. Clearing a cursor does not clear
request identities. Prototype schemas without the trigger delivery and catalog
cut tables are refused on attach; use a fresh database.

`discover_trigger_requests` pages retained intents by the binary primary key
`(trigger, request key)`, up to 256 per call. Unlike SQLite's insertion
positions, this page token names an exclusive keyset boundary. Pages use
separate read snapshots. A transaction can commit a key behind the current
page token, even if a later key was already observed, so periodic sweeps must
restart from `None`. No sequence or page token is a committed delivery
watermark. This history scan can return already delivered requests.

For delivery use `pending_trigger_requests`, `create_or_get_trigger_run`, and
`acknowledge_trigger_request`. Creation and acknowledgement lock only the
individual accepted intent and use separate transactions. Reopening between
them rediscovers the pending intent and finds the same run. Each operation
checks the exact payload, and no acknowledgement advances a global watermark.
Run creation records identity only. Generic task submission always refuses the
reserved run prefix, including submissions with placement or predecessors.

`trigger_delivery_postgres` verifies that racing dispatchers converge on one
run, a process exit after creation but before acknowledgement leaves the request
pending, and a fresh dispatcher recovers that same run. A late lower-key
request remains visible after a higher-key request is acknowledged. The test
also checks exact-payload rejection and that opaque request delivery creates no
task rows.

### Exact catalog task cuts

A trusted catalog publisher calls `publish_catalog_task_cut` with one task name
and the definition, input, and output-contract digests. The store records that
immutable cut under its content digest in a separate table. Exact publication
replay returns the same digest; a conflicting row is never overwritten. This
command is for the catalog authority, not for the evaluator. A typed evaluation
intent created with `TriggerRequest::for_catalog_task` pins the cut digest in
its exact request bytes. Evaluator acceptance does not publish a cut or submit
a task, and does not require the cut to be locally available yet.

After creating or looking up the logical run, call `plan_catalog_trigger_task`
with its `TriggerRun`. The command locks the individual intent, verifies the
stored run ID and exact request bytes, then reads and verifies that exact cut.
If it has not arrived, it returns `None` without submitting anything; a newer
or different cut never substitutes. If it has arrived, the command persists one
READY invocation with the cut digest as its revision, the pinned task name and
digests, and `LossPolicy::Hold`. Its placement binds the pinned task name with
no extra capabilities, so ordinary placement policy still applies. There are no
predecessors or caller-supplied plans. Replay verifies all immutable task facts
and returns the same invocation without resetting its execution state.

Typed acknowledgement is stale until the matching task is durable. It checks
the same binding under the same per-intent lock, so catalog lag or interruption
between planning and acknowledgement cannot lose the pending request. Other
intents, including those on the same trigger, can progress independently.
Opaque requests retain their identity-only acknowledgement semantics. This
boundary does not implement dynamic plans, evaluator-atomic catalog mutation,
retention policy, or a sensor/dispatcher process.

The `catalog_task_postgres` fixture tests catalog lag, reconnection, exact-cut
and stored-task mismatch rejection, reserved-ID refusal, planner replay and
placement-aware claim and completion. It observes a real per-intent lock wait
while an independent intent plans and acknowledges on the same trigger.

## Real-server verification

From the checkout root with Docker and `postgres:16.4` already provisioned
locally, run `bash tools/test-native-postgres.sh`. The script only uses a fresh
container with a loopback binding and fixture-only credentials; it cleans up the
container and its data volume. The first test uses independent PostgreSQL
sessions and observes actual lock waits for a same-task claim race and exact
completion race. It also checks progress on independent invocations in the same
run while the hot row is locked, an idle session between claim and completion,
replay after discarding responses, changed-envelope conflict, a cross-task
commit-ID race, database-clock expiry during a lock wait, stale completion after
takeover, held work, authoritative rediscovery, and loss of a backend session.
Discarding responses tests acknowledgement ambiguity at the caller boundary,
not packet loss at the exact WAL commit boundary.

The second test runs after `SIGKILL` and restart of the same PostgreSQL 16.4
container with the same data volume. It checks that acknowledged receipts still
replay and a recovery hold persists. It also confirms the expiry query uses the
deadline index, discovers dropped dispatches from a fresh session, and rejects
malformed pins before admission. Fixture-only deployment rotation checks passive
reads while inactive and rejects old attempts even when a request substitutes the
new deployment incarnation. Historical workers and receipts retain their original
incarnation; the attempt checks it through its immutable worker registration.
This is a single primary with
`fsync=on`, `full_page_writes=on`, `synchronous_commit=on`, no standby, and
transaction-local `synchronous_commit=on` in the adapter. It tests process-crash
recovery on the same storage, not host power loss, volume loss, replication or
failover. There is no HA claim; failover must not forget acknowledged decisions.

The trigger fixture (`trigger_postgres`) runs before and after that same
server restart in a separate fresh database. It gates the production
transaction after cursor, evaluation and intent writes, observes same-trigger
lock waits during first use and on an established head, and verifies that an
independent trigger commits while those writes are invisible. It checks that a
reopened session finds a late lower key on a fresh sweep, that exact replay
after discarding the response preserves the original cursor, and that payload
conflicts and a fault after the head update roll back the entire acceptance.
After restart it checks cursor state, exact replay and request discovery again.

The third test (`native_worker_postgres::join_running_workers`) uses a separate
fresh database on the same server. Test subprocesses inherit one
`RUSTFLOW_TEST_POSTGRES` connection profile, open separate sessions, and register
independent incarnations despite sharing a logical worker name. They discover
prebound work in PostgreSQL, then execute it through production `run_ordinary`.
The joining process starts after the first body has entered and commits its own
branch of the same run before the first returns. PostgreSQL reports both
sessions idle outside transactions during the overlap. The fixture uses parent
pipes only to pause and observe bodies; workers do not share files, use peer
networking or acquire a run owner. `None` and `Some(false)` are accepted with the
digests of their ordinary JSON values. A separate session looks up and replays
the joining worker's envelope. The fixture also recovers a paused process's
expired retry-safe task via a database sweep, accepts a replacement worker's
result, and rejects the original process's late completion.

The fourth test (`placement_postgres::accepted_placement_and_policy_edit_races`)
uses another fresh database. It observes actual PostgreSQL lock waits in both
orders between claim and policy activation. A configured independent claim
progresses while the hot invocation is locked; a claim that wins records the old
revision and can complete after the policy edit. An edit that wins leaves the
denied invocation READY with no dispatch and epoch zero. The fixture checks
exact executable revisions, runtime capabilities, routes, incarnation binding,
and separate mapped-instance inputs.

### Required-success predecessors

`submit_after` pins up to 64 distinct task keys in the invocation's run and
revision. Submit parents before children. Edges cannot be edited by replay.
Root submissions remain unchanged. `ready(after, limit)` takes an indexed,
materialized window of at most `limit` queued candidates in binary key order,
then checks immutable successful acceptances in the same read snapshot.
`ReadyPage.ready` contains only eligible candidates; `scanned` counts the entire
window. A full window returns its last scanned key as `next`, even when no
candidate is eligible. A short window ends the sweep. Continue through empty
pages with a `next` key, then start a fresh sweep at `None`: a predecessor can
commit behind the cursor between pages. The cursor is not a durable watermark.

Claim rechecks predecessor evidence in one statement after locking the child
and before allocating an attempt. Admission returns each parent's exact commit
ID and outcome digest. A newer revision or
uncommitted/failed result cannot unblock work. There is no lock on the parent's
invocation: accepted outcomes and edges are immutable. The durable evidence is
the edge set joined against those retained acceptances.

The backend fixtures use separate sessions to observe a child before rollback
and after commit, and sweep through 2,048 blocked candidates. They verify that a
predecessor commit behind the cursor is seen on a fresh sweep and that PostgreSQL
uses the queued index for the bounded continuation. This slice does not implement
trigger-rule variants, mapped data selection, admission of dynamic graphs, or
cross-run input selection.

This same-host suite does not ship a worker CLI, a production
profile loader or cross-host/TLS deployment verification. It is not a full
M1-02 exit: general DAG planning and input selection, automation request
dispatch, protected scope, artifact promotion and external-effect
reconciliation are not covered here. No restore
or activation operation is provided: do not attach workers to a backup or
clone. A supported restore must retain history, start inactive and activate
under a fresh incarnation.

The worker-session-loss fixture terminates a real server session during a
confirmed task body, before completion starts. The worker receives a database
error on completion (with the exact envelope available for reconciliation),
and cannot start other work through the broken session. A healthy worker finds
no receipt or event for the uncertain outcome, retains the hold after expiry,
and completes unrelated work. This covers session loss before publication; it
does not simulate a network partition or data loss at the commit boundary.
