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

## Focused ordinary conformance on PostgreSQL 16.4

Use a disposable PostgreSQL primary, accessible only on loopback, with fresh
databases for the tests below. Enable `fsync`, `full_page_writes`, and
`synchronous_commit`; record the actual server version, settings, and
`pg_postmaster_start_time()` before and after restarting the same data volume.
The native writer explicitly uses `READ COMMITTED` and transaction-local
`synchronous_commit=on`. Attach, readiness and exact receipt reads use
read-only `REPEATABLE READ` snapshots. The server default isolation is not a
substitute for these native transaction settings.

1. With `RUSTFLOW_TEST_POSTGRES` pointing to a fresh database, run
   `real_postgres::races_recovery_and_replay_on_postgres`. The fixture holds an
   invocation row lock and observes both real PostgreSQL waiters before
   release. Other clients claim two independent branches of the same run and
   one completes while the other stays admitted. The race creates only one
   attempt; the losing session's next `ready` read omits the task and its
   repeated claim admits nothing ([R32-P01](native-task-commands.md#two-workers-claim-one-task-r32-p01)). The late acceptance test holds the row through lease expiry on
   the server clock; the old fence cannot accept before or after replacement.
2. Stop the server abruptly (for example, `SIGKILL` the fixture container,
   then start **the same** container). After recovery, use the same database
   for `real_postgres::acknowledged_decisions_after_restart`. It reads old
   receipts, starts a fresh bounded scan with no wake hint, traverses an empty
   filtered page, and claims newly eligible work pinned to the exact original
   predecessor receipt. A duplicate observation cannot grant a second claim.
3. Use a separate fresh database for
   `backend_loss_postgres::lost_worker_session_cannot_publish_or_dispatch_again`.
   Kill the worker's actual PostgreSQL session after dispatch and before it
   sends completion. The broken session cannot report acceptance or dispatch
   another body. A healthy session scans for the unmodified lease's expiry,
   preserves the hold and refuses stale completion. Independent work keeps
   its first admission and can finish.
4. On the same private server, create a fresh `acceptance_ack` database for
   `renewal_ack_postgres::committed_acceptance_recovers_exact_original_after_reply_loss`.
   As for the renewal control below, set `RUSTFLOW_TEST_POSTGRES_RENEWAL_ADDR`
   to its loopback address and port. An independent reader observes the
   accepted inline `False`, its original fence and its single pending outcome
   while the relay withholds the server's `COMMIT` reply. The caller receives
   a database/transport error, not a rejection. Fresh-session exact replay
   returns the original receipt; a changed bundle conflicts, a new commit is
   stale, and neither creates another event or dispatch.

Each selector uses the pattern `cargo test --offline --locked -p
flow-store-postgres --test TARGET CASE -- --ignored --exact`. Never point
these fixtures at a shared or production database. The crash/restart tests
exercise PostgreSQL process recovery with local WAL, not machine power loss,
storage-device failure, standby acknowledgment, failover or independent-host
replacement. Loopback clients are distinct PostgreSQL sessions, not separate
worker hosts. These are native checks, not installed wheel qualification.

## Absolute cutoffs for the native shared object plan

`submit_shared_object_plan_with_deadlines` installs the full shared object
plan and optional per-task absolute Unix-millisecond cutoffs atomically.
The map can name object producers or inline scalar tasks within that graph.
Missing keys mean no absolute cutoff; a positive timestamp in the past is a
valid pin but disallows dispatch. `verify_shared_object_plan_with_deadlines`
compares exact presence and value, even after the cutoff. The original
submit/verify methods mean an empty map, not “ignore cutoffs.”

Readiness is advisory. Admission and renewal use the PostgreSQL clock after
lock acquisition, and the renewable lease cannot extend beyond the retained
cutoff. At equality, fresh authority is stale. A queued task past cutoff is
`DeadlineExpired` with no receipt. A previously dispatched task whose lease
ends remains subject to the usual holding transition; expiry does not prove
it stopped. Inline and verified versioned-object completion share the same
acceptance transaction, with a database time check after the acceptance insert
can have waited. A bounded receipt retains that decision time. Exact accepted
replay precedes the live-fence check and does not read the object again.
Database and artifact I/O errors are not evidence of stale authority; a lost
response still requires lookup or exact replay. The reader's I/O budget is
separate from both the renewable lease and the absolute cutoff.

This is a native API only. The standalone scalar plan API is unchanged.
There is no bounded composition with retry, configured placement, linked
selection, private CAS, protected/materialization routes, or shared-object
restore. Both PostgreSQL restore paths refuse the shared-object plan: native
metadata validation alone cannot qualify recovery of the retained objects.

For the opt-in regression, set `RUSTFLOW_TEST_POSTGRES_OBJECT_CUTOFF` to a
connection config for a **fresh disposable PostgreSQL 16+ database** and run:

```sh
cargo test -p flow-store-postgres --test ordinary_object_postgres --locked \
  shared_object_cutoff_caps_renewal_and_is_rechecked_after_acceptance_wait -- --ignored --exact
```

The test uses real SQL sessions and a local version-reader double, not an S3
service or a public runner.

## Bounded ordinary renewal: keep PostgreSQL control disabled

The ordinary preview's SQLite renewer reserves a separate control handle
before claim and joins the renewal before handing a prepared result to
acceptance. Do not enable that loop for `PostgresTasks`. Its synchronous
`renew` uses the native deployment, invocation and attempt checks, reads the
server clock, and commits the capped deadline. None of those checks bounds
delivery of the commit response. With the locked `postgres` 0.19.14 driver,
transaction drop can synchronously wait for rollback and client drop drives the
connection to termination. The caller cannot shut down the driver-owned Unix
socket. Timing out a channel receive does not bound that owner, and a PostgreSQL
cancel request neither resolves a commit nor guarantees connection teardown.
Do not extend the existing connection-only startup thread to run mutations.

Two alternatives were considered for the local Unix socket path independently
of remote TLS:

- The locked `tokio-postgres` driver supports `connect_raw` over a caller-owned
  async Unix stream. The synchronous `postgres::Client` has no public
  constructor from that client or stream. An in-process relay would add a
  second connection endpoint and a pump to supervise, and shutting it down
  would not confirm server cleanup or command outcome. Do not add a relay or
  a separate async implementation of the renewal checks. The private Unix
  composition below tests an owned driver with the shared native decision;
  it is not a runtime route.
- A trusted local subprocess could own the unchanged synchronous store under
  the same PostgreSQL role and deployment, without a deployed service. The
  existing Python/provider supervisor does not already supply an authenticated
  native control endpoint. This route needs a trusted launcher, a private
  bounded exchange pinned to the exact deployment and fence, and a reserved
  slot that survives any unconfirmed kill/reap. Even a confirmed helper reap
  proves neither PostgreSQL rollback nor backend cleanup. Do not pass the
  connection or its credentials through the provider or task channel.

Neither is a drop-in composition. Prefer the direct owned transport if the
store can share the native transaction sequence without duplicating authority
logic; otherwise decide the launcher and ownership contract before selecting a
process helper. Either route must reserve connection and execution capacity for
control before claim, apart from work, artifact and acceptance capacity. A
deadline, disconnect or late reply invalidates local authority even if the
previous acknowledged window would still be live. Stop using that fence; do
not publish, rerun the body, or cancel by invocation to guess at rollback.
Report an acknowledged native rejection separately from a lost response. Do
not recycle the uncertain session or refund its reserved slot while outcome or
required cleanup is unconfirmed. An independent observer can inspect exact
native state, but neither an absent receipt nor disappearance of a backend is
by itself proof that a write never committed. No public mode is enabled here.

### Local lost-ack regression

Point `RUSTFLOW_TEST_POSTGRES_RENEWAL_ADDR` at a **fresh disposable** PostgreSQL
16+ loopback server, using the `postgres` test database and the fixture-only
password `fixture-only`. Run:

```sh
cargo test --offline --locked -p flow-store-postgres --test renewal_ack_postgres \
  committed_renewal_can_outlive_client_ack_budget -- --ignored --exact
```

On cached PostgreSQL 16.4 the test acknowledged one real native renewal,
then withheld the following renewal's `COMMIT` response. An independent
session observed the longer persisted deadline while the previous window was
still live. The caller made no progress for a 650 ms observation interval
with 200 ms connect, statement and lock timeouts; on fixture disconnect it
returned a database error, not a rejection. A second claim was refused and
the same fence later received a definitive stale rejection after native
cancellation. The relay only injects the fault; it is not a production transport.
This is negative evidence for the synchronous adapter, not a bound on the
installed runner or qualification of TLS, provider I/O or aggregate admission.

### Deadline-owned Unix control evidence

The Unix test-only owner connects a `tokio::net::UnixStream` and passes it to
stock `tokio-postgres` 0.7.18 `connect_raw`. It uses one current-thread reactor
on the calling control lane and polls the driver together with each exchange;
there is no spawned driver, DNS, relay in the transport, or synchronous client
drop. The startup budget includes connect, authentication, `ReadyForQuery`,
and attachment to the exact expected deployment and native schema. Each
renewal has one caller-supplied monotonic deadline across the transaction, not
a new timeout per statement. `COMMIT` success is read through `ReadyForQuery`;
a native rejection is returned only after an acknowledged `ROLLBACK` (except
local input validation before the transaction). Both adapters use the same
deployment query, cutoff-route/retained-plan checks, invocation and attempt
locks, database-clock check, capped extension, and update. The test uses the
same read-only snapshot and write transaction isolation/settings as the store.
[Round trips per exchange](#round-trips-per-exchange) describes how the
installed owners share round trips between statements.

#### Round trips per exchange

Each driven request is one network round trip, so an exchange's latency is its
round-trip count times the link RTT. An owned session prepares each fixed SQL
text once (at most 256 per connection), inside a transaction under the
`pg_catalog`-only path, and reuses it; a statement replanned against a
changed table errors and retires the owner. One simple query opens the
transaction and sets its path. Once their statements are prepared, the catalog
fingerprint and the deployment check (inspect, or the active-row share lock
for a command) are pipelined behind it, so they all cost one round trip and
execute in that order inside the transaction.

A query without parameters runs on the unnamed statement with its parse, bind
and execute in one round trip, so it costs no separate prepare. The twelve
required trigger definitions are compared in one statement over parameter
arrays, and a fresh native schema is created by one multi-statement query
inside the plan transaction.

The fingerprint is a SHA-256 over the `oid` and `xmin` of the native schema's
`pg_namespace`, `pg_class`, `pg_attribute`, `pg_index`, `pg_constraint`,
`pg_trigger` and `pg_proc` rows, plus `session_replication_role`. Any DDL that
changes one of these rows writes a new row version or OID. The strict format
checks (`check_format` with its trigger bodies, the preview object check and
the preview table check) run in full on a connection's first use, and once per
transaction at most. Their result is kept for later transactions only after an
acknowledged read-only `REPEATABLE READ` snapshot, whose fingerprint and
catalog reads come from one MVCC snapshot. A later transaction reuses it only
when its own first-statement fingerprint is identical. Otherwise it runs the
full checks again, so a changed format is refused before any decision, also on
a connection that verified the old one. Deployment identity, task data and
placement are always read in the transaction.
`owned_exchange_round_trips_and_format_reverification` in
`tests/local_preview_postgres.rs` records the counts on PostgreSQL 16.4 and
asserts them as ceilings:

| Exchange | Round trips |
| --- | --- |
| fresh plan creation (launcher, after connection startup) | 31 |
| resume plan verification (launcher) | 34 |
| owner attachment with full format verification | 14 |
| `has_work` poll with ordinary work ready, steady (first on a connection: 19) | 14 |
| final `ready` page, including the declared once-only candidates | 5 |
| ordinary claim | 16 |
| renewal | 6 |
| installed inline completion (two transactions) | 33 |

A poll that finds no ordinary ready task also reads the declared once-only
candidates, one more round trip. A claim reads the claimant's slot and its
retained runtime observation in one statement.

Before this change an idle poll re-ran the full format check and each query
paid a separate prepare round trip: more than 50 round trips per poll. The
test also disables a required trigger and checks that a verified acceptance
owner refuses a completion, a command owner refuses a poll and a snapshot
owner refuses a read, all with `UnsupportedFormat` and with no new
acceptance. After the trigger is restored, the next poll on a verified owner
runs full verification once (21 instead of 17 round trips at that state),
then returns to the steady count. Two mutations fail this test: ignoring the
fingerprint lets the changed-format completion through, and never reusing a
verified fact exceeds the resume-verification ceiling.

```sh
cargo test --offline --locked -p flow-store-postgres --features unix-control \
  --test local_preview_postgres owned_exchange_round_trips_and_format_reverification \
  -- --ignored --exact  # RUSTFLOW_TEST_POSTGRES_EXCHANGE, RUSTFLOW_TEST_POSTGRES_SOCKET
```

On deadline or failed observation the owner drops the only local stream along
with the driver before returning, without an I/O cleanup wait, and never reuses
the retired client. That is local retirement, not proof of server rollback or
backend cleanup, nor permission to release admission capacity. The budget is
for cooperative I/O on a scheduled control lane against a trusted local peer,
not a hard real-time CPU bound. The `unix-control-test` feature is a cross-crate
fixture seam, not a configured or public worker selector.

```sh
cargo test --offline --locked -p flow-store-postgres --lib \
  owned_control::tests::startup_without_ready_retires_socket -- --exact

# Requires a fresh disposable PostgreSQL 16+ cluster with a private local
# port-5432 Unix socket and fixture-only passwordless local auth for postgres.
RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR=/path/to/fixture/socket-dir \
  cargo test --offline --locked -p flow-store-postgres --lib \
  owned_control::tests::native_renewal_ack_then_retire_after_withheld_commit -- --ignored --exact
```

The first test withholds startup `ReadyForQuery` after authentication and
observes the caller close. With cached PostgreSQL 16.4 in a disposable,
network-disabled container, the second test acknowledges a native renewal,
then withholds the next renewal's `COMMIT` and `ReadyForQuery` at a fixture
relay. The caller returns unacknowledged within the test bound and closes
locally. An independent connection sees the persisted renewal capped at the
original cutoff while the previous acknowledged lease is still live. Releasing
the delayed reply cannot revive the slot; another claim is refused, and an
independent healthy control observes a definitive stale rejection after
fixture cancellation. Both tests pass an explicit 900 ms exchange deadline and
assert return in under 3 s with scheduling slack. Neither test measures server
teardown or qualifies the installed runner.

The `flow-local` tests also attach that distinct owner before claim using the
ordinary admission envelope's reserved control lane. They run the existing
ordinary `Watch`/`Window` supervisor and child preparation. Startup shares one
absolute deadline across connect and attach, capped by the preselected local
work cutoff. Each renewal is capped by the exchange budget (one seventh of the
lease, 5 s for the 35 s preview lease) inside the last confirmed window and the
original local cutoff. The supervisor stops and joins before
handing off a prepared result; only an exchange already in flight can hold
that join, under the same deadline with no asynchronous driver or cleanup
wait. A late reply cannot revive lost authority. The fixture retains the
reservation after attempted attachment, even after a timely renewal, because
socket closure doesn't confirm backend teardown.

```sh
cargo test --offline --locked -p flow-cli --bin flow-local runner::lease

# Use a separate fresh cluster with the same Unix-socket requirements above.
RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR=/path/to/fixture/socket-dir \
  cargo test --offline --locked -p flow-cli --bin flow-local \
  runner::lease::postgres::tests::supervises_native_ack_loss_and_stale -- --ignored --exact
```

The PostgreSQL runner fixture demonstrates timely renewal and a prepared
`False` result, with the native lease capped at the persisted task deadline.
Withheld `COMMIT` and `ReadyForQuery` stop an active child exchange while the
preceding lease is still live; no result is handed off even though the
renewal committed. Native stale rejection after cancellation remains distinct.
This tests the preparation handoff, not bounded completion, provider I/O
interruptibility, backend cleanup or remote TLS. Public PostgreSQL dispatch
continues to leave renewal disabled.

### Ordinary completion: lost COMMIT response

Point `RUSTFLOW_TEST_POSTGRES_COMPLETION_ADDR` at a **fresh disposable**
PostgreSQL 16+ loopback server, database and role `postgres`, fixture-only password
`fixture-only`, and run:

```sh
cargo test --offline --locked -p flow-store-postgres --test ordinary_object_postgres \
  ordinary_exact_completion_replays_after_lost_commit_ack -- --ignored --exact
```

This test drives the existing `complete_s3_bundle` through a fixture-only relay
and verifies exact versioned bytes with a deterministic reader (no S3 service
or PUT). It pauses at the acceptance insert: a separate session sees neither a
receipt nor an outbox entry, although the original transaction can still
commit. The relay then observes `COMMIT` and idle `ReadyForQuery` but delivers
neither. The independent session sees the exact receipt, canonical bundle and
one outbox entry. Closing the relay returns a connection failure to the caller,
not the definite native stale refusal exercised separately. The unchanged
envelope replays without another GET, a changed version under the same commit
ID conflicts, and no second attempt or outbox entry is created. Checked on
cached PostgreSQL 16.4 with `fsync`, `full_page_writes` and `synchronous_commit`
enabled. This is native R32-P03 evidence for a committed write with a lost
response, not evidence for bounded synchronous completion, timeout cancellation,
or backend cleanup.

#### Shared native decision and deadline-owned completion fixture

Synchronous commands still own transaction isolation, deployment locking and
commit. `checkpoint::PreparedAcceptance::decide` is the one native acceptance
decision on `TransactionSql`, the statement interface also used by renewal.
The evidence route, replay before and after the invocation lock, database-clock
fence checks, and atomic receipt, outbox and finalization writes are shared.
Inline and other evidence routes retain their synchronous entry points.

The Unix `unix-control-test` feature adds a distinct owned acceptance connection
for one ordinary versioned S3 return. It does not select a runner or share a
renewal connection. Attach has an absolute monotonic deadline through schema
verification and its final response. Preflight probes for the commit and, on
a hit, checks exact replay under the active deployment lock with the same
preflight deadline. Replay needs no object read. A miss checks the retained
codec limit before trusted verification outside SQL under a separate artifact
I/O budget. Only that verification constructs the private value borrowing the
exact completion and canonical versioned bundle. Final acceptance then uses
its own absolute deadline across the shared native write decision and final
response. None of these deadlines extends the task cutoff or lease.

Success requires a timely `COMMIT` response through `ReadyForQuery`. A native
rejection requires an acknowledged `ROLLBACK`; local validation and artifact
refusals are separate. An unacknowledged exchange drops the only local driver
and socket, and the caller keeps the exact envelope it passed by reference.
Attach separately for metadata-only resolution; a miss cannot write acceptance
or establish rollback, and never grants another body, PUT, attempt or cleanup.
Local retirement does not establish backend teardown or refund capacity. This
fixture adds no durable spool, admission integration, remote TLS, or public
dispatch route. Blocking artifact I/O still depends on the trusted reader.

Run against a fresh disposable PostgreSQL 16+ cluster using the Unix fixture
configuration above:

```sh
RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR=/path/to/fixture/socket-dir \
  cargo test --offline --locked -p flow-store-postgres --lib --features unix-control-test \
  owned_control::tests::acceptance_tests::exact_completion_ack_loss_and_lock_wait -- --ignored --exact
```

The fixture covers trusted wrong-version refusal, ordinary success and exact
replay with no extra GET, withheld `COMMIT` and `ReadyForQuery`, local closure
and retirement, and independent observation of the committed receipt, canonical
bundle and outbox. It also observes a real invocation lock wait, a metadata
miss while the first writer is unresolved, and a separately acknowledged stale
rejection after native cancellation. It uses a deterministic reader, with no
S3 service or PUT, and checks that replay adds no attempts or outbox events.

The [role-separated provider replacement fixture](provider-deadline.md#fresh-worker-consumes-an-accepted-ordinary-return-opt-in)
also joins these owners in one producer attempt: a timely renewal during the
Python body, a single exact provider verification, and metadata-only resolution
after the final acceptance acknowledgement is withheld.

## Restore a native metadata cut

This operator workflow requires a **trusted, current-format full dump of a
dedicated native control database**. Older prototype schemas without retained
deployment incarnation history are unsupported. Use an administrative client.

1. **Quiesce the source before the cut.** Stop dispatch and all other writers
   (including schedulers, sinks and operators), drain database transactions,
   and keep the source isolated from writers through and after cutover.
   Uncertain attempts can remain in the cut; this workflow does not stop
   physical work or resolve external effects. A backup cannot recover
   post-cut decisions, attempts, receipts, acknowledgements or holds.
   In particular, queued epoch zero only means no dispatch *in the cut*;
   do not resume queues from an older cut if work may have been dispatched
   after it. There is no automatic reconciliation for such a cut. A fresh
   incarnation on the copy does **not** fence a live independent source.
2. Restore a `pg_dump --format=custom` archive with
   `pg_restore --single-transaction --exit-on-error` into a dedicated empty
   database reachable **only by restore administrators**. Set up isolation
   before loading: no worker routes, credentials or role access to the
   target. Do not disable constraints or triggers or load untrusted dumps.
   **A raw restore contains the source's identity and active bit.** It is
   not yet staged. Never attach workers to it or initialize it. Commands on
   it are nevertheless refused as `Inactive`: `deployment.physical_binding`
   records `system_identifier:database_oid:deployment_table_oid` whenever
   authority is installed (initialization and restore activation), and every
   active check compares it with the current session's physical identity.
   A logical reload into another database, another cluster or the same
   database via `pg_restore --clean` therefore never resumes the copied
   authority, even when the dump was taken while active and its workers
   survive. A physical clone (base backup, PITR, storage snapshot or promoted
   replica) keeps that identity and must be fenced externally.
   `stage_restore` clears the stored flag; validation, activation and the
   inactive catalog ancestry pins (`inactive_linked`, `inactive_placed_named`
   and a passive named copy) refuse until it is cleared.
3. Call `PostgresTasks::stage_restore(&mut admin, &copied)` with the exact
   dumped namespace/incarnation. It durably disables native writes on the
   copy without changing task/history rows. Then call
   `PostgresTasks::validate_restore(&mut admin, &copied)`. Keep an invalid
   or unverified copy isolated. A staged exact-identity attach can inspect
   history but cannot issue commands, including receipt replay.
4. Allocate a globally new incarnation (e.g. the result of
   `SELECT pg_catalog.gen_random_uuid()::text`) and record it before activation.
   Pass it in `fresh` with the unchanged namespace to
   `PostgresTasks::activate_restore(&mut admin, &copied, &fresh)`. In one commit,
   under the exclusive deployment lock, it rechecks metadata, reserves the
   incarnation (rejecting any already retained in the dump) and fences old
   dispatches before enabling writes. If the commit response is lost, use a
   fresh admin connection to check the stored namespace, incarnation and
   active bit before routing workers. Retry only if the exact copied
   deployment is still staged; otherwise confirm the intended fresh active
   identity or stop and inspect.
5. Route workers only to the activated copy, with the fresh identity and new
   registrations. An existing placement head and its revision history are
   preserved; if configured, publish a higher revision approving the new
   registrations before claims. No new attach or subsequent adapter read or
   write works under the copied identity. This does not revoke credentials
   or interrupt passive reads that began before activation.

Activation holds every active task and every READY task with dispatch history,
including retry-safe tasks. It ends active attempts as held but leaves
already-ended attempts untouched. Never-dispatched READY tasks keep epoch zero.
Existing holds, cancellation, receipts and outbox and trigger delivery state
stay as recorded. Attempts retain their epochs, IDs, policy revision and
historical worker identities. Lookup and exact replay via the new deployment
return original receipt provenance, not a new acceptance.

Validation uses the restored SQL constraints plus offline scans of attempt
continuity and current state, receipts/outbox, predecessor references and
dispatched predecessor success, placement generations, trigger history,
typed catalog bindings, checkpoint history, canonical bundles and declared write
reservations. This verifies retained metadata
consistency, not the authenticity or freshness of a cut, opaque payload contents,
artifact reachability or bytes behind pins, general graph validity, protected resources,
or effects in external systems. Scans and updates can take time proportional
to retained history. There is no artifact backup or retention policy change,
automatic reconciliation, PITR or distributed failover in this slice.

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
lock wait. A successful attempt records the accepted revision. The head also
marks an installed configured local preview, which generic activation refuses
under the same lock. Configured resume verifies the exact retained graph and
pins before registering a fresh worker cohort or publishing a new head; it does
not change admitted fences. Generic non-preview placement can still approve
existing registrations. Earlier prototype schemas without the current head
format are refused on attach; initialize a fresh dedicated database.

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

## Completed-empty source captures

`checkpoint(source)` reads the latest accepted cursor digest and revision;
an unused source has revision zero and no digest. Bind the source and that
revision into the invocation's output contract using `EmptyCapture::contract_for`.
Keep raw cursor and schema payloads out of the command and secrets out of source keys.
Read the declared source interval outside the transaction. To publish an
explicit completed-empty interval, call `complete_empty_capture` with a
successful completion whose outcome is `EmptyCapture::outcome_digest`.
This is not inferred from missing files or an ordinary return value and does
not publish a materialization or acknowledge downstream consumption.

After locking the invocation, PostgreSQL serializes contenders on the source
row, then checks the active lease using the database clock and compares the
latest accepted revision in a fresh statement. Unrelated sources do not wait
on that lock. The receipt, outbox event, terminal task/attempt state, and exact
cursor, window and schema digests at the next source revision commit together.
A stale or rejected attempt leaves all of them unchanged. The source head is
derived from indexed immutable evidence, not written separately. Exact capture
replay returns the original receipt even after later source progress and does
not requeue an acknowledged event. Ordinary `complete` and capture completion
cannot replay each other's commits. `lookup` remains a passive receipt read;
retry the original command and evidence to verify capture acceptance.

Restore checks contiguous source revisions, correspondence between capture
receipts and evidence, and the outcome and invocation-contract digests. It
does not check bytes or effects behind those digests. Earlier prototypes
without capture tables and the receipt discriminator are refused on attach.
The real-server checkpoint fixture observes lock waits between independent
invocations at both first use and an established source, checks progress on
unrelated sources, and exercises expiry during a source-lock wait and a fault
after all publication writes. The dump fixture checks retained capture replay
under the new incarnation and rejects inconsistent capture evidence.

## Declared write reservations

`submit_scoped` pins the same hold-on-loss declaration as the
[SQLite command](native-task-commands.md#declared-write-reservations).
Claim locks transaction-local anchors in binary `(kind, name)` order then
checks for overlapping unreleased reservations in a fresh statement. Asset
slices share an anchor with their whole asset, but disjoint slices can both
retain reservations. Different asset and resource names do not share anchors.
The anchor lock ends with the transaction; the attempt-bound reservation
persists. Fenced success releases that reservation atomically; failure, lease
loss, and cancellation do not release it or establish physical stop. A claim
racing a release may still see the exclusion and can try again later.

The real-server fixture observes contending sessions and unrelated progress,
injects an error at commit, and verifies retained holds on the dump/restore
path. Scoped declarations require the current schema and do not provide
external fencing, protected operation deduplication, or operator resolution.

## Bounded protected admission

`submit_protected` pins a prebound root invocation's canonical operation,
exact-input application keys, and complete declared write set. It requires
hold-on-loss and the deployment's stable namespace. The trusted planner must
validate that the input references are accepted, correspond to the actual
pinned inputs, and use an authorized processing generation. The store does not
derive those facts from an opaque input pin. Ordinary READY discovery and
`claim` exclude these invocations. `claim_protected` rejects a changed pin;
there can be up to 256 application keys and 256 declared write scopes.

The protected claim locks the same scope anchors as a scoped claim and inserts
the unique operation and application keys in binary order. A retained key or a
held overlapping scope returns no permit. A losing claim cannot retain only
some of its keys. The winning attempt, keys, and write reservation commit
together. Lease loss and failure retain the exclusion; fenced success releases
the exclusion but not the keys. An application key contains no run, invocation,
worker, or group identity, so regrouping an admitted input does not authorize
another attempt. Restore checks that every protected pin is canonical and bound
to the deployment namespace, and that each admitted attempt has exactly its
pinned keys. A fresh incarnation preserves those keys.

The disposable PostgreSQL fixture exercises contention between different runs
with disjoint write scopes, continued unrelated work, regrouping after success,
lease loss, rollback at commit, and inactive dump/restore validation. This is an
admission primitive only: no external adapter dispatch, repeat override, or
operator resolution is provided, and it does not prove physical at-most-once
execution.

The R32-P16 regression
`protected_postgres::resource_hold_survives_live_worker_lease_loss` uses a
separate fixture worker process and PostgreSQL session. The worker claims a
protected resource and waits at a simulated task-body boundary without an open
transaction. The parent forces only that attempt's lease deadline into the
past, then calls native recovery. A new run cannot claim the same resource,
and a replacement worker cannot reclaim the original invocation, but it can
complete work on a different resource while the original process is still
alive. The original client then submits a success with its exact old fence and
receives `Stale`. A newly attached session reads the same hold (original
attempt, epoch, generation, reason, and writes), sees no late receipt or
outcome event, and still cannot make either blocked claim.

Run against a dedicated empty fixture database:

```sh
RUSTFLOW_TEST_POSTGRES='<disposable database profile>' \
  cargo test --offline --locked -j1 -p flow-store-postgres --test protected_postgres \
  resource_hold_survives_live_worker_lease_loss -- --ignored --exact
```

This proves logical exclusion among participating native clients on one
PostgreSQL deployment. The subprocess is not a dispatched Python task or an
installed protected CLI route. The forced deadline is not a heartbeat or
network-partition test; the fresh session is not a server restart or failover.
Neither the stale result nor process exit proves physical stop, external
effect rollback, or exclusion of nonparticipating clients. The installed
counterpart is the `postgres-ordered-hold-paused` journey in the
[PostgreSQL preview runbook](../runbooks/postgres-preview.md), where the
paused original's destination write lands after its hold and its native
confirmation is refused.

### Protected exact consumption

`submit_protected_consumption` requires an explicit ordered `exact_inputs` list
and reconstructs it from accepted capture history at the requested cut. The
invocation must pin the resulting selection digest and the contract digest
for that selection and destination operation. Submission atomically stores
the protected binding, confirmation contract, and canonical intent (scope,
operation, selection digest, and ordered exact inputs) with the hold-on-loss
write declaration. Replay compares the retained intent exactly. Ordinary
discovery and claim exclude the invocation.

Claim with the returned declaration via `claim_protected`. Exact history does
not establish pending state: after locking the declared write anchors, the
claim checks the retained intent against its pins, locks the progress scope,
and rereads confirmed inputs. If any selected input is already confirmed in
that scope, no keys, attempt, or write reservation are created. Under the same
scope lock, confirmation-only acceptance rejects overlap with an admitted
composed protected invocation in that progress scope, even for disjoint write
declarations. The separate protected application keys still survive changes
of run, grouping, or target incarnation.

For an active attempt, only `complete_consumption` accepts success. A trusted
verifier checks durable destination evidence outside SQL. Native acceptance
checks the fence and matches the entire retained intent against the confirmation. Success
records consumption even for a no-op, releases the write reservation, and
retains the repeat keys. Restore validates retained intents and pins, including
unclaimed invocations, and matches accepted confirmations without contacting the
destination. The PostgreSQL fixtures observe lock waits with each writer winning
in turn, and check prior confirmations, unchanged losing claims, different
progress scopes, and acceptance and replay through inactive dump/restore.

`ProtectedConsumptionHistory::inspect_held_consumption` reads one exact
invocation's unresolved intent and complete hold in a single read-only snapshot
bound to the attached deployment identity. Only unreleased held and
cancel-held protected consumption attempts qualify; active attempts, assessed
releases, accepted outcomes, and other invocation types do not. The read checks
the intent against the invocation pins and the held attempt's repeat keys. It
also works on an inactive staged restore, without resolving the hold, recording
consumption, or restoring dispatch authority.

`ProtectedConsumptionReconciliation::reconcile_consumption` is the trusted
operator command for accepting an original destination result after a hold.
The verifier authenticates the operator and verifies the exact original result
outside the write transaction; it must not apply, repeat, or renew work. The
command rechecks the active operator authority and, under the invocation lock,
the exact held attempt, complete declared writes, retained intent and keys. It
serializes with assessed release and cannot replace an accepted failure.

One commit accepts the result, enqueues the ordinary outcome, confirms all
applied inputs (including no-ops), releases the reservation, and records the
operator, reason, prior hold state and a digest over the decision. The receipt
identifies the **historical** attempt's deployment and worker; the audit records
the operator's current authority separately. The fresh resolution generation
orders native decisions but does not fence the destination. Reconciliation
creates no attempt and preserves repeat keys. Exact audit replay under the
same active authority returns the original receipt and generation without
verification or requeuing.

`ConsumptionReconciliationHistory::lookup_consumption_reconciliation` reads the
validated audit and original receipt by exact invocation in one read-only
snapshot. An attached identity can read while staged inactive; after activation,
the fresh identity can read the same decision, but the stale handle cannot.
Ordinary acceptance and assessed exclusion release are not reconciliation
records. A missing or invalid audit for reconciled acceptance is an error.
The historical authority is evidence only; the read neither replays the decision
nor grants permission to dispatch.

Inactive restore checks the audit's reservation and acceptance references,
digest, and generation against the write sequence and assessed releases before
activation. No destination lookup is part of restore validation.

`submit_consumption` remains a separate confirmation-only command. This API
does not dispatch destination work or authorize the caller's choice of logical
consumer, stable operation, processing generation, or write scope.

## Read-only hold inspection

`list_holds(after, limit)` scans an indexed window of 1–256 unreleased write
reservations in ascending generation order, then reports unresolved prior dispatch holds,
cancellation holds after admission, and accepted failures (with their commit
IDs). Active reservations, including expired leases not yet processed by
recovery, count against `scanned` but are not holds in this view. Successful
completion has already released its reservation. Use `None` for the first
page and continue strictly after the positive `next` generation on every full
page, even if no holds were returned. Pages are separate snapshots; restart
at `None` for a fresh sweep because holds can appear behind the cursor. The
cursor is not a change watermark.

`inspect_hold(id)` reads the exact run, revision, and task, returning the hold's
attempt, epoch, generation, reason, and complete canonical write set in one
snapshot. An invocation with no matching unreleased hold returns `None`.
Both calls work under the matching inactive deployment identity as well as an
active one. Neither processes expiry, releases exclusion, grants repeat
permission, or determines whether an external process stopped.

The disposable `protected_postgres` fixture checks empty full pages, skipped
successful reservations, hold reasons and scopes, and inspection before and
after restore activation. The schema requires the unreleased-generation
index; initialize a fresh database rather than attaching an earlier prototype.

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
malformed pins before admission. This is a single primary with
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

`trigger_contenders_of_one_revision_advance_it_once` (R32-P09) runs on its own
fresh database without a gate. Four sessions read the same head revision,
then race proposals with different cursors and different payloads for one
shared request key, first on a new head and then on an established one. Each
round has exactly one acceptance; every other contender and a later retry are
stale and leave no evaluation, link or intent.
The installed `tests/installed/ordinary_postgres_orders_merge.py --sensor-race`
lane uses the public `flow capture ordered-sensor-wake` route instead of these
fixtures. Two different wakes for one revision wait on the deployment row inside
their write transactions. Exactly one advances the head; the loser exits 2, and
retry or replay changes nothing.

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
and after commit. For **R32-P13**, `bounded_ready_sweep_revisits_newly_unblocked_work`
sweeps an indexed 2,048-candidate frontier of native submissions without
subscribing to wake hints. The scanner finds an expired lease through the
durable expiry scan and recovers the invocation to a hold. Many full pages
then contain only blocked children; a mixed page ends on a filtered key
despite returning independent work. The scanner claims and accepts that work,
and another session holding the same discovery cannot claim it again. An
expired retry-safe lease is recovered only after the scanner crosses its
lower key. The scanner continues from the filtered key into a second run in
the same deployment and accepts a task with the same revision and task key as
the first run's held invocation. The first run's dependent still cannot
claim. After the sweep ends, an ordinary predecessor acceptance unblocks
another earlier key. The scanner disconnects, and a fresh worker incarnation
starts again at `None`. It claims and accepts the recovered retry through
native `run_ordinary` at the next epoch; the original attempt cannot complete
late. Its claim of the unblocked child gets the predecessor's exact accepted
commit and digest. Readback checks the ordinary bundles, receipts, one outbox
event per acceptance, and unchanged held invocation and attempt rows.

`ordinary_retry_exact_restart_fences_and_restore` also passes a delayed
[ordinary preview retry](../formats/postgres-ordinary-retry.md) as a filtered
candidate before it is due. After database-time eligibility, continuing from
that token still skips the retry, but a fresh sweep on a reconnected session
finds it without a hint. Two claimants get one epoch-2 admission and one
ordinary acceptance. This is native command coverage, not an installed
worker's polling/reconnect or timed retry path. These fixtures do not
measure scheduling latency or cross-workload fairness, and do not cover
delivery of actual wake notifications, trigger-rule variants, mapped data
selection, admission of dynamic graphs, or cross-run input selection.

The installed PostgreSQL scalar worker uses the same candidate paging for its
verified retained plan of up to 64 tasks. Each readiness exchange checks at
most 32 candidates. If a page yields no claim but has a continuation, polling
advances from the last scanned key, including across an entirely blocked page.
After a short page the worker checks whether the plan can drain; if work
remains, the next poll begins at the head. The worker also starts from the head
after an attempt. The cursor is local to that worker and is never used as claim
authority or retained across restarts.

Run `python3 -EBs tests/installed/ordinary_postgres_retry_safe_loss.py "$wheel"
--ready-sweep` (and again with `--yaml`) against a disposable same-host server.
The 64-task retained plan keeps an entire page blocked behind the original
live lease while a later independent task accepts. After expiry, the same
worker finds the earlier retry-safe work and its dependents on fresh scans.
The Hold variant preserves the original attempt and never dispatches its
dependents. The fixture checks the cursor transitions in PostgreSQL's
statement log and the original attempts and receipts in retained state.
The stock launcher still binds to one exact retained plan in a dedicated
database: `run` requires a fresh database and `resume` verifies the original
plan before dispatch. Installed execution across several runs in one database
uses the separate approved-run route below.

### Configured scalar claim and approved multi-run admission

Before allocating an attempt, the configured scalar command compares the
selected plan task's invocation, predecessor list and retry policy with the
locked invocation row. The runner supplies those pins from its verified
graph, rather than from discovery. The transaction still checks the active
deployment, configured placement revision, worker registration and all hard
eligibility predicates. A stale policy gives a miss; crossed or mismatching
plan pins refuse before allocating a fence. The normal Python child and
fenced acceptance continue to use the original plan and evidence.

**Approved runs.** One deployment operator owns plan approval for a local
PostgreSQL database; separate untrusted plan owners are out of scope (the
direct Python launcher is for mutually trusted code, and they would need a
reviewed isolation and credential boundary). The route covers ordinary
inline scalar plans of up to 64 tasks with Hold or `retry_safe` loss policy
and data or `after` predecessors. Classified retry, deadlines, checkpoints,
hooks, assets, objects, named outputs, resources and placement are refused.

- Native run IDs are `approved:NAME` (`NAME` is 1–63 of `[a-z0-9_-]`,
  starting alphanumeric); no reserved preview, materialization, trigger or
  stock run uses that prefix. The revision is the plan digest, as for `run`.
- `flow runs submit SOURCE --run NAME --postgres` installs the complete
  invocation set of one plan atomically (generic native `submit` refuses
  approved runs). `flow runs approve` submits if needed and inserts an
  immutable `flow_native_v1.plan_approval` row keyed by
  `(namespace, run, revision)` with the plan-pin digest
  (`approved_plan_pins`: run, revision and every task's definition, input and
  output pins, loss policy and sorted predecessors) and task count.
  `flow runs revoke --run NAME --revision SHA256 --postgres` inserts an
  immutable `plan_revocation` row; revocation is final for that revision.
  `flow runs status --postgres` lists the records. The SDK has
  `flow_sdk.local.submit_run`, `approve_run`, `revoke_run`, `approved_runs`
  and `work_approved_runs`. A database used this way holds only approved
  runs: stock `run`/`resume` refuse it and approval refuses a stock database
  or a second revision of a run.
- `flow runs work --plan NAME SOURCE ... --postgres --workers N` resolves at
  most eight operator-supplied plans to their exact graphs and pins. Workers
  use the bounded 32-candidate cursor over all runs, the durable expiry scan
  and the separate renewal and acceptance owners of the stock scalar worker.
  A ready key only selects one of the supplied plans; it never supplies a
  path or digest.
- Every claim of an `approved:` run, by any route, runs
  `plan_approval::require_current` under the active deployment lock and
  before the placement and invocation locks: it share-locks the approval row,
  compares the worker's pin digest, then checks for a revocation in a fresh
  statement. Revocation locks the row `FOR UPDATE` first, so a claim either
  commits before the revocation or observes it. Missing or revoked approval
  is `Error::NotApproved` and changed pins are `Conflict`; neither allocates
  an attempt. The exact pin comparison under the invocation lock follows.
  An attempt admitted before revocation keeps its fence and may complete;
  approval governs admission only. The worker reports a refused run and stops
  considering it.
- Acceptance retains the exact envelope first, as on the stock route
  (`attempt_preview_completion_v2` admits approved runs). Expiry of a
  `retry_safe` attempt without a retained envelope makes it ready at the next
  epoch; Hold, or a retained envelope, holds it.
- Inactive restore keeps both tables and validates that every approval pins
  exactly its retained invocations (count and recomputed digest), carries the
  deployment namespace, and that no approved-route attempt exists without an
  approval. Rows can be appended but never updated, deleted or truncated
  (`protect_plan_approval` triggers, checked by the format probe).

`approved_runs_admit_only_under_a_current_exact_approval` (in
`approved_runs_postgres`) covers never-approved, generic-bypass, changed-pin,
revoked and revocation-racing claims with no attempt; two runs claimed by two
workers; retry-safe recovery at epoch 2 with a late original fence refused,
Hold at epoch 1; a newly unblocked child missed by the continuing cursor and
found by a fresh sweep; immutability; and inactive restore validation,
including refusal of an approval that does not match the retained invocations.
`tests/installed/ordinary_postgres_approved_runs.py "$wheel"` runs the same
journey through the installed CLI and SDK.

The present `flow run` and `flow resume` continue to use one dedicated
database for one retained graph.

The installed `ordinary_postgres_retry_safe_loss` fixture stops the runner and
crash-restarts its private PostgreSQL server while the original retry-safe lease
is still live. Stock `flow resume` verifies the same retained plan, runs an
independent task before expiry, and polls until it can claim and accept a new
epoch for the retry-safe task. The default Hold control retains the held
attempt and blocks its dependent without stopping independent progress.
Separately, `postgres-placed-scalar-prepared` uses the Unix-socket bridge to
cancel an original fence after preparation and observes exact native stale
refusal on its final completion, with the original envelope retained.

This same-host suite does not ship a worker CLI, a production
profile loader or cross-host/TLS deployment verification. It is not a full
M1-02 exit: general DAG planning and input selection, automation request
dispatch, protected scope, artifact promotion and external-effect
reconciliation are not covered here.

The `restore_postgres` fixture seeds a disposable source, waits for the seeder
to exit, takes a `pg_dump` cut, disables source connections, and loads a
separate disposable database via `pg_restore`. It verifies passive inactive
inspection, rejection of inconsistent metadata, rollback after a fault at
the activation write, and only one successful activation under contention.
It checks old attach and command fencing, retained receipts, acknowledgements
and attempts, durable holds for active and previously dispatched-ready copies,
and fresh claims on unrelated queued work with retained predecessor evidence.
It does not test physical stop, post-cut recovery or independent-source fencing.

The [private PostgreSQL operator runbook](../runbooks/postgres-restore.md)
documents the `flow restore-postgres` command. The focused
`tools/test-native-postgres-restore-operator.sh` driver runs the same fixture
through the operator with two separately initialized, socket-only clusters.
It takes a prebuilt `restore_postgres` test executable and the `flow-local`
binary or installed `flow` console. `pg-preflight` exercises only the
disposable SQL setup, not the RustFlow product:

```sh
bash tools/test-native-postgres-restore-operator.sh pg-preflight
bash tools/test-native-postgres-restore-operator.sh native "$RESTORE_TEST_EXE" "$FLOW"
```

The worker-session-loss fixture terminates a real server session during a
confirmed task body, before completion starts. The worker receives a database
error on completion (with the exact envelope available for reconciliation),
and cannot start other work through the broken session. A healthy worker finds
no receipt or event for the uncertain outcome, retains the hold after expiry,
and completes unrelated work. This covers session loss before publication; it
does not simulate a network partition or data loss at the commit boundary.

### Stopped-and-assessed write exclusion release

`PostgresTasks::release_stopped_and_assessed` requires a trusted adapter to
authenticate the actor, verify that the old operation and any delayed requests
can no longer affect any pinned scope, and assess partial effects. The adapter
verifies the exact hold and retained evidence digest outside SQL. The commit
rechecks the active incarnation and full hold under the invocation lock; for
example, cancellation during verification changes the hold reason and makes
the old request stale. Exact replay under the same still-active authority
returns the original receipt, even if verification is now unavailable or denies.

The release atomically marks the reservation released and appends a decision
bound to the historical reservation, attempt, reason, and complete write set.
Its generation comes from the reservation sequence and is neither a destination
fence nor repeat permission. The attempt remains fenced, operation/application
keys and accepted outcomes stay unchanged, and the invocation does not return to
ready. A distinct operation can claim the cleared scopes. Restore verifies the
audit associations and shared sequence highwater while inactive; a new
incarnation cannot replay the old authority's request.

`PostgresTasks::lookup_hold_release(&InvocationId)` reads one retained decision
by exact run, revision, and task in a read-only snapshot. It returns the original
authority and hold (including the exact attempt and complete write set), actor,
reason code, evidence digest, and both generations. No assessed decision returns
`None`, including when ordinary success released the reservation. Lookup uses
the same binding validation as restore and rejects inconsistent audit data.
It works when attached to the staged inactive identity and, after activation,
when attached to the new identity. Handles for the old identity are inactive
after cutover. Lookup does not call the adapter, change store state, or grant
authority to release or repeat anything.

The disposable PostgreSQL fixture checks verifier/cancellation interleaving,
real invocation lock contention, denial, deferred commit rollback, exact replay,
distinct versus repeated/regrouped claims, and dump/restore. It checks that
lookup cannot see an uncommitted decision, that it returns the original audit
before and after restore activation, and that lookup and restore reject corrupt
bindings. It does not establish physical stop or test a production operator adapter.

### Exclusion-only release without repeat

`PostgresTasks::release_without_repeat(&ExclusionReleaseSelection)` is the
trusted local operator's exclusion-only release, matching SQLite. It names the
exact invocation, held attempt, hold generation, actor and reason; it needs no
adapter or assessment digest. Under the invocation lock and active incarnation
it releases exclusion only when retained immutable admission already covers the
original possible dispatch: the complete once-guard set of an ungated or
authorized gated once-only attempt, or the owned operation/application keys of
an ungated protected binding without consumption. It refuses reserved or sealed
gates, gated destination-confirmation consumption and plain scoped writes with
`Conflict`; those use the assessed release, once recovery or held resolution.
A changed hold is `Stale`. Exact replay under the same authority returns the
original record; a different actor or reason, or the assessed kind on the same
hold, is `Conflict`. Two operators racing on one hold serialize on the
invocation; the later one sees the committed decision.

The release shares `write_exclusion_release` with the assessed kind and uses the
same generation sequence. A NULL `evidence` marks the exclusion-only kind, and
its fingerprint uses its own domain. The original attempt, any failed result,
its once guards and protected keys stay, so queued gated replacements, queued
reruns, ordinary writers on the guarded scope and the original itself still
cannot start. Released resources can be claimed by independent work.
`recover_expired` reports `ExclusionReleased`. The release records no once
recovery or repeat decision; a deliberate repeat stays separate history.

`lookup_exclusion_release` returns only the exclusion-only kind and
`lookup_hold_release` only the assessed kind. Both read inactive staged copies
and the new identity after activation and keep the original authority. History
and restore validation recheck the kind: an assessed row must not cover a gated
original, and an exclusion-only row must still be covered by the retained guards
or keys. A changed kind, envelope or guard set is `Invariant`. A new incarnation
cannot re-record the old authority's decision. The schema marker is constraint
`write_exclusion_release_kind_v2`. Attach refuses a database without it with
`UnsupportedFormat`; initialize a fresh dedicated database. There is no
migration. The public `flow recovery release-without-repeat`, `hold` and
`exclusion-release` commands and the SDK `release_without_repeat`,
`inspect_recovery_hold` and `exclusion_release_history` reach this API through
`--postgres-socket DIR PORT DB ROLE` (SDK `PostgresRecoverySocket`). The release
requires an owner-private socket directory (mode 0700, owned by the caller's
effective UID); otherwise it answers `EXCLUSION_RELEASE_DENIED` before
connecting. An unknown or inactive deployment identity is also denied. The role's server-side privileges remain the access boundary.
`flow recovery authority` stays SQLite-only; read the PostgreSQL identity with
`flow recovery-status --postgres`.

The public `flow recovery repeat-once --postgres-socket DIR PORT DB ROLE ...`
command and SDK `repeat_once(PostgresRecoverySocket(...), ...)` record a
deliberate once-recovery repeat through `record_once_recovery` with the same
owner-session checks; a socket directory that is not owner-private answers
`DELIBERATE_REPEAT_DENIED` before connecting. The command reads the live hold
in that session, requires the selected attempt and hold generation, and
returns the retained record on exact replay. `once-recovery` and SDK
`repeat_once_history` read it through the read-only session. Recording does
not release, reserve or dispatch; `run_once_replacement` remains the only use.

## Grouped ordered capture scopes

`ordered_capture_scope.acceptance` retains each ordered scope's immutable
contract: `strict-per-batch` or `atomic-group-in-source-order`. The schema
marker is constraint `ordered_capture_scope_acceptance_v1`. Attach refuses a
database without it with `UnsupportedFormat`; initialize a fresh dedicated
database. There is no migration and stored strict scopes are not
reinterpreted. `bind_grouped_ordered_capture_scope`,
`bind_grouped_ordered_scope_after_completed_empty` and
`submit_grouped_ordered_gated_consumption` match the SQLite grouped contract:
one contiguous source-order group per invocation, checked only against its
external predecessor; members keep per-input application keys; a strict scope
refuses a group, a grouped scope refuses a strict declaration and a held or
unexecuted group is not a predecessor until its exact original confirmation or
reconciliation. The retained ordered recipe adds `atomic_group` only for
grouped loads, so strict recipe bytes are unchanged. The stock merge scope
refuses the grouped contract.
`submit_placed_grouped_ordered_gated_consumption` declares the group with the
plain inbox kind's fixed placement binding; the group is one invocation, so
its claim validates the active placement revision once and a denial rolls back
every member. Native coverage:
`crates/flow-store-postgres/tests/grouped_order_postgres.rs`.
