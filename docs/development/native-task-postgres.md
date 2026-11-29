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

`READ COMMITTED` writers share-lock deployment and (for claims) the registered
worker, then lock the invocation and its attempt. Neither a deployment-wide
exclusive lock nor a run lock is taken. The deployment predicate is rechecked
on every write, and the deadline uses `clock_timestamp()` after row lock
acquisition. A committed attempt row is durable dispatch intent, not proof that
execution started or stopped. Dispatch only after a confirmed claim; execute
outside the transaction. READY is durable, prebound, and paged with binary key
ordering. Claim rechecks READY and the format of all three persisted pins under
the invocation lock, before writing an attempt or advancing the epoch. This
does not establish the content or availability of bytes behind a digest. No
`SKIP LOCKED` is used.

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

This is not an integrated worker/backend-profile journey or a full M1-02 exit.
No DAG/predecessor snapshot or input selection, routing/policy validation,
automations or trigger/event outbox, protected scope, artifact promotion, or
external-effect reconciliation is implemented here. No restore or activation
operation is provided: do not attach workers to a backup or clone. A supported
restore must retain history, start inactive and activate under a fresh incarnation.
