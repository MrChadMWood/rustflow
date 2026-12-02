# Ordinary shared prepared-completion recovery (internal)

This is a slice of R32-M2-01 and R32-M3-03 / R32-P03. It covers one ordinary
successful versioned shared return, not general result bundles or a new
completion command.
The Linux `flow-local` recovery test module is not selected by the installed
runner or recovery CLI.

## Envelope and ordering

After the original caller has a provisional, exact versioned artifact reference,
it can construct the native `Completion` and `ResultBundle` once. The record
contains the original commit key and entire original fence (namespace and
deployment incarnation, invocation, worker incarnation, attempt and epoch),
status, outcome digest and exact canonical result bundle. The bundle pins the
workspace, bucket, provider version, byte count and payload digest. No payload,
provider handle, credential, endpoint, deadline or execution grant is retained.
The record format is tagged `ordinary-prepared-completion-v1`; admission checks
the versioned ordinary shape and cross-checks identity, status and outcome. It
requires exact canonical bytes, rejecting duplicate keys, unknown fields and
alternative spellings. Epoch uses a decimal string to preserve the full positive
native i64 range. Record reads and decoding are capped at 4096 bytes.

The standalone CAS test adapter installs metadata (not the returned payload) through the
existing `LocalArtifacts::restore_exact`. It reuses the CAS's bounded exact
verification, no-replacement installation and sync steps. Its local
`ArtifactRef` identifies the **record**, not the versioned result inside it.
An exact reinstall is idempotent; corruption is not repaired by overwriting.
Passing a CAS configured for a different workspace is refused before writing.

The pre-send boundary requires both durable bytes and a durably retained,
authenticated operation-to-record pin **before** asking native acceptance to
decide. A CAS install alone does not satisfy that boundary. A digest establishes
integrity relative to a trusted pin, not provenance for arbitrary supplied pins.

## Bounded PostgreSQL inventory fixture

The opt-in test creates a logged side table in the **same** dedicated database
as the original deployment, not a new service or a native schema migration.
The binary key `(namespace, original incarnation, commit key)` identifies one
record. The canonical record bytes and their SHA-256 digest are inserted in one
transaction. SQL limits each record to 4096 bytes and each digest to 32 bytes;
64 unique slots cap retained record bytes at 256 KiB per fixture database
(not counting digests, keys, table/index overhead or WAL). There is no update,
delete, eviction or repair operation in the fixture adapter.

Publication matches and locks the active deployment row. It serializes fixture
writers with a table lock and takes a fresh read-committed statement snapshot
after the lock; a competing writer compares against the winner, never replaces
it. An exact repeat checks **both** the record and digest and acknowledges
metadata only, even at capacity. A different pair conflicts, and an absent key
at capacity is refused. The publisher checks `fsync=on`, requests
`synchronous_commit=on`, and returns `Fresh` only after its COMMIT is
acknowledged through ReadyForQuery. Publication and discovery use the existing
stock-driver Unix control transport: one absolute cutoff covers socket startup,
authentication through ReadyForQuery, transaction SQL and COMMIT observation.
The inventory decision uses the same parameterized SQL in the owned exchange
and the manually held race transaction. Each owned inventory exchange has a
dedicated connection, no background driver and no reuse after return. The
server timeouts are additional limits, not the client deadline. SQL/transport
failure is unacknowledged; local socket retirement proves neither rollback nor
backend cleanup and does not refund a retained slot. Neither a discovery hit
nor an exact repeat authorizes sending final acceptance. Only the original, still
authorized caller could use a fresh publication acknowledgment as a necessary
pre-send condition; the fixture does not grant or resume that authority.

A replacement attached to the trusted original database needs only the original
deployment and commit key, not any CAS file, caller-supplied digest, or original
producer state. A bounded point lookup uses a read-only snapshot, matches the
database deployment, verifies the stored digest and canonical encoding, and
cross-checks the record against the requested key. No pin is unresolved (the
original publication could still be in flight); mismatch, invalid records and
SQL errors fail closed and are not treated as misses.

## Deployment-owned publication binding (internal contract)

The role-bound adapter is exercised on Unix PostgreSQL but is not selected by
installed commands. `allocate_original_publisher` takes a deployment-owned
endpoint and a fresh publisher name chosen by that owner. The original control
owner supplies the *acknowledged* native `Admission`, its already-chosen stable
commit key, and the exact envelope it prepares after obtaining the provisional
version.
None of these authority inputs comes from a task, provider request, recovery
selector, or caller-supplied pin. An issuer cannot use a deserialized admission
as proof of a fresh claim response.

Binding compares the full fence and stable commit with the canonical envelope.
Under existing native deployment, invocation and attempt locks it rechecks the
ordinary route, original invocation and exact live fence (including the worker
incarnation). It neither claims nor renews. In that transaction it creates a
fresh `NOLOGIN` role, grants its scoped permissions, inserts the immutable
binding of the role OID **and** name to the original deployment, attempt,
commit key and SHA-256 of the exact envelope, and only then enables `LOGIN`.
No existing role is adopted. One role, one scoped attempt and one scoped
commit can participate only once. It checks `fsync`, requires synchronous
COMMIT acknowledgment, and uses one absolute deadline through startup, native
checks and COMMIT. Unknown allocation stops the original send path even if
the allocation committed; do not reissue it.

The fixture preconfigures only a peer-authentication mapping, not the login.
Allocation grants `CONNECT`, schema `USAGE` and `EXECUTE` on `publish(bytea)`,
not table, schema-creation, helper-function, native, or role-grant privileges. The protected
function uses `session_user` to find the authorization, not a role, key, fence
or label supplied by the client. It checks length and the exact granted digest,
then shares the same bounded inventory decision as the privileged older fixture.
Neither task nor provider receives the publisher connection or credential. The
issuer rejects privileged or member roles; the deployment must also keep the
login dedicated and not broaden role grants, reassign credentials or reuse role
identities. The tested publisher uses synchronous COMMIT on a one-shot owned
connection, and no local or private-path CAS is involved.

The binding expires no later than the acknowledged lease used for issuance.
For a renewed lease, the trusted original caller supplies the confirmed window
returned with its staged upload. The issuer does not adopt the durable deadline
as evidence of acknowledgment. The native bind checks that the confirmed cutoff
is live and no later than the durable deadline under lock.
Publication checks the active deployment and checks that expiry *after* waiting
for the inventory lock. Cancellation after issuance does not revoke the already
authorized **metadata bytes** inside that window; it still removes native
completion authority, which inventory cannot confer. Only an original caller
with its own still-confirmed window could use a fresh publication ACK before
calling native acceptance. A timed-out/restarted caller must not publish again
or take a fresh send path. No public API can mint or spend these bindings.

In this dedicated single-deployment database, give an independently authenticated
trusted recovery reader only schema `USAGE` and `SELECT` on `deployment` (a
two-column identity view) and `pin`. Those reads expose this deployment's stored
envelopes, so do not grant them to tasks, providers, or a reader restricted to
another tenant. The reader can discover from the scoped commit key in a bounded
read-only snapshot with no native table privileges. Native receipt replay is a
**separate** authority with its existing constraints; the inventory reader role
does not itself attach a native receipt owner.

## Native replay, not acceptance

On an exact reopen, `replay()` supplies `&Completion` and `&ResultBundle`
to the existing `owned_control::Acceptance::replay_s3_bundle` on a separately
attached owner. The oracle compares native retained evidence and can return the
existing receipt; it cannot verify a fresh result or create a receipt. A receipt
miss can race the original COMMIT and is unresolved, not proof of rollback.
Neither a miss nor any record-read failure allows falling through to fresh
acceptance, launching a task, PUT/GET, retry, or inferring provider cleanup.
Recovery I/O can have its own bounded deadline but cannot extend the original
task or attempt cutoff or reactivate an old fence.

## Mapped replacement publisher lifecycle

The [mapped replacement fixture](provider-deadline.md#fresh-worker-consumes-an-accepted-ordinary-return-opt-in)
uses a launcher-assigned connected Unix socket pair to deliver one **mediated
publish** operation to the original native caller, not a reusable SQL login.
Only the deployment owner may authenticate as the fixture publisher. PostgreSQL
peer authentication matches mapped kernel identities: the owner sets up the
schemas and roles; the ordinary caller gets native data-plane SQL but no
inventory mutation, role administration or publisher access; the fresh
metadata caller selects a SQL role with inventory and native read grants plus
the column-level `UPDATE (singleton)` privilege needed for the native replay's
deployment row lock. The column can only hold `true`; the role cannot change
the deployment identity, active flag, inventory or acceptance. Successive
native callers share a trusted mapped UID and can choose their SQL role; this
is not OS isolation between those callers. The task and provider get neither
the database socket directory FD nor an endpoint of the owner exchange. No
password is created or handed off in this composition.

The port is preassigned to one trusted producer process, not a way to present a
serialized admission as proof of a claim or renewal. It takes one bounded
request with the original admission, confirmed window and canonical envelope;
the deployment owner chooses the publisher login and stable commit. It runs
the native live-fence allocation, then publishes as the independently authenticated
restricted role only after the allocation COMMIT is acknowledged. Startup, SQL
and local request/reply have explicit deadlines, clipped to the confirmed
window. Only a fresh acknowledged publication permits the original send path;
an unknown or late reply, malformed request or exact repeat never permits it.
No port or role is reused. The launcher preassigns one owner process, the
caller retains its publication reservation, and the owner does not recycle any
of its fixture connections as available backend capacity.

After an acknowledged allocation the owner uses a separately bounded retirement
transaction, even if the publication reply was lost. A fresh independently
provisioned deployment owner can use the same operation against the trusted
original database. It takes only the original namespace, incarnation, attempt
ID and stable commit key from trusted deployment control metadata. It does not
need the original process, producer's files, a live fence, a pin, its digest,
or the publisher login or credential.

The transaction locks the exact durable binding against publication and other
retirement requests. With the fixture's existing deployment-admin authority it
checks the recorded role OID **and** name against PostgreSQL, excluding role
DDL during the identity check and name-addressed `ALTER ROLE`. It sets
`NOLOGIN` and marks the binding retired in the same durable COMMIT. If both
records already show retirement, confirmation performs no second write. A
catalog mismatch or inconsistent state fails closed; a deadline or lost reply
does not confirm retirement. An existing session is not disconnected by
`NOLOGIN`, but it cannot publish against the retired binding. Neither retirement
nor discovery authorizes acceptance or repetition, proves backend cleanup,
releases capacity, cancels a native attempt, or deletes a binding, pin or
artifact.

For a publisher issued through this transaction, either no role and binding
commit, or the enabled role and exact binding commit together. Lost allocation
ACK does not affect that invariant. A missing binding can still race an in-flight
allocation COMMIT: it means no retirement decision, not proof of rollback or
permission to reissue. This does not recover externally provisioned unbound
roles. Do not sweep roles, infer ownership by name, or re-grant anything.
The mapped owner reports unknown on unacknowledged allocation; a fresh owner
can retire a visible exact binding. The disposable server is torn down on
fixture failure rather than recycling its resources.

## Blockers to installed wiring

Installed wiring still needs production principals/capabilities for the allocator
and independent retirement owner, including how the latter obtains trusted
original database and operation scope after owner loss. PostgreSQL roles are
cluster-wide; production must define exclusive role naming, privilege and
database access isolation, and retain exact role/binding identity across failure
and restore. The fixture uses deployment-admin catalog/DDL access and pre-mapped
Unix peers; a remote provisioner outside the database transaction would need
its own durable ownership-before-enable guarantee. Installed wiring also needs
production admission capacity and bounded authenticated remote transport.
A deployment row match is not authentication, and a writer with unrestricted
SQL access can bypass the adapter. The mapped role and one-process port policies
are disposable fixture policies rather than a general authorization model.
The bounded Unix exchange does not qualify remote TLS/authentication; installed
use must bound supported remote startup/exchanges or explicitly refuse those
endpoints. Aggregate admission, retention and restore must not collect unresolved
records or versions. The serial table lock and 64-slot lifetime quota are
fixture policies, not supported production sizing. No native acceptance change
or public activation is introduced. Do not send installed final acceptance on
the strength of these fixtures, a caller-private artifact root, a directory
scan, or a supplied hash.

## Focused evidence

Use disposable cached `postgres:16.4` (`16.4-1.pgdg120+2`, image ID
`sha256:e62fbf9d3e2b49816a32c400ed2dba83e3b361e6833e624024309c35d334b412`),
with `--pull never --network none`, a private Unix socket, empty
`listen_addresses`, `fsync=on`, and `synchronous_commit=on`. Use a **fresh**
database per ignored test (`$fresh_socket_dir` below):

```sh
cargo test -j 2 --offline --locked -p flow-cli --bin flow-local prepared_ordinary
cargo test -j 2 --offline --locked -p flow-store-postgres --features unix-control-test --lib owned_control
RUSTFLOW_TEST_PREPARED_INVENTORY_SOCKET_DIR="$fresh_socket_dir" timeout 30s \
  cargo test -j 2 --offline --locked -p flow-cli --bin flow-local \
  postgres_inventory_race_reopen_and_native_receipt -- --ignored
RUSTFLOW_TEST_PREPARED_INVENTORY_SOCKET_DIR="$fresh_socket_dir" timeout 30s \
  cargo test -j 2 --offline --locked -p flow-cli --bin flow-local \
  postgres_inventory_withheld_publication_ack_never_sends_acceptance -- --ignored
RUSTFLOW_TEST_PREPARED_INVENTORY_SOCKET_DIR="$fresh_socket_dir" timeout 30s \
  cargo test -j 2 --offline --locked -p flow-cli --bin flow-local \
  postgres_owned_claim_inventory_native_acceptance -- --ignored
RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR="$fresh_socket_dir" timeout 30s \
  cargo test -j 2 --offline --locked -p flow-store-postgres --features unix-control-test --lib \
  native_renewal_ack_then_retire_after_withheld_commit -- --ignored
RUSTFLOW_TEST_POSTGRES_OWNED_SOCKET_DIR="$fresh_socket_dir" timeout 30s \
  cargo test -j 2 --offline --locked -p flow-store-postgres --features unix-control-test --lib \
  exact_completion_ack_loss_and_lock_wait -- --ignored
```

Four CAS/record tests, the shared startup-without-ReadyForQuery test, and the
opt-in cases above passed. The PostgreSQL runs used separate disposable
tmpfs-backed instances, limited to one CPU and 320 MiB each.

For the role-bound cases use a fresh instance per case. Map the test runner's
kernel UID to the admin and listed fixture-only peer roles; use SCRAM, not
`trust`, for the unrelated logins:

```text
local all postgres,rf_publisher,inv_abandoned,inv_allocated,inv_allocation_replacement peer map=inventory_admin
local all all scram-sha-256
```

The server must resolve the runner UID to the system user in one
`pg_ident.conf` entry `inventory_admin RUNNER_SYSTEM_USER SQL_ROLE` per mapped
role. With the cached container, map the host UID in its passwd database if
necessary, and reload both auth files before any tests. The publishers and the
allocation-loss owners need no password; unrelated SCRAM test logins use
disposable secrets. The SQL setup is skipped by normal tests. Run separately
against each fresh socket:

```sh
case=postgres_inventory_reconcile_retirement_ack_loss
# Or postgres_inventory_operation_bound_roles[_lost_ack].
# Or postgres_inventory_allocation_lost_before_commit / _lost_after_commit.
RUSTFLOW_TEST_PREPARED_INVENTORY_SOCKET_DIR="$fresh_socket_dir" timeout 30s \
  cargo test -j 2 --offline --locked -p flow-cli --bin flow-local \
  "runner::recovery::prepared_ordinary::inventory::tests::$case" -- --ignored --exact
```

The operation-bound cases verify a real acknowledged claim, refusal of worker
substitution and rebinding, rejection of commit/deployment/version changes with
the real publisher login, and denial for the read-only, task, provider and
unbound logins at the relevant SQL boundaries.
The read-only role sees the original bytes after publication. In the ACK-loss
case it sees them while the real COMMIT and idle ReadyForQuery are withheld;
the publisher retires at its cutoff before relay release and never sends
acceptance. Exact repeat supplies no send authority. There is one attempt,
one binding and one pin, with no native acceptance or outbox row in either
case. The real native cancellation check refuses further grants under the old
fence without erasing discovery. The SQL cases also reject a claimed cutoff
beyond the durable deadline, verify that `NOLOGIN` denies a new connection, and
use a preexisting publisher session to distinguish a live session from a retired
binding. Neither role-bound case performs provider I/O.

The retirement case passes on cached PostgreSQL 16.4 (`server_version_num=160004`)
with the peer/SCRAM setup above. It exercises a non-default publisher login and
a separately provisioned PostgreSQL deployment-admin login. Before retirement an
established publisher session can publish the exact envelope in a rolled-back
probe. Pre-binding and wrong-incarnation/attempt/commit lookups refuse action.
The relay withholds the real retirement COMMIT response and idle ReadyForQuery;
the original owner reports unacknowledged and closes its local connection.
The fresh owner confirms `AlreadyRetired` from scope and durable metadata alone.
Fresh publisher login fails and the previously established session still runs
SQL but cannot publish the same envelope. An unrelated unbound login remains
enabled. One retired binding and one native attempt remain, with no pin, native
acceptance or outbox row. This is a post-COMMIT retirement reply-loss test, not
an owner process crash or a production provisioning test.

The allocation-loss cases use the same cached PostgreSQL 16.4 with peer
authentication and no passwords. Before COMMIT, the relay withholds the final
`ALTER ROLE` response and in-transaction ReadyForQuery. A separate connection
sees neither role nor binding. Once the bounded owner closes, a catalog lock
synchronizes with rollback and both are still absent. Exact retirement reports
no binding. After COMMIT, the relay withholds the actual allocation reply and
idle ReadyForQuery; a separate connection sees both the enabled role and its
exact binding. After the original connection is gone, a different deployment
principal retires it using only original scope. Fresh publisher startup fails
in both cases; the unrelated role stays enabled. Neither case publishes a pin,
accepts a result, or emits an outbox event. These tests simulate owner loss by
closing the bounded exchange, not by crashing PostgreSQL or qualifying restore.

The race observes both competing publishers waiting on a real PostgreSQL lock.
The reader misses the uncommitted pin, then reopens the winner; exact repeat
acknowledges metadata and the differing version conflicts. A pin without a
receipt is unresolved. After the original caller accepts, fresh connections
replay the exact receipt with no provider access. Lock timeouts are errors,
not misses; digest, scope and native-evidence mismatches fail closed. The quota
rejects a new pin but still allows an exact repeat; the test ends with one
native attempt, receipt and outbox row. Original acceptance uses a stub
versioned reader; its returned receipt is discarded, not faulted at COMMIT.

The lost-publication-ACK case withholds the real inventory COMMIT and idle
ReadyForQuery at a Unix relay. A fresh read-only connection sees the exact
committed pin, but the producer returns unacknowledged at its 900 ms cutoff
and the relay observes socket EOF before release. No late success is delivered.
The guard never calls final acceptance, including on exact repeat; discovery
miss/hit and native receipt miss do not reach a fresh write or provider port.
The database retains one pin and one native attempt, with zero acceptance or
outbox rows. This faults **publication**, not native acceptance, and does not
qualify crash/power loss, installed authentication, cross-host recovery,
restore activation, or real provider I/O.

The positive SQL composition uses a one-shot owned native claim, a separate
bounded pre-send publisher, and a separate owned native acceptance connection.
An independent reader reopens the exact pin while the native receipt is still
absent. Only a fresh publication ACK allows the original caller to send. The
fixture verifies one attempt, pin, receipt and outbox row, and the exact native
bundle. Acceptance uses one stub exact-version GET and no PUT; inventory does
no artifact I/O.

The [role-separated replacement fixture](provider-deadline.md#fresh-worker-consumes-an-accepted-ordinary-return-opt-in)
also composes these boundaries with one native producer claim, an ordinary
leased Python body, and a supervised offline versioned PUT. Its publisher uses
the exact provisional result under the original confirmed window. Only a fresh
publication ACK allows the existing native acceptance to verify the version
with one GET and send final acceptance. After the native COMMIT reply is lost,
the launcher reaps the producer and removes its entire attempt directory. A
fresh mapped native caller gets only the trusted fixture database binding; it
discovers by the original namespace, incarnation and stable commit key, and
passes the decoded envelope to native receipt replay. It has neither provider
nor task transport. A separate fresh worker then claims its own downstream task
and consumes the pinned version from native predecessor evidence.

The same fixture can withhold publication's COMMIT reply instead. After the
producer exits, the new caller finds the exact pin but no native receipt. There
is one retained attempt and pin, one provisional PUT, no verification GET, no
acceptance or outbox event, and no repeat or downstream launch. The SQL-only
lost-publication test above additionally checks a discovery miss before publish,
discovery before relay release, and refusal to send on an exact publication
repeat. These fixture results do not qualify installed authentication, remote
endpoints, backend cleanup, or durable capacity recovery.
