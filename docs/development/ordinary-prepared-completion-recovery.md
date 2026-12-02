# Ordinary shared prepared-completion recovery (internal)

This is a slice of R32-M3-03 / R32-P03. It covers one ordinary successful
versioned shared return, not general result bundles or a new completion command.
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

## Blockers to installed wiring

The fixture trusts connections to a disposable database. A deployment row
match is not caller authentication, and a writer with unrestricted SQL access
can bypass the adapter. Installed use still needs trusted endpoint provisioning
and writer/reader authentication and privileges, including binding the original
producer's publication to the exact live operation rather than letting a worker
pre-pin an arbitrary commit key. The bounded owned exchange is Unix-only
fixture plumbing, not a supported remote connection or an installed authority
boundary. Installed use still needs cross-host availability with bounded
authenticated startup and refusal/retirement on ambiguous publication (or
explicit refusal of unsupported endpoints), and aggregate
admission/retention and restore rules that do not collect unresolved records or
versions. The serial table lock and 64-slot lifetime quota are fixture policies,
not supported production sizing. No public path or native acceptance change is
introduced. Do not send installed final acceptance on the strength of this
fixture, a caller-private artifact root, a directory scan, or a supplied hash.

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
