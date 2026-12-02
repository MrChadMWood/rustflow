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
acknowledged. SQL/transport failure is unacknowledged, not inferred rollback;
the dedicated publisher connection is discarded. Neither a discovery hit nor an
exact repeat authorizes sending final acceptance. Only the original, still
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
pre-pin an arbitrary commit key. The fixture's SQL statement/lock/idle limits
are not a client wall-clock bound on startup, I/O, COMMIT or lost acknowledgment.
Installed use needs a bounded owned exchange and refusal/retirement on ambiguous
publication, cross-host availability or explicit refusal, and aggregate
admission/retention and restore rules that do not collect unresolved records or
versions. The serial table lock and 64-slot lifetime quota are fixture policies,
not supported production sizing. No public path or native acceptance change is
introduced. Do not send installed final acceptance on the strength of this
fixture, a caller-private artifact root, a directory scan, or a supplied hash.

## Focused evidence

The offline `prepared_ordinary` filter passed four CAS/record tests. The opt-in
`postgres_inventory_race_reopen_and_native_receipt` test passed on disposable
cached `postgres:16.4` (`16.4-1.pgdg120+2`, image ID
`sha256:e62fbf9d3e2b49816a32c400ed2dba83e3b361e6833e624024309c35d334b412`),
with `--pull never --network none`, a private Unix socket, empty
`listen_addresses`, `fsync=on`, and `synchronous_commit=on`:

```sh
cargo test -j 4 --offline --locked -p flow-cli --bin flow-local prepared_ordinary
RUSTFLOW_TEST_PREPARED_INVENTORY_SOCKET_DIR="$fresh_socket_dir" timeout 30s \
  cargo test -j 4 --offline --locked -p flow-cli --bin flow-local \
  postgres_inventory_race_reopen_and_native_receipt -- --ignored
```

Both competing publishers were observed waiting on a real PostgreSQL lock.
The reader missed the uncommitted pin, then reopened the winner; exact repeat
acknowledged metadata and the differing version conflicted. A pin without a
receipt was unresolved. After the original caller accepted, fresh connections
replayed the exact receipt with no provider access. Lock timeouts returned
errors rather than misses; digest, scope and native-evidence mismatches failed
closed. The quota rejected a new pin but still allowed an exact repeat; the
test ended with one native attempt, receipt and outbox row. The test uses a
stub versioned reader for original acceptance and discards the returned receipt;
it does not inject lost COMMIT I/O or qualify crash/power loss, installed
authentication, cross-host recovery, restore activation or real provider I/O.
