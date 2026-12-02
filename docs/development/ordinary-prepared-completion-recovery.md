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

The test adapter installs the metadata (not the returned payload) through the
existing `LocalArtifacts::restore_exact`. It reuses the CAS's bounded exact
verification, no-replacement installation and sync steps. Its local
`ArtifactRef` identifies the **record**, not the versioned result inside it.
An exact reinstall is idempotent; corruption is not repaired by overwriting.
Passing a CAS configured for a different workspace is refused before writing.

The intended pre-send boundary requires both durable bytes and a durably retained,
authenticated operation-to-record pin **before** asking native acceptance to
decide. A CAS install alone does not satisfy that boundary. A fresh caller given
the configured store, original deployment and commit, and the trusted pin can
reopen the record without any producer-attempt state. `Ok(None)` means the pinned
bytes are unavailable; malformed bytes, a mismatched operation, failed integrity
checks and other read errors are not exact. A digest establishes integrity
relative to a trusted pin, not provenance for arbitrary supplied pins.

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

## Blocker to wiring the pre-send boundary

The shared path does not yet provision trusted recovery inventory/storage that
can publish a single immutable pin per original `(deployment, commit)` and let
an authorized replacement caller discover it after the lost acknowledgement.
The production owner must select that storage and publication boundary, including
who authenticates writers/readers, cross-host availability or explicit refusal,
aggregate limits, and protection from collection while an operation is unresolved.
Do not use a process-local map, the worker's artifact root, a directory scan, or a
caller-supplied hash as this inventory. Do not send final acceptance on the
strength of this fixture alone. No production spool, discovery, GC, restore
activation or repeat policy is introduced here.

The focused offline tests exercise exact CAS reopen with fresh handles, missing
and corrupted records, wrong operation/incarnation, immutable reinstall and
bounded canonical admission. They type-check the existing native replay seam;
they do not open a PostgreSQL or provider connection or qualify crash/power-loss,
cross-host inventory or a lost-COMMIT end-to-end journey.
