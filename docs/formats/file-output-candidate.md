> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Opaque argv file-output commit — LF-T007 candidate

The native managed-blob layer now returns an opaque InstalledBlob capability
after final verification/file sync/no-replace install/directory sync. The prior
JSON orphan report remains data; it cannot be deserialized into install authority.
InstalledBlob holds the actual root/file identity and owner/launch/digest/count.
Metadata commit rechecks the capability, current entry and complete file bytes.

Before staging/execution, the owner binds a durable FileOutputIntent to its
existing launch and exact launch-request digest, fixed output name `result`,
expected bytes/digest and explicit opaque codec/version contract. Labels must
start `opaque.`; schema_id is null. No built-in JSON/schema/custom serializer
semantics are claimed or executed by this narrow file pilot. The existing Result
record shape is unchanged: codec, codec_version, schema_id, value=null,
blob_digest and byte_count enter the registered `result` content identity.

The fenced metadata transaction atomically inserts/reuses the immutable Result
record, appends a separate AVAILABLE_VERIFIED-at-commit observation, commits the
output receipt and updates read-cut projections. It does not advance the accepted
candidate/head or publish. Provenance binds the argv launch/local-exit receipt;
workflow task/run/attempt lineage remains ARGV_LAUNCH_ONLY. Checks are NOT_RUN and
reuse eligibility is NOT_EVALUATED. Output commit is not workflow acceptance.

The early intent occupies the existing command namespace and one pending-output
slot. Fresh owners, new launches and runtime admission reject unfinished outputs
with OUTPUT_RECOVERY_REQUIRED; no blind producer rerun is allowed. A committed
matching intent replays its original immutable receipt without opening producer
code or requiring Python. Changed requests collide. Replay reports historical
commit observations, not current content availability; passive inspection verifies
current bytes and fails on missing/corrupt content without rewriting history.
Deleted/inconsistent projections cannot silently become an absent intent.

Snapshot reads use their captured cut and original lifetime. An old cut does not
see a later output. Native readers validate bounded request/fact/receipt/record
sizes, canonical bytes, digests, identity, ownership and sequence joins; these
checks do not establish authenticity against coordinated same-user rewriting.

The internal schema adds file_outputs and a fact index; its exact schema digest
changes. Old candidate workspaces reject UNSUPPORTED_STORE_SCHEMA. There is no
migration, compatibility shim or baseline resealing. Rebuild/retest current
source: earlier receipts remain bound to their own source/schema/profile.

Controls include real owner death before/after commit, no producer reexecution on
lost ACK, actual WAL-growth denial with RLIMIT_FSIZE, stale owner, changed installed
bytes, old cut and codec-sensitive ResultId. The failed trigger-based stimulus is
not used to fake a write failure: the selected SQLite connection intentionally
disables trigger execution. Aggregate producer quota, native 5 GiB/full resource
accounting, complete sync/install/disk-full/crash sweeps, pending-output recovery,
availability incident/quarantine facts and whole Q04/Q15/PB-14 remain ahead.

The [finite producer-limit extension](producer-file-limit-candidate.md) now binds
an exact per-file maximum to the launch digest and both output-intent/commit
facts. The trusted gate applies and reads back soft/hard RLIMIT_FSIZE before
target spawn and acknowledges it privately. Managed output preparation rejects a
missing/different bound. Bound-contract v2 changes the internal schema digest;
earlier unbounded records are not silently reclassified. This covers per-file
growth only, not aggregate staging space or general hard resource profiles.

The [durability syscall controls](durability-syscall-controls.md) now exercise
native EIO file-sync/directory-sync and ENOSPC no-replace-install rejection,
with an observed successful-order control and fail-closed observer-stop control.
These process-level injected errors do not qualify actual device exhaustion or
power loss. Historical native 5 GiB commit/reopen evidence remains bound to the
producer-limit successor source; full resource accounting remains open.
