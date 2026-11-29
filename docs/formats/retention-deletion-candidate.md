> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Managed blob retention/deletion candidate

Required semantic contract: `managed-blob-retention-deletion:1`. The default
initializer does **not** declare it. Old manifests remain readable; they cannot
use this deletion writer. An older reader that does not understand the required
contract must refuse the successor. No header rewrite or migration is provided.

The native installation path records a verified inode/byte observation only after
native final hashing, file synchronization, durable installation and final path
identity verification. Immutable `RETENTION_BLOB_STATE` facts and independently
checked `retention-v1` versioned projections describe current availability.
Historical task output `AVAILABLE_VERIFIED` observations remain immutable.

The passive ordinary-workflow archive format has no retention-history decoder.
Native export accepts installation-only availability history, but explicitly
refuses `UNSUPPORTED_ARCHIVE_SCOPE` for pins, any deletion history at the saved
cut (including after reinstallation), or unknown retention meanings. This
conservative workspace-level restriction also applies when payloads are omitted;
it never strips loss history or rewrites producer observations. Independent
fact/projection inventory is checked under the existing finite read operation.
Every historical version at or before the saved cut is discovered from both
facts and projection start sequences, including superseded installations and
deletions. Each requires its exact fact kind/entity/sequence and native matching
projection body/interval; an earlier valid pair cannot substitute. Missing
versions are `CORRUPT_STORE` before known deletion history is classified as
unsupported. Versions after the saved cut do not change that cut's inventory.

One finite invocation confirms one selected digest. Preview holds the shared
content guard, validates the retained roots at its metadata cut, reports reasons
and lost capabilities, and changes no content. Apply takes the existing writer
and exclusive content lock, authenticates/rechecks current roots and exact file
identity, and rejects stale previews. It commits `DELETING` before unlink,
synchronizes the directory, and then commits `ERASED`. A restarted ordinary
writer and native execution/observation recovery acquisitions refuse pending deletion;
explicit deletion recovery requires the original
confirmation. Failing unlink or sync never restores availability.

Operator pins select a blob, acceptance event, candidate, or workflow. Explicit
unpin removes only the additive operator pin, never required current/active or
native-history dependencies. A typed action preview binds workspace, incarnation,
profile, root, PIN versus UNPIN, exact current cut, prior pin version/state,
capability loss and (for blobs) installation identity. The root hash remains an
entity key, not a confirmation. The writer rederives the entire plan under its
owner/content locks before any owner or pin mutation; caller-computed seals do
not substitute for that proof. Preview is passive. Any intervening metadata
change requires a fresh preview. Unpin discloses loss of operator retention and
possible future inspection/replay/reuse loss, not immediate payload erasure.
`prior_version` and `file` are required members even when their value is JSON
null. Omission is rejected by the native decoder before writer acquisition;
numeric zero is not an absent prior version.

Scoped effect observers are validated at each role's own evidence cut, including
ordinary execution without a retained proposal and later observations after
retained publication. Observer identity does not grant execution or publication
eligibility. The separate retained-publication predecessor proof remains strict;
historical completion authority uses its stored evidence cut. A completed,
resolved task's old proposal is not by itself a perpetual payload root.
The native structurally shared publication map is
validated completely; a page or a hit is insufficient. No legacy whole-map
expansion or second metadata writer is introduced.

The implemented physical scope is managed `blob-<sha256>` files. Source captures,
metadata, stage quarantine, logs, exports and backups are not deletion targets.
Captured sources needed by native construction/history/permission remain intact;
the byte-requiring proofs are unchanged. A terminal keyed workflow may retain
file outputs because cold native expansion proofs still require those bytes.
Family/collection-shaped receipts and provenance are not scalar Result edges;
unsupported shapes, including empty family outputs, explicitly refuse retention
authorization rather than yielding an empty closure.
Unsupported root shapes and failed/incomplete proof return errors, never an
unreachable verdict. RESOURCE_LIMIT means UNKNOWN and no deletion authorization.

Publication retention follows the exact materialization producer, including
transitive managed-file inputs behind published JSON. It authenticates the
accepted chain, complete radix roots, pending candidates, active workflow
baselines, admissions, effects/proposals and additive operator roots. The
invocation-local result closure table is bound to the existing operation,
connection, profile and unchanged metadata. It cannot survive an operation or
authorize a write. Historical producer proofs and current inode availability are
checked separately. The deletion handle keeps a single meter and a stable-address
connection across confirmation, unlink, synchronization and tombstone completion.

Native terminal-task verification is reused without assembling an inspection
report. Root inventories stream under the shared SQLite meter and explicit row
caps. A checked ancestry list avoids replaying every accepted prefix. These are
read-only proof reuse within one guarded cut, not durable reachability indexes.

The capture composition seam protects the entire exact prepared root/archive,
including registry, builder/task and validator modules. Diagnostic registry,
YAML and module source bytes remain available whenever their native proofs need
them. No construction receipt, `map_sources` proof or execution permission can
be obtained from metadata-only availability. Source IDs remain the existing
native IDs; this candidate adds no blueprint API or source-erasure shortcut.

Important refusals include `CONTENT_PROTECTED`, `STALE_RETENTION_PREVIEW`,
`RETENTION_WORKSPACE_MISMATCH`, `CONTENT_ROOT_UNAVAILABLE`,
`ARTIFACT_INSTALL_REPLACED`, `DELETION_PENDING`, and `RESOURCE_LIMIT`.
Corrupt or missing immutable/index evidence refuses rather than dropping a root.
Inspect current availability after a failed apply; if it is `DELETING`, retain
the original confirmation and explicitly resume. Replacement-file refusal needs
operator investigation; recovery never deletes an adopted replacement inode.

CLI (all commands additionally require `--workspace`, `--profile`, and the
existing candidate-profile flag where applicable):

* `cleanup preview sha256:…` returns a typed preview and confirmation digest.
* Save the preview **data object**, then `cleanup apply preview.json --confirm sha256:…`.
* After interruption: `cleanup resume sha256:… --confirm <original-confirmation>`.
* `cleanup availability sha256:…` distinguishes current state from producer history.
* `cleanup pin-preview root.json`; save the **data object** as `pin-plan.json`, then
  `cleanup pin pin-plan.json --confirm …`.
* Independently obtain `cleanup unpin-preview root.json`; save its **data object**
  as `unpin-plan.json`, then `cleanup unpin unpin-plan.json --confirm …`.
  A pin token cannot confirm unpin, or a later re-pin. Example root:
  `{"kind":"acceptance","id":"acceptance:r128:…"}`.

Same-digest reinstallation requires fresh native byte verification and a new
availability fact; it does not erase prior deletion history. This is managed
logical deletion, not secure erasure. Exports, backups, external stores, user
copies, filesystem snapshots and device copies may retain the bytes.

Implementation and focused controls are not Q05/Q23, LF-T027, LF-DX025 or release
qualification. Default activation stays held pending composed validation and
independent review. Detailed limits and actual executed evidence belong in the
owned implementation result packet.
