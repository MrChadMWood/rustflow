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

One finite invocation confirms one selected digest. Preview holds the shared
content guard, validates the retained roots at its metadata cut, reports reasons
and lost capabilities, and changes no content. Apply takes the existing writer
and exclusive content lock, authenticates/rechecks current roots and exact file
identity, and rejects stale previews. It commits `DELETING` before unlink,
synchronizes the directory, and then commits `ERASED`. A restarted ordinary
writer refuses pending deletion; explicit recovery requires the original
confirmation. Failing unlink or sync never restores availability.

Operator pins select a blob, acceptance event, candidate, or workflow. Explicit
unpin removes only the additive operator pin, never required current/active or
native-history dependencies. The native structurally shared publication map is
validated completely; a page or a hit is insufficient. No legacy whole-map
expansion or second metadata writer is introduced.

The implemented physical scope is managed `blob-<sha256>` files. Source captures,
metadata, stage quarantine, logs, exports and backups are not deletion targets.
Captured sources needed by native construction/history/permission remain intact;
the byte-requiring proofs are unchanged. A terminal keyed workflow may retain
file outputs because cold native expansion proofs still require those bytes.
Unsupported root shapes and failed/incomplete proof return errors, never an
unreachable verdict. RESOURCE_LIMIT means UNKNOWN and no deletion authorization.

CLI (all commands additionally require `--workspace`, `--profile`, and the
existing candidate-profile flag where applicable):

* `cleanup preview sha256:…` returns a typed preview and confirmation digest.
* Save the preview **data object**, then `cleanup apply preview.json --confirm sha256:…`.
* After interruption: `cleanup resume sha256:… --confirm <original-confirmation>`.
* `cleanup availability sha256:…` distinguishes current state from producer history.
* `cleanup pin-preview root.json`; then `cleanup pin root.json --confirm …` or
  `cleanup unpin root.json --confirm …`. Example root:
  `{"kind":"acceptance","id":"acceptance:r128:…"}`.

Same-digest reinstallation requires fresh native byte verification and a new
availability fact; it does not erase prior deletion history. This is managed
logical deletion, not secure erasure. Exports, backups, external stores, user
copies, filesystem snapshots and device copies may retain the bytes.

Implementation and focused controls are not Q05/Q23, LF-T027, LF-DX025 or release
qualification. Default activation stays held pending composed validation and
independent review. Detailed limits and actual executed evidence belong in the
owned implementation result packet.
