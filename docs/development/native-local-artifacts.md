# Native local artifact storage (R32-M1-03 slice)

`flow_store::native_artifacts::LocalArtifacts` installs and reads managed local
bytes without a SQLite connection, candidate profile, or workspace owner lock.
It implements the local [artifact reference](artifact-references.md) format for
native use. A reference identifies bytes; it is not a result, materialization,
retention pin, visibility decision, or read permission.

## Provisioning and trust boundary

- Supply an already durably provisioned absolute root on a local filesystem.
  It and the workspace subdirectory must be owned by the effective user with
  mode `0700`. `initialize` provisions `<root>/<workspace-id>`; `open` requires
  that namespace to exist. The deployment supplies a trusted root and stable
  workspace binding. It must keep the root and its ancestors stable, isolate
  the CAS from untrusted producers, and not rename or mutate installed content
  behind the API. Unix permissions do not protect against the same UID or root.
- Root selection disallows symlink traversal; workspace and object lookups are
  directory-descriptor-relative and refuse symlinks and descendant mount
  crossings. Only validated workspace IDs and derived `blob-<digest hex>`
  filenames are used. Installed entries must be regular, single-link files
  owned by the effective user with mode `0400`. Special files are rejected
  before opening them for I/O.
- This implementation uses Linux `openat2`, `O_TMPFILE`, procfs descriptor
  operations, and file/directory sync. Unsupported operations fail closed
  with `UNSUPPORTED_ARTIFACT_FILESYSTEM`; there is no hostname,
  filesystem-magic allowlist for the content root, or SQLite-build pin.
  Network, FUSE and FAT-family filesystems are refused, as listed in the
  [storage capabilities](../runbooks/storage.md#storage-capabilities). tmpfs
  and ramfs are admitted; their content lasts only as long as the mount. No
  check attests that a mount is durable: provide persistent local storage
  where the content must outlive the job. Crash behavior across filesystems
  is not qualified by the tests. Do not pass credentials or signed URLs as
  artifact data. No error reports source paths, source errors, or payload bytes.

## Staging, durability, and reads

`install` consumes a caller-supplied reader using a byte limit and deadline.
An unnamed same-filesystem inode receives the bytes; the digest and count are
computed, read back, and verified. The installer seals permissions and syncs
the inode before linking it under the digest name, with no replacement. If an
entry already exists, the installer verifies its exact contents before reuse.
Both paths sync the installed file, workspace directory, and root before
acknowledging a reference. Errors after link can leave an unreferenced object.
Neither the final filename's existence nor read success implies the installer
acknowledged durability: a concurrent reader could see a link before sync.

`restore_exact` takes a trusted retained local reference and an operator-supplied
byte slice. Before staging, it checks the backend and workspace, the explicit
byte limit, and the exact length and SHA-256. It passes the same bytes to
`install`: a missing entry can be restored, an exact existing entry is reused,
and a corrupt or unsafe entry is not replaced. This does not select a receipt,
write SQL, or authorize execution or recovery transitions.

The local preview restore commands (`rflow artifact-restore` and
`rflow artifact-restore-materialization` on a local preview database, and
`rflow capture repair-landing`) read the backup as a regular file of the exact
retained length and pass it to `restore_exact` with no wall-clock deadline:
the byte limit bounds their work, and a deadline could not interrupt a
blocking read or sync, only refuse a restore that a slow sync on a loaded host
had already completed. The same holds for the other local preview artifact
I/O that holds no lease or fence: the capture workspace `fetch` and
`freshness-event-time` reads, the hold copies of an attested event-time
`poll`, and the retained-input reads of linked rerun and
resume preflight. Each is bounded by its byte limit only; dispatch stages and
verifies again under its own budget. The single-shot local commands that hold
a native claim use the same unbounded local deadline
(`native_artifacts::unbounded_deadline`) for their CAS steps: inbox capture
and delivery (plain, grouped and ordered), the ordinary orders capture and its
landing report, linked capture rerun, catalog sensor acceptance, scheduled
orders batches, the local text check and the daily backfill stage and apply.
Their claim's native fence, not a local instant, decides whether a late
completion is accepted; a fixed five- or thirty-second local deadline only
refused verified inputs and installs that a loaded host had already finished,
or reported a deliverable input as not admitted. A refusal keeps the stable message and appends the
failed check's code: a missing backup is `ARTIFACT_BACKUP_UNAVAILABLE`, a
special or wrong-length one `ARTIFACT_BACKUP_MISMATCH`, wrong bytes
`ARTIFACT_DIGEST_MISMATCH` and a corrupt occupied entry
`ARTIFACT_OBJECT_COLLISION`. Store-level artifact refusals of other local
commands append the native code the same way.

`read_verified` checks workspace, backend, size and SHA-256 through EOF and
rechecks the inode/entry. It returns the exact verified bytes, not a path or
handle to reopen. Its explicit byte limit also bounds the returned buffer; this
slice has no large-result streaming consumption API. Deadlines are checked
around work but cannot interrupt a blocking syscall or caller-supplied reader.

The [SQLite ordinary-result command](result-bundles.md) checks durability before
binding the exact reference to the receipt. Keep artifact I/O outside that
transaction and leave the CAS free from collection. This module does not
implement GC or claim an atomic commit across SQL and files.

The focused tests race two independent handles through equal installation and
have two fresh processes read the serialized reference after the installers
close. They also cover unnamed staging, bounded rejection, corrupt existing
bytes, nonreplacement, and malformed or unsafe addresses. They do not simulate
power loss or exercise GC.

The composed SQLite test forces a deferred commit failure after the reference,
receipt and event have been written, checks that none are visible while the
installed bytes remain readable, then accepts the same proposal with the valid
fence. A fresh CAS handle reads and verifies bytes using the retained reference.
