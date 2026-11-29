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
  operations, and file/directory sync. Unsupported operations fail closed;
  there is no hostname, filesystem-magic allowlist for the content root, or
  SQLite-build pin. Known volatile mounts (tmpfs and ramfs) are refused. This
  does not attest that a mount is durable: provide persistent local storage.
  Network filesystems and crash behavior across filesystems are not qualified
  by the tests. Do not pass credentials or signed URLs as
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

`read_verified` checks workspace, backend, size and SHA-256 through EOF and
rechecks the inode/entry. It returns the exact verified bytes, not a path or
handle to reopen. Its explicit byte limit also bounds the returned buffer; this
slice has no large-result streaming consumption API. Deadlines are checked
around work but cannot interrupt a blocking syscall or caller-supplied reader.

The future metadata writer must use a durably installed reference, protect it
against collection during validation, and bind it to the exact accepted
[result bundle](result-bundles.md) in the native acceptance transaction. Keep
artifact I/O outside that transaction. This module does not implement metadata
acceptance or GC and does not claim an atomic commit across SQL and files.

The focused tests race two independent handles through equal installation and
have two fresh processes read the serialized reference after the installers
close. They also cover unnamed staging, bounded rejection, corrupt existing
bytes, nonreplacement, and malformed or unsafe addresses. They do not simulate
power loss or exercise publication/GC.

The composed SQLite test `installed_bytes_do_not_publish_a_rejected_outcome`
installs exact bytes, submits a stale fenced proposal digest, and checks that a
fresh connection sees no receipt or completion event although the file remains
readable. The valid fence then accepts the digest. The transaction does not yet
retain or validate the bundle's artifact references.
