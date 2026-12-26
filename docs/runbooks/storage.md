> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native workspace storage — Linux candidate

This guide covers private initialization, one metadata owner, immutable record
registration, and passive metadata snapshots. Admission, execution, and
publication are distinct operations. The example uses the candidate storage
profile; it does not qualify arbitrary recovery or a production default.

## Storage capabilities

The store admits a directory by the capabilities it needs, not by machine,
architecture or filesystem identity. It runs on x86-64 and ARM64 Linux. A
workspace, a local artifact store (CAS) and an archive/report destination need
a local filesystem that provides:

- `openat`/`openat2` with no-follow resolution, and `/proc/self/fd` (procfs);
- `renameat2` with `RENAME_NOREPLACE` for immutable installs;
- `O_TMPFILE` and `linkat` for the CAS;
- `fsync` of files and directories, POSIX owner and mode bits, hard links;
- `flock`, and the shared memory and POSIX locks that SQLite WAL uses;
- enough free space for each operation's reservation (`RESOURCE_LIMIT`).

| Filesystem | Status |
|---|---|
| btrfs | verified on x86-64: native store tests and the mapping, mixed-partition, dynamic-membership and S3-observation installed journeys |
| tmpfs | verified on x86-64: native store tests and the same four installed journeys, with scratch on a container tmpfs; verified on ARM64: the mapping journey under QEMU user-mode emulation. Content lasts only as long as the mount |
| overlayfs (container root) | verified on x86-64: the same four installed journeys in a container whose overlayfs root holds the store |
| ext4 | verified on x86-64: the mapping, mixed-partition, dynamic-membership, scheduled re-entry and tutorial installed journeys with scratch on a loop-mounted ext4 image |
| xfs, f2fs, zfs and other local filesystems | admitted, not verified |
| NFS, SMB/CIFS, FUSE (sshfs, s3fs, gcsfuse, mountpoint-s3, fuse2fs), 9p, Ceph, AFS, Coda, NCP, Lustre, GPFS | refused: `UNSUPPORTED_FILESYSTEM` (CAS: `UNSUPPORTED_ARTIFACT_FILESYSTEM`) |
| vfat, exFAT, NTFS | refused: no per-file owner, mode or link semantics |

SQLite documents WAL as unsafe on network filesystems: its `-shm` index needs
memory and locks shared by every process that opens the database. Use
PostgreSQL for coordination across hosts; copying the SQLite files to a share
or to object storage does not make a multi-host database.

An operation that the filesystem lacks also refuses at its own syscall: a
`RENAME_NOREPLACE` or `O_TMPFILE` that returns `EINVAL`, `EOPNOTSUPP` or
`ENOSYS` reports `UNSUPPORTED_FILESYSTEM` (CAS: `UNSUPPORTED_ARTIFACT_FILESYSTEM`),
never a silent fallback. overlayfs provides `O_TMPFILE` from Linux 6.6. An
archive destination must be on the same filesystem as its private anchor
directory. None of this attests power-loss durability of a device; tmpfs and
ramfs content is lost with the mount, and a reference to lost bytes fails on
read rather than returning other content. Cluster filesystems such as OCFS2
and GFS2 are not refused and not verified.

## Commands

On the prepared host described in the [local quickstart](local-candidate-quickstart.md):

```sh
CARGO_HOME="$PWD/.cargo-home" cargo build --locked --offline -p flow-cli
target/debug/rflow init --workspace "$PWD/target/demo-workspace" --profile profiles/candidates/storage-linux.json --candidate-profile --intent command:r128:11111111111111111111111111111111 --json
target/debug/rflow inspect --workspace "$PWD/target/demo-workspace" --profile profiles/candidates/storage-linux.json --candidate-profile --json
```

The fixed intent above is for a disposable demonstration. Choose a fresh
command intent for a new request; retry the **same intent and semantic arguments**
after a lost reply. The init command-result ID equals that explicit intent.
The retained receipt describes its original commit; current generation/cut
comes from inspection. A different init intent cannot replace an existing
workspace. Changed arguments under the same intent are `INTENT_COLLISION`.

The workspace path's parent must exist. Only the last directory is created,
with mode 0700; existing workspace directories must have the same private mode
and current UID. Managed files are mode 0600, regular, singly linked and opened
without following links. No broad chmod, cleanup of an existing user tree or
parent-directory creation is implicit.

### SQLite lock-safe file inspection

Database/WAL/SHM path checks use directory-relative `fstatat` with no-follow
semantics and retain regular-file, single-link, UID and 0600-mode requirements.
They must not open and close these inodes outside SQLite while a connection can
be live: on POSIX, closing another descriptor for the same inode releases that
process's record locks, including SQLite's SHM deadman lock. A different reader
may then remove sidecars still used by a live writer, losing access to later WAL
commits. Raw `Root::open_file` access to these three names is refused.

WAL capacity inspection uses the same metadata-only path. Initialization creates
and syncs a new database exclusively before SQLite opens it; an existing inode is
inspected, not reopened for a raw sync. SQLite's VFS owns all subsequent database
and sidecar descriptor lifetimes. No-follow metadata inspection does not establish
a qualified concurrent path-replacement-resistant VFS or general platform support.

The tested interaction holds a snapshot while another reader opens and closes
against a live writer, then confirms committed data survives writer loss while
the earlier snapshot stays cut-bound. This is not a power-loss or platform-wide
durability guarantee.

## Durable order and ownership

1. Check exact linked SQLite source, version and functional compile options
   against `contracts/sqlite-build.json` before creating a workspace or
   enabling WAL. The options named in `sqlite_provenance_options` (the C
   compiler) must be reported once but record only how the pinned source was
   built; inspection reports them beside the functional options.
   Its bundled C digest matches the upstream 3.53.2 release containing the
   WAL-reset fix. A newer unreviewed version is not sufficient.
2. Acquire the private root and OS-held `owner.lock`; check the filesystem's
   [capabilities](#storage-capabilities) and free space.
   Hold the content guard before opening a short metadata transaction.
   Both are nonblocking `flock` locks on a fresh open file description. Each
   guard unlocks its description (`LOCK_UN`) when dropped rather than relying
   on the close. A child that another thread of the same process is spawning
   holds a copy of every descriptor until its `exec`. With close alone, that
   child would keep the lock held and a free workspace would report
   `WORKSPACE_BUSY` or `GC_BUSY`. Exclusion is unchanged: another process or
   another description in this process is refused while the lock is held.
3. Durably install `init-request.json`, containing the stable request binding and
   fresh workspace/incarnation/acceptance IDs. This is bootstrap intent, not
   permission to run tasks.
4. Create the private database and verify WAL, FULL synchronous, foreign keys,
   defensive mode, disabled views/triggers/extension loading, untrusted-schema
   policy and immediate bounded busy handling. Source mismatch never falls back
   to another engine or durability mode.
5. Commit schema, initial facts, profile/policy records, empty candidate, fresh
   GENESIS acceptance, original intent receipt and versioned projection together.
6. Install and sync the `lf/2` format descriptor, close SQLite, sync the directory,
   then return the receipt. A crash between database commit and descriptor
   publication can continue only the matching bootstrap intent.

Initialization creates an empty genesis with no base acceptance, workflow or
environment. Ordinary candidates require all three identities. This is the
genesis-only exception in the [native record shape](../formats/native-record.md).

Mutating sessions advance their generation in a committed acquisition fact.
The nonserializable store owns the actual lock; an `OwnerStamp` is only an
expected-value assertion and cannot grant authority. Append operations check
the live lock identity, incarnation and generation, deduplicate intent/payload,
and atomically update immutable facts/records and derived indexes. Re-registering
equal content does not create another immutable record. Unequal same-ID bytes
are corruption, not last-writer-wins. Registration itself grants no execution or
publication permission.

The SQL implementation is a bounded D07 subset, not an import of unused future
tables or a migration. Intent receipts are canonical bounded blobs linked to
their committed fact sequence. Small current counters and version intervals
are derived indexes maintained with their facts; normal summary reads do not
count all historical records. A snapshot captures one cut, closes its metadata
transaction, retains its content guard, then reads versioned rows at that cut.
Digest-valid malformed projection/receipt data still reject structurally.

For managed blob deletion, the passive preview and exclusive final root recheck
refuse `UNSUPPORTED_RETENTION_ROOT` if the selected cut includes an unknown
`RETENTION_*` fact or an unknown version/name in a `retention*` projection.
This includes superseded unknown history: absence cannot be proved by ignoring
meanings the reader does not understand. Facts and projection births after the
selected cut do not trigger this check. The classification is limited to those
prefixes; arbitrary future non-retention names are not classified by it. This
does not substitute for required-contract and matched-reader compatibility
checks, nor does a preview authorize deletion without the final root recheck.

SQLite read-only connections may perform documented WAL/SHM bookkeeping inside
the selected private workspace. They have no authoritative metadata/schema
mutation API; ordinary standalone record/history file inspection remains
byte-preserving.

## Limits and failure handling

Transaction bodies use the profile byte/event bounds. WAL admission reserves a
conservative 64× transaction-body allowance before a mutation, with profiles
requiring twice that space. If a checkpoint cannot reclaim sufficient space
because of a long reader, the next mutation returns `RESOURCE_LIMIT`; it does
not disable FULL or erase sidecars. This reservation policy is exercised for
the present finite mutation set; later mutation kinds must requalify its bound.
The independent regression runs separate actual writer/checkpointer processes
and verifies every expected row plus SQLite integrity.

| Condition | Safe action |
|---|---|
| `WORKSPACE_BUSY` | Inspect through the read-only command or wait for the actual owner to exit. Never remove a lock by age/PID alone. |
| Missing owner/retention lock | Preserve the workspace and inventory the actual processes. The product does not recreate a missing lock in an initialized workspace. |
| Lost init/append reply | Query/retry the same intent. An operational error after commit is not proof that nothing committed. |
| `INCOMPLETE_WORKSPACE` | Retry only the original valid bootstrap intent where available; preserve unexplained files for investigation. |
| Unknown schema/header or changed journal mode | Stop. No implicit migration, reinitialization or journal-mode switch occurs. |
| Corrupt projection/receipt | Preserve facts and source bytes. The current build rejects; it does not implicitly rebuild projections. |
| Space/WAL cap exhausted | Stop admission; close/resolve the relevant reader and restore capacity, then retry the original request. |

Never manually remove a live WAL/SHM file. Test cleanup waits/reaps its actual
child processes before removing only their temporary directories.

## Separate transaction boundaries

### Terminal task completion

The task writer now atomically commits a validated channel-bound completion and
its observed-quiescence join with local reservation release. Original admission
receipts remain immutable; the active index excludes only genuinely terminal work.
Lost replies replay the receipt without imports or an interpreter, and passive
snapshots expose completed execution at their captured cut. Completion alone
does not establish that a required output artifact exists or that a result has
been published.

### Single-task admission

The writer now atomically records a restricted run's plan, fresh run/attempt/segment,
resource reservation and closed launch intent after construction, source,
environment and policy checks. This creates no task process or execution permit.
The restricted single-task path reserves one task slot; owner loss does not
release an unresolved reservation or permit takeover. Typed nonsecret-source
capture is a prerequisite, not secret scanning or redaction.

### Grouped construction

Trusted construction now reserves its command before launch and atomically commits
validated definition/map/fingerprint members with its outcome. Local process
quiescence alone cannot clear an unresolved construction; lost terminal replies
replay the original group without importing source.

### Retained source

Source captures now commit a request-bound intent before installing private,
content-addressed UTF-8 files, and commit source references only after file and
directory sync. Maps join those bytes to declared byte ranges and semantic pointers.
Capture policy and compiler truth are still separate gates. Committing a source
reference does not prove its execution succeeded.

### Environment registry

The native store now also registers immutable environment records and resolves
them against a caller-observed interpreter identity/digest/ABI and the selected
profile. Registration and replay use the fenced definition-registration transaction
path, with their own operation and fact kind. Existing environment payloads,
creation facts and receipts must pass bounded integrity joins before reuse of a
registration. This supplies metadata for future context joins, not a loaded-closure
certificate or execution permission.

### Launch ownership and recovery

The internal store API now persists `INTENT → REGISTERED → PERMITTED`, with
owner-generation checks, request-digest replay/collision detection, bounded
transactions, facts and versioned projections. This candidate uses the command
intent ID as its launch key (one launch per intent). `CommittedPermit` is opaque,
nonserializable and borrows the live store; storage does not release a process
gate. Registration accepts only trusted supervisor observations with PID,
start ticks, boot identity, containment and channel binding. Its shape validation
is not proof that those observations are true.

Any unfinished row returns `UNFINISHED_LAUNCH` on owner reopening, before advancing
the generation. New launches also reject while one is unfinished. This is a
conservative invocation-wide barrier; scoped recovery/takeover is not implemented.
Even when every indexed row claims QUIESCENT, bounded indexed head/fact joins
validate the latest closure before advancing owner generation or a new launch. A projected
state label, missing row, or merely recomputed digest is insufficient.
The trusted supervisor now records local `QUIESCENT` only after observing namespace
init death through its retained pidfd, reaping the launcher and draining logs.
Its opaque `ObservedExit` commits against the registered identity; worker messages
and log output cannot produce that observation. Error/timeout/owner-loss paths
retain the barrier. Read-only inspection remains available.
The original terminal receipt is recoverable by intent/request in an owned store
session, preserving its original generation and committed sequence. Identical
terminal observations are idempotent; conflicting observations reject. This
local receipt does not promise durable log retention, artifacts or external effects.

The workspace binds the exact candidate schema. Incompatible schemas reject with
`UNSUPPORTED_STORE_SCHEMA`; no migration or resealing is implicit. The `lf/2`
workspace descriptor is distinct from standalone `lf/1` records.

The observed fault model is process death and local filesystem operations on
the filesystems listed under [storage capabilities](#storage-capabilities).
These results do not establish sudden-power-loss durability, complete
hostile-database CPU/RSS containment, or isolation under a separate Linux user.

Descriptor-relative application file operations retain no-follow checks.
SQLite's VFS rejects `/proc/self/fd` links under `SQLITE_OPEN_NOFOLLOW`; the
adapter therefore resolves the kernel descriptor link, reopens components
without following links, compares directory identity and keeps SQLite NOFOLLOW
enabled. Full concurrent VFS parent/file-substitution qualification remains
LF-T036; this slice does not claim a hostile same-user sandbox or complete race
qualification. Existing receipts remain source-bound and are not promoted to
whole-case PASS by the successful task slice.
