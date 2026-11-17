# Native online backup and inactive restore (candidate)

LF-T033 development interface; no Q26, task-exit, platform or release approval.
The consumer is an operator preserving a live native workspace, then inspecting
its exact historical data in a separately named inactive incarnation. Ordinary
SDK code cannot establish the native SQLite cut, content guard or owner fence.

```sh
flow backup --workspace /private/live --output /private/backup \
  --profile profiles/candidates/builder-linux-dx008.json --candidate-profile --json
flow restore --input /private/backup --output /private/restored \
  --profile profiles/candidates/builder-linux-dx008.json --candidate-profile --json
flow inspect --workspace /private/restored \
  --profile profiles/candidates/builder-linux-dx008.json --candidate-profile --json
flow restore --plan --workspace /private/restored \
  --profile profiles/candidates/builder-linux-dx008.json --candidate-profile --json
```

Use the source's exact profile. Destinations must be absent, outside the source,
on the selected filesystem under an accepted private protected ancestor. This
inherits the archive protocol's Linux/btrfs, ownership, mode and ACL restrictions;
it is not a same-UID/root adversary sandbox or broader platform qualification.

## Copy and finite bounds

Acquire the source shared content guard before metadata admission. Keep it
through online SQLite backup, final-copied-cut native validation, required payload
copy and final seal. The source never acquires a writer or changes owner metadata.
No source read transaction spans the entire copy. The pinned SQLite engine copies
one page per step and may restart after concurrent commits. Only its **completed
destination** supplies inventory and cut. No live pre-enumeration is authoritative.

One staging-byte allowance covers requested SQLite page copies (including every
restart), payload copies, copied-database hashing, original header and seal bytes.
One invocation deadline spans the operation. The native inventory holds one
existing read operation: shared SQL/parser work, cache, pre-growth/deadline checks
and error normalization. Each opaque stored record/fact/projection byte is charged
before SHA hashing against the same finite processed-byte copy allowance; row/SQL
VM work and actual native JSON parsing remain in the shared reader operation.
This deliberately separates byte-processing units from parser work, without
omitting any hash, increasing either allowance or resetting it per row. Restore
passes its existing copy allowance through the same inventory, including passive
inactive opening. No extended profile or LFAR budget waiver is used. Payload
entries are capped by query_rows, parser-memory/4096 and metadata-document/512;
the latter bounds are conservative shell/string reservations, not OS RSS claims.
Inputs exceeding these limits refuse without publication. There is no resume
protocol or renewed retry allowance in this version.

The copied DB retains all native tables, immutable records, projection history,
shared radix-map nodes, candidates and acceptance journal. Existing native
workflow, task, source, effect and publication readers verify their dependencies.
Source Snapshot records and native file Result grammar select physical payloads;
opaque application strings are never interpreted as references. Captured compiled
source, module/registry/validator bytes remain in their authentic source captures.
Optional diagnostics are copied only after their existing native-cut proof.

Every AVAILABLE payload is copied with exact digest/length and owned-file identity
checks. Missing/corrupt/foreign bytes refuse. Managed retention facts and projections
are independently inventoried at every version, including superseded installations
and pin/unpin history. The final copied cut selects current availability. All
currently available managed blobs are included, even when not deletion roots.
The original source installation identity must match; restored inodes are new and
are verified by digest/length, not compared with the historical inode.

An ERASED managed entry remains in the manifest with its original digest/size and
availability ERASED, but has **no payload file**. Its metadata remains inspectable;
payload inspection, replay and reuse using those bytes are unavailable. Immutable
producer AVAILABLE_VERIFIED receipts remain unchanged. Protected native references
cannot be excused by a tombstone: copied-cut root proof must not require erased
bytes. Captured source/construction exact-byte proofs still require their bytes.
Current DELETING explicitly refuses UNSUPPORTED_BACKUP_SCOPE, before or after
unlink; backup neither acquires a writer nor resumes recovery. Unknown retention
meaning refuses. Installation-only and completed deletion/reinstallation histories
are not blanket-unsupported. Ordinary portable archives retain their narrower scope.
Uncommitted mutable stages, external resources and unregistered objects are
explicitly omitted. Pending capture intention alone is not installation testimony.

## Format and inactive authority

`format.json` starts with `lf/b2\n` for backups or `lf/r2\n` for restored
containers. Its closed JSON envelope binds `backup-manifest.json` by SHA-256.
The manifest binds the final cut, original workspace/incarnation/profile and exact
file inventory. These are integrity checks, not signatures against a malicious
native controller. `historical-format.json` contains the original complete
`lf/2\n` header bytes. `historical.sqlite` is the authentic online copy: original
ACTIVE historical header, generations, intent keys, approvals and facts are
**not rewritten**. The manifest/schema are independently versioned from LFAR.

Version 2 deliberately exposes no ordinary `metadata.sqlite`/header pair. The
native path and owner/initializer boundaries reject the historical database layout
independently of the outer envelope, including missing, renamed or substituted
wrappers. The immutable reader alone opens the checked historical filename; it
rejects normal metadata files and historical WAL/SHM/journal sidecars. There is no
inner workspace directory. Passing the historical file as a workspace fails the
directory boundary. Copying the supplied historical header to `format.json` does
not create an active workspace. Old v1 bundles are not silently migrated. Manual
raw database export/renaming plus reconstruction is outside this container API.

A restored envelope introduces a fresh incarnation and the policy
`INACTIVE_NO_INHERITED_AUTHORITY`. It is separate from the historical producer
identity. No owner lock is copied. Native owner acquisition rejects the container;
SOURCE command replay also rejects it before returning an execution-command
success. Ordinary passive source/history/publication readers continue to use
original facts. Summary reports label the historical identity and separately
expose the restoration identity. Old readers reject the new magic before mutation.

Inactive readers verify the bundle, then open SQLite with immutable read-only VFS
semantics, creating no WAL/SHM and acquiring no SQLite POSIX locks. This permits
integrity reads without accidentally dropping another local SQLite connection's
POSIX locks. Live source databases are never descriptor-hashed by backup.

`restore --plan` preserves historical launch states and authenticated external
effect requests, including original reconciliation keys and uncertainty. It grants
no approval, dispatch, cancellation or reconciliation authority. Fresh explicit
authorization is required; **continuation execution is not implemented**. No
old running/deferred/UNKNOWN state is relabeled terminated. This is an inactive
inspection capability, not an authoritative portable continuation checkpoint.

The composed read-only listener uses the same explicitly inactive native Snapshot
route, never an ordinary writer fallback. Summary and managed availability queries
can inspect restored history using the original native identity. Archive-derived
workflow pages/downloads retain the ordinary archive's scope: retention loss or
other unsupported history may explicitly refuse. A historical producer receipt is
not permission to serve erased bytes. `restore --plan` separately lists erased
payload capability losses; it does not claim complete continuation prerequisites.

## Publication, failure and recovery

Archive and backup share `flow_store::protected_publication` destination policy.
The CLI archive API is a thin wrapper over its original single-file protocol.
Backup's internal owned Stage records exact file/directory identities, admits only
its bounded files and refuses untracked sidecars/foreign entries. SQLite is closed
before copied metadata hashing; files and directories are synchronized, complete
seal written last, and the whole private directory is installed with NOREPLACE.
Public names are never rollback/cleanup targets. A post-publication sync error is
`ARCHIVE_PUBLICATION_UNCERTAIN`; inspect the existing complete destination instead
of assuming it was removed. Existing destinations always refuse.

Pre-seal failure leaves no complete public backup. Validated private cleanup is
attempted; loss of ownership/protection leaves `ARCHIVE_CLEANUP_INCOMPLETE`, with
residue retained for operator inspection. Process-kill fixtures retain private
residue. No automatic recursive deletion or source/foreign-workspace cleanup is
part of this interface. Injected sync errors are not physical ENOSPC evidence.

## Narrow composition seams

* `backup_inventory::collect`: complete copied-cut available payloads, **not**
  retention's deletion-protective root set; one existing read-operation budget.
* `publication::verify_backup_roots`: native root/journal/radix proof without
  exporting SQL-resident maps. `Snapshot::backup_diagnostics`: native diagnostic
  proofs plus exact immutable physical payload descriptors.
* `effects::backup_commands`: native approval fact entities are operation IDs;
  their authenticated bodies select command IDs. Independent projection scanning
  prevents an orphan effect projection disappearing from inventory.
* `effects::validate_backup_observer` forwards to the exact read-only
  `validate_observer_role` from reviewed product `10eb410` (delivery `9f83b8e`).
  Its own sequence-derived evidence cut does not demand a retained proposal or
  widen `publication_predecessor`. Retention WIP was not imported.
* Private initializer contract selection supports genuine native test fixtures;
  public/default initialization selects the same original manifest. Optional
  effect fixtures do not rewrite initialized headers/genesis with SQL and do not
  activate held semantics by default.

Independent review and later retention composition remain coordinator-owned.

## Copied-cut registration completeness

Capture registrations are enumerated independently from facts, terminal receipts
and immutable projection births, then authenticated through the owning context
reader and exact registration receipt/projection proof. Missing records cannot
erase AVAILABLE membership. Record and source-key projection scans also check the
reverse direction. An intention without a terminal remains an omission. Other
registered context facts/receipts use their owning typed readers; workflow, SOURCE,
task-completion, admission, construction and file-output selectors also include
their independent native facts. File Results include BLOB_AVAILABLE_VERIFIED and
result-key projections, not only record rows. Structural hashes alone do not
establish those membership proofs. Application values are never scanned for refs.

Registration root identity is per row, not merely per sequence. Every source
projection version must have metadata version 1, its exact source-registration
entity/birth, a non-tombstone body and the interval ending at that source's next
native registration (or NULL). An anti-join proves these keys before the native
fact reader compares the unique keyed projection's full body/digest. Ordinary
context registration projections likewise bind their actual key/version/birth and
interval. A bounded borrowed-row scan independently selects every physical version
of every supported ordinary context key, plus foreign keys at ordinary registration
births. Its successor is the next same-key, same-kind native registration fact,
fully authenticated by the fact/receipt proof loop; another projection cannot
justify an interval. Grouped construction/publication insert immutable context
records without emitting per-context metadata projections. Subsequent ordinary
registration emits that projection while the native reader retains the record's
original grouped birth proof. A receipt anti-join rejects missing/wrong-kind owning facts, then a LEFT
JOIN retains each actual receipt identity and every fact, including facts with
missing or wrong-operation receipts. No DISTINCT or sequence-only collapse is
used. The actual receipt ID must equal the native fact's intent before the existing receipt reader
checks operation, request, sequence, incarnation and canonical body/digest. A
surplus historical version or receipt cannot borrow another row's proof. Native
same-intent replay and new-intent repeated registrations remain valid. Canonical
record comparison borrows the exact unique projection body and uses bounded
streaming canonical comparison, retaining no second body buffer. Existing encoder
limits cover traversal and sorting scratch. The collector's preceding exhaustive
physical-row pass authenticates every projection body's digest in the same
immutable copied cut; exact canonical equality binds that authenticated body to
its native record. The joined fact/receipt pair receives one complete native
proof, including operation, request and body. No per-row budget is opened.

This version refuses unsupported asset registration kinds (including partition,
collection and family membership) with UNSUPPORTED_BACKUP_SCOPE. Their complete
native closure and retention AVAILABLE/DELETING/tombstone join remain required
before supporting them. Existing native historical publication/radix verification
is retained. Plan-only inspection does not implement fresh native import/genesis
authority or continuation; LF-T033/Q26 remain open.
