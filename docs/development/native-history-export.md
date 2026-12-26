# Native outcome history export

`flow_store::native_history::{HistoryOutbox, HistoryArchive}` is the trusted
exporter interface for native SQLite and PostgreSQL. The first terminal
acceptance inserts an outbox event in the same transaction as the immutable
receipt. Its event ID is the native commit ID in the coordination namespace.
This dataset is a typed outcome summary, not an artifact export, lineage
projection, or substitute for native indexed receipt lookup.

1. `reserve_history(limit)` serializes exporters in a short native transaction.
   It first resumes the single outstanding batch regardless of the requested
   page size. Otherwise it selects up to 256 committed, unassigned events,
   ordered by binary commit ID for deterministic membership, and binds every
   selected row to one batch ID atomically. Legacy delivery ACK does not affect
   this selection. Unassigned events remain eligible even if their IDs sort
   before already published events. There is no event ID or time watermark.
2. In a pre-provisioned, durable, operator-owned directory, write one typed
   Parquet file with one row group per nonempty batch. It contains event ID,
   invocation run/revision/task, attempt epoch, succeeded boolean, and outcome
   digest. Sort by event ID; do not shard by run, task or date. Install the
   content-addressed file without replacement and sync file and directory
   before installing the immutable batch manifest. Replaying an existing
   manifest validates its exact members, file identity and typed rows. A
   conflicting final name is never overwritten.
3. After the manifest file and its directory entry are durable, the publisher
   returns a proof to `acknowledge_history`. The store checks the exact reserved
   batch, writes the manifest hash/size, and acknowledges only that batch in
   one transaction. Repeating the same proof is harmless. `history_batch(id)`
   returns the preserved exact membership and, after ACK, its committed pin.

`HistoryArchive::export_next` performs one such cycle and flushes a nonempty
partial batch immediately; a future scheduler owns the idle polling bound. The
limits are provisional safety bounds (256 rows, 1 MiB Parquet, 64 KiB JSON),
not workload-qualified sizing. The Apache Parquet crate is locked to 60.2.0
with defaults off: no Arrow, async, external storage, or optional codecs. The
initial files are uncompressed; layout and codec tuning remain to be measured.

The enrolled SQLite operator can also select one exact run. With no pending
reservation, it seeks at most 65 accepted records in the run index, refuses
more than 64, and probes the outbox by commit ID before taking the requested
number of unassigned outcomes in binary commit order. Both selectors use
the same reservation, fenced Parquet and manifest links, and ACK. A
run-scoped selector checks membership of an existing reservation first:
incompatible members require deployment-wide recovery; compatible members
replay whole. The selector is not a new batch identity or a separate outbox.

## Recovery and snapshot join

Before reservation commit nothing is assigned. After reservation commit but
before writing the manifest, the same rows remain assigned; durable orphan
data is reusable by hash. After manifest publication but before ACK, rerun
against the same directory. Recovery verifies the manifest and Parquet before
ACK. If ACK committed but its response was lost, recover the result by the
same batch ID; a fresh export cycle can also proceed to the next batch. Inactive
restore retains SQL membership and pins, not the archive files themselves;
operators must preserve the matching archive root. Independent writable copies
or exporters configured with different archive roots are unsupported.

The batch format `rustflow.native-outcome-batch.v1` is represented by
`flow_model::native_history::BatchManifest`. Pin the **acknowledged** manifest
by its relative `path`, `sha256` (including the `sha256:` prefix) and byte
`size`. It pins the Parquet object the same way and enumerates the sorted
exact `member_ids`, not an interval or watermark. Offline readers can use
`BatchManifest::decode_pinned` to validate the pin and manifest; neither a
directory glob nor a manifest on disk alone proves
SQL acknowledgement. Batch IDs bind namespace, reservation incarnation and
exact member IDs; they are not native read cuts, freshness, coverage, or
snapshot-generation IDs. Snapshot producers must capture their native cut and
select acknowledged archive pins for their versioned generation independently.

## Detached batch inspection

[`rflow history inspect-batch`](../runbooks/local-history-packs.md#inspect-one-detached-history-batch)
reads one exact manifest and its Parquet object using a retained,
operator-supplied ACK pin. `HistoryArchive::read_pinned_batch` checks names,
sizes and hashes, then gives the existing native row decoder the same
bounded bytes it just verified. It validates the one row group, native v1
schema, row counts, exact member order and typed outcome identities before
the CLI applies a run filter. It does not use the publisher's recovery or
sync paths. The manifest cannot attest to its own acknowledgement.

With `--inactive-db`, the same installed reader also checks a quiescent
SQLite snapshot. It requires an inactive deployment under the batch's original
namespace and incarnation, then uses the existing exact batch lookup in the
same read-only transaction. The original ACK pin and all accepted outcome rows
must agree with the independently pinned manifest and Parquet. This is a
selected positive batch check, separate from copy custody, managed scope
handoff, or shared-storage protocol. An original directory retained at the
same path and an independent copy of the two archive objects are both
eligible; new pack files do not substitute for an original batch.

## Exact references for a retirement proposal

`HistoryArchive::read_batch_references` consumes an exact retained
`OutcomeBatch` from `HistoryOutbox::history_batch` (or a trusted native read
cut) and the matching archive directory. For an acknowledged batch it verifies
the SQL manifest pin; for a reservation it checks the manifest at the
batch-derived path against the reserved identity and exact member IDs. In
both cases it checks the Parquet bytes against the manifest and returns the two
exact `ObjectPin`s. A pre-ACK result protects the objects replay can still use.
The read performs no recovery or ACK and does not establish crash durability;
the publisher still syncs the files and verifies typed rows before ACK.
`None` means the reservation has no visible manifest yet. A writer may still
be staging or have installed Parquet before the manifest; neither `None` nor
a read error is permission to drop those objects.

A published SQLite catalog root's `archives` list addresses generation-local
copies of the acknowledged manifest bytes. Keep the pinned generation and
resolve each copy with `flow_inspect::catalog::member_path` for
`MemberKind::ArchiveManifest`. Match the reference's digest and size to the
acknowledged pin, then verify the copy with `BatchManifest::decode_pinned`
using the original archive pin; the manifest pins the exact Parquet object.
The catalog copy and the original are separate objects: catalog reference
digests omit the `sha256:` prefix, and paths belong to their respective
stores. The browser currently inspects catalog metadata only. A successor
catalog can select a different manifest; its references cannot stand in for
the earlier reader's references or for the pending export's batch record.

## Local catalog publication handoff

After the SQL read, the publisher keeps the same archive directory handle
while preparing the catalog. It verifies the selected acknowledged manifest
and Parquet bytes before staging their catalog references. It seals the exact
candidate root at `generations/<generation>/root.json` and syncs it and its
directory before exposing it as `catalog-v1.json` by atomic rename. A reader
holding the earlier root can still resolve it and its generation-local copies
after the current root changes. Existing acknowledged SQL batch records keep
their pins; pending exports keep their own reservations and replay independently
of the catalog switch.

Managed publication allows up to 128 KiB per bundled frontend file and
checks existing files against the bundled bytes before reuse. Sealed catalog
roots, data pages, and manifest copies retain their separate 64 KiB limit.

After preparation and before renaming, the publisher revalidates every
selected manifest and its Parquet object against the same acknowledged SQL
selection. `CATALOG_ARCHIVE_UNAVAILABLE` refuses the switch if that proof is
missing or invalid, leaving the current root alone. The candidate root and
members can still exist on disk. If the rename succeeds but the final
destination sync fails, `CATALOG_PUBLICATION_UNKNOWN` means the new root may
already have reached a reader, with crash durability unresolved. Retain the
previous and candidate roots. On reopen, a byte-for-byte comparison against
a known candidate can establish which root is current; an unequal head
cannot establish whether the candidate was ever served. `root.json` by itself
is only prepared content, not evidence of publication or a reader
registration. The reader must pin the exact bytes of a root it actually
observed, or obtain publication evidence from an authoritative writer.

## Local root registration contract (R32-M5-03 / M5-04)

Use one trusted publisher/recovery owner for a provisioned pairing of a native
coordination namespace, an archive root and a dedicated static destination.
Bind registrations to that pairing independently of paths in catalog JSON.
Only the current deployment incarnation may initiate new publication. Older
roots and reservations keep their original identity across inactive restore.
The private SQLite integration below leaves the catalog, archive and native
task database formats unchanged.

1. **Register the in-flight work before relying on it.** The catalog publisher
   obtains a durable protection for the archive scope before opening the native
   read cut. It binds the protection to the exact native cut and selected SQL
   ACK records before narrowing it to those objects. The native export's
   committed SQL reservation is its recovery root from reservation through
   ACK; it protects possible file writes even before any manifest is visible.
   A recovery owner resolves that root by exact source incarnation, batch ID
   and membership, then replays the original publish/ACK. ACK adds the exact
   manifest pin without forgetting the batch. Inactive restore must preserve
   the pairing to the matching archive and its batch/candidate registrations;
   an older SQL copy cannot replace a newer inventory of possibly served roots.
2. **Register then switch.** After sealing and verifying the new generation,
   take the scope's exclusive publication guard and compare the current
   root to the expected pin; refuse stale proposals before creating an
   intent. Durably record the switch intent *before* rename. Bind the expected
   current root (exact pin or absent for the first publication), the candidate's
   generation and sealed root locator, SHA-256 and size, its native cut and
   coverage, and the exact selected batch IDs, SQL manifest pins, Parquet pins
   and generation-local manifest references. The sealed root transitively
   names the catalog pages. Hand off protection from the in-flight capture to
   this registration without a gap. Under the same guard recheck the active
   incarnation, candidate and archive references, rename, sync the destination
   directory, then record completion. Exact replay looks up the same intent
   before comparing the current head; changed inputs under the same generation
   conflict. A check followed by an unguarded rename does not implement this
   comparison.
3. **Reopen through the original authority.** An unfinished switch intent
   blocks other switches, including after restart. If the head matches the
   candidate, verify the registered bytes, sync the destination and finish
   the same intent. If it matches the predecessor, the owner may retry only that
   candidate after verification; the predecessor being current does not
   prove the candidate was never served. A different or unreadable head
   requires reconciliation and does not drop either root. Historical reopen
   checks the exact sealed root against the pin from the retained publication
   record or the root bytes actually observed through the trusted static
   origin. A prepared file alone proves neither publication nor observation.
   Static clients remain GET-only: the publisher registers the whole
   generation on their behalf before exposing it. Each view uses only the
   paths from its pinned root, even after turnover; corrupt/missing members
   are errors. Append-only retention gives every registered or possibly
   served generation indefinite protection in this slice.

## SQLite integration decision — private enrollment, export and catalog switch

### Owning seams

| Owner | Existing authority and missing join |
| --- | --- |
| `flow_store::native_task::outbox` | `reserve_history` and `acknowledge_history` use `SqliteTaskStore::write` (`BEGIN IMMEDIATE`, active namespace/incarnation check, WAL with `synchronous=FULL`). The committed `history_batch` row and assigned outbox rows are the exact reservation. ACK adds the immutable manifest hash/size. `history_batch` checks the loaded namespace/incarnation, not `active`, and reconstructs the stored reservation incarnation. SQL does not bind an archive directory. |
| `flow_store::native_history` | `HistoryArchive` holds an open archive directory. `publish` returns `DurableBatch` after file/directory sync and exact typed-row verification. `check_ack` compares batch identity, source, events and any previous pin. The proof carries no archive-root identity. `read_acknowledged_manifest` verifies manifest and Parquet bytes, not typed rows or SQL authority by itself. |
| `flow_store::native_task::catalog_read` and `flow-cli`'s `commands/catalog.rs` | `read_accepted_catalog_run_with_batches` requires active on the first read in one native snapshot. Explicit ACKed batches must match the selected receipts, with no overlapping events. Both publishers reuse the same catalog projection; `selected-native-sha256` hashes the selection, not a database LSN, watermark or completeness proof. Legacy `prepare_root`/`switch_root` refuse managed destinations. Managed preparation, predecessor comparison, durable intent and rename are owned by `history_scope`. |
| `flow_store::native_task::restore` | `deactivate` fences native writes to that file, not another copy or a publisher past its read transaction. `restore_inactive` validates and copies an inactive SQL snapshot to a fresh file; `activate_restored` validates and commits a fresh incarnation. None binds an archive/destination or proves which copy is eligible to take over. Installed preview recovery has separate restrictions and is not this entry point. |

### Scope and serialization

Use a **private local SQLite authority database** in a provisioned control
directory outside the archive and static document root. The native storage
adapter owns it; the catalog supplies a prepared candidate, not a raw rename
grant. Use FULL-synchronous commits for authority facts and sync the control
directory when provisioning. The exporter holds no SQL transaction across
Parquet encoding, staging writes, verification or sync. Each final
no-replace link is the only filesystem mutation in its short native writer
transaction: this closes the active-incarnation check-to-link race even with
the existing native lifecycle commands.

Enroll once with a random scope ID, one coordination namespace, one exact
native database file and active incarnation, one fresh archive directory
and one dedicated destination with an absent head. Persist the provisioned
absolute locators and local file identities (device/inode). Verify the
opened files/directories against that binding under the guard, with
no-follow opens and descriptor-relative access in the managed directories.
A namespace, path, copied marker or well-formed root is not a grant. Do
not enroll a prior publication, replace a bound file in place, or rebuild
authority from the served head or an older backup.

Use one exclusive OS lock (`File::try_lock`, following the `owner.rs`
pattern) on a permanent destination lock file excluded from static serving.
Bind the lock inode in the sidecar and check that the held file is still
the named file. Hold it for the whole bounded capture/switch,
reserve/publish/ACK or lifecycle handoff, including SQL active checks and
filesystem effects. Lock order is guard first, then short SQL transactions.
Contention returns busy; process death releases the guard but not durable
state. Provision under this lock, durably marking the destination managed
before any publication. The unregistered catalog path must check that
marker under the same lock and refuse to switch there, even without
`--archive`. First use creates the lock file without replacement; both
paths open the existing inode on a creation race. Missing or mismatched
enrolled authority is an error, never permission to fall back.

The trust boundary is one host, trusted filesystem and operator. Only the
scoped publisher/recovery owner writes the control, archive and publication
paths; the static origin is read-only and cannot access control. Enrolled
lifecycle and export operations go through the scoped owner. Raw
`HistoryOutbox`, archive and restore methods remain trusted primitives, not
alternative enrolled entry points. Ordinary task writes need not take the
guard. Arbitrary filesystem/SQL writes by the operator, older binaries,
and independent writable copies are outside the supported perimeter; a
SQLite transaction does not fence them.

#### Installed SQLite history operator

On Linux, the installed `rflow history` commands use the existing
`flow_store::native_task::history_scope` owner interface. Trusted provisioning
supplies separate, already durable absolute directories
(control owner-private, none nested in another), a native file outside them
in a trusted owner directory, and the exact active `Deployment`.
`enroll(paths, &deployment)` requires
empty archive, control and destination (except for the permanent lock) and
no existing history batch in native SQL. Previously accepted, unassigned
outbox events are eligible. Retain the returned random scope ID with that
owner configuration. Enrollment does not adopt existing publications, migrate
a scope or re-enroll a marked native file, archive or destination. This is
not a global enrollment or copied-database detection service.

See [Export retained SQLite history](../runbooks/local-history.md#export-retained-sqlite-history)
for installed provisioning, commands, and lost-reply behavior.

The maintained `tests/installed/incremental_capture.py` journey enrolls the
capture workspace after an accepted batch, explicit empty and successor. It
verifies that an unrelated run finds no work and that a scoped export pins
the manifest and Parquet for the three exact accepted capture commits.
A later deployment-wide export does not repeat them.

An unconfirmed enrollment can leave markers behind. Resolve it against the
original locators and deployment before attempting another enrollment.

The destination lock is `.rustflow-history.lock`. First-use creators open the
existing inode on a race; managed reopen never creates it. Enrollment also
locks the archive directory inode against other enrollments and unscoped
writers. Every holder of these nonblocking `flock` locks unlocks its own
open file description when it is dropped. A process that spawns children
from other threads therefore never leaves a released lock held by a child
that has not yet reached `exec`. Enrollment creates and syncs three markers
without replacement **before**
committing the binding: a native sibling named
`.rustflow-history-<sha256 of native basename>.managed` and
`.rustflow-history.managed` in both the destination and the archive.
`history-scope.sqlite` in the control directory is private sidecar format
version 2 (application ID `0x52464853`). Version 2 adds the private catalog
capture, binding, intent and completion tables at fresh enrollment; private
version 1 sidecars refuse reopen, with no migration or re-enrollment path.
The enrollment commit uses an
immediate transaction, rollback journal and FULL sync; provisioning then
syncs the control directory. The binding includes all four absolute locators
and their device/inode identities, the lock, marker and sidecar identities,
the scope ID, namespace and incarnation. Sidecar enrollment does not change
the selected native SQLite format, catalog format or Parquet/manifest format.

Interrupted enrollment can leave an incomplete marker or sidecar. Marker
**presence**, not contents, denies the unregistered archive writer and
catalog publisher. A missing, corrupt or mismatched component never
grants managed authority. Do not remove a marker or replace the lock to
recover.

The existing Linux `rflow catalog export-sqlite` route uses the same
destination lock with or without `--archive`. It resolves the existing
dedicated destination to an absolute locator (relative arguments still
work). The locator must be valid UTF-8 and the directory must be owned by
the caller and not writable by group or others. The nonblocking acquisition
checks the exact `.rustflow-history.managed` entry without following it,
before creating generation files or installing reader assets. Contention or
any entry at that name, including an incomplete file or a dangling symlink,
fails with `CATALOG_DESTINATION_FAILED` without staging or switching a root.
The publisher holds the lock across staging, rechecks it and marker absence
before the rename, and retains the lock through the final directory sync.
An error after rename still means `CATALOG_PUBLICATION_UNKNOWN`. Keep the
permanent lock in place and exclude destination dotfiles from static serving.

`ScopeGuard::acquire` takes the nonblocking lock, checks that the named
binding still matches the held descriptors and retained facts, and verifies
the exact active native deployment. Absolute locators reject lexical and
symlink aliases; regular authority entries reject hard links. Managed
directories are pinned by descriptor. Native and sidecar SQLite still open
by checked locator with SQLite's no-follow flag, not through a custom
descriptor-based VFS. This assumes a trusted local filesystem and cooperating
writers, not protection against adversarial mount/path changes, inode reuse
after removal, or in-place operator modification.

The trusted caller retains the supplied authority rather than deriving it
from the marker, native file, or catalog and runs one bounded cycle:

```rust
let mut guard = ScopeGuard::acquire(paths, &configured_scope, &configured_deployment)?;
let acknowledged_manifest = guard.export_next(256)?;
```

Take a fresh guard per cycle; lock contention returns busy. There is no
borrowed raw publisher, caller-supplied batch, or deletion operation.
The guard spans reserve, publication/recovery and ACK. The native writer
lock orders each final archive link against deactivation or activation
of the bound file. If the epoch changes between the links or before ACK,
the old authority stops; previously installed files and the exact pending
SQL reservation remain. A link error or lost command result does not grant
permission to undo an installed name. A lost pre-ACK result under the
same active scope is recovered through the exact manifest and typed-row checks,
then ACKed with the original members and pin. A raw archive reader can
still verify retained bytes; unscoped `publish`/`export_next` refuse a
marked archive. The only file cleanup in an export is of its own private
temporary staging name, never of a final data or manifest name.

The active guard intentionally refuses inactive files and stale deployments.
There is no scoped lifecycle mutation or activation in this slice. Do not
re-enroll a restored copy, substitute its pathname, or call raw
`activate_restored` as a managed fallback.

Focused local unit tests:

```sh
cargo test --offline --locked -j1 -p flow-store --lib native_task::history_scope::tests::
```

The archive tests use independent locks and native SQLite connections, exact
scope/file/inode checks, incomplete enrollment, and real Parquet/manifest
publication with a lost pre-ACK result. They exercise a lifecycle writer
contending at the live link boundary and an incarnation change between
Parquet and manifest links. They do not simulate power loss or prove
inactive-copy handoff, or reclamation.

#### Installed managed catalog publication

See [Publish a managed SQLite catalog](../../web/catalog/README.md#publish-a-managed-sqlite-catalog)
for the installed command, request and serving instructions.

`ScopeGuard::publish_catalog` takes a retained `CatalogRequest`: a fresh
generation ID, the expected prior root pin (or `None` on first publication),
one run, and explicit sorted selection keys including at least one ACKed
batch. The expected pin must also match the last completed sidecar switch.
Keep the full request across an uncertain result. The trusted formatter
receives just the committed native selection and verified manifest bytes; it
supplies the static root and pages using the existing catalog projection.
There is no independent observation join or raw writer handle. Browser
assets use fixed names and are linked from synced staging files under the
same destination lock.

For [checked ordered delivery with acknowledged history](../../web/catalog/README.md#publish-a-checked-ordered-delivery-with-its-acknowledged-history),
the native reader selects the confirmed run and exact ACKed batches in the
same transaction as the capture, confirmation, hold and bound check. The
managed request retains the profile digest alongside the expected head and
batch IDs. It uses the existing sidecar tables and intent protocol. Ordinary
managed request encodings are unchanged; an ordinary request cannot replay
a joined intent.

The same guard stays held from capture start through completion. The scope
stages and verifies all supplied page pins, archive copies and the exact
sealed root relative to its destination descriptor. The intent refers to an
append-only capture binding, which retains the cut/coverage and archive
identities; its own payload records the sealed root and page pins. Sync the
control directory before staging a root switch. A short native immediate
transaction fences the final head comparison and rename against lifecycle
writes to the bound native file. Sync the destination before recording
completion. The public unregistered route continues to use its own guard
and never enters this protocol.

Retry with the exact original request under a freshly acquired guard. If an
intent exists, the formatter is not called again. If already complete, the
scope verifies the retained candidate and returns the original root pin
without reading or changing the head, including after a successor. If
pending, exact candidate bytes already at the head are synced and completed
without another rename; an exact predecessor permits retry of only the
registered candidate. Any other head, stale scope, changed request, or
invalid registered object refuses. Refusal on reopen is not proof of
nonpublication. A capture-only interruption consumes its generation ID but
does not block a new generation; it grants no switch authority. No recovery
in this slice removes registered roots or orphan files.

The installed detached fixture accepts the wheel's `bin/rflow`:

```sh
"$CATALOG_BROWSER_PYTHON" -B web/catalog/managed_native_browser_test.py "$INSTALLED_FLOW"
```

#### Passive archive-root inventory

[`rflow history inspect-roots`](../runbooks/local-history.md#inspect-managed-sqlite-archive-roots)
uses `read_archive_root_inventory` to verify a managed SQLite cut under the
existing destination lock. The passive entry point shares the writer's root
verifier, opens both databases read-only, and rechecks the enrollment endpoints
and serving head before returning. It never opens writer enrollment or recovers
an interrupted switch or export. Named holders and exact ACKs only select
evidence to verify against the enrolled archive and SQL state.

The focused installed fixture verifies older packed roots held by independent
holders, pack replay with and without a layout, a pending export, and both
sides of an unfinished head replacement. It checks refusal on missing or
damaged files and compares the head, databases and archive files across calls:

```sh
RF_M503_INSTALLED_FLOW="$INSTALLED_FLOW" cargo test --offline --locked \
  -p flow-store --lib wheel_installed_history_inspects_archive_roots -- --ignored --test-threads=1
```

The maintained stopped inspection lane runs this fixture with each verified
wheel's installed `rflow` console.

#### Offline retention evidence after a managed switch

The installed [`rflow history inspect-retention` command](../runbooks/local-history.md#inspect-retained-history-after-a-catalog-switch)
reuses the enrolled history profile and an owner-private file containing
the previous root pin. Its bounded `rustflow.history-retention-report/1`
projection includes only relative object pins, selected batch IDs, and
pending evidence status. It omits native event rows, enrollment locators
and raw diagnostics.

`flow_store::native_task::history_scope::read_retention_report` takes the
trusted enrollment locators, scope and active deployment of a stopped engine
and the exact generation-local root pin from a previously observed head.
It takes the existing destination lock nonblocking (no new lock file), checks
format-2 enrollment and reads native SQL and the sidecar in read-only
snapshots. SQLite can still use its normal WAL coordination sidecars. It does
not recover a hot sidecar journal, reserve batches, publish, sync or ACK.
Use it only on a trusted local filesystem and a quiescent scope.

The report checks exactly the last two completed publication intents. The
older root pin must match the reader's pin and the successor's predecessor
pin; the successor must also match `catalog-v1.json`. Both sealed roots,
retained page pins and generation-local manifest copies are verified.
For each selected batch the report checks the exact retained SQL membership
and ACK pin, the original manifest and Parquet bytes, and that the catalog
copy pins those same manifest bytes at its separate generation-local path.
The bounds are 16 pages and eight batches per root, at most 256 members per
batch, and the existing file byte limits. There is no directory inventory,
watermark, or unbounded traversal of prior publications. An error means the
scope or switch proof is **indeterminate**, not that the old root is absent
or that a candidate was never served.

Separately, the report checks at most one unacknowledged SQL reservation:

- `Absent`: the snapshot has no unacknowledged reservation. This says
  nothing about unassigned events or files.
- `Pinned`: the exact reservation and member IDs match a visible batch
  manifest and its pinned Parquet bytes, even across the catalog switch.
  This is not a durability check or ACK.
- `Indeterminate`: the SQL proof or file verification failed, or a proven
  reservation has no visible manifest yet. Keep the exact reservation when
  available. Parquet or staged bytes may already exist without a manifest.

The focused native test publishes an old reader root, loses an export's
pre-ACK result, switches the served root to a different acknowledged batch,
and checks both the old reader's references and the pending export's exact
references. It also checks partial and invalid proofs:

```sh
cargo test --offline --locked -j1 -p flow-store --lib \
  native_task::history_scope::tests::
```

This is one Linux SQLite evidence slice for R32-P19, not a
compaction implementation or a complete reachability scan. It does not cover
other reader generations, other catalog intents or captures, or other
retention domains. There is no reader registration, lease or retirement
API. No report state permits deletion: production
retention remains append-only, and restore/rebind and shared backends are
outside this check.

#### Installed bounded archive compaction (R32-H, R32-P19)

[`rflow history pack` and `inspect-pack`](../runbooks/local-history-packs.md#pack-and-inspect-acknowledged-history-batches)
use the stock `rustflow.native-history-layout.v1` marker for 2–4 groups in
batch-ID order. `pack-two` retains its two-pin limit and produces the same
objects as `pack` for the same two ACKs. `ScopeGuard` resolves and verifies
all exact SQL ACKs in the enrolled archive. It rechecks them under the active
native fence at each no-replace link. The packed Parquet is synced before
naming the layout.
Both objects have deterministic content pins, so retry verifies the same
files even when a response is lost after the layout link.

Detached inspection needs the pack's retained layout pin and all original
ACK pins as independent inputs. It verifies the embedded manifest bytes,
the packed Parquet pin, schema, groups, and typed ordered membership before
filtering. The owner-retained layout pin comes from SQL-checked compaction;
the original manifests only attest to their own original Parquet pins and
membership. This is an additional archive representation. There is no
sidecar schema change, new ACK, catalog switch, or reclamation.

The reader opens only the content-addressed layout (up to 256 KiB) and
packed Parquet (up to 1 MiB). Each original batch is limited to 256 events,
64 KiB of manifest and 1 MiB of Parquet; a pack contains at most 1,024
events total. Any group's failure refuses the entire read, including when
the requested run has no matching rows.

To exercise the stock wheel and crash recovery with the installed CLI:

```sh
python3.14 -B tools/tests/packed_history.py "$INSTALLED_FLOW"
RF_M503_INSTALLED_FLOW="$INSTALLED_FLOW" cargo test --offline --locked \
  -p flow-store --lib wheel_installed_stock_pack_resumes_after_link_loss -- --ignored
```

The installed SQLite journey pins a completed generation and verifies its
two original ACK copies before packing. Under a non-root Linux owner, a
temporary archive write refusal leaves a real two-event reservation without
a manifest. Both stock pack sizes complete while that export is outstanding.
A successor selects different batches; the previous root still reports the
exact original pins, and a one-event export retry acknowledges the same
two-event reservation. With the enrolled workspace moved out of its
configured paths, `inspect-batch` returns both pinned original batches and
refuses a missing original manifest or Parquet file even beside a newer pack
containing the same rows. `inspect-pack` then reads the detached packs by
their own exact pins and rejects crossed, missing and damaged input. The
journey uses append-only retention and does not exercise reader retirement.

To extend that journey, supply the newer reader console:

```sh
python3.14 -B tools/tests/packed_history.py "$INSTALLED_FLOW" \
  --inactive-reader "$FLOW_WITH_INACTIVE_ACK_INSPECTION"
```

This leaves the original archive and successor catalog in place, takes a
fresh inactive SQLite metadata copy, and then moves the original native
database, control directory and task source offline. Both batches of the
old reader agree with the copy's original ACKs and exact typed rows, from the
original archive path and separately retained objects. The old sealed root,
original archive bytes and successor head stay intact. An active database,
a missing SQL ACK, a changed outcome digest and a missing original Parquet
file beside a newer pack all refuse. This is same-host filesystem evidence;
independently provisioned hosts and versioned-object archive access are
unqualified.

The restart fixture kills a subprocess immediately before or after the layout
link and retries two- and four-batch packs with the installed CLI. It checks
original links, the prior catalog head, and a pending export across both
boundaries. After removing the workspace it reads just the selected run
from packs that also contain independently ACKed batches for other runs.

#### Installed managed packed serving (R32-H, R32-P19)

The [managed packed request](../runbooks/local-history-packs.md#serve-packed-history-in-the-managed-catalog)
binds all 2–4 batches to one exact same-run SQLite read, bounded by the
existing 64-outcome run limit. The enrolled publisher reads the stock pack
and checks its typed rows against the selected ACKed SQL batches before taking
the native writer. At the expected-head switch it compares the exact SQL
batches and rechecks the open layout and data files against their bound archive
names, device/inode, size, mtime and ctime. This final check runs after the
pre-rename boundary and reads no pack contents. It relies on the existing
owner-controlled local scope and does not add a lock or change the pins.
Reopening a registered intent reuses its sealed projection and revalidates
the referenced archive objects; a completed retry cannot move the head.
The retention report verifies and exposes the layout pin alongside the
original manifest/data references for the immediately previous and current
completed roots.

The same static v1 reader pins the generation, opens the run detail and its
exact generation-local ACK copies, and checks batch order, membership and
selection identity before displaying rows. The root's layout pin identifies
the source of the sealed projection. The browser does not load Parquet or
claim archive-wide coverage. Checked capture, observed lineage, and asset
selections are separate requests.

```sh
"$CATALOG_BROWSER_PYTHON" -B web/catalog/managed_packed_browser_test.py "$INSTALLED_FLOW"
```

The fixture publishes an ordinary root followed by two- and four-batch packed
generations, rejects crossed, missing and damaged proofs without changing
the served root, and browses all retained views from static files with the
source workspace and archive removed. The browser rejects missing, crossed
or corrupt sealed ACK copies before displaying packed rows.

#### Private two-batch compaction and guarded generation switch (R32-H, R32-P19)

The Linux SQLite fixture now packs two SQL-ACKed batches from the same
archive into a new immutable Parquet object. It verifies the original
manifests, data pins, schema and all typed rows before copying the column
chunks. Each original batch remains one row group in the new file, ordered
by batch ID, not by an event cursor. The fixture bounds the inputs to two
nonempty v1 batches (at most 256 rows and 1 MiB of Parquet each) and refuses
output above 1 MiB. It reuses the archive's no-replace installer and the
scope and native writer fences for both file links. It verifies and syncs
the packed object and its directory entry before publishing the separate
layout, then verifies and syncs the layout and directory before returning
its exact pin. Discarding that return and retrying preserves both pins
and inodes.

**Manifest decision:** Keep `BatchManifest` v1 and native ACK unchanged.
The v1 path is derived from the batch ID, the SQL ACK and catalog copy pin
the original manifest bytes, and the exporter interprets the referenced
Parquet as exactly that one batch. Repointing two v1 manifests at a shared
file would change the ACKed digests and give each batch a file containing
other rows, without a row-group selector. Treating their union as a new
batch would invent a reservation and lose the original commit evidence.
The existing managed `archives` entries cannot represent either change:
the owner derives and verifies them from exact SQL ACKs, not from writer
proposals or a directory listing.

The private fixture's **history layout reference** is separate from the ACK list.
It pins `layout-<sha256>.json` by exact path, SHA-256 and length. The
layout is bounded to 256 KiB and versioned as
`rustflow.native-history-layout-fixture.v1`, which the installed reader
does not accept. It pins the single packed
Parquet object and maps each of two original ACKed manifest pins to its
row group and row count. Each mapping carries the exact original manifest
bytes, which bind the namespace, reservation incarnation, batch ID,
member IDs and original Parquet pin without requiring the original files
for the packed scan.

The fixture enrolls an isolated scope with explicit Linux unit-test sidecar
format **5**. The ordinary managed sidecar (format 2) cannot open it or
accept a packed catalog request. The fixture first publishes a normal v1 root
selecting both original ACKs. The successor's request names that exact
predecessor and the producer's exact layout pin. Capture binds the same
pin alongside the original SQL/manifest evidence; the intent seals a
`rustflow.packed-catalog-fixture/1` root containing the same `packed_layout`
pin. `archives` still pins the original manifest copies as evidence, not
as another row source. There is no reinterpretation of a v1 catalog
root or v1 archive manifest.

The existing scope lock, native writer fence, expected-head check,
immutable intent and synced rename/completion protocol own the switch.
Before intent and on initial switch or exact replay, the fixture
revalidates the pinned layout against the original batches. A capture
without intent cannot be retried under the same ID. An unresolved intent
blocks a competing generation. An identical-row layout with a different
pin does not authorize replay; neither do changed sealed root, layout,
packed bytes or unrelated serving head. After a lost rename response the
same request can complete the already visible generation without a second
rename. Losing the completion response likewise requires no second write.

A fresh read-only fixture reader selects the completed generation from
the sidecar, requires its pin to match the serving head, and reloads both
original SQL ACKs. It checks the captured evidence and catalog manifest
copies, then uses only the packed file to return each of the four exact
typed rows once. It fails on an unfinished switch or missing packed data
even if the originals are readable, and succeeds with the original
archive files unavailable to the scan. The original held root, its
manifest copies and its original archive files are preserved. A third
batch with a lost pre-ACK result remains outside the layout and is later
ACKed from its original manifest and Parquet pins.

#### Engine-stopped packed run page (private example, R32-H)

The same format-5 switch now projects the checked packed scan into a
bounded, static JSON run detail. In the example, both original SQL-ACKed
batches belong to the one selected run. The trusted fixture formatter reads
the packed groups against the exact batch operands from the native capture;
it does not add a second set of rows from SQL, the old generation or the
original Parquet. The writer still verifies the original archive pins and
rechecks the packed layout before sealing/switching or replaying.

**Serving decision:** Reuse the generation-local v1 page envelope, run
index/range and path/SHA-256/size member wire. Do not advertise this as a
`rustflow.static-catalog/1` root. The v1 browser schemas are closed, and
neither `archives`, attempt labels nor invocation-point evidence mean
“rows projected from this packed layout.” The private
`rustflow.packed-catalog-fixture/1` root already pins `packed_layout` by
exact path, digest and size. Keep `archives` unchanged as the two exact
original ACK manifest copies; add only a `packed_history` run-detail
payload, in the order of the layout's two row groups. Each group supplies
the original batch ID and typed outcome rows (including logical event ID,
exact invocation, decimal-string epoch, success and outcome digest).
Its same-position `archives` entry pins the matching original membership
evidence. No new manifest format, layout copy, endpoint or registry is
needed for a read. The layout pin is identity evidence, not a browser
fetch instruction; it transitively identifies the packed file and mapping.
Coverage is partial with no watermark; neither unlisted outcomes nor
overall run status are inferred.

After completion the example hands the consumer the immutable root pin.
With the native database, scope control and entire archive moved out of
reach (including the packed objects), the consumer reads that exact root,
its one run index and detail page, and its two pinned JSON manifest copies
from static files only. Each file is at most 64 KiB; the consumer checks the
generation, page kind, run, group membership and uniqueness, and recomputes
the exact native selection digest from deployment, run and original ACK pins
before returning the four rows once. It does not independently re-verify
Parquet provenance or row contents against Parquet: the exact root pin is
trusted and the published projection is the producer's checked result. It
refuses a wrong root, substituted page or manifest/reference, and missing
members. Even with the previous root at the mutable head there is no
fallback. The original reader's held root and original pins are unchanged.
The third pending export stays outside the selection and recovers its
original ACK.

**Production seam and dependency:** Put the checked, exact-run packed
read before the existing static formatter (`project_with_invocations`,
`seal`/`ranges` in the native catalog command), not in the browser or
behind a second publication. Pass it the checked rows, original ACK
copies and exact layout pin together with the same native cut. Reuse the
existing page codec and bounded member fetch, but recognize an explicitly
versioned packed-capable root and typed run-detail extension; leave v1
meaning unchanged. Use the existing capture/intent/completion authority to
select or deliver a *completed* immutable root pin. The mutable pointer
alone is not evidence of completion: a rename can precede its durable
completion record.

The original example uses a file-only client. The [detached GET example
below](#detached-packed-generation-over-static-http-private-example) uses
the same private decoder and producer, not the stock browser selector.

#### Verified inactive packed copy (private example)

The existing scoped restore preflight (`check_restore_catalog_in`) requires
absent packed pins, and the format-3/4 restore enrollment does not accept
format 5. The private consumer does not change either boundary. In a
quiescent fixture, the producer backs up the original native snapshot,
marks only the unpublished detached backup inactive, and uses
`restore_inactive` on that backup. It copies the immutable generation and
archive files to separate directories, with no target-side serving head,
enrollment, restore intent or sidecar. The live source remains active
under its original incarnation.

The consumer takes the publisher's exact completed root pin and run.
Under the existing scope guard it reads the original completion facts,
refuses an unresolved switch (including rename without completion), and
checks the two-entry chain: an ordinary predecessor and the selected
packed successor. It reopens the candidate database read-only and checks
inactive state and original deployment. For **both** generations it loads
the batch records from the candidate snapshot, compares the source
records and verifies the pinned original ACKs and Parquet, generation-local
ACK copies, sealed roots and pages in the candidate's directories. For the
successor it also rechecks the pinned layout, packed Parquet and exact
row groups, and compares all projected rows and ACK pins to that checked
selection. The pre-ACK reservation remains unacknowledged; the candidate
must have the exact reservation and both visible original object pins.
That test is positive reachability for this reservation, not evidence that
a missing manifest elsewhere means no staged work.

Wrong root, run or candidate SQL ACK, missing predecessor/page/copy or
archive references, and corrupt packed bytes prevent a checked result
even when the source objects are intact. With the candidate database and
archive then removed, the same original completed pin reopens the bounded
static page with four exact outcomes. The live database/WAL, serving head
and sidecar bytes are unchanged by the copy/check; the old reader's root
and original archive pins still resolve. Verification is not a lease or a
durable restore authorization.

**Inactive-only seal/reopen seam:** The test-only
`restore_handoff::packed_seal::CopyPaths` extends that checked copy under
the original scope lock. `seal` takes the exact completed root and run,
reuses the staged restore's closed-file digest (16 MiB fixture limit),
and exclusively creates and syncs the target marker. Its canonical
`rustflow.inactive-packed-selection/1` record (16 KiB maximum) binds the
original enrollment and deployment; exact target locators, directory and
database identities; the closed database digest; both completed roots and
a digest of their exact request/capture/candidate facts; and the original
reservation identity, membership and visible pins. Those facts bind both
sets of original ACK/Parquet and copied ACK/page pins, and the verified
layout in turn pins the packed data. Capture and reservation incarnations
stay original.

Before returning, `seal` verifies the marker and appends its exact receipt
(marker device/inode and digest) to the existing singleton `restore_intent`
journal slot in the **original** owner sidecar. Fresh private format-5
enrollment provisions that slot for the append-only
`rustflow.inactive-packed-custody/1` record, not a format-3/4 activation
intent. It uses the same enrolled control inode, destination lock, SQLite
commit and control-directory sync as the restore journal. No
`restore_completion` or activation path is available in this format.

`recover` takes independently trusted original enrollment inputs, the
exact target locators, completed root and run. It opens the owner sidecar
read-only under the original lock, requires the recorded receipt, rereads
its exact marker and reruns the completed-chain and object checks against
a fresh immutable SQLite read of the journal-free copy. It returns the
retained receipt and four exact outcomes only if the reproduced seal
bytes match. It does not infer the selection from a mutable head or fall
back to source objects. A subprocess exits after the owner commit and
directory sync but before delivering the receipt; a new lock holder
recovers it without changing the journal or target. The verifier refuses
a rename without completion, predecessor rollback, wrong run, a
same-inode database at a different valid SQL cut, journal overlays, marker
rollback, byte-identical database/marker/archive-directory substitution,
and missing or changed target pins. The original serving head, catalog
facts, native authority and pending reservation stay unchanged.

The caller must provision the private, quiescent, already durably copied
objects; this is not a live or adversarial same-user snapshot protocol.
A second subprocess exits after creating and syncing the marker but before
the owner append. The exact, readable marker and inactive copy confer no
recovery authority without the owner record. Recovery refuses and leaves
them untouched; neither recovery nor a repeated seal at that occupied
target adopts the marker. No search, receipt regeneration or replacement
target is part of recovery. The supported managed format 2 does not
express this custody; production still needs the reviewed owner and
storage contract described below. This adds no separate registry, active
restore, rebind, installed or serving route, power-loss qualification,
or reclamation.

#### Retained packed reader after a later switch (private example, R32-P19)

A pin acquired from the completed packed generation is usable even when it
is no longer the serving head. The fixture publishes an ordinary
predecessor, switches to a packed generation over two exact ACKs, then
uses the same owner to switch to a third generation that selects only a
different batch. The current-head packed reader refuses that ordinary
head. Independently, the retained reader reopens the original completed
root and its generation-local pages and ACK copies, then checks its
layout and Parquet against the independently retained native batches.
Both original row groups still match exactly. It takes no long-lived
destination lock, does not resolve a new pin from the mutable head, and
does not fall back to the original files or to projected rows if the
packed layout or data is missing or replaced. The static projection
alone remains a separate file-only read, not evidence the archive
objects are still present.

The protection here is the existing **append-only owner lifecycle**.
The later switch replaces only the serving pointer, leaving completed
facts and immutable generation-local files in place. The archive
installer never replaces published object names and removes only its
temporary staging link. The test checks the ordinary predecessor's root,
pages and ACK copies, the unchanged native ACKs, and the original
manifest/Parquet and packed layout/data pins at the same archive inodes.
The reader is not a lease. Its root pin is trusted from the original
completion, and its archive pins bind content, not individual file
inodes. This neither extends the inactive seal's exact two-generation
custody check to a later cut nor grants activation or serving authority.

The stock retention report still refuses format 5. Before permitting
any reclamation, the existing history owner would need a supported
retirement decision that preserves every still-authorized reader/export
and inactive restore chain, including the layout's data pin and the
original ACK, archive and generation-local evidence. The latest head,
surviving static projections, and readable pins cannot prove those
references are no longer needed. Retain the chain; no additional reader
registry or schema is introduced by this test.

```sh
CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 \
cargo test --offline --locked -j1 -p flow-store --lib \
  native_task::history_scope::tests:: -- --test-threads=1
```

#### Detached packed generation over static HTTP (private example)

The retained-reader fixture stops the existing managed switch after intent.
On a freshly acquired guard, an absent or same-length replaced layout or
packed Parquet file refuses at the last packed check before replacement.
Each refusal leaves the predecessor's head bytes and inode and the sidecar
facts unchanged. After the exact objects are restored, the fixture loses the
rename response. A visible packed root is not yet a serving grant. Replay
records completion with the same root and head inode, without recapture,
rerendering or another rename. A real later switch changes the managed head
to select only a different batch.

The opt-in HTTP case then detaches **verbatim** the completed packed root,
one run-index page, one run-detail page and two original ACK manifest
copies, with the later head left as a decoy. With native handles closed and
the database, control, archive and original destination moved out of their
configured paths, a stock Python static server serves the detached files on
loopback. The private client starts from the trusted completed root pin and
issues exactly five generation-local GETs, in the order above. It returns
the exact two original typed outcomes (one per batch), both original ACK
pins, and the original packed-layout pin. There is no lookup of the later
head, no Parquet download, no session call and no second publication.
A missing or same-length replaced detail object causes a refusal after the
third GET, without returning rows or fetching any fallback. Restoring the
exact bytes makes the same pin readable again.

This is a concrete producer/consumer example for the projection seam:
`static_fixture::project` consumes the checked two-batch packed scan at
managed capture; `static_fixture::read_run_with` verifies the resulting
bounded generation members before returning rows. The stock
`project_with_invocations` input has no packed layout/row attachment:
`archives` supplies ACK evidence, and task and invocation points describe
live-store evidence, not which exact outcomes came from the selected packed
groups. A production handoff would need the same authenticated completed
selection (deployment/incarnation, run and native cut, layout pin, ordered
original ACKs and typed rows), sealed by the existing publisher and
delivered as an exact root pin to a reader that understands that version.
The private format already exercises it; the closed stock v1 reader is not
changed. Static verification trusts the producer's checked projection and
does not attest that the source Parquet is still reachable.

```sh
cargo test --offline --locked -j1 -p flow-store --lib \
  detached_packed_generation_reads_exact_retained_rows_over_get_only \
  -- --ignored --test-threads=1
```

This checks one bounded run on local Linux SQLite and plain static HTTP. It
does not qualify stock-browser or installed packed serving, PostgreSQL,
power-loss durability, activated restore, reclamation, or broader catalog
discovery and lineage.

### Durable facts and handoff

Retain append-only facts for enrollment/authority handoff, capture start and
binding, immutable switch intent keyed by scope and generation, and
matching completion. Enforce one unresolved switch and one unresolved
authority handoff per scope: under the guard, check for either and append
the next permitted fact in a short `BEGIN IMMEDIATE` sidecar transaction.
Completion must refer to the exact intent and can be recorded only once;
replay compares the stored payload, not just the generation string.
Derive the expected head from the last completed switch (or absent at
enrollment), not from bytes found in the destination.
Compare bounded SHA-256 and length of the exact root bytes; only a
definitively missing directory entry matches `absent`.

1. **Capture.** Under the guard validate active authority and commit a
   scope-wide capture start before opening the native read cut. Bind that
   capture to the active capture incarnation, actual cut, coverage,
   explicit batch IDs, original batch incarnations and SQL ACK pins.
   Seal the generation and verify its members and selected archive bytes.
   An interrupted capture with no switch intent is not resumed; retry with
   a fresh ID and retain the original records and files.
2. **Register and switch.** Compare the expected head; durably bind the
   candidate root pin and sealed locator, predecessor pin, capture, and
   exact SQL/manifest/Parquet/catalog references in the intent. Hand
   protection from capture to intent in that commit. If confirmation is
   lost, reopen the exact intent before taking any filesystem effect.
   Under the guard revalidate active authority, sealed root, its indexed
   members and the registered archive references. Link the verified
   `root.json` to a fresh staging name **in the destination directory**,
   rename it over `catalog-v1.json`, sync that directory, then commit
   completion. This keeps both rename names under one directory sync and
   does not rely on `prepare_root`'s existing consumable `root.tmp`. Never
   remove or reuse orphan stage files to recover.
3. **Reopen.** Look up the same intent before comparing the head. A
   completed exact replay returns its retained result even after a
   successor, without renaming. Pending blocks new switches. With the
   candidate current, verify, sync and complete the same intent; with the
   predecessor current, verify and retry only that candidate. Changed
   replay input, invalid references or a third/unreadable head require
   refusal. Once intent is durable there is no automatic cancellation;
   any loss of final sync or completion confirmation leaves both roots
   protected.
4. **Reserve and ACK.** Hold the same guard across `reserve_history`,
   `HistoryArchive::publish` and ACK using the enrolled archive handle.
   The native reservation is durable before any file write and remains the
   authority for membership and ACK; the restore intent below binds evidence
   about it, not a second reservation. No visible manifest is a valid pending
   state, not evidence that no bytes were written. Catalog capture accepts only
   ACKed pins, not a pre-ACK recovery read.

**Inactive restore preflight (offline fixture only).** Under the guard, refuse
unresolved switches before deactivation and verify the served head against the
registered head. Deactivate the bound file, then use `restore_inactive` on that
file only, to a fresh target. In addition to native validation, verify the
catalog intents' original SQL batch identities and ACK pins against the copy.
The fixture checks up to 16 completed intents, refusing overflow, and reads at
most one outstanding reservation on each inactive file using
`outbox::load_batch`, not `reserve_history`.
Compare its exact source, batch ID and members on both files; if its
manifest is present, verify its references without publishing or ACKing it.
Preserve the sidecar rather than copying it with, or rolling it back to,
a SQL snapshot.

**Exact activation and rebind (explicit offline unit-test fixture only).**
Only explicit fixture constructors enroll fresh sidecars with both
`restore_intent` and `restore_completion`: version 3 for the original
handoff, or version 4 with preparation and staged seal records as well.
Normal enrollment, acquire,
and retention reporting still use sidecar 2, even in a unit-test binary.
Neither sidecar reader adopts the other's format. These version markers are
independent of the native SQLite format; sidecar selection changes neither
the native schema nor restore eligibility.

Ordinary `activate_restored` still chooses a fresh incarnation inside the native
transaction and returns it after commit; it accepts no caller pin. For the
fixture, the owner instead allocates a fresh pin before activation and appends
one private intent under the destination lock, with SQLite FULL sync and a
control-directory sync. It binds the digest of durable enrollment (including
the exact source locator, inode and deployment), the target locator, parent,
device/inode and managed marker, the intended deployment, the last completed
head pin (or absence), and the original pending reservation (batch ID, digest
of exact rows and any visible manifest/Parquet pins). The native executor
accepts only a handoff constructed by that fixture and borrowed from the held
lock, not a caller-supplied native handle or pin. It uses the same `IMMEDIATE`
activation transaction and mutation helper as ordinary restore: check the old
inactive deployment, schema, history and unsupported routes, recheck the
retained root/batch bindings and pending reservation against that transaction,
reject an already recorded incarnation, hold uncertain prior work, then
commit the exact fresh pin and generation floor together. Old handles remain
fenced.

On restart, the owner reopens the exact intent under the same lock and requires
the original source to remain inactive. The exact inactive target can consume
that intent; the exact target already active at the precommitted deployment,
with retained native history and references, can append one completion keyed
by the intent digest without activating again. Separate fixture processes exit
after the native commit and after the sidecar completion commit, each before
owner confirmation. A byte-identical active file at the intended
pathname still cannot settle if its inode differs; neither can the original
inode activated under any other pin. An inactive copy left before intent has
no activation authority. The fixture relies on the trusted owner to exclude
concurrent raw lifecycle operations and keep the target private from workers.

After settlement, fixture reopen returns a guard for the exact active target
while keeping the original enrollment, inactive source, archive and
destination lock. It does not require the restore-time reservation to remain
pending or the restore-time root to remain current. The current export path
ACKs that reservation in the target without changing its original source or
object bytes. The current expected-head publisher can then switch from the
pre-restore root to a new generation captured under the new incarnation.
The existing passive retention verifier checks both completed roots against
their respective capture incarnations; only the exact predecessor bound by
the restore intent may cross that boundary. It checks the sealed old root,
pages, manifest copy and original archive pins. Neither the bound predecessor
nor the append-only facts confer reader leases or reclamation authority.
Old captures remain readable, but are not new capture or switch authority for
the rebound publisher.

**Shared current selection (sidecar 4 fixture, not an activation grant).**
The managed catalog writer and passive reader use one reopen check. Both
take the independently trusted original `Locators`, scope ID and old
`Deployment`, plus the exact preselected target locator. Under the original
destination lock they open the enrollment and exact records read-only,
checking the enrolled control inode, the canonical preparation and staged
seal, their join to the canonical intent, and its digest-linked completion.
Neither opens a current native target before that completion, even when the
exact target is already active after a lost native reply. Only the separate
restore owner can activate or settle; selection never calls restore, commits
records, guesses an incarnation, or scans for another target. An already
pinned catalog reader keeps its immutable root and members throughout.

After completion both select only the bound active target and check its
retained deployment keys and reservation by identity. The catalog check uses
the exact restore anchor and the latest registered completion and predecessor,
not a directory or generation scan. A later completed catalog can replace
the serving head without moving the anchor. A missing, inconsistent or
unregistered head refuses; if a later rename lost its catalog completion,
only the writer naming the exact registered request can reopen for replay.
The passive reader does not promote that candidate and can reopen once the
publisher finishes. A completed restore with no catalog can report no head;
that is distinct from refusing selection. Existing catalog writes still
verify their own registered predecessor and candidate. Neither selector
cleans up the source, archived objects, staging links or old generations.

Production still needs an authenticated lifecycle owner and a fence shared
by native lifecycle, worker startup and managed history. The fence must
exclude raw restore/activate and premature target attachment, retire or
isolate old process/worker access, and make managed readers and writers
select the same exact replacement on every reopen. Source deactivation and
the local scope lock alone do not stop old user code, revoke external access,
or fence other copies. The owners must approve a production sidecar and
provisioning contract. Format 2 cannot express this authority; neither the
fixture nor ordinary native activation authorizes any installed route.

### Process loss before the restore intent

The sidecar-3 fixture exits a subprocess after `prepare` has committed
source deactivation and published the checked inactive SQLite copy, but
before `Handoff::begin` can write the target marker or `restore_intent`.
The restarted trusted owner supplies the original enrollment and the
preselected target independently of any discovery. `reopen_source` can
reacquire the original scope's lock for restore only. With no intent row,
`Handoff::reopen` (and thus `ScopeGuard::rebind`) returns
`CommandError::Format`, even for the exact original copy. Calling `begin`
again refuses the occupied target with `Rejected(Invalid)`; a fresh guessed target refuses
with `Rejected(Inactive)` against the enrolled source and is not created.
A byte-identical SQLite file at the preselected pathname on another inode
also refuses. Both have valid history and the same inactive deployment;
those facts, the pathname, and matching catalog bytes prove readability,
not which inode the owner produced. The enrolled archive marker still
denies unmanaged publication. A scan or guessed locator supplies no
additional authority.

The owner can explicitly leave both files inactive and preserve the
enrollment and archive. The fixture verifies both sealed generations and
their SQL batch and object pins after the loss, reads the original head
through an already-open descriptor, and checks the outstanding reservation
and visible manifest/Parquet without ACKing it. Nothing publishes, activates,
or rewrites the sidecar in this disposition. The fixture injects trusted
owner inputs; it does not implement operator authentication or record a
durable abandonment decision. Raw lifecycle methods are not a managed
recovery fallback, and must remain outside this custody boundary.

**Recoverable persist-before-deactivate (private format 4 only).**
The fixture injects independently trusted enrollment and target inputs.
Under the existing scope lock it checks that the exact target, marker and
SQLite journal paths are vacant. It commits and syncs one immutable
`restore_preparation` binding the original enrollment digest, target parent
identity and locator, planned fresh incarnation, completed head and pending
reservation pins. A prepared scope cannot export or publish even if
deactivation has not happened. Preparation is not an activation grant.

The owner deactivates the original native file, rechecks its identity,
history and retained pins, and uses unchanged native inactive-copy logic in
a new private directory under the native parent. Before linking anything
at the target, it validates the copy and syncs the closed database (bounded
to 16 MiB for this fixture), marker, staging directory and parent. It then
commits and syncs `restore_staged_seal`: the preparation digest, exact
staging locator and directory identity, database device/inode and closed
digest, and marker device/inode. Publication uses no-replace hard links and
syncs the target parent. Staging links are preserved; this fixture never
reclaims them.

A real subprocess exits after publishing both links and before recording
intent. Recovery with the original trusted inputs and lock checks the
inactive source and retained pins, the sealed bytes and both identities.
An absent final link can be recreated from verified staging; a substituted
database or marker is refused even if byte-identical. With a preparation
but no seal, recovery makes a fresh stage only if all final paths are still
vacant; it never scans for or adopts an unsealed file. An unexpected path,
pin or occupant cannot become activation authority.

Only the exact verified links can be joined to the existing `restore_intent`,
the first activation grant. After intent the usual native activation and
settlement path uses the bound identities and rechecks native state and
retained pins; the pre-activation file digest is not an invariant of an
activated database. The rebound fixture ACKs the original reservation and
publishes a successor without changing the earlier pinned generations.
Sidecars 2/3 and native formats are unchanged. This is a single same-host
fixture under trusted directory custody, not production authentication,
concurrent raw-file mutation protection, or host/power-loss qualification.

### Ordered producer/consumer example

1. In scope `S`, deployment `I1` accepts an outcome for run `R`. Reserve
   `B1` in native SQL, publish its exact Parquet and manifest, and ACK.
   Start capture `K1` durably, then read `R` with explicit `B1` in one
   snapshot. Bind cut `C1` and the ACK pin, seal `G1`, register
   `absent → G1`, switch, sync and complete. A static view pins the exact
   root bytes it received.
2. Reserve/publish/ACK `B2` for another accepted outcome of `R`, then
   capture `C2` selecting `B2`. Register `G1 → G2` before switching.
   Lose the result after rename. On reopen the candidate is current:
   verify, sync and finish the same intent before taking another switch.
   A fresh view pins `G2`; the first still resolves only `G1`'s members.
   A trusted offline reader verifies sealed `G1` against its retained pin,
   matches the manifest copy by digest and size to `B1`'s SQL pin, and
   decodes it to find the original Parquet pin.
3. **Private fixture handoff:** Reserve `B3`, publish its manifest and lose
   confirmation before ACK.
   After controlled inactive copy and activation to `I2`, reopen the same
   scope and archive. The outstanding SQL reservation is still
   `(I1, B3, exact members)`. Verify the existing bytes and typed rows,
   ACK `B3` under `I2` and leave both generations unchanged. A subsequent
   catalog publication uses `I2` and the registered predecessor `G2`.

## Focused verification

The managed SQLite export restart test kills the exporter immediately after
the Parquet link, then repeats the test after the manifest link. In each case
the native link fence is still held, the stage name is still present, and
the post-link directory sync and ACK have not run.
After the process exits, a read-only retention report still shows the exact
reservation. A missing manifest is indeterminate; the linked manifest case
returns positive pins for both files without acknowledging the batch.

A fresh `ScopeGuard::export_next(1)` resumes the original two-member batch by
ID, reuses the linked object bytes and inodes, and ACKs the exact manifest.
An event accepted after the crash that sorts before both original members
exports in the next batch. Previously served catalog roots and their archive
pins remain valid. The abandoned stage links remain untouched; this is
same-host process loss, not power-loss durability or reclamation evidence.

```sh
cargo test --offline --locked -p flow-store --lib \
  managed_export_reopens_after_link_loss -- --test-threads=1
```

Run the private restore composition and ordinary sidecar controls serially:

```sh
CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0 \
  cargo test --offline --locked -j1 -p flow-store --lib \
  native_task::history_scope::tests:: -- --test-threads=1
```

The stock format includes deferral and mapped support. This handoff input is
an ordinary test store without admitted deferral or mapped work.

```sh
cargo test --offline --locked -j1 -p flow-store -p flow-cli --lib --bins -- \
  native_task::history_scope::tests:: commands::catalog::composition:: \
  commands::catalog::managed::
```

The private tests use real SQLite enrollment, outbox ACKs, archive and sealed
catalog files. Fault points exercise capture-only interruption, durable
intent before rename, rename before destination sync, sync before
completion and loss after completion. Reopen checks both predecessor and
candidate, changed requests/pins, stale or inactive authority, a third head
and completed replay after a successor. The contention fixture checks an
independent guard and the raw native lifecycle write at the rename
boundary. The composition fixture verifies the original run pages,
manifest copy and Parquet pin after a successor, and rejects a different
run's batch. Legacy composition also checks unregistered success and
refusal. The `restore_handoff` fixtures additionally check inactive SQL copy,
catalog and pending-batch preservation, refusal before deactivation for an
unresolved switch or unregistered head, exact activation from durable intent,
real subprocess loss before intent with exact missing-intent refusal, crash
after native commit, and settlement without adopting a foreign
incarnation, inode or head or activating twice. Format 4 also exercises
positive pre-intent recovery after real subprocess exit, including missing
link completion and same-byte substitution refusal. Its shared selector
refuses both fresh consumers after the native commit but before settlement.
After the completion commit and another lost reply, it serves the exact
registered catalog to a fresh passive reader and reopens the managed writer
for export ACK and successor publication. Wrong locator, byte-identical inode
substitutes, wrong serving head and missing or contradictory records refuse.
Both activation journeys check passive retention and the still-open old root
descriptor. These tests do not prove a production rebind, physical power loss,
HTTP deployment, reclamation or the full R32-M5-03/M5-04 exits.

```sh
cargo test --offline --locked -j2 -p flow-store --lib native_history::tests::
cargo test --offline --locked -j2 -p flow-cli --bin rflow \
  successor_catalog_preserves_exact_reader_and_export_recovery_references
```

These two commands exercise the unregistered primitives, not managed
publication or planned guarded restore. The SQLite fixture exercises reopen
before publication, a durable data file
without a manifest, concurrent manifest publication, reopen before ACK,
idempotent ACK, a corrupt final file that leaves the batch reserved,
and recovery of both pending and acknowledged pins through inactive restore.
The catalog fixture publishes two actual SQLite catalog generations with
different acknowledged archive batches, then reopens the first generation's
sealed root and validates its exact archive member after the successor is
current. It also simulates an unavailable Parquet path after preparation and
an unknown result at the final directory sync; only the latter changes the
visible root. A third, pre-ACK manifest is independently required by export
recovery, which replays and ACKs the same pin after reopen. This exercises the
inputs to a future switch, without running a compactor or registering reader
lifetime.
The [real PostgreSQL outbox
fixture](native-task-postgres-outbox.md#standalone-real-server-verification)
also exercises the late commit and acceptance rollback cases on this interface.
