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

## Proposed local root registration contract (R32-M5-03 / M5-04)

Use one trusted publisher/recovery owner for a provisioned pairing of a native
coordination namespace, an archive root and a dedicated static destination.
Bind registrations to that pairing independently of paths in catalog JSON.
Only the current deployment incarnation may initiate new publication. Older
roots and reservations keep their original identity across inactive restore.
This is a behavioral contract for a local filesystem publisher, with no new
record encoding or storage format selected.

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
   names the catalog pages. Hand off protection from the in-flight export to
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

**Producer/consumer example.** The SQLite catalog exporter captures cut `C1`
with acknowledged batch `B1`, seals `G1`, registers `absent → G1`, and publishes
it. A static view opens `G1`. The producer then registers and publishes
`G1 → G2` with cut `C2` and acknowledged batch `B2`. The view can still resolve
`G1`'s manifest copy and pages; a fresh view sees only `G2`. A trusted offline
reader given `G1`'s registered root pin and `B1`'s SQL pin verifies the sealed
root, matches the copy by digest and size, and decodes it to obtain the original
Parquet pin. Independently, the recovery owner reopens reserved `B3` after
manifest publication but before SQL ACK, validates the existing manifest and
typed rows, and acknowledges that same `B3`, regardless of the catalog head.
The fixture below demonstrates these concrete file and SQL inputs; it has no
authoritative registration step.

**Integration boundary.** The native/storage owner must supply the durable
scope identity and protection/serialization seam shared by catalog capture,
`HistoryOutbox` reservation/ACK and restore/activation. In particular,
activation must fence the old publisher and reconcile unresolved intents
against the matching destination before taking new ones. `export_selected`
currently receives a committed read result; acquire scope protection before
that read and hand the verified pins from `prepare_root` to the retained
intent before `switch_root`. The current rename has no conditional authority,
and neither a directory handle nor workspace `RetentionRoot` supplies this
inventory. Until that seam exists, the current adapter supplies positive
references for known records only. Keep retention append-only, including
staging and orphan files. Compaction needs the additional event-coverage and
conditional replacement proof; there is no reclamation, object-store
publisher or new public route here.

## Focused verification

```sh
cargo test --offline --locked -j2 -p flow-store --lib native_history::tests::
cargo test --offline --locked -j2 -p flow-cli --bin flow \
  successor_catalog_preserves_exact_reader_and_export_recovery_references
```

The SQLite fixture exercises reopen before publication, a durable data file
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
