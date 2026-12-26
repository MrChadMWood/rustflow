# Pack and inspect history batches

Pack acknowledged history, read it back and serve it in the managed catalog. Install the preview and run a first DAG with the
[local workflow guide](local-preview.md).

## Pack acknowledged PostgreSQL history

Write an owner-private `ack-pins.json` with a `manifests` array containing
two to four exact `{path, sha256, size}` pins from `export-next-postgres` or
`read-ack-postgres`. Use the same owner profile and enrolled archive:

```sh
rflow history pack-postgres /srv/rustflow/pg-history.json /srv/rustflow/ack-pins.json
```

The owner rechecks the original batch identities, ACKs, and typed Parquet
rows in the bound deployment. While holding the existing archive lock it
installs the same immutable layout and packed Parquet format used by
`rflow history pack`. The original files, ACKs and catalog roots stay in place.
Retry with the same pins to identify the same layout; a later ACK does not
enter an existing pack.

### Compact a larger frozen ACK selection over multiple pages

Freeze the exact original manifest pins for the selection. Sort them by
their `batch-<digest>.json` paths and split into groups of two to four.
Avoid a singleton at the end by splitting a final group of five into two
and three. Build the pages from last to first in a private directory. Each
mode-`0600` JSON page has the shape
`{"version":1,"manifests":[…],"next":null}`. Set `next` to the `sha256:`
digest of the following page's exact bytes, or `null` for the last page.
Name each file `page-<its-byte-digest-without-sha256-prefix>.json`.

```sh
rflow history pack-postgres-page /srv/rustflow/pg-history.json \
  /srv/rustflow/frozen-plan "$PAGE_SHA256"
```

Retain the starting digest and each completed reply. The reply names the
current `page`, exact `manifests`, the `layout` and packed `parquet` pins,
and the next digest (or `null`). Resume by passing the last reply's `next`.
After a lost reply, pass the same current page again. This reproduces the
same pack identity and does not advance anything implicitly. The reader
checks the current page and its immediate successor by digest and refuses
overlapping or out-of-order ACK sets across the link. It does not search
for new ACKs or read the rest of the chain. A late ACK requires a separately
selected plan; it cannot change this one. `removal_authority` is always
`false`.

Each call reads at most two 2 KiB plan pages and packs one 2–4 batch
selection (at most 1,024 original outcome rows). Each original manifest
and Parquet object is limited to 64 KiB and 1 MiB respectively; the final
layout and packed Parquet are limited to 256 KiB and 1 MiB. If the encoded
pack exceeds a bound, split the selected ACKs into smaller groups where
possible and keep the original ACKs. The archive lock covers one pack,
while the SQL evidence snapshot and fenced file-link transactions cover only
its indexed ACK members. These are per-operation limits, not a limit on the
total number of selected ACKs.

### Publish and reopen a selected pack

To publish a compact view, first export an original archive-bearing catalog
using the installed wheel's reader. In the same SELECT-only catalog profile,
set `archive.packed_layout` to the returned `layout` pin. Set
`archive.batches` to the pack's exact original ACK pins for one run and omit
`invocations`, assets and other evidence selectors. Run `rflow catalog
export-postgres PROFILE DESTINATION` again. The packed rows and original
ACKs are checked independently, and the new root links to the original one.
Use a fresh destination if the existing static reader differs from the
reader bundled with this wheel; retain the existing destination for its
original readers.

After PostgreSQL stops, Chromium can reopen either sealed view over GET.
The compact view exposes selected packed outcomes and generation-local
manifest copies. It does not serve either Parquet file. For offline typed
inspection, use `rflow history inspect-pack` with the layout, packed Parquet
and independently retained original ACK pins. No pack grants removal or
scheduling authority.

## Read back one exact PostgreSQL history ACK

```sh
rflow history read-ack-postgres /srv/rustflow/pg-history.json "$BATCH_ID"
rflow history read-ack-postgres /srv/rustflow/pg-history.json --commit "$COMMIT_ID"
```

Use the original owner profile for the same active incarnation and exactly
one selector: the retained `sha256:<64 hex digits>` batch ID, or a known
native commit ID of one of its members. Both forms return `acknowledged`,
the exact `batch_id` and the retained `manifest` pin. For `--commit`, the
operator resolves retained membership and checks the native ACK in the same
read-only PostgreSQL snapshot. Both forms verify the pinned manifest and
typed Parquet rows in the enrolled archive.

Retain the batch ID with your export records. A successful export's retained
manifest pin names `batch-<64 hex digits>.json`; prefix those digits with
`sha256:` to recover its locator. If the export reply was lost and the batch
ID is unknown, use `--commit` with a commit ID known to belong to that export.
The command cannot identify the lost batch without an exact locator or a
known member. Directory contents and the newest batch do not establish which
export acknowledged.

The command does not reserve or acknowledge anything. An error, including
`HISTORY_ACK_UNCONFIRMED`, leaves the outcome unconfirmed. Missing, pending,
damaged or mismatched evidence does not prove rollback or authorize repeating
the operation.

## Inspect PostgreSQL archive objects after a catalog switch

Use the [static PostgreSQL catalog exporter](local-catalogs.md#attach-acknowledged-batches-to-a-postgresql-run-catalog)
to publish two consecutive archive-bearing generations to the same owner-controlled
catalog destination, with no intervening publication. Both must use the same
deployment incarnation and enrolled archive; each can select its own set of
one to eight acknowledged batches.
Keep the catalog export profile for the head. Run as the archive and catalog
filesystem owner using the same dedicated Unix-socket SELECT-only login as
the exporter:

```sh
rflow history inspect-retention-postgres /srv/rustflow/catalog-reader.json /srv/rustflow/catalog
```

The head seals the previous root's exact pin under the publication lock. The
command follows this pin from the current serving head; it does not search the
generations directory. It verifies both roots and their selected catalog manifest
copies, checks the original batch ACKs in one read-only PostgreSQL snapshot,
and verifies the enrolled manifest and typed Parquet for each selection. The
`rustflow.postgres-catalog-archive-retention/1` report lists `previous` and `head`,
each with the `root` pin, selected `run`, and the `batch_id`, `catalog_copy`,
and `archive.manifest` and `archive.parquet` pins for each selected batch.
Root and catalog-copy paths are relative to the catalog destination; archive
paths are relative to the enrolled archive.

`required_archive_objects` lists the verified original manifest and Parquet
pins under `archive_binding`. Each row gives the object kind, exact pin, and
`required_by` list of sealed root pins. When two inspected generations depend
on the same original object, the object appears once with both roots. The
generation-local manifest copies are distinct and stay in the per-generation
report. For a compact root, the inspector also verifies and lists its
`pack` and records its layout and packed Parquet in `required_archive_objects`.
If the head is compact, use the catalog profile with its exact `packed_layout`.
`removal_authority` is always `false`: an object absent from this
bounded answer can still be required elsewhere.

Add `--include-older` to verify one more retained generation. This requires
three consecutive qualifying publications. The inspector follows the exact
previous-root pin sealed inside `previous`, verifies all three selections in
one SQL snapshot, and adds an `older` entry with the same fields. Retain the
older-only objects named by that entry even when neither newer root selects
them. The default pair does not check those objects. There is no path or
root argument for substituting an older generation.

`HISTORY_POSTGRES_RETENTION_UNAVAILABLE` includes a first publication, a head
without a qualifying immediate predecessor, crossed or damaged evidence, or
an unavailable archive or PostgreSQL login. Inspection leaves the serving head
unchanged. If an original archive object cannot be read, stderr additionally
identifies its ACKed batch, expected pin, and `missing`,
`wrong_version_or_corrupt`, or `unreadable` status. The command exits nonzero
without a partial report. A changed serving head during inspection also
refuses. RustFlow
workers and publishers can be stopped; PostgreSQL must
still be available for this ACK check. A detached static view can verify its
sealed manifest bytes. A detached `inspect-batch` can verify a separately
retained pin and Parquet, without checking a live ACK or catalog switch.

This is evidence for the selected acknowledged archive objects in the pair
or bounded three-generation chain.
It does not verify catalog pages, pending exports, actual reader access,
complete archive coverage, a reader lease or a retention window, and grants
no deletion authority.

## Inspect one detached history batch

Keep the `manifest` pin (`path`, `sha256`, `size`) from an acknowledged
`rflow history export-next`, `rflow history export-next-postgres`, or
`rflow history read-ack-postgres` response.
You can also use `archive.manifest`
from a verified previous or head root in `inspect-retention` or
`inspect-retention-postgres`. Save just
that pin as an owner-private JSON file (mode `0600`).

Copy the pinned manifest and its referenced Parquet file into a directory
you control. Keep their original relative names. The archive copy needs
only those two files; the pin file is a separate input.

```sh
rflow history inspect-batch /srv/rustflow/detached-archive /srv/rustflow/ack-pin.json
rflow history inspect-batch /srv/rustflow/detached-archive /srv/rustflow/ack-pin.json --run "$RUN"
```

The command verifies both objects and every typed row before returning
retained outcome metadata in commit-ID order. `--run` filters those
verified rows by exact run ID. `no_match` means there is no matching row in
this batch; it says nothing about other batches or the live deployment.
Missing, mismatched or damaged evidence refuses the whole read.

The reader needs no database, task source, service or enrollment sidecar.
It verifies evidence against your retained pin; neither a manifest on disk
nor a pin generated from an arbitrary copy can establish acknowledgement.

To also verify the original ACK in a quiescent, inactive SQLite database, pass
its absolute owner-private path. For example, use a supported
[SQLite recovery copy](recovery.md#sqlite) before activation:

```sh
rflow history inspect-batch /srv/rustflow/history-archive /srv/rustflow/ack-pin.json \
  --inactive-db /srv/rustflow/restore/native.sqlite
```

Use the original archive directory or a retained copy with both exact objects.
The database must still have the reservation's namespace and incarnation.
The read checks the ACK pin and every typed row against one read-only SQL
snapshot, before applying any run filter. The result identifies this proof as
`inactive_sqlite_ack_and_caller_retained_manifest_pin`. An active database,
missing ACK, changed SQL row or missing archive object fails the whole read.
Neither the original enrollment sidecar nor source database is needed when
checking the copy. This verifies one batch; it does not establish copy custody,
verify a catalog root, resume publication or authorize activation or deletion.

## Pack and inspect acknowledged history batches

On stock Linux, keep 2–4 distinct `manifest` pins from acknowledged
exports in the same enrolled SQLite archive. Save each `path`, `sha256` and
`size` object in a mode-`0600` JSON file under the `manifests` key:
`{"manifests": [FIRST_PIN, SECOND_PIN, THIRD_PIN]}`. The batches can belong to
different runs. Pass the enrolled profile used to export them:

```sh
rflow history pack /srv/rustflow/history.json /srv/rustflow/ack-pins.json
```

The reply contains a `layout` pin and a `parquet` pin. The pack has one
group per batch in batch-ID order, regardless of input order. Each group
has up to 256 events. The packed Parquet is limited to 1 MiB, and the layout
to 256 KiB. The command verifies the current native ACKs and original rows
before publishing either object. If the result is unconfirmed or lost, repeat
with the same profile, pins and wheel; the same immutable objects are verified
and reused. Original batches, pending exports and catalog roots remain in
place. `pack-two` uses the same layout and accepts exactly two ACK pins.

Save just the reply's `layout` object in a mode-`0600` `layout-pin.json` file.
Copy only the layout and its packed Parquet file to a detached directory,
keeping their original names. Keep the independently retained ACK pins:

```sh
rflow history inspect-pack /srv/rustflow/detached-pack /srv/rustflow/layout-pin.json \
  /srv/rustflow/ack-pins.json --run "$RUN"
```

The reader requires all the original ACK pins for the pack. It verifies every
embedded manifest and all packed rows before returning exact-run rows, ordered
by event ID within each batch. Groups without matching events retain their
batch metadata and have an empty `events` list. `no_match` applies only to
this pack. The read needs no SQLite database, original archive files, sidecar,
or catalog. Use a layout pin from a successful pack response: a self-generated
layout pin does not prove that the packed rows were verified against the
original ACKs.

## Serve packed history in the managed catalog

Use `rflow catalog publish-managed PROFILE REQUEST` with the same enrolled
profile used to create the pack. In the owner-private request, set
`packed_layout` to the exact `layout` object returned by `rflow history pack`.
Under `batches`, list all 2–4 original `batch_id` values in ascending order.
Select the exact `run`, leave `assets` empty, and omit `observation` and
`--capture-pins`. Each selected batch must belong entirely to that run,
which can have at most 64 accepted outcomes. Use the `generation`
and `expected` fields; keep the original request for retry.

The publisher verifies the original ACKs, archive files and packed rows
against the native selection. The existing destination reader files must
match the bundled reader for this wheel. A successful publication seals
the selected packed outcomes in the run's indexed static detail and keeps
previous generations available. The browser verifies the sealed detail and
original manifest copies using GET; it needs neither SQLite nor the archive
layout or Parquet files. Unlisted outcomes are unknown.

`rflow history inspect-retention` reports the verified `packed_layout` pin
for a packed generation. Original batch files and pack files stay retained.

The managed SQLite writer and
[`rflow history inspect-roots`](local-history.md#inspect-managed-sqlite-archive-roots) share a
native archive root verifier. It verifies the last completed head, any sealed
unfinished publication (before or after head replacement), and the outstanding
export reservation at one locked cut. A capture without a publication intent cannot replay a
head switch. A reservation with missing or damaged files is indeterminate,
not absent. Original acknowledged batches under review are selected by exact
ACK pins and remain obligations even when a pack overlays their rows.

Pass independently named obligations in `RetainedHistoryPins`: an exact
completed generation for a surviving reader or snapshot, an exact original
ACK for an archive-backed consumer, or the exact ACK operands of a stock
pack replay. Include its layout pin if known; otherwise its output is
unknown, not unreachable. Omitting one name leaves all other names and
native obligations intact. The verifier checks the layout's actual
packed Parquet pin and the originals needed by writer replay; the standalone
browser still reads only the sealed catalog projection.

Pending task admission and consumption use native receipts and
artifact pins; worker checkpoints use a separate artifact pin. They do not
look up Parquet by task, commit age or an outbox delivery flag. A snapshot
that retains archive evidence supplies its exact pin; this API does not
discover detached snapshots, arbitrary reader processes or unrecorded pack
requests. It is not a durable lease service. No missing reference,
unpin, or successful inventory authorizes eviction. There is no archive
deletion or shared-storage guarantee.
