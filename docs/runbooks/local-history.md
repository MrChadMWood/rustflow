# Export run history

Export retained SQLite and PostgreSQL history and inspect archives. Install the preview and run a first DAG with the
[local workflow guide](local-preview.md).

## Export retained SQLite history

On Linux development wheels, the deployment owner can export native task
outcomes to Parquet, including outcomes already accepted before enrollment.

1. Retain the exact namespace and incarnation. `rflow capture init
   /srv/rustflow/capture` reports both and creates `native.sqlite`; for an
   existing store use the identity from trusted provisioning.
   Create three separate, empty owner directories for the archive, managed
   destination, and private control, using mode `0700`.
2. Create `/srv/rustflow/history.json` mode `0600`, under trusted ancestors.
   Substitute your actual identifiers and absolute paths:

   ```json
   {
     "version": 1,
     "namespace": "workspace:r128:00000000000000000000000000000000",
     "incarnation": "00000000000000000000000000000000",
     "native_db": "/srv/rustflow/capture/native.sqlite",
     "archive": "/srv/rustflow/history-archive",
     "destination": "/srv/rustflow/history-destination",
     "control": "/srv/rustflow/history-control"
   }
   ```

3. Run `rflow history enroll /srv/rustflow/history.json`. Add the returned
   `scope` to the same private profile. Enrollment does not take over a
   previous publication or move an already enrolled store.
4. Run `rflow history export-next /srv/rustflow/history.json --limit 256`.
   `acknowledged` returns a committed manifest pin; the manifest pins the
   immutable Parquet file. `no_work` means this cycle found no pending
   reservation or unassigned outcomes. The limit (1–256) applies only to new
   reservations.

After an unconfirmed export or lost reply, rerun against the same profile.
A pending reservation resumes with the exact original members, even if the
new limit is lower. A batch already acknowledged is never repeated; the next
response describes that export cycle and does not settle the lost reply.
`HISTORY_SCOPE_UNAVAILABLE` does not report outbox state.

For a batch that belongs to one run, pass its exact native run ID:

```sh
rflow history export-next /srv/rustflow/history.json --limit 64 --run "$RUN"
```

The scoped response includes `run`; `no_work` applies only to that run.
New reservations require a run with at most 64 accepted outcomes, including
ones already exported. `HISTORY_EXPORT_RUN_TOO_LARGE` refuses a new scoped
reservation; the deployment-wide command remains available.

A pending batch entirely from the selected run resumes unchanged, even if
the limit is smaller or the run has grown. `HISTORY_EXPORT_RECOVER_FIRST`
means the pending batch contains an outcome outside the selected run. Rerun
without `--run` against the same profile to finish that original batch, then
retry the scoped export. Already acknowledged batches are not repartitioned.

## Include observed lineage in a managed catalog generation

Use the enrolled `rflow catalog publish-managed PROFILE REQUEST`
path with one retained native run and its selected same-run ACKed history
batches. To include one source from the stock local OpenLineage journal, add
an `observation` object to the owner-private generation request:

| Field | Value |
| --- | --- |
| `workspace` | Absolute path to the private stock observation workspace |
| `workspace_id`, `incarnation` | Exact identities from the observation `init` receipt |
| `catalog_intent`, `source_intent` | Retained intents from observation `catalog` and `register` |
| `source_registration_record_id` | `record.record_id` returned by `rflow observation intent` for that registration |

The publisher verifies the selected registration in the observation journal.
Keep the generation and expected-head rules; use a fresh generation
ID to publish a newer observation cut. The browser labels both independent
cuts and shows reported upstream claims with their own occurrence IDs. A
poison diagnostic does not replace the last applied evidence. A crossed
selection refuses without replacing the registered head. The managed page
limit still applies, including observed pages.

Keep the original generation request for exact retry. Once registered for
publication, it reuses the original observation seal without reopening that
workspace, even after a newer observation or serving head. The enrolled
native history scope still verifies the retained archive and root pins.
This selection is available on the managed path; omit
`--capture-pins`. After publishing, both databases and the producer can be
offline for static browsing.

For two local sources, register each source under a separate producer
root, then register both in one stock `rflow observation catalog WORKSPACE
CATALOG_INTENT FIRST_SOURCE SECOND_SOURCE`. Apply at least one turn for each
source with the `rflow observation step` command. Set `observation`
in the managed request to a two-element array of the selection objects above,
in the registered order. The two entries share a workspace, incarnation and
catalog intent; each retains its own source intent and registration record ID.

The publisher captures both sources at one held observation snapshot,
separately from the native read. Both sources need applied progress and a
latest turn of `APPLIED`, `UNCHANGED`, or `CLOSED`. Missing, crossed, repeated,
or poisoned members refuse the pair without moving the serving head. The
one-source object still shows the latest diagnostic alongside retained applied
evidence. Stopped browsing uses the same static reader and labels equal
observations by their original source. Keep the original request for exact
replay of a sealed generation even after the observation workspace is offline.
The existing managed page ceiling applies to the combined selection.

## Publish a settled owner-PASS delivery for stopped inspection

For the supported local SQLite ordered capture, retain the exact confirmed
delivery, its original sensor evaluation ID, and the acceptance commit of
the same-version check required by the owner. This can be the initial
delivery or the accepted ordered correction with its own required PASS.
Export the confirmed consumer
run's history. Set `run` in the managed request to the confirmed
consumer run, leave `assets` empty, and select the one acknowledged batch
containing its confirmation commit.

Save a mode-`0600` JSON object with these fields as `ordered-pass.json`:

| Field | Value to retain |
| --- | --- |
| `format` | `rustflow.catalog-ordered-pass-pins/1` |
| `workspace`, `incarnation`, `run` | Enrolled deployment and exact confirmed consumer run |
| `confirmed` | `revision`, `task`, `operation`, `producer_commit`, and `recipe`; use the original canonical `exact_selection` string as `recipe` |
| `confirmation_commit` | Accepted consumer commit |
| `evaluation_commit` | Acceptance commit of the required same-version check |
| `sensor_evaluation` | Original sensor admission's `evaluation` ID |

```sh
rflow catalog publish-managed /srv/rustflow/history.json /srv/rustflow/first.json \
  --capture-pins /srv/rustflow/ordered-pass.json
```

The publisher verifies the pins against retained native evidence. The static
page shows the confirmation, the PASS's original gate role, and the selected
sensor admission revision. A correction uses its own exact recipe,
evaluation, acceptance receipt and archive pin. Its PASS does not replace
the initial view, and the initial PASS cannot authorize a correction view.
It labels
pending work and completed-empty evidence as not selected, and the independent
destination as not observed. Keep both original request files for exact retry.

## Inspect retained history after a catalog switch

After publishing a managed SQLite catalog and its successor with
`rflow catalog publish-managed PROFILE REQUEST`, stop the workers, exporter
and publisher. Keep the enrolled profile and the `root` object from the
**immediately previous** publication acknowledgement. Save just that object
(`path`, `sha256`, `size`) as an owner-private JSON file (mode `0600`).

```sh
rflow history inspect-retention /srv/rustflow/history.json /srv/rustflow/previous-root.json
```

The report verifies the previous root, the current completed serving head,
and both generations' pages, manifest copies and selected archive objects.
Paths in pins are relative: `root`, `pages` and `catalog_copy` are in the
catalog destination; `archive.manifest` and `archive.parquet` are in the
enrolled archive. The report reads the enrolled SQLite files and objects, so
they must still be available.

`pending_export.status` is `absent` when the SQL snapshot shows no pending
reservation, `pinned` when the reservation's manifest and Parquet match, or
`indeterminate` when the proof is incomplete or damaged. `absent` says
nothing about files or unassigned outcomes, and `pinned` is still
unacknowledged. `indeterminate` includes the batch ID only if the native
reservation could be verified.
`HISTORY_RETENTION_UNAVAILABLE` means the scope or two-generation proof
could not be verified. The command does not recover or acknowledge exports,
inventory files, or grant permission to delete anything.

## Inspect managed SQLite archive roots

With the Linux SQLite workers, exporter and catalog publisher stopped, use
the existing enrolled history profile and an owner-private references file:

```sh
rflow history inspect-roots /srv/rustflow/history.json /srv/rustflow/references.json
```

Use absolute paths and mode `0600`. For just the roots known to the stopped
scope, save `{"version":1,"acknowledgements":[],"retained":[]}`. To verify
additional evidence, populate the two arrays as follows:

| Field | Entries |
| --- | --- |
| `acknowledgements` | Up to 16 exact original export ACK `manifest` pins. |
| `retained` | Up to 16 entries with a unique `holder` and a `reference` object. A holder is a non-secret label of 1–128 ASCII letters, digits, or `_-.:`. |

Each `reference` has one of these shapes (each pin is the retained JSON
object with `path`, `sha256`, and `size`):

| `kind` | Other fields |
| --- | --- |
| `generation` | `root`: exact completed publication `root` pin. |
| `batch` | `acknowledgement`: exact original export ACK `manifest` pin. |
| `pack` | `acknowledgements`: 2–4 distinct original ACK manifest pins; `layout`: exact pack `layout` pin, or omit it if unknown. |

The references file is limited to 32 KiB. Keep distinct holders as distinct
entries even if they share a pin. For example, a snapshot and a reader may
reference the same older generation.

The JSON report `rustflow.history-archive-root-inventory/1` lists verified
roots: the last completed head, any sealed unfinished switch, any pending
export with verified files, the selected ACKs, and the named holders. A switch
to a candidate head still retains the last completed head until completion
is recorded. Each entry includes `batches`, `archive_objects` relative to
the enrolled archive, and `generation` relative to the catalog destination
when applicable. An exact pack without its layout reports
`pack_output_unknown: true` and still verifies the original ACK operands.
The report carries `removal_authority: false`.

`HISTORY_ROOT_INVENTORY_UNAVAILABLE` means the scope or a required reference
could not be verified. For example, a pending reservation with files still
missing refuses the whole report. The command uses the existing destination
lock without waiting or creating a lock. It opens both SQLite databases
read-only; normal SQLite WAL coordination sidecars may still be used.
This is positive evidence for the inspected references, with no directory
scan, reader registration, or discovery of detached holders.

## Export outcome history from dedicated local PostgreSQL

On Linux, `rflow history enroll-postgres` binds one active, unlinked
preview deployment to one private local archive. Initialize the preview
through the PostgreSQL task path first. Use a dedicated PostgreSQL
16+ server with TCP disabled (`listen_addresses = ''`), `fsync` enabled,
and an owner-provisioned Unix socket with peer authentication. The login
must own both the database and `flow_native_v1`, and be able to execute
`pg_catalog.pg_control_system()` to identify the cluster. The history
commands do not provision roles, servers, or databases.

Use a `0700` socket directory with a `0700` socket, or a `0750` directory
with a `0770` socket of the same group. Both must have the configured
server OS owner and trusted parents. Create an empty, durable `0700`
archive directory owned by the CLI operator under trusted parents. Save a
mode-`0600` profile with the exact namespace and incarnation of the active
deployment, for example:

```json
{
  "version": 1,
  "namespace": "EXACT_NAMESPACE",
  "incarnation": "EXACT_INCARNATION",
  "socket_dir": "/srv/rustflow/pg-socket",
  "socket_owner_uid": 1000,
  "port": 5432,
  "database": "flow_preview",
  "owner_role": "flow_owner",
  "archive": "/srv/rustflow/pg-history"
}
```

```sh
rflow history enroll-postgres /srv/rustflow/pg-history.json
rflow history export-next-postgres /srv/rustflow/pg-history.json --limit 128
```

The profile selects the socket explicitly; ambient DSNs do not select the
database. Enrollment requires one native incarnation and no prior history
batches. It binds the deployment, database, cluster and owner to the archive's
exact path and filesystem identity. Treat the database owner, socket
provisioning, and archive owner as trusted. Use a dedicated primary; physical
clones, failover, and moving the enrolled root are outside this path. Database
recovery commands refuse an enrolled database because they cannot transfer
the archive binding to a restored incarnation.

Each call reserves at most 256 new committed rows, or resumes the entire
outstanding batch even when the retry passes a smaller limit. It reports
`no_work` or an `acknowledged` manifest pin. Publication verifies and syncs the
Parquet file and manifest before recording the pin in PostgreSQL. Retry an
interrupted export with the same profile: an unacknowledged reservation
retains its original members and reuses any exact published objects. If the
ACK committed but the reply was lost, the next export may advance. Use exact
ACK readback to check the original batch before starting another export. Preserve the archive
and database after an unconfirmed enrollment or damaged object; there is no
automatic rebind, overwrite, or cleanup.

This path exports native outcome history only. You can additionally pack
exact ACKed batches in the same enrolled archive. Reclamation is outside
its scope.
