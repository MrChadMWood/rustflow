# Replay OpenLineage segments

Ingest OpenLineage events written by other tools and read sealed objects from S3-compatible storage. Install the preview and run a first DAG with the
[local workflow guide](local-preview.md).

## Replay local OpenLineage segments

The stock wheel can record OpenLineage 2-0-2 observations in a separate,
owner-private SQLite journal. This route needs a workspace on a local Linux
filesystem with the [storage capabilities](storage.md#storage-capabilities)
and the journal's verified SQLite build. It uses
fixed limits, including 16 KiB per source object or event frame. Use only
authorized nonsecret bytes: raw events and extension facets are retained.

Create a private producer directory (mode `0700`) and choose a new workspace
path under a trusted parent. Use a distinct `command:r128:` followed by 32
lowercase hexadecimal digits for each new `INTENT`. Retain those IDs for
retry.

```sh
umask 077
rflow observation init "$WORKSPACE" "$INIT_INTENT" > init.json
```

Save the following shape in a mode-`0600` `registration.json`. Use the
`operational_profile_id` from `init.json` for `PROFILE_ID` and its
`openlineage_bundle_digest` for both `BUNDLE_DIGEST` values:

```json
{
  "wire": "rf-local-indexed-observation-dev/1",
  "source": {
    "schema_version": 1,
    "profile": "INDEXED_BATCHES/1",
    "source_id": "orders",
    "locator_scope": "direct-local-files",
    "privacy_policy_id": "EXACT_NONSECRET_OBSERVATION_V1",
    "source_policy_id": "immutable-generation/1",
    "operational_profile_id": "PROFILE_ID",
    "producer_registration_id": "orders-owner-registration"
  },
  "producer_id": "orders-producer",
  "generation_id": "first",
  "head_locator": "head.json",
  "producer_order_contract": "rf-generation-u64-order/1",
  "event_key_contract": null,
  "event_schema_bundle_digest": "BUNDLE_DIGEST",
  "facet_schema_bundle_digest": "BUNDLE_DIGEST",
  "required_facets": [],
  "head_policy": "exclusive-owner-replace/1",
  "framing": "openlineage-2-0-2-jsonl/1"
}
```

```sh
rflow observation register "$WORKSPACE" "$SOURCE_INTENT" "$PRODUCER_DIR" registration.json
rflow observation catalog "$WORKSPACE" "$CATALOG_INTENT" "$SOURCE_INTENT"
```

Use the installed `rflow.observations.publish_openlineage_segment` with
that registration and the exact bytes of a completed segment. Each JSONL
record must end in LF; keep an incomplete tail in the producer's own
active file. Use a fresh locator for every immutable segment, pass the
previous head on rotation, and set `seal=True` only to close the generation.
`COMPLETE` is a reported event, not a seal. The JSON framing
`openlineage-2-0-2-json/1` accepts one document per segment.

The SDK uses an exclusive kernel lock on a persistent private directory named
`.HEAD.owner` (for example, `.head.json.owner`). Keep that directory in place.
`OBSERVATION_PUBLICATION_BUSY` means another publisher holds the lock; resolve
its outcome before retrying. An older SDK cannot publish over this directory.
The current SDK refuses an occupied regular marker from an older publisher;
if one is stranded, use a fresh producer directory and registered generation.

For one private append-only JSONL file, use the installed
`publish_openlineage_append` instead of selecting the segment bytes yourself.
Keep `active.jsonl` in the registered directory, owned by you with mode
`0600`. Either pause writes during each snapshot or have every writer use
`flock(LOCK_EX)` on that same file descriptor for each append, including any
buffer flush. For example, in the running producer:

```python
from fcntl import LOCK_EX, LOCK_UN, flock

with open(active_path, "ab") as stream:
    flock(stream, LOCK_EX)
    try:
        stream.write(chunk)
        stream.flush()
    finally:
        flock(stream, LOCK_UN)
# The producer can keep running.
```

Unlock explicitly rather than relying on close. A child that another thread
of the producer is spawning holds a copy of the descriptor until its `exec`.
With close alone, that copy would keep the lock held.

Take one snapshot at a time:

```python
from rflow.observations import publish_openlineage_append

# Only the first turn of a fresh registration starts at None.
head = publish_openlineage_append(producer_dir, registration, "active.jsonl",
                                  previous_head=None)

# Later, after appending more bytes to the same file:
head = publish_openlineage_append(producer_dir, registration, "active.jsonl",
                                  previous_head=head)
```

Pass the last exact publication head on every continuation. An incomplete
trailing record is left for the next turn. With no new complete record and
room left in the segment, the call returns the same head. If a writer holds
the lock, the snapshot declines to wait and raises
`ValueError("OBSERVATION_APPEND_BUSY")`: retry with the same previous head.
The shared lock covers the bounded read and identity checks and is released
before publication. A new head means one immutable segment is published and
ready for a native `step`. Publication and native
application have separate cursors; check each step before continuing. Keep the
SDK's returned head, or recover an applied head from the turn's
`discovery_intent` using `rflow observation intent` and reading
`record.payload.data.head`. After a publisher crash or lost reply, stop other
publication and inspect the registered head:

- If the head still matches the last known head exactly, retry the pending
  input with that head. The SDK rechecks its manifest and uses a fresh append
  locator. For explicit segment publication, supply a fresh unused locator.
  Files outside the published head chain remain untouched.
- If the head advanced, verify the registration, expected sequence, manifest,
  predecessor, and exact intended bytes and seal before stepping that
  publication. Keep the verified head; retry native application with the same
  step intent if its reply is lost.

A missing expected head, crossed evidence, or changed completed prefix is a
refusal to continue under that evidence. Do not restart at `None` or remove an
owner marker to bypass a refusal.

Each call checks a local file of at most 1 MiB and publishes up to 16 KiB of
complete lines. A missing file, mismatched device/inode identity, or truncated
or edited completed prefix refuses continuation. The owner must keep the same
file for the generation. Use a fresh registration and
catalog for deliberate rotation or correction. `seal=True` requires the turn
to reach the end of the file with new complete records and no partial tail.
Seal only after the producer's final append. Advisory locks do not constrain
writers that ignore them; keep those writers quiescent during the call.

```sh
rflow observation step "$WORKSPACE" "$STEP_INTENT" "$CATALOG_INTENT" "$PRODUCER_DIR"
rflow observation inspect "$WORKSPACE" "$CATALOG_INTENT"
rflow observation lineage-snapshot "$WORKSPACE" "$CATALOG_INTENT" "$SOURCE_INTENT"
rflow observation intent "$WORKSPACE" "$STEP_INTENT"
```

Check the turn status: `APPLIED` records the exact bytes and advances the
applied cursor; `POISON` retains a refusal without applying even a valid
prefix. Publication order permits late event timestamps. Inspection and
historical intent lookup need the journal only. Retrying a committed step
with the same intent and catalog returns the original turn without reading
the producer directory. There is no background file watcher or schema URL
fetch. Imported events grant no native task or publication authority.

### Take turns across two registered producers

Register each producer's private directory separately, with distinct
`source_id` and `producer_registration_id` values. Keep each registration
intent together with its directory. Pass one or two intents to `catalog` in
the desired turn order:

```sh
rflow observation catalog "$WORKSPACE" "$CATALOG_INTENT" "$FIRST_SOURCE" "$SECOND_SOURCE"
```

For a new catalog the first turn selects the first source. Each `step`
still takes just the directory for **one** source. To resume, run
`rflow observation inspect "$WORKSPACE" "$CATALOG_INTENT"`. If `latest_turn`
is `null`, use the first source. Otherwise look up `latest_turn.intent_id`
with `rflow observation intent`. In the returned `record.payload.data`,
`next_source` is the zero-based index into the catalog receipt's `sources`
list (`0` for first, `1` for second). A `step` response has the same field
under `turn.record.payload.data`. The catalog receipt itself is also
available through `intent`.

Serialize fresh turns for a catalog when selecting directories from these
receipts. The retained writer cursor decides which source a turn can read.
A committed closed, unchanged, poison, unavailable, or wrong-directory
turn rotates to the next source without applying bytes. Exact committed
replay returns the original turn and does not rotate. Use `lineage-snapshot`
with either original registration intent for that source's applied receipt
and attributed claims, even after both producer directories are offline.

### Read sealed objects from a versioned S3-compatible bucket

A source can also be one exact object version in a bucket with versioning
enabled. The producer uploads the complete standard-event bytes (the same
framings and 16 KiB limit as a local segment) to the workspace's managed key
with its own S3 tooling:

```text
rustflow/artifacts/<WORKSPACE_HEX>/blob-<SHA256_HEX>
```

`WORKSPACE_HEX` is `receipt.workspace_id` from `init.json` without its
`workspace:r128:` prefix; `SHA256_HEX` is the SHA-256 of the exact bytes. Keep
the version ID the provider returns for that upload. The owner then seals it
in a mode-`0600` `object.json`, with the record count of the bytes:

```json
{"bucket": "observations", "version_id": "VERSION_ID",
 "blob_digest": "sha256:SHA256_HEX", "byte_count": 1311, "frame_count": 4}
```

Use the registration shape above with `"profile": "SEALED_ATTEMPT/1"`,
`"locator_scope": "sealed-managed-s3/1"`, `"head_locator": "sealed-object"`
and `"head_policy": "sealed-managed-s3/1"`, and a fresh `generation_id` for
each object. Registration does not contact the bucket; it reports the
`bucket` and managed `key` it sealed.

```sh
rflow observation register-s3 "$WORKSPACE" "$SOURCE_INTENT" registration.json object.json
rflow observation catalog "$WORKSPACE" "$CATALOG_INTENT" "$LOCAL_SOURCE" "$SOURCE_INTENT"
rflow observation step "$WORKSPACE" "$STEP_INTENT" "$CATALOG_INTENT" "$PRODUCER_DIR" \
  --object-store object-store.json
```

The object store configuration is an owner-private (`0600`, not a symlink)
JSON file; it is the only place the credentials are read from, and they are
never printed or retained:

```json
{"endpoint": "https://s3.example.internal:9000", "bucket": "observations",
 "region": "us-east-1", "access_key_id": "...", "secret_access_key": "...",
 "ca_file": "/absolute/ca.pem"}
```

`ca_file` is optional for HTTPS (the system bundle is used otherwise) and not
allowed for `http://`. A read-only principal limited to
`s3:GetObjectVersion` on the managed keys is sufficient. Pass the producer
directory when the catalog has a local source and `--object-store` when it
has a sealed one; the selected source decides which is used. If the needed
one is missing, the step fails with `OBSERVATION_SOURCE_NOT_CONFIGURED` and
commits nothing.

A sealed turn makes one GET of exactly the sealed version (never the latest)
and checks the returned version, byte count and SHA-256 before parsing.
Verified bytes are judged like a local segment: `APPLIED`, or `POISON` for a
partial final record, an invalid record or a different record count, with no
valid prefix applied; later turns of that seal return `POISON_UNCHANGED`
without another GET. After a seal is applied its later turns are `CLOSED`
without a GET. A transport, version, byte-count or digest failure records a
`POISON` turn whose `retry_key.object.access` is `UNAVAILABLE_OR_UNVERIFIED`
and whose outcome names the failure (for example
`ARTIFACT_STORE_UNAVAILABLE`, `ARTIFACT_OBJECT_MISMATCH` or
`ARTIFACT_DIGEST_MISMATCH`). It applies nothing, keeps the source's applied
progress, and lets the catalog's other source take the next turn. The next
turn of the failing source repeats the exact GET; the same failure again is
`POISON_UNCHANGED`, and a verified read is applied. Each read is bounded to
30 seconds. Inspection, lineage snapshots and exact replay need neither the
bucket nor the configuration.
