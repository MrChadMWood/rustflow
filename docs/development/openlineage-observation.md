# Standard OpenLineage on the local observation writer

The installed local route imports sealed producer snapshots into the existing
indexed observation journal. It does not require a listener or start an
executor. Use it only for explicitly authorized **nonsecret** bytes; SQL,
URLs, extension data and raw events are retained, not redacted.

## Publish, ingest and inspect

1. Use the [stock wheel runbook](../runbooks/local-openlineage.md#replay-local-openlineage-segments)
   to initialize a private workspace and select one or two owner-registered
   local producer directories, in turn order. A stock pair must use distinct
   registered directories, source IDs and producer registration IDs.
   The fixed CLI profile uses the existing indexed genesis, owner lock, journal
   and projection. It does not accept a `--candidate-profile` override.
   The ordinary registration, manifest and head fields are in
   [the indexed observation schema](../../schemas/observation-indexed-dev-v1.schema.json).
2. In the registration select `openlineage-2-0-2-json/1` for one JSON document
   per segment, or `openlineage-2-0-2-jsonl/1` for one record per LF-terminated
   line (CRLF accepted; no blank lines). Set both bundle digest fields to the
   `openlineage_bundle_digest` returned by `init`, the SHA-256 of the
   [support inventory](../../crates/flow-model/src/observation/event/openlineage-2-0-2-support.json).
   Set `required_facets` to `[]` and
   `event_key_contract` to `null` for these raw framings.
3. In an owner-controlled directory, publish immutable segment bytes and the
   manifest before replacing the registered head. `publish_openlineage_segment`
   in `rflow.observations` takes the exact bytes of a complete snapshot plus
   a fresh `locator` and the previous head, if any. It does not reserialize
   events. With JSONL, keep an unterminated tail in the producer's active file.
   Finish that record and rotate to a fresh immutable segment, or use the
   [append snapshot helper](#owner-controlled-jsonl-append-snapshots). Set `seal=True`
   only when closing the registered generation; reported `COMPLETE` does not
   close it. For trusted producer order or event keys use the separately selected
   `openlineage-2-0-2-envelope/1` and `publish_indexed_segment` instead. The
   envelope is transport metadata, not part of a standard OpenLineage event.
4. Run `rflow observation step` with the workspace, fresh step intent, exact
   catalog intent and producer directory. The writer first acknowledges the
   exact validated raw segment. `APPLIED` then records occurrences, projection
   and applied progress together, bound to that raw acknowledgement. If the
   process exits between these commits, retry the **same step intent and
   catalog**. The writer completes it from the raw acknowledgement even if the
   producer directory has been removed. A different new step intent in that
   workspace returns `OBSERVATION_RAW_PENDING`; it cannot skip or replace the
   bytes. Reusing an applied step intent resolves the retained result without
   source access. `inspect` reads the passive view at the current cut;
   `lineage-snapshot` selects the exact registered source within that catalog;
   `intent` passively reads an exact historical receipt including the raw
   capture and per-record byte ranges. A fresh reader does not open producer
   files or require writer ownership. Overlapping `step` calls contend for
   the existing workspace writer lock: a busy caller can look up its original
   intent, and, when it owns the writer, replay that same intent. A closed
   generation yields `CLOSED` for a fresh turn without reading its source.
   For a pair, the catalog's retained `sources` list and the last committed
   turn's `next_source` index determine which directory to pass next. `inspect`
   identifies that last turn; `intent` reopens it without a producer.
   A committed disposition advances the turn cursor independently of applied
   progress. Non-applying turns keep the selected source's prior applied
   receipt. They cannot change the other source's progress.

The [focused CLI journey](../../tools/tests/test_standard_observation_journey.py)
uses both the public `rflow` entry point and the SDK publisher from the same
installed wheel. Run it from the repository root, with a private temporary
directory on a local filesystem that the store admits (see the
[storage capabilities](../runbooks/storage.md#storage-capabilities)):

```sh
FLOW_INSTALLED_OBSERVATION="$VENV/bin/rflow" TMPDIR="$SCRATCH" \
  "$VENV/bin/python" -IB -c 'import sys, unittest; sys.path.insert(0, "."); unittest.main(module="tools.tests.test_standard_observation_journey", verbosity=2)'
```

The gate and the acceptance cases run the same tests from the wheel alone:
`tests/installed/standard_observation_journey.py WHEEL --wheel-sha256 DIGEST`
installs the wheel offline into a fresh venv and runs them in that venv's
isolated interpreter. `--case g` runs every local test that needs no native
fixture. `--case s20` adds two `rflow catalog export-sqlite --observation`
generations with the producer offline, which publish identical observation
pages that cite the retained raw occurrences. `--case s21` runs the two
explicit paths. `--case s23` runs the installed engine of `rflow observation
step` under GDB and SIGKILLs it when the raw acknowledgement's COMMIT has
returned, before the turn and its projection. Recovery then replays from
durable raw storage with the producer offline. The kill needs Python-enabled
GDB and the wheel's `flow-local.debug`, as `ordinary_keyed_seal_loss.py` does.

The `FLOW_BINARY` mode remains available for development fixtures that use
the explicit profile, including the separate pinned native reader test.
The two-source journey uses identical producer claims and job/dataset names
under separate registrations. It checks retained turn order, wrong-root
refusal, unavailable/poison/closed turns, a healthy source applying late data
while the other is blocked, and exact replay and per-source lineage receipts
after removing both producer paths. Static publication still selects one
explicit observation source at a time. A separate journey reports producers,
namespaces, jobs and datasets that differ only by case, a trailing separator
or whitespace. Each remains a distinct reported claim, run state and explicit
lineage edge; nothing folds case, trims names or treats a producer as an alias.

## Recover a crashed local publisher

Indexed publication holds one nonwaiting exclusive `flock` on an empty
mode-`0700` directory named `.HEAD.owner` inside the private producer directory.
Only the producer's effective user may own both directories. The marker stays
in place for the generation; do not move, delete or replace it. A process exit
releases the kernel lock; a normal return or error unlocks the descriptor
explicitly first, so a child spawned by another thread of the publishing
process cannot keep it held until that child's `exec`.
`OBSERVATION_PUBLICATION_BUSY` means another publisher
holds it; wait for that publisher to resolve its outcome before retrying.

The marker uses the old exclusive-create name, so a legacy publisher cannot
run over a current marker. A regular marker from a legacy publisher is refused
as `OBSERVATION_LEGACY_OWNER_MARKER`, even when its process is known stopped.
Use a fresh registered generation and private producer directory if a legacy
marker is stranded. A fresh or quiescent directory with no legacy marker can
use the current SDK without changing its head or manifest format.

After a crash, quiesce publication and inspect the registered head. If it still
exactly matches the last known head, the SDK can retry the pending input after
rechecking that head and its manifest. Use a fresh locator for an explicit
segment; an append snapshot generates its own. A segment, manifest or staged
head left outside the published head chain has no publication authority and
is left in place. An occupied locator is not adopted or overwritten.

If the head advanced without a reply, compare its registration, sequence,
immutable manifest and predecessor with the one expected advance, and verify
the exact intended segment bytes, framing and seal. Step the verified head
and retain or replay that native step intent. Do not retry publication with
the old head or republish already applied bytes. A crossed or inconclusive
head is a refusal to continue, not authorization to infer progress. Native
`intent` and replay remain the authority for what was applied.

## Owner-controlled JSONL append snapshots

`rflow.observations.publish_openlineage_append` is an alternative producer
publisher for one local JSONL file per fresh `INDEXED_BATCHES/1` registration.
The SDK opens the private source by basename inside the registered directory
and requires a singly linked regular file owned by the caller. Owners may
pause appends as before or have every writer take an exclusive `flock` on
its descriptor for that exact file through each append and buffer flush. The
SDK makes one nonwaiting shared `flock` attempt on its opened descriptor.
`OBSERVATION_APPEND_BUSY` publishes nothing; retry with the exact same previous
head. The read and the existing pre/post checks remain bounded, and the reader
unlocks and closes the descriptor before publishing, so a cooperative writer can append
again while immutable publication proceeds. The lock is advisory: writers
that do not participate must be paused during the snapshot.

The publisher hashes the whole previous completed prefix before selecting any
new bytes. The file identity binds the directory and file device/inode
coordinates and the basename; use a stable file in an owner-controlled local
directory. Locking does not authorize truncation, editing, or rotation within
the registered generation.

Only bytes after the retained cursor and through an LF are published, without
reserialization. An incomplete final frame has no retained cursor or coverage.
A turn reads at most a 1 MiB file and publishes at most one 16 KiB segment, with
smaller segment limits optional. If the next line reaches the turn limit
without an LF, the call refuses. Call with `seal=True` only after the final
append; it requires new complete bytes ending at the end of the file in that
turn. Native ingestion still validates every
published frame; a poisoned segment does not advance application.

The append publisher stores its continuity evidence in the existing immutable
segment locator: `rf-append-v1-<file-identity-sha256>-<end-offset-hex>-<prefix-sha256>-<nonce>.jsonl`.
The offset is exclusive and includes the final LF. The manifest binds that
locator to the segment version, size, frame count and raw digest. The retained
discovery and occurrence locators record the publisher's source coordinates;
native acceptance proves the exact published segment and its attribution, with
no read of the mutable file. Native offsets remain segment-relative. For an
append locator, the original file offset is `end - segment_byte_count +
event_offset`. There is no separate append journal, and the publisher's byte
cursor is distinct from the native applied manifest/segment cursor.

On a missing or changed file, crossed prefix, lost or stale head, or closed
generation, the SDK refuses to publish. It does not rewrite known heads or
erase partial producer data. Keep the exact previous head and do not mix in
manual segment publishing. A deliberately replaced file, or one whose
published prefix cannot be honored, needs a fresh registered generation and
catalog; outstanding old receipts remain readable. Append snapshots use the
same [publisher lock and recovery rules](#recover-a-crashed-local-publisher).

The installed append journeys apply a complete CRLF record while the next
record is partial, later apply the completed older-dated line once, and
read the original native receipts with the producer offline. The live fixture
keeps a separate cooperative producer running, checks that an exclusive
lock refuses the snapshot without publication, then retries after unlock.
It loses the native step reply and recovers the original `APPLIED` turn
by intent and replay. The quiescent fixture checks source/head disappearance
and prefix truncation, divergence and file replacement, and opens passive
readers while writer ownership is held.

## Occurrences, progress and projection

- The receipt identifies the registered source, immutable version and position
  (byte offset in JSON/JSONL, frame ordinal in the envelope), with exact
  capture bytes, segment digest, record range and exact event digest. A JSONL
  LF is a delimiter, not part of the record; any preceding CR is retained in
  the record bytes. Producer URLs inside events are attributed claims, not
  authentication of the registering source. Run IDs identify reported runs,
  not event occurrences. Equal bytes at distinct positions/versions remain
  distinct without a separately declared stable event key. A stable key can
  group exact republications while retaining physical witnesses; different
  bytes or order for the same key retain conflict evidence instead.
- Publication sequence, producer order and event timestamp are distinct.
  Rotate to a fresh segment locator/version. A partial producer tail is not a
  published segment; the helper refuses an unterminated JSONL snapshot. An
  incorrectly published malformed or truncated segment records a poison
  disposition without committing its valid prefix or advancing applied
  progress. Discovery alone is not acceptance. Past immutable locator changes
  are conflicts, not cursor restarts. Use a corrected source generation when
  immutable source claims cannot be honored.
- The ingest cursor is manifest publication sequence and segment progress,
  not a maximum `eventTime`. A newly published immutable segment can contain
  events dated before any event already accepted. START and OTHER do not
  erase a terminal assertion; contradictory terminal assertions are shown
  as conflicts. Job and dataset declarations do not fabricate a run. Before
  and after datasets can share a name without sharing their input/output facet
  context. Where a trusted producer ordinal is supplied, a higher comparable
  ordinal replaces the whole earlier facet in its scope even if the higher
  ordinal's event has an older timestamp; no JSON deep merge.
  Without comparable order, the inspection retains alternatives instead of
  inventing a latest facet. Historical captures remain inspectable either way.
- Input/output membership does not imply edges. The event-local lineage view
  presents explicit dataset/job targets and inputs as reported. On overlapping
  dataset targets the recognized explicit facet takes precedence; the legacy
  column claim remains retained and marked ineffective. With an uninterpreted
  explicit facet, legacy precedence is unknown rather than assumed. The view
  does not join distinct events into a synthetic edge or resolve an omitted
  job identity beyond the declaring event context.

The local R32-G/P20 journey accepts COMPLETE, JobEvent and DatasetEvent from
an open generation. While the producer writes an older-dated START and a
partial OTHER, the publisher refuses to seal that incomplete snapshot;
the original head and applied receipt remain unchanged. After finishing the
tail, the producer publishes a fresh, explicitly sealed rotation. Overlapping
calls with the same turn intent apply it once. Equal COMPLETE bytes in the two
segments have distinct physical occurrences. With the producer offline,
inspection still reports COMPLETE as an observation, preserves the exact raw
extension facet, and attributes the late OTHER's edge to its original time
and one occurrence ID. That ID hashes the registered source ID, immutable
segment version and exact JSONL byte offset from the applied receipt. Exact
replay returns the original receipt; a fresh turn returns `CLOSED` with no
source reads. The observation workspace has no task admissions or completions.

A separate local control publishes a sealed segment with a valid prefix and
a malformed event after prior progress. `POISON` retains the previous applied
receipt, cursor and projection; the same head reports `POISON_UNCHANGED`
without reparsing the segment. The malformed seal does not close the applied
generation. The ordered-envelope case verifies whole-facet replacement by a
later ordinal with an older timestamp, while `intent` still returns the
superseded facet in its original event bytes. The installed fixture also
refuses a copied producer directory and a crossed catalog on retained-turn
retry while preserving applied progress. These checks cover the stock local
indexed journal. The focused raw recovery fixture uses a same-source native
crash-test binary to kill the writer after the raw commit and before
projection. It then removes the producer directory and uses the stock CLI for
passive inspection and original-intent retry. This boundary does not include
uncoordinated mutable tailing, arbitrary object listing or version fallback,
the complete producer/facet or S3 matrix, or Parquet and static catalog export.

## Coverage and limits

Event envelope: OpenLineage **2-0-2** only, root URL or exact matching
`#/$defs/RunEvent`, `JobEvent` or `DatasetEvent`. This is a bounded structural
importer, not a generic JSON Schema validator. It rejects ambiguous event
families, duplicate JSON members, unsupported core schema versions and
malformed known envelope fields. Optional facets require base producer/schema
members and are preserved as exact JSON, including unknown extensions and
numbers not representable in the typed projection. Replay never fetches a
schema URL. Accepted payloads stay under the workspace profile's source,
memory, work and response bounds; resource refusal is not successful ingest.

| Facet data | Passive interpretation in this cut |
| --- | --- |
| SQL, schema, dataset version | Query/dialect, observed field descriptions, and producer-reported version. No inferred schema compatibility or schema version from the facet URL. |
| Explicit lineage and column lineage | Event-local precedence; literal `DIRECT` value derivation and `INDIRECT` match/filter influence stay distinguishable. Unclassified dependencies are not inferred. |
| Read/write subsets | Recognized location, partition and compare/binary condition descriptions are retained as structured metadata, not evaluated or used as a completeness assertion. |
| Output dataset rename | The [LifecycleStateChangeDatasetFacet 1-0-0](https://openlineage.io/spec/facets/1-0-0/LifecycleStateChangeDatasetFacet.json) in `RunEvent.outputs[].facets.lifecycleStateChange` attributes a `RENAME` with `previousIdentifier` (namespace and name) to that exact output. Both the schema root and its exact `#/$defs/LifecycleStateChangeDatasetFacet` fragment are accepted. |
| `rustflow_transform` | Optional `urn:rustflow:openlineage:transform:1` job facet: MERGE match predicate, optional keys, ordered `branches` and reported `captureMethod`. No SQL parsing, branch execution or row proof. |
| Other or uninterpreted facet versions/shapes | Exact raw facet and event retention; no semantic projection. |

The pinned inventory lists exact interpreted facet versions. `NORMALIZED` means
selected shape checked and represented for inspection, not verified producer
truth; a supported whole-facet tombstone is represented as a deletion claim.
No facet is used for readiness, publication, checks or native completion. Even
`COMPLETE` remains an observation.

The rename projection is a reported old identifier paired with the output's
current identifier, not a catalog alias, a lineage edge, a physical rename or
a scheduler transition. `RENAME` without a previous identifier, the other
valid lifecycle operations, other facet versions and other placements remain
raw-only. For the supported version and placement, a malformed `_deleted`
marker is rejected before application. `_deleted: true` is a whole-facet
tombstone, not a dataset `DROP`; otherwise the operation and any supplied
previous identifier must be well formed.
A strictly later comparable producer order can replace a rename with that
tombstone; the old exact facet and source version remain available through
the historical intent. Unordered claims do not establish which came last.

The offline CLI journey verifies the exact attributed rename and subsequent
tombstone after removing the producer directory. The database cut can advance
on writer reopen without changing the applied receipt or inspection evidence.
The journey also checks that an invalid rename following a valid event, and
conflicting reuse of an immutable locator, leave the accepted view and applied
progress unchanged. These checks do not requalify the installed HTTPS fixture.

The installed route admits the local journal's Linux local-filesystem/SQLite
boundary (see the [storage capabilities](../runbooks/storage.md#storage-capabilities)), with a fixed 16 KiB object and frame cap and bounded
journal reads. Large histories can hit a resource limit. The workspace is
separate from the ordinary task database. There is no background tail watcher,
all-facet qualification, or native catalog/Parquet join on this route.

## Trusted in-process sealed S3 adapter

`flow_runtime::observation::sealed_s3` uses the same journal and parser for one
exact version per source registration. Use `SEALED_ATTEMPT/1` with both
`locator_scope` and `head_policy` set to `sealed-managed-s3/1`, and `head_locator`
set to `sealed-object`. This is not a live head: the trusted registration seals
one existing managed S3 `ArtifactRef` and the expected record count. The
journal's head and manifest encodings are derived from that seal, not fetched
from the provider. The retained witness contains the exact artifact reference
(workspace, bucket, provider version, expected byte count and digest, with the
managed key derivable from workspace and digest). Use a fresh generation for a
different object. All three standard-event framings use the existing parser.

The runtime takes a deployment-owned `S3VersionReader`, not a URL, endpoint,
credential, object key, or version supplied by a step request or an event. It
uses the configured verifier for one bounded GET, checking workspace/bucket,
provider-returned version, byte count and SHA-256 before projection. Missing,
unverified or corrupt versions never advance applied progress and never fall
back to latest. A committed intent and passive inspection resolve entirely from the
local journal. This does not reauthorize native work or show that remote bytes
remain available.

Once the exact version is verified, its content is judged like a local
segment. A partial final record, a malformed or unsupported event, or a frame
count different from the seal records a `POISON` turn with the refusal code
and no occurrences, capture bytes or projection; no valid prefix is applied
and the source's applied progress is unchanged. The refusal advances the fair
turn cursor, so other sources in the same catalog continue. Because the seal
fixes the only eligible bytes, later turns for that registration return
`POISON_UNCHANGED` with `source_access:NOT_REQUIRED`, without another GET or
parse; use a fresh registration for corrected bytes. Exact replay returns the
original refusal. The local directory route refuses to adopt a sealed turn,
including a sealed refusal. After the seal is applied, later turns record
`CLOSED` without another GET, like a closed local generation.

A transport, version, byte-count or digest failure (or an expired read
deadline) does not identify the sealed bytes, so it is not a content
judgement. It records a `POISON` turn with no capture, occurrences or
projection whose retry object is `{source, sealed, access:
"UNAVAILABLE_OR_UNVERIFIED", outcome, policy}`; the step reports
`source_access:"UNAVAILABLE_OR_UNVERIFIED"`. Applied progress is unchanged and
the fair cursor advances, so one unreachable or misbehaving bucket does not
hold the other sources of a shared catalog. The retry object differs from the
content refusal's, so the next turn of the same source repeats the exact GET:
the same failure again records `POISON_UNCHANGED` against the first refusal,
a different failure records a new `POISON`, and a verified read is applied in
full. This mirrors an unavailable local head. No partial response is ever
retained. A later sealed object can deliver older-dated events; publication
order admits them and a late `START` or `OTHER` does not erase an earlier
`COMPLETE`. The native regression
`cargo test -p flow-runtime --test sealed_s3_observation` exercises these
cases with an in-process exact-version reader and the stock verifier.

### Stock installed route

The wheel's `rflow observation register-s3` seals one exact object version from
an owner-private object file (`bucket`, `version_id`, `blob_digest`,
`byte_count`, `frame_count`) in the stock fixed profile. The managed key is
derived from the observation workspace and digest; registration makes no
request. `rflow observation step ... [DIRECTORY] --object-store FILE` steps a
catalog of one or two local and/or sealed sources: the selected registration
chooses the local directory or the configured client
(`flow_runtime::s3_client`, shared with the installed managed-object store).
The configuration file is owner-private JSON (`endpoint`, `bucket`,
optional `region` and absolute `ca_file`, `access_key_id`,
`secret_access_key`); credentials never come from argv, an event or the
registration, and are never printed or journaled. Requests are path-style
HTTP/1.1 with AWS Signature Version 4, HTTPS through rustls with the
configured CA or system bundle, one connection per request, and a 30 second
deadline per sealed read. Two sealed sources in a catalog must name different
exact objects and registrations. See the
[runbook](../runbooks/local-openlineage.md#read-sealed-objects-from-a-versioned-s3-compatible-bucket).

`tests/installed/s3_observation.py WHEEL` verifies this route with only the
installed wheel against a disposable versioned MinIO (cached image
`minio/minio:RELEASE.2024-08-17T01-24-54Z`, loopback HTTP) and the
fault-injecting relay in `tests/installed/minio_fixture.py`: all three event
families, duplicate records, standard and unknown non-ASCII facets, similar
producer/namespace/job/dataset names, a mixed local/S3 catalog with identical
bytes kept as separately attributed occurrences, exact version selection while
a newer version is latest, a partial tail and an invalid record (`POISON`, no
valid prefix, no later GET), out-of-order and delayed delivery keeping
`COMPLETE`, transport/version/digest failures of one source that do not hold
the other source's turns, exact replay with the service and producer gone,
and no credential bytes in outputs or the journal. It uses the fixture's
administrative credentials as the product principal and does not exercise
TLS or a least-privilege policy; the live HTTPS operator fixture below covers
those for the private reader.

### Private Linux operator caller

Build only the opt-in operator binary, outside the public wheel:

```sh
cargo install --offline --locked --debug --jobs 1 --path crates/flow-cli \
  --features operator-observation-reader --bin flow-observation-reader \
  --root "$OPERATOR_INSTALL"
```

The trusted launcher queues one JSON packet (at most 64 KiB, no ancillary
descriptors) on an inherited Linux Unix `SOCK_SEQPACKET` stdin before directly
starting the caller, with no arguments, under a dedicated nonroot observation
UID. Keep the parent alive: the caller requires its kernel peer PID to be the
current parent and requires distinct launcher, caller, provider and task UIDs.
The deployment controls who can launch as those roles, closes other descriptors,
and uses private paths and stdout. The frame has exactly these members:

- `version`: integer `1`.
- `workspace_path`, `provider_path`: absolute private paths.
- `workspace_id`, `bucket`: independently provisioned provider binding.
- `profile`: the complete candidate operational profile JSON **as a string**.
- `catalog_intent`, `source_intent`, `turn_intent`: exact observation intent IDs.
- `provider_uid`, `task_uid`: integer role UIDs.
- `cutoff_ns`: decimal string, a `CLOCK_MONOTONIC` deadline at most 30 seconds
  ahead. The operator separately bounds process and provider lifetime; the
  deadline passed to the reader is not a general interrupt for SQLite or local I/O.

Provision the indexed workspace and register the seal and singleton catalog
through `Initializer::prepare_indexed_observation_development`,
`sealed_s3::register` and `indexed::catalog` before launch. The caller cannot
register a source; the frame has no object selector, digest, version, or secret.
`ProviderSource` checks the selected source against the catalog turn and derives
its exact reference from the retained registration. The common private provider
endpoint checks the binding and authenticates the provider role. The response
reports `receipt`, `source_access` and `native_authority:false`. An absent
response does not establish non-commit; inspect the intent. Exact replay can
recover the original receipt without connecting. This private caller uses
neither the stock `rflow observation` S3 route nor a worker execution route.

For a live fixture, use the stock supervised HTTPS provider/CA and a fresh
versioned bucket. Create a separate provider-side read-only principal granting
only `s3:GetObjectVersion` on
`rustflow/artifacts/<workspace hex>/blob-<payload digest hex>` in that bucket.
Bind its callback to that reference's exact digest, byte count and opaque
version, the provisioned endpoint, partition and expected bucket owner.
Do not reuse the ordinary fixture's combined PUT/GET credentials. A separate
producer uploads [the immutable 1311-byte JSONL fixture](../../crates/flow-runtime/tests/fixtures/installed-openlineage.jsonl)
(`sha256:a30eb44b6671032ebb196120a0e5bc944bc0f437d2e9d652a92756a0818fdd06`)
through the deployment-owned procedure below; the fixture then places a newer
version with different bytes at the same key. Require exactly one GET for the
retained version, four occurrence receipts at offsets 0/260/716/1051, passive
`COMPLETE`, and exact receipt recovery with the service and reader endpoint gone.
The live fixture owner supplies the launcher, registration setup, role
credentials and protected socket;
the no-service test substitutes only the deployment connection and does not
qualify those provisioned boundaries. No arbitrary S3 keys, latest fallback,
or installed live result for this private caller are implied.

#### Disposable installed verification (coordinator run)

`tools.tests.installed_observation_reader` supplies the fixture launcher and
setup. It reuses the stock HTTPS MinIO fixture and supervised provider callback.
Only this fixture mode provisions a PUT-only producer and a
`GetObjectVersion`-only reader for the same exact managed key. The ordinary
shared-worker fixture keeps its existing policy. The reader and provider run as
distinct mapped nonroot UIDs. The observation caller and the passive
`rflow observation` commands run from a fresh installation; only initialization
and sealed registration use a Rust test executable. The SDK publisher writes
the same bytes in a separately registered local directory; an installed CLI
turn ingests them into the same observation catalog before the sealed turn.
No PostgreSQL, worker, wheel or task execution is needed.

Use a clean assigned checkout, a dedicated run directory, absolute CPython 3.14
and provisioned Botocore **1.44.10** with dependencies. Offline preflight
requires a nonroot Linux launcher with mapped subordinate IDs and a private
network namespace (`unshare --user --map-root-user --map-auto --net`).
It needs no Docker, OpenSSL, external connection, credentials or builds if the
three executables are already available.

Build/stage once on the exact assigned composition in coordinator-authorized
build capacity. If already staged, skip the build block and export the same
inputs from the trusted build record. Set `RF_M501_SOURCE` independently to
the assigned full Git revision. Keep `RF_M501_BUILD_SOURCE` (full build HEAD),
build commands/toolchain, executable paths and their build-time digests
together. Don't derive the comparison digests from unknown files at verification
time or relabel retained binaries as built from a new cut. The preflight checks
the build record against the checkout and staged bytes; it cannot infer the Git
build revision from an executable or authenticate a forged build record.

```sh
set -eu
unset PYTHONPATH PYTHONHOME PYTHONOPTIMIZE DOCKER_HOST DOCKER_CONTEXT
: "${RF_M501_SOURCE:?supply the assigned full fixture commit}"
: "${NATIVE_PROVIDER_FIXTURE_DEPS:?supply the provisioned Botocore package directory}"
: "${PYTHON:?supply the absolute CPython 3.14 executable}"
export RF_M501_SOURCE NATIVE_PROVIDER_FIXTURE_DEPS
export RF_M501_BUILD_SOURCE=$(git rev-parse HEAD)
test "$RF_M501_BUILD_SOURCE" = "$RF_M501_SOURCE"
test -z "$(git status --porcelain=v1 --untracked-files=all)"
r=$(mktemp -d /tmp/opencode/m501-installed-build.XXXXXX)
mkdir "$r/tmp"
export TMPDIR="$r/tmp" CARGO_TARGET_DIR="$r/target" CARGO_INCREMENTAL=0
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
cargo install --offline --locked --debug --jobs 1 --path crates/flow-cli \
  --features operator-observation-reader --bin flow-observation-reader --bin rflow \
  --root "$r/install"
cargo test --offline --locked --jobs 1 -p flow-runtime --test installed_observation_setup \
  --no-run --message-format=json >"$r/setup.jsonl"
export RF_M501_INSTALLED_READER="$r/install/bin/flow-observation-reader"
export RF_M501_FLOW="$r/install/bin/rflow"
RF_M501_SETUP=$("$PYTHON" -Ic '
import json, sys
paths = [x["executable"] for line in open(sys.argv[1]) if
         (x := json.loads(line)).get("target", {}).get("name") == "installed_observation_setup"
         and x.get("executable")]
path, = paths
print(path)
' "$r/setup.jsonl")
export RF_M501_SETUP
export RF_M501_INSTALLED_READER_SHA256=$(sha256sum "$RF_M501_INSTALLED_READER" | cut -d' ' -f1)
export RF_M501_SETUP_SHA256=$(sha256sum "$RF_M501_SETUP" | cut -d' ' -f1)
export RF_M501_FLOW_SHA256=$(sha256sum "$RF_M501_FLOW" | cut -d' ' -f1)
test "$(git rev-parse HEAD)" = "$RF_M501_BUILD_SOURCE"
test -z "$(git status --porcelain=v1 --untracked-files=all)"
```

From the clean checkout root, check the exact staged inputs with:

```sh
fixture() {
  "$PYTHON" -I -S -B -c \
    'import sys; sys.path.insert(0, "."); from tools.tests.installed_observation_reader import main; main()' "$@"
}
fixture --preflight
```

`--preflight` checks the source pin, executable paths and SHA-256 of the
actual staged copies, payload, staged Botocore and the two generated exact-key
policies. It runs the three pinned binaries through the enrolled journey using
signed Botocore requests with distinct dummy principal names and mocked HTTP
replies. The native reader and public CLI use a fresh workspace and mapped
roles. The preflight models a different latest version and requires the native
reader to recover the identical receipt with `source_access:NOT_REQUIRED` after
the provider process exits and the socket, config, CA and payload are removed.
The public CLI reads the same retained metadata without a provider. This does
not verify MinIO access controls, TLS, live version listings or build provenance.

**First live step:** after coordinator authorization and release of the needed
resource capacity, run `fixture --live` with the same pins. This repeats
preflight on the very copies it will use, then inspects the approved cached
Linux/amd64 MinIO image through `/var/run/docker.sock`. It requires the
[retained image ID](combined-store-fixtures.md)
`sha256:6f23072e3e222e64fe6f86b31a7f7aca971e5129e55cbccef649b109b8e651a1`
(`minio/minio:RELEASE.2024-08-17T01-24-54Z`), not just that tag. The first
service allocation is a disposable container by that ID with `--pull=never`,
a fresh loopback HTTPS port, tmpfs data and an OpenSSL-generated private CA.
If the image, local Docker/loopback capacity or OpenSSL is missing, stop; don't
pull an image or substitute a running service. The fixture creates independent
one-use producer, reader and provisioning-admin credentials in its scratch;
don't supply or reuse existing credentials or qualification resources.

The fixture checks bucket versioning as administrator before upload, then
proves that only the second version is latest. The supervised reader makes one
actual GET with the retained `versionId` and expected-owner header. A local
turn then rejects a complete published JSONL segment containing a valid
DatasetEvent followed by a malformed DatasetEvent. The rejection leaves the
projection and both sources' applied progress unchanged.

Before final inspection, the runner removes the local source directory,
waits for the provider to exit, removes its socket/configuration/CA and staging
payload, and tears down the disposable HTTPS service. In fresh installed CLI
processes it verifies exact raw record bytes, digests and offsets from both
sources, independent registration and physical witnesses despite identical
reported identities and bytes, both occurrences of the duplicate RunEvent,
and exact retention of a non-ASCII unknown DatasetEvent facet. The JobEvent's
lineage claim and applied receipts stay scoped to the selected source; the
poison receipt is latest only for the local source. Both readers replay
retained intents with `source_access:NOT_REQUIRED`; execution and publication
are `NOT_APPLICABLE`, and the passive view carries `native_authority:false`.

The fixture does not probe denied writes or issue an unversioned GET;
the exact version is enforced by the callback's sealed reference, not by a
version restriction on the key-scoped `GetObjectVersion` policy. Retain the
input report, live image check, receipt evidence and terminal
`PASS disposable installed HTTPS observation verification` (after cleanup).

## Passive catalog handoff

For a stock local workspace, use `rflow observation lineage-snapshot WORKSPACE
CATALOG_INTENT SOURCE_INTENT` to read the handoff directly. Use
[`rflow catalog export-sqlite --observation`](../runbooks/local-catalogs.md#browse-native-metadata-and-observed-lineage-with-the-engine-stopped)
to publish that source's lineage alongside one native run for stopped
inspection. Both use the same fixed local profile. The development
`indexed-lineage-snapshot` command still takes an explicit workspace/profile
for the candidate reader fixtures.

The [owner-managed catalog path](../runbooks/local-history.md#include-observed-lineage-in-a-managed-catalog-generation)
also accepts one exact stock observation selection in the ordinary generation
request. The catalog binds the selected workspace, incarnation and registered
source to the independently acquired observation cut and its sealed pages.
The existing managed intent retains those bytes with the same-run native
and ACKed archive cut, so exact replay and retention verification use the
sealed evidence rather than reopening a live observation workspace.

The CLI opens a new `Snapshot` each time. A native caller can hold one
`Snapshot` across `indexed_lineage_snapshot(catalog_intent, source_intent)`
calls; later ingestion does not become visible at its cut. Neither reads the
producer or uses S3 credentials.

The version-1 response is scoped to one **indexed observation workspace**,
incarnation, catalog and registered source. It is not a common cut with a native
task database, an archive or another observation workspace. A static exporter
can retain this response as an immutable observation capture; it cannot infer
cross-database snapshot coherence from it.

- `as_of_cut` is the observation snapshot sequence. `latest_source_turn` is the
  exact diagnostic receipt at that cut, or `null` if no turn has been recorded.
- `applied_progress` identifies the most recent **successfully applied** turn in
  that source/catalog's authenticated chain. It includes that receipt, the
  immutable applied input cut, and its manifest sequence, next segment and seal
  state. A poison receipt cannot advance it. `null` means no proven application
  in the complete visible chain; authentication or resource exhaustion fails the
  read instead of making an approximation.
- `edge_claims` allowlists entity and field endpoints, explicit or column
  evidence, and reported direct/indirect classification. Occurrence identifiers
  are hashes of physical source/version/position and are checked against the
  selected source/catalog's applied receipts. Event time is reported separately
  from both the cut and applied receipt. Conflicts remain labeled, not resolved.
  Suppressed or indeterminate legacy column claims are not emitted. No raw
  facets, SQL, producer URLs, storage selectors, or execution grants are exposed.
  Identifiers are producer-authored nonsecret text, not URLs to load or HTML to
  render. This is an attributed view of supported claims, not an assertion of
  complete lineage or native truth.

Work, response, edge count and turn traversal are bounded by the workspace
profile. The caller gets the entire bounded response or a refusal, never a
silently truncated result. The aggregate turn bound intentionally does not
promise export for arbitrarily large catalogs or histories.

### Deployment-owned upload-to-seal procedure

The first integration is one operator-approved producer and one immutable
generation in one observation workspace. The deployment owns the producer
credential, upload, registration and launcher. A separate passive reader uses
the retained observation metadata. This procedure does not accept a producer's
version report, even from a producer allowed to PUT to the bucket.

1. **Enroll before upload.** The deployment pins the producer principal and
   observation `source_id`, `producer_registration_id`, `producer_id` and
   `generation_id`. It selects the initialized workspace, the approved
   nonsecret snapshot and framing, and the endpoint, CA, bucket, expected-owner
   pin, region, partition and byte limit. In the fixture,
   [`versioned_https_fixture.server`](../../tools/tests/versioned_https_fixture.py)
   enables versioning and provisions `fixture-provider` (`PutObject` only) and
   `fixture-reader` (`GetObjectVersion` only) on the digest-derived managed key.
   The administrator checks `Enabled` before upload. The stock `client`
   constructor supplies explicit credentials, pinned HTTPS/CA and one SDK
   attempt. The endpoint/CA and custody of the producer-only credential establish
   the fixture's trust boundary; the expected-owner request header is a pin,
   not standalone proof of MinIO account identity.
2. **Take the acknowledgement from the actual PUT.**
   [`installed_observation_reader.main` / `enroll_upload`](../../tools/tests/installed_observation_reader.py)
   owns the provisioned client and immutable bytes. The fixture derives the
   digest, byte count and key from those bytes and the initialized workspace.
   It uses the existing Botocore client for one `put_object` with the exact
   bucket, owner, key, length and SHA-256 checksum. The provider's
   `x-amz-version-id` is returned by Botocore as `VersionId`; take that value
   only from the successful response on this call. A missing, empty, invalid
   or literal `null` version, a timeout, or another unconfirmed reply yields no
   seal. Do not infer that no version was created or automatically repeat the
   PUT. ETags, list results, a HEAD of latest and caller assertions cannot
   recover the acknowledgement. The fixture's later upload and administrative
   listing only verify that the sealed version is no longer latest.
3. **Bind the exact reference before launching the reader.** The owner passes
   the acknowledged version together with the independently pinned workspace,
   bucket, digest and byte count as typed `S3ArtifactRef` fields on its private
   fixture pipe. That type represents coordinates; it carries no producer
   authentication. The association is established by taking the response
   inside the same trusted operation that selects the producer credential and
   the request, not by parsing an externally supplied reference. The fixture
   [`installed_observation_setup`](../../crates/flow-runtime/tests/installed_observation_setup.rs)
   checks the payload identity and calls `ArtifactRef::s3`, `SealedS3::new`
   with frame count `4`, `sealed_s3::register` and `indexed::catalog` for the
   singleton catalog. The composed fixture uses a second catalog containing
   the local and sealed registrations in that order. Setup gets its source,
   producer and generation names from trusted configuration (fixed fixture
   values here). The seal and catalog are
   separate journal commands. If setup's reply is lost, reconcile the retained
   intents and repeat only identical metadata setup as needed; a different
   seal for the same generation conflicts.
4. **Run the exact reader.** The deployment-owned read callback
   `installed_observation_reader.provider` calls `serve_s3_once_supervised`
   with operation `G`. `S3ProviderIPC.serve_once` uses `S3Provider.open_exact`
   with the independently provisioned `StorageBinding`. The launcher carries
   the catalog/source/turn intents only for observation selection. At
   [`ProviderSource::step`](../../crates/flow-runtime/src/observation/sealed_s3.rs),
   the retained seal supplies the only eligible reference. One bounded GET
   requests its version even when a newer version exists. A fresh turn checks
   the provider version, byte count and digest and records `APPLIED` with the
   original 1311 bytes, artifact witness and positions `0`, `260`, `716`, `1051`.

This is a deployment-side composition of existing seams. In particular,
[`S3Provider.put`](../../tools/s3_provider.py) performs its own
`GetBucketVersioning` before PUT, and
[`ProviderUploadEndpoint::upload_once`](../../crates/flow-runtime/src/provider_upload.rs)
returns a provisional version over authenticated private Linux IPC. Neither
supplies a producer-enrollment receipt, and the fixture's PUT-only role does
not have that versioning permission. Keep the administrator check and the
owner's direct PUT with the existing SDK client and retry/redirect guard. A
deployment that outsources PUT to a process outside this trust boundary needs
an authenticated acknowledgement handoff of its own before it can enroll a
seal. `ArtifactRef::s3` and `sealed_s3::register` cannot establish its origin.

#### Metadata-only replay and refusal

Once the provider is offline, a permitted operator can recover the exact
receipt and compare its applied progress using the public `rflow` binary. The
deployment supplies the observation workspace and its profile, and the
catalog/source/turn intent IDs returned by its provisioner. No storage
authority is passed to these read commands:

```sh
rflow observation intent --json --candidate-profile --profile "$PROFILE" \
  --workspace "$WORKSPACE" --intent "$TURN_INTENT"
rflow observation indexed-inspect --json --candidate-profile \
  --profile "$PROFILE" --workspace "$WORKSPACE" --catalog "$CATALOG_INTENT"
rflow observation indexed-lineage-snapshot --json --candidate-profile \
  --profile "$PROFILE" --workspace "$WORKSPACE" --catalog "$CATALOG_INTENT" \
  --source-intent "$SOURCE_INTENT"
```

For the 1311-byte fixture, `intent` returns the sealed version and all four raw
occurrences; `indexed-inspect` shows `test/build` with a reported `COMPLETE`
and `native_authority:false`. The source-scoped lineage snapshot ties both its
latest turn and closed applied progress to that same `APPLIED` receipt, even
though the reader endpoint is gone. Selecting the turn as a source fails scope
validation; attaching a provider version override to the intent lookup fails
argument validation. For static export outside this fixture,
use the same [source-scoped handoff](../../crates/flow-cli/src/commands/catalog/observed.rs).
Its separate observation cut must survive export independently of native
catalog state. Raw receipt access is for authorized operators; the static
projection exposes only the allowlisted claims and progress.

The enrollment procedure takes snapshot bytes from the approved source; a
caller cannot supply a producer identity, object key or version. The private
setup pipe is for its owning deployment process only; it refuses extra fields
and registration refuses a reference from a different workspace. The reader's
private frame independently refuses credentials, object keys, version and
producer overrides, and `native_authority:true` before provider binding. A
source outside the selected catalog is refused.
A provider response for a different version fails even with the correct bytes;
no turn or applied progress appears, and there is no latest fallback. Reopening
an accepted receipt needs no provider. Neither the `COMPLETE` event nor its
receipt can satisfy a native dependency, publish a materialization, or authorize
a task; any future trusted readiness policy must be a separate declared path.

**Ownership and integration.** R32-M5-01 owns the enrollment and seal contract
and its composition with `ProviderSource` and the observation journal. The
deployment controls the credentials, private pipe and passive reader access.
R32-M5-02/M5-04 own the static integration and its separate observation cut.
The earlier installed evidence at `04670f9a` covers the private reader journey;
the changed upload-to-seal fixture needs composed installed verification on
its own exact cut.

The disposable installed recipe above includes its own offline preflight.
For separate development regressions, the retained HTTP substitute and the
four enrollment cases also exercise acknowledgement and registration refusal.
These direct tests can use retained executables for regression work, not as
evidence for a newly composed cut.

```sh
PYTHONPATH="$NATIVE_PROVIDER_FIXTURE_DEPS" "$PYTHON" -B -m unittest -v \
  tools.tests.observation_retained_provider_offline tools.tests.observation_enrollment_offline
cargo test --offline --locked --jobs 1 -p flow-runtime --lib \
  --features operator-observation-reader provider_read::tests
```

The private reader regression exercises frame validation, exact-version IPC and
receipt replay with an in-process provider peer. Before claiming installed
support for this composition, run the disposable installed recipe on the exact
integrated source with the authorized, separately provisioned HTTPS roles and
a newer version at the sealed key. The proof must run the same public CLI
inspection and replay after removing the provider; the mocked HTTP case and
prior private-reader results do not qualify that provider service or the full
R32-G / R32-S20 matrix.
