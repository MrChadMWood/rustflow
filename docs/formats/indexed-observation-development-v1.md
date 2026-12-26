> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Indexed local observation projection — development successor

**Implementation in progress; not qualified. R1/R2 focused re-review required. Default OFF.**
The composed review accepted the bounded architecture/representation argument at
its scoped evidence, with HOLD for historical Snapshot selection and public
disposition admission. R1/R2 corrections keep the capability6 wire and stored
meanings: historical views select only evidence at their retained cut after full
current-journal authentication, and CLOSED/POISON_UNCHANGED require actual earlier
source-bound native dispositions before write admission. A fresh catalog cannot
erase those source-global prerequisites. Complete retry values are compared, so
missing members and explicit null are not equated by a lookup candidate. No new
schema hash, migration, resealing or default activation is selected by the fixes.
Parent contracts: LF-T056 / LF-DX018, D22–D23. Existing FILES_COMPAT v2,
legacy receipts, default initialization and frozen baseline are unchanged.

## Consumer and authority

An ordinary prepared Python producer publishes immutable bounded segments and
predecessor-linked generation manifests, then updates its registered head. An
explicit finite native command captures verified segments and commits physical
occurrence evidence, a version-bound facet delta and a fair catalog continuation
in the existing writer. Passive native inspection works after source/Python removal.
An SDK can perform producer publication, but cannot authenticate native receipt
membership, retained cuts, derived indexes, absence or retention permissions.

No HTTP receiver, daemon, remote adapter, executable source callback, second
scheduler/writer, implicit wake, native success or acceptance authority is added.
Object access belongs to LF-T057. This local path is optional observation testimony;
no native action/check/publication contract is selected by importing it. Required
unknown schema/facets refuse the selected observation, not all unrelated work.

## Fresh selection and compatibility

`rflow observation init-indexed-development` requires a candidate profile and adds
required `observation-indexed-projection-development:7` alongside the existing
observation/managed-retention capabilities. Previous readers must refuse this
unknown required meaning before owner/task mutation. There is no in-place upgrade,
reseal or reinterpretation of populated FILES_COMPAT order claims/UNKNOWN facets.
Private prototype capability1–6 stores are not upgraded or resealed; their retained
readers remain bound to their original records. Capability7 retains the explicit
cuts, schema-qualified contexts and source dispositions, and stores projection
witness references instead of duplicate derived evidence metadata. Earlier
readers must refuse capability7 before mutation.
The workspace stays lf/2; standalone records stay lf/1. Existing central schema,
generated contracts, dependencies and numerical profiles are not changed.

Registration is a separate exact closed descriptor under
`rf-local-indexed-observation-dev/1`. Its `source` subtree uses the frozen candidate
Source fields. `source_policy_id=immutable-generation/1`, private runtime root
pathname is not persisted, and privacy is explicit exact permitted nonsecret
retention. Producer/generation, event-key/order contracts, head locator/policy,
framing and locally pinned schemas are explicit. Credentials and their hashes
are never configuration/provenance. Trusted Python policy is independent.

## Publication

INDEXED_BATCHES/1 uses the exact frozen Manifest and Segment field sets. Sequence
is canonical u64 text, starting at zero with null predecessor; every later
manifest names its predecessor's raw canonical SHA256. Segment references carry
locator, immutable version, exact byte count, full raw SHA256 and frame count.
Manifests are canonical JSON named `<digest hex>.manifest.json`.

SEALED_ATTEMPT/1 is an explicitly selected immutable final manifest with the same
fields, profile SEALED_ATTEMPT/1, sequence zero, null predecessor and seal=true.
It is not a renamed single-event completed-list seal. COMPLETE event type does not
close storage. Closure is immutable; late correction needs a registered amendment
generation. A closed source is not polled without a new registration/catalog.

A head contains exact registration ID, producer ID, generation ID, publication
sequence and manifest digest. The fixture policy is one trusted producer owner
per head. The ordinary helper acquires an exclusive owner marker, compares the
expected prior head, writes/syncs immutable segment, writes/syncs manifest, then
durably replaces the head. Crashed owner markers are not automatically stolen.
This is a qualified single-owner fixture, not a multi-writer object CAS adapter
or a transaction across multiple reads. Native readers hold no writable producer
handle and do not chmod/delete/ACK/repair sources. Read-induced atime is possible.

Each segment contains repeated u32be envelope-byte-count, canonical envelope,
exact event bytes. Envelopes require event_id (text/null), producer_order (canonical
u64 text/null) and event_byte_count. Whole size/digest and all frame/schema/count
validation precede receipt eligibility. Bounded callbacks borrow one event at a
time; they do not collect an all-events payload array. Truncation/extra bytes,
missing predecessor, changed version, same-sequence conflict and checksum errors
cannot become complete observations. Parser numeric tokens in opaque optional
facets never pass through f64. External schema URLs are passive strings only.

## Native capture, cuts and projection

Standard OpenLineage first commits an immutable raw acknowledgement (`IRAW`)
through the existing fenced append after validating the selected segment's
grammar and physical binding. That transaction does not commit occurrences,
projection or applied progress. The acknowledgement binds the parent turn,
discovery, segment index, source witness and exact bytes. One pending
acknowledgement fences other indexed turns in the workspace, including in
other catalogs, against changing occurrence history underneath it. Retrying the
original turn against the original catalog needs no source bytes.

The applied turn binds the acknowledgement and retains the exact bytes with
its occurrences, projection delta and cursor in one transaction. Discovery
alone is not raw acknowledgement. The private nonstandard development framing
still commits capture and application together. Native record
size/transaction/memory/work ceilings apply.
There is no large-segment spool support or claim; oversize objects refuse. Embedded
captures remain retained immutable metadata and are not erased through blob GC.
Backup must prove the complete native journal, including every capture/delta, not
infer inclusion from the managed-blob root visitor. Inactive reads grant no
continuation permission.

The capture codec is `BYTE_SCALARS/1`: each original byte maps to one Unicode
scalar in U+0000..U+00FF. This is reversible binary encoding, not decoding the
original bytes as text or normalizing them. Native decoding rejects larger scalars
and verifies the original whole-object digest before frame interpretation. ASCII
event segments avoid hex's unconditional doubling. The bounded frame visitor
checks the standard capture before acknowledgement and reconstructs projection
from the same bytes at application. The original read-operation cache still binds
its exact cut and mutation count; no proof is promoted across a write.

Discovery is a separate immutable native record containing the observed qualified
head and verified predecessor window. Ingestion references only whole verified
segments. Applied deltas bind schema/projector version and input cut; incomplete
discovery is not ingestion and discovery is not application. The initial coupled
turn can advance ingestion and application together, but never before verification.
An original committed request resolves offline without consulting source paths.
An interrupted parent is bound through its deterministic discovery child before
selecting a new catalog/source/head window.

Physical identity is source/immutable-version/frame-ordinal. Content hashes share
integrity, not event identity. Optional qualified producer/generation/event-ID keys
group logical republication while preserving every physical provenance witness;
unequal payloads remain conflicts. Unkeyed identical frames remain distinct.

Projection is pure sufficient statistics per job/run/dataset/facet context. Only
the registered producer/generation/order-contract qualifier compares semantic u64
orders. Publication sequence, arrival and event time never substitute for it.
Greatest comparable facet replaces the **whole** old facet; omitted fields do not
survive. Equal-order/different-payload, absent order and incomparable qualifiers
retain alternatives/provenance. Run terminals cannot be reopened by late START;
missing/ambiguous START and terminal conflicts remain explicit. Optional unknown
facets are bounded exact raw slices, UNKNOWN and never scanned as native IDs.

Facet keys reuse the existing independently authenticated H1 primary/record/key/
projection lanes. Changed dirty contexts load the prior native delta at its exact
historical prefix. Derived indexes cannot independently certify a miss. Corruption,
orphan-only records/facts/keys/projections or incomplete resource-limited proofs
cannot establish absence or authorize GC. Raw immutable capture remains the
rebuild input; the delta is not a second mutable truth.

Capability7 retains `PHYSICAL_WITNESS_GROUPS/2` for persisted projection deltas: each
context contains pairs of sorted physical witness lists and logical-conflict flag.
The native reader reconstructs the full delta from validated retained captures,
compares those references, and exposes the full `projection_view` separately from
the immutable record body. The record ID never authenticates a mutated payload.
Inspection loads only these native-validated views; references cannot independently
assert payload, ordering, schema support or absence. The successful append and
cold original-intent read expose the same derived view. The projector is
`rf-facet-maxima/4`. Logical conflicts recover previously superseded witnesses
and affected contexts from authoritative native capture history.

Nonconflicting qualified logical republications share one interpreted alternative
only when native validation compares complete captured event bytes and producer
order exactly and supplies the matching prior physical identity to the reducer.
Digest equality alone does not group. Every physical witness remains in the sorted
`physical_witnesses` list, whose first member is the deterministic `physical`
representative. Unkeyed frames remain distinct. Logical conflicts expand existing
groups into singleton physical alternatives; conflicted variants never group.

Capability6 discovery records either retain the full manifest chain (`chain_ref`
is null) or link an earlier authenticated IDISCOVERY with exactly the same native
source and head (`chain` is empty). Native validation follows strictly earlier
births and reconstructs a separate `discovery_chain`; it never changes the payload
authenticated by the record ID. The original turn request, head witness and parent
intent remain unique to each new discovery. Only manifest content is shared, not
parent or operation authority. Every new operation or write still performs its
normal cut/mutation-bound native authentication. Runtime producer access remains
read/list-only, and producer manifest bytes/digests are unchanged.
With an unchanged head, a later finite invocation may use that authenticated
retained manifest content rather than rereading producer manifests. It still reads
and rechecks the current head and selected segment, and a new head uses ordinary
full chain validation. This is immutable capture reuse, not proof promotion across
a write or authority to accept a new producer version without validation.

Inspection returns `latest_turn` as an authenticated intent/record/sequence,
status and cuts reference. Full captures remain available by original intent.
Final context trees transfer from operation-local immutable memo owners only
after all proofs complete; another retained reader forces the existing charged
copy fallback. Inspection does not export a mutable native proof.

For indexed native records only, capability4 key-fact bodies retain canonical
`birth` rather than duplicating the primary intent/record identities and key text.
The physical key fact's entity, causal sequence and owner bind the exact native
primary; complete independent primary/record/key/projection traversal still derives
and checks every expected key and the reverse lanes. The projected key row must
match the exact key/intent/sequence and body. This is not asserted-key authority or
a header-only miss proof. Legacy FILES_COMPAT v2 key bodies keep all four original
fields. Earlier indexed readers refuse the new required capability before mutation.

## Finite continuation and resource scope

A finite catalog contains registered source intents. One turn advances at most
one bounded segment, then commits next_source round-robin even for a poison object.
Retry keys bind scope, object version/digest/witness, schema and policy; an unchanged
blocked head is read but not reparsed. Published immutable objects remain under
their immutable producer contract. Source I/O counts come from actual local
operations, not a modeled object-store benchmark.

All source work, parser/copy/facet/delta/response memory, descriptors, transaction
encodings and deadlines consume the current readOperation/SourceBudget. New source,
head, manifest or frame does not create another pool. These are conservative
owned-representation admissions, not OS RSS guarantees. Original aggregate100k/
200k FILES_COMPAT/all-five/two-scan ALIAS holds remain unchanged. Fresh fixtures
using an existing200k diagnostic profile are not default or performance qualification.

Current outcomes, failures, controls and remaining implementation/review obligations
are in the owned implementation result. No AT-F05/PB or task/release exit is claimed.
