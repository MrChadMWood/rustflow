> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native-owned candidate output slot — RF-A17 transfer prerequisite

The accepted transfer-only cut `b3e98bdd` predates the later
[construction-members contract](../decisions/RF-SDK-FIRST-002/CONSTRUCTION_MEMBERS.md).
Its recorded store refusals retain that source scope. Use source-bound successor
evidence for the commit representation and capacity; transfer success alone
remains distinct from full-scale qualification.

Ordinary public Python construction produces a complete Definition and source map
before task execution. The existing control frame cannot carry larger candidates.
This path reuses the existing Linux sealed-descriptor mechanism while retaining
native normalization, precise source validation and the sole authoritative writer.

## Invocation-local protocol

After fresh compile authorization, native supplies an empty writable memfd after
the existing source/archive descriptors. BUILD has a strict `candidate_slot`
member: null means no slot descriptor; otherwise its format1 description carries
canonical positive decimal byte/depth/node/integer limits. Descriptor admission
includes outgoing1/3 plus one slot; insufficient allowance preserves inline-only
operation. BUILD and all its marker bytes are preflighted and charged once before
the BUILD write. SDK transfer retains its existing separate accounting.

The slot receiver requires exactly one descriptor and markerS, no ancillary/data
truncation or exposed non-rights message, regular/zero-length/CLOEXEC/read-write
state and zero initial seals. It closes received descriptors on every refusal.
The worker owns the slot only within a context, including unused-inline and
construction-exception paths. There is no reverse descriptor transfer or new
native ancillary receiver.

Small candidates retain the existing inline CANDIDATE response. On its pure
capacity refusal, the worker prepares bounded JSON containing exactly
`definition` and `source_map`, hashes it, and prepares the small
CANDIDATE_PAYLOAD_V1 response before writing the slot. The response keeps existing
binding/source/environment fields and carries only payload SHA256/positive size.
The worker hashes and writes through a read-only view of its encoding buffer,
without copying the whole payload or each write slice. It uses bounded
positional writes, retries interrupted/short writes, applies
SEAL/WRITE/GROW/SHRINK seals, releases the encoding buffer and construction
locals, then sends the prepared frame. The source-map observer consumes its
reference to the emitted definition during map assembly. This does not remove
references held elsewhere by the worker or project code.
Write, seal and actual-send failures cannot become qualified authoring refusals.

Native validates exact response fields and subjects before reading its own known
slot. It verifies all required seals **before** the metadata/size snapshot, then
regular type, exact final size, CLOEXEC, bounded positional reads and SHA256.
After verifying the digest, the receiver closes its descriptor and decodes the
owned snapshot. The worker can still hold the backing until it leaves its
slot context; the receiver does not wait for worker exit before decoding.
Restricted JSON rejects duplicate keys, trailing input, and invalid values.
The decoder enforces depth from root depth zero and stops retaining payload
values when the key-inclusive node limit is exceeded. It keeps exact keys for
duplicate checks in open objects and finishes strict decoding. The existing
post-parse deadline check still precedes the deferred capacity refusal.
Decoded keys and strings fit their disjoint wire spans, whose total is
already bounded. Local validation checks payload shape and, only if the
profile's width is below the strict decoder's maximum signed integer spelling,
checks integer widths before shape.
Native retains its exact structural2^53−1 range; tagged data integers are strings.
The decoded complete candidate rejoins unchanged native normalization, precise
map validation, observed successful exit and construction commit.

## Separate finite bulk admission

Native independently derives payload bytes=min(metadata_document_bytes,
memory_reservation_bytes/8), depth=min(profile depth,32), nodes=parser_work and
integer digits=min(profile integer limit,20). Unusable derived budgets refuse;
zero does not mean unlimited. The worker cannot enlarge native admission by
changing its copy. Inline/control16384byte,4096node and65536aggregate limits remain.

This is a separately admitted bulk lane: payload bytes do not count as control
aggregate bytes. `/8` reuses an existing reservation heuristic, not demonstrated
total memory accounting or hard memory containment. A producer can enlarge the
unsealed slot before validation; final sealed size is bounded before native
allocation/read, not a preventive producer allocation quota. Existing memory hard
enforcement remains NOT_RUN. No resource or performance qualification is inferred.

Original deadline/log supervision applies during receipt, each bounded read and
around parse/local validation. Shared file offsets confer no authority; both
sides use positional I/O. Size/hash/seal/transport/nonzero/EOF failures retain
honest incomplete-operation fences. Construction effects remain NOT_RECONCILED.

## Evidence scope

On the transfer-only cut, focused controls reached native validation and
observed exit, then encountered Store-capacity refusal with no SOURCE
rejection or committed Definition. The maintained controls now separately
exercise a prepared bulk commit and a 12-task bulk commit with source-free
replay. A large cycle proves `GRAPH_CYCLE` / `NATIVE_DEFINITION`; malformed
subjects, changed bytes, wrong size, unsealed completion, write/seal failures
and nonzero exit do not acquire terminal recovery. Positional read controls
alter the sender's shared offset.
Receiver fixtures exercise extra/truncated rights, credentials, wrong marker,
pipe/read-only/nonempty/partially sealed inputs and descriptor-set cleanup.

Six-task inline compile/source-free replay remains valid. The earlier
seven/eight-task and dense 128-output refusals describe the earlier Store
representation, not the current maintained assertions. The descriptor-disabled
live_descriptors1 profile tests corrected compile/replay only: the existing task
stage floor4 prevents execution there. Genuine default-profile1,024task bulk
overflow retains the complete refusal→corrected RUN→source-free replay→ordinary
use journey. It still exceeds the stock1MiB/key-inclusive-node budget.

The transfer-only result does not qualify the full-scale RF-A17 public
authoring, dense output, native commit, or inspection journey. The original
observer history and source-specific conclusions retain their scope.
