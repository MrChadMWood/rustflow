> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native inline scalar Result completion — LF-T008 candidate

Decorated json/v1 tasks now propose one named result slot as a typed Value map:
output_name=result, presence=PRESENT, codec=json, codec_version=1, schema_id=null
(each a typed field) and the returned Value. The slot carries no worker-selected
Result identity or availability authority. None encodes `{tag:null}` inside a
PRESENT slot; empty list/map/bytes/text remain actual values, not absence. Arbitrary
objects/unsupported returns fail without pickle and produce no Result.

Native runtime and storage independently validate the closed slot, declared
required managed json/v1/null-schema contract, output name, worker binding and
effective finite Value/frame/inline limits. Claimed success with a missing slot
rejects; failed tasks cannot smuggle output. Legacy nondecorated context-first
tasks retain their existing output-less completion contract.

The parent constructs the unchanged six-field Result payload: codec/version,
schema_id, tagged value, blob_digest=null and byte_count. For inline json/v1,
byte_count is the byte length of the canonical tagged Value encoding. Its identity
uses the existing registered `result` domain, not a task/worker-provided hash.
Content identity is independent of producer provenance.

After successful observed local exit/quiescence and fenced owner checks, one
bounded transaction inserts/reuses Result, appends TASK_SCALAR_OUTPUT_COMMITTED,
adds the checked output projection, commits TASK_COMPLETED/dedup/resource release,
and advances workspace/read cuts. Output facts bind command/run/attempt/segment,
task/definition/environment and Result. Completion exposes outputs.result as
PRESENT with the Result and output sequence. required_outputs=COMPLETE and
output_commit=COMMITTED do not change checks NOT_RUN, publication NOT_PUBLISHED
or external effects NOT_RECONCILED. No logical dependency is satisfied by a mere
completion proposal or local exit.

Passive/replayed completion revalidates proposal/contract, output fact/projection,
actual Result row/canonical bytes, original earliest birth fact and terminal
process receipt. Equal values share a Result row but preserve distinct output/
attempt facts; later producers cannot move its birth. Missing/corrupt projections
cannot become absent output or new execution. Lost ACK replays the original
receipt without source/Python/interpreter or duplicate production.

Inline values may use a stricter positive cap than metadata/control documents;
inline_value_bytes may not exceed metadata_document_bytes. The candidate's prior
equality restriction is refined without increasing any default cap. Frame,
aggregate, metadata transaction and Value budgets still apply; oversize fails
rather than truncating or silently spilling through an unqualified codec.

Scalar completion v3 adds a checked output table/index and receipt outputs field,
changing internal schema digest. Earlier candidate workspaces reject with no
migration or retroactive output assignment. General DATA resolution/scheduling,
builtin files, decorated context, actual denied-egress DAG, loaded closure/reuse,
full Q07/Q10/Q12 and release qualification remain open.
