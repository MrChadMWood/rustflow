> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Python construction call provenance — LF-T011 candidate

The supervised builder now retains a SourceSpan for each directly observed SDK
task construction call in the captured source. The verified bootstrap wraps the
SDK's construction entry points inside the builder only. It does not invoke task
bodies, alter worker dispatch, install a scheduler, or change the 16384-byte SDK
source ceiling.

## Exact geometry and association

On the currently qualified prepared CPython 3.13.15, the caller's current
instruction position identifies the call expression. A position is admitted only
if its complete line/column tuple matches an `ast.Call` in the original parsed
capture and the caller's filename is the captured SourceSnapshot ID. No project
file is reopened. UTF-8 instruction columns are translated against the original
byte buffer; CR, LF and CRLF preserve original offsets. SourceMap line/column
coordinates are 1-based and columns count Unicode scalars, with a tab counting
one scalar. Unicode line separators other than CR/LF do not create Python lines.

Nested calls retain their separate expressions. Repeated calls on one line can
have different columns. Calls inside decorated DAG functions retain the executed
inner call expression. Task paths select entries after the same path ordering as
native normalization, so construction order cannot attach a producer span to a
different sorted task. Entries address `/tasks/N` in the normalized payload;
source locations are not added to Definition identity.

The map retains its whole-file root entry. Fine entries are attached only to the
exact SDK-produced definition object selected by the builder. Manual models,
copied/transformed candidate dictionaries, calls from dynamic snippets or missing
instruction ranges do not receive guessed precise locations. The candidate
tracks at most 1024 construction calls across the invocation, in addition to
existing graph/source/process/frame/total limits. All additional map bytes spend
the existing bounded candidate frame; no fragment or transport budget is widened.

## Native validation and passive meaning

The bridge uses `source::validate_precise_map_bytes`, which first performs the
existing shape/content identity/source-set/aggregate/UTF-8 byte-boundary checks,
then recomputes each entry's start line and Unicode-scalar column from retained
bytes. A resealed wrong line or byte-column substitute returns
`SOURCE_LOCATION_MISMATCH`. Existing definition pointer checks still follow.

Legacy `validate_map_bytes` and passive stored-map hint semantics remain
compatible. Validated coordinates do not prove arbitrary trusted project code's
semantic correspondence, expansion chains or source-policy approval. No
expansion-site identities are invented. Exact source/blob/environment/bootstrap
identities change normally, invalidating incompatible old builder selections.

## Verification and remaining boundary

`tools/tests/test_authoring_provenance.py` exercises actual native construction,
sorting, nested/multiline/decorated calls, Unicode/CRLF/CR, dynamic fallback,
source-free map replay and comment-only semantic identity stability. Rust source
tests reject false coordinates even after content resealing, while preserving
legacy hint validation. The initial missing-call-map failures are retained under
`qualification/progress/LF-T011/call-map-reproduction/`.

This increment supplies successful construction provenance. Authoring rejection
and native graph error envelopes still need precise diagnostic locations and
related origins; they must not be claimed complete by these successful maps.
Full branch/output/wiring/callable/parity and task/release qualification remain
open.
