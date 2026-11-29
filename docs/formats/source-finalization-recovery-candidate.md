> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Closed SOURCE parent finalization — unshipped development contract

The `source-closed-finalization-recovery:1` lane addresses one precise loss:
the original SOURCE construction is committed, its child workflow is terminal,
all local launches are quiescent, and the controller dies before publishing the
parent completion. It is not unfinished SOURCE execution resume.

`Store::recover_source_finalization` accepts the exact original request and uses
the existing native lock, original-child joins, outcome preparation and append
writer. It returns metadata, not an execution-capable Store. It opens no source
or interpreter, starts no worker, changes no Result/child completion, consumes no
attempt/retry/execution segment and renews no invocation deadline.

The immutable `SOURCE_FINALIZATION_ACQUIRED` authority binds the original SOURCE
intent sequence/digest (including its exact request and child/credential metadata),
Definition/construction/workflow references, original producer generation,
evidence cut and adjacent owner/authority/terminal sequence range. The first
implementation requires that the original producer still be the persisted owner;
reconciling children under additional metadata/execution owners remains separate
work. Compile-only and earlier-loss cases do not acquire this authority.

Under the separate unshipped `source-invocation-recovery:1` extension, an
authenticated SOURCE-scoped child successor may instead be the predecessor.
`previous_source_execution` binds its exact scope/segment; publication ownership
advances from that execution owner, while original producer/construction ownership
stays immutable. This metadata lane still consumes no execution segment or live
clock. See [SOURCE successors](source-invocation-recovery-candidate.md); the
original-producer-only grammar and ordinary finish guards are not relaxed.

One bounded transaction writes OWNER_ACQUIRED, authority and SOURCE_COMMAND_COMPLETED,
advances the header/projections and terminalizes the parent reservation. Existing
same-owner parent finish and original-owner construction/workflow checks remain
unchanged. Recovered terminal facts use the actual publication `owner_generation`
plus `producer_owner_generation` and an exact `recovery` reference of kind
SOURCE_FINALIZATION_ONLY:1. Passive native authorization, inspection and replay
authenticate that authority and preserve this provenance in their public result.
Old terminals retain their exact original grammar.

Identical replay is immutable. Missing capability, changed request, unfinished
work, orphan authority or incompatible owner refuses rather than rerunning or
fabricating evidence. Failure remains the exact failed child workflow. Original
external-effect, check, acceptance and candidate-publication meanings do not change.

The shipped manifest remains unchanged. Focused controls are development evidence,
not activation, full recovery, LF-DX009 completion, profile/platform qualification
or release approval. Running, remote and earlier-loss SOURCE recovery are outside
the scope of these controls.
