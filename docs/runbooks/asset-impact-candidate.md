> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Inspect recorded consumers of a materialization

```sh
rflow asset impact MATERIALIZATION_ID --workspace workspace \
  --profile profiles/candidates/builder-linux.json --candidate-profile --json
```

This passive native read finds direct consumers **among registered
materializations at one snapshot cut**. It verifies each candidate's materialized
closure and rederives the producing task's input proofs using the admission input
validator. A match requires the exact producer command, task, output name and
Result. Equal Result contents from another command or sibling output are not a
match. Two arguments consuming the same output remain two named edges. Multiple
materializations of a consuming task remain separate candidates.

No original source, Python execution, provider access or artifact-byte read is
needed. The response includes the read cut and examined registered-materialization
count. It refuses instead of truncating when enumeration, edge, operation-work,
deadline or final response limits are reached. A successful empty result means
no matching registered materializations at that cut; it does not mean no task
ever consumed the output. Unregistered consumer executions are outside this view.

## Compare a pinned registered partition relation

Add `--mapping-relation partition_mapping:sha256:...`. The reader validates the
registered relation's native birth, exact endpoint revisions and finite membership.
The inspected producer must use the exact source revision. Each observed edge is
annotated:

- `PAIR_INCLUDED`: its exact native source/consumer member indices occur in the
  declaration.
- `PAIR_EXCLUDED`: its native endpoint revisions match, but that pair is absent.
- `TARGET_REVISION_MISMATCH`: the consumer is outside the declaration's exact
  target revision.
- `NOT_REQUESTED`: no declaration comparison was requested.

Excluded/mismatched edges are retained: a declaration cannot erase consumption
that occurred. Comparison does not retroactively bind a declaration into native
admission. Existing same-coordinate execution checks remain in force; this
operation does not authorize cross-coordinate inputs.

The response explicitly reports whole-producing-task dependency precision and
`repair_authorized=false`. It is useful evidence for inspection before repair,
not a repair plan, per-output causality proof, transitive/CONTROL-edge closure,
selective-execution permission or reuse eligibility. Native checks remain
`NOT_RUN`, publication `NOT_PUBLISHED` and relation authority
`DECLARATION_COMPARISON_ONLY`.

## Development controls and limits

Actual source-free public workflows cover equal Results from distinct commands
and sibling outputs, two named input references, an executed unregistered
consumer, nontrivial partition coordinates, relation inclusion/exclusion/revision
mismatch, argument/reference refusals, corrupt downstream projection refusal and
full application-state passivity. The genuine native fixture separately uses
synthetic process/SDK observations; it tests historical cuts, later registrations,
ten matching edges, aggregate-work and expiry refusal, exact/one-short reply
bytes, and a smaller impact reply than its internal dependency view.

Test-only branch observations identify the actual enumeration and edge-count
refusals. These controls tighten the row projection to eight while inheriting an
ordinary enclosing operation/cache, keeping cache-work exhaustion separate from
the named row gates. Exact eight-edge/eight-materialization positives accompany
cap-plus-one refusals. They are not a new profile-capacity qualification.

The [affected development packet](../../qualification/progress/LF-T011/observed-impact-development-v2/receipt.json)
passes 32 batches: 309 affected and 73 governance Python tests, 233 Rust tests,
dependency/format/lint/type checks. [Independent source/evidence review](../../qualification/reviews/LF-DX006/observed-impact-development-review.md)
verifies that cut and its artifacts. The earlier dependency-inspection checkpoint
remains intact. This is bounded development evidence, not whole G2 or release
approval; selective execution/reuse and actual repair authority remain open.

The measured workflow-finalization accounting correction admits the four-task
variant without raising the transaction cap. V2 includes that correction and
native exact/one-short stored-payload controls; v1 retains its original three-task
source scope.
