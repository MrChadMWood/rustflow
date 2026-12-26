> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Inspect an asset's observed data inputs

For an already registered native task materialization:

```sh
rflow asset dependencies MATERIALIZATION_ID --workspace workspace \
  --profile profiles/candidates/builder-linux.json --candidate-profile --json
```

The passive reader verifies the materialization's registered closure and
rederives its producing task's consumed output references through the same native
reference/scope/codec validator used by admission. It reports each named input's
producer command, task/output, Result, run/attempt and completion/output sequence,
plus exact producer/consumer partition coordinates and the snapshot cut.

Equal Result bytes do not collapse different producer executions. The operation
needs no original source or Python/provider execution. Managed-file inputs report
their native digest/count/reference proof without opening artifact bytes; this
does not assert that a referenced file is currently available.

The response is explicitly scoped to `DIRECT_OBSERVED_DATA_INPUTS` with
`WHOLE_PRODUCING_TASK` precision: every consumed output reference belongs to the
producing task, even when a particular output may not causally depend on every
argument. Literal/context/credential arguments, CONTROL edges, transitive impact
and unexecuted dependencies are outside this direct data-input view. Native checks
remain `NOT_RUN` and publication `NOT_PUBLISHED` for this operation.

This is an observed execution proof, distinct from `rflow asset map`'s raw or
registered declaration preview. It does not yet join those input bindings to
partition relations or authorize impact/repair, selective execution or reuse.

## Development controls

- Actual SOURCE workflows: source-unlinked inspection, equal Result/distinct
  producer identity, missing producer-output projection refusal, partitioned
  leaf/consumer proofs, unchanged application/header state, and managed-file
  reference inspection after blob removal.
- A self-contained native store fixture uses genuine construction, workflow,
  admission, permission, completion and registration APIs with explicitly synthetic
  controller process/SDK observations. Its 1,200-character upstream scalar feeds
  a downstream materialization; no scalar content is returned by inspection.
- That store-boundary fixture checks an older snapshot refusing a later
  materialization, complete-operation inherited one-short/zero exhaustion,
  fresh-operation retry on the same live snapshot, expired-reader refusal,
  exact/one-short reply size and stability after an unrelated write. Its synthetic
  observations are not actual-worker evidence or profile qualification.
- Existing operation-scoped immutable read data is shared without deep-copying
  validation inputs; real owned copies remain explicitly admitted. Cut/owner
  keys, cycle guards, pending/error non-retention, fresh permission checks and
  unchanged profile limits still apply.

The [v3 affected development packet](../../qualification/progress/LF-T011/dependency-inspection-development-v3/receipt.json)
passes all 32 command batches (307 affected and 73 governance Python tests,
232 Rust tests). [Independent source/evidence review](../../qualification/reviews/LF-DX006/dependency-inspection-development-review.md)
verifies that source cut and the retained artifacts. This is bounded development
evidence, not whole G2 or release approval; relation-bound impact/repair and
selective execution/reuse remain the next capability gaps.
