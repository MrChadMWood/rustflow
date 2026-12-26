> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Exact-binding alias declaration — LF-DX006 candidate

An alias gives a friendly logical asset key to one existing immutable binding.
Native derivation verifies registry membership and inherits deployment scope and
partition coordinate, avoiding four hand-authored, mutually referencing records.
It uses the existing fenced registry writer and passive resolver.

```json
{
  "key": {"namespace": "demo", "path": ["friendly"]},
  "target_binding_id": "asset_binding:sha256:<64 lowercase hex digits>"
}
```

```sh
rflow asset alias REQUEST.json --intent command:r128:<32 lowercase hex digits> \
  --workspace WORKSPACE --profile PROFILE --candidate-profile --json
rflow asset resolve ASSET_BINDING_ID --workspace WORKSPACE \
  --profile PROFILE --candidate-profile --json
```

The reply contains the new binding `record` and its ordinary registry `receipt`,
with `scope=NATIVE_VIRTUAL_ALIAS_DECLARATION` and
`commit_model=REGISTRY_MULTI_COMMIT`. The exact target stays pinned when later
producer versions or materializations appear. External targets preserve their
reference strength; opaque view expressions are never evaluated.

## Commit, refusal and replay

The command prepares four records: key, VIRTUAL asset definition, ALIAS virtual
definition, and asset binding. The definition records the exact target in its
`alias_target_binding` tag. Scope, coordinate and partition-space revision come
from the target. Owners, checks and automation policies are empty/default;
target ownership and publication authority are not inherited.

Each record uses an ordinary registry registration with a deterministic intent.
The final binding uses the supplied parent intent. Each writer acquisition is
independently fenced and metered. This is **not an atomic four-record transaction**:
an interrupted command can leave registered metadata prefixes.

- Repeat the same request and intent to resume or retrieve the original final
  receipt. Replay validates receipt facts, registered births and exact records.
- A key-only prefix binds the key, but has not reserved the target; completing it
  with another valid exact target is legitimate. Once the definition is committed,
  changing the target collides. Changing a committed key also collides.
- Malformed or missing-target preparation refuses before opening a writer; it
  creates no pending SOURCE or durable rejection receipt. Correct the request and
  retry. A later write refusal may retain its legitimate committed prefix.
- Successful replay is source-free and opens no writer. Corrupt receipt/birth
  evidence refuses rather than treating an intent lookup alone as success.

Preparation uses one snapshot cut, inherited work/deadline limits and a bounded
reply preflight. New writes reserve maximum-width receipt counters; replay sizes
the actual original receipt. Records and actual reply copies are charged. A
fresh operation can follow a bounded preparation refusal.

Materialization is `NOT_CREATED`, execution `NOT_STARTED`, checks `NOT_RUN` and
publication `NOT_PUBLISHED`. Resolution remains declaration-only. Alias authoring
does not select latest data, read remote storage, translate partitions, repair
tasks or manufacture Results. General SDK/YAML virtual authoring/execution and
full LF-DX006/G2/release exits remain open.

Reviewed bounded development evidence: [51-batch affected packet](../../qualification/progress/LF-T011/alias-declaration-development-v1/receipt.json)
and [independent source/behavior/evidence review](../../qualification/reviews/LF-DX006/virtual-alias-declaration-development-review.md).
Later documentation records that cut without extending product qualification.
