> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Graph-backed assets — single-export development candidate

Owner: LF-DX007, coordinated by LF-DX006, using the reviewed LF-DX004 output-set
and LF-DX006 asset identity/capture interfaces. Full task prerequisites/exits
remain separate from this bounded contribution.

`graph_asset` packages a finite construction-time graph of ordinary tasks as one
logical asset. It is useful when several steps should be reused as an authoring
unit or discovered through asset-only declarations. A one-off explicit DAG can
still decorate its terminal task with `asset`; no new scheduler is needed.

```python
from flow_sdk import AssetKey, asset, graph_asset, task

@task
def read(seed):
    return seed * 2

@task
def clean(value):
    return value + 1

@graph_asset(key=AssetKey("demo", ["product"]), inputs={"seed": 7})
def product(seed):
    return clean(read(seed))

@asset(key=AssetKey("demo", ["report"]), inputs={"value": product})
def report(value):
    return value + 1
```

Run this through ordinary `flow run SOURCE ... --trust-project --intent NEW_ID`.
Asset-only discovery expands it into `product/read`, `product/clean` and `report`.
The factory itself is never a worker or synthetic completed task. The returned
output's real codec, optionality, resources and complete sibling-output contract
remain authoritative, including managed files. Capture the declared logical
key through the existing `flow asset capture` request; source-free inspect and
materialization dependency inspection use the same native records as task assets.

In a prepared project, the passive YAML equivalent invokes the same factory:

```yaml
schema_version: 1
dag_id: assets
producers:
  product:
    callable: tasks.product
    inputs:
      seed: {literal: 7}
    assets:
      result: {namespace: demo, path: [product]}
```

`result` here is the graph's single public export. It resolves to the actual
returned task/port before native validation; it is not an extra task. Native
selection uses the real terminal path/port, for example
`--select-output product/clean result`. Every task newly declared by the factory
must be a DATA/CONTROL ancestor of the returned output. Connect required control
work explicitly before the terminal; disconnected/post-terminal work is refused
rather than silently omitted. Multiple terminal ports still execute together.

## Refusal and reference lifetime

Factory declaration is transactional over calls, edges, paths, occurrence
counters, groups, output names and export mappings. If construction raises or
its return is invalid, those collections roll back. Concrete references created
by that failed attempt become invalid, even if a valid retry reuses their paths.
Task paths and symbolic graph-export paths cannot alias. Ordinary Python may
catch an authoring refusal, construct a valid graph and continue; public controls
verify the resulting native workflow and a subsequent ordinary request.

This rollback does not undo arbitrary Python side effects. The subsequent
[observed builder-rejection correction](builder-rejection-recovery.md) now retires
a qualified validation rejection only after normal successful supervisor exit and
the native failure guards. Other uncaught/protocol/termination failures remain
fenced. The retained historical cyclic-export control still observes GRAPH_CYCLE
followed by UNFINISHED_LAUNCH under its matched old binary; the new public successor
demonstrates corrected use and original-error replay. General LF-T011/LF-DX007
recovery obligations remain open; accepted selection/reuse semantics are unchanged.

## Explicit scope

- One exported asset per factory; `AssetRef(factory, "result")` can name it as an
  input. Forward asset-only references resolve before native planning. Combined
  cycles are rejected by the native validator.
- The subsequent [shared-terminal multi-asset factory](graph-multi-assets-candidate.md)
  adds named exports of distinct ports of one terminal computation through the
  same native IR. It does not add multi-terminal execution-group selection.
- Explicit nested composition through a new terminal task is compatible with
  this lowering. Direct transparent re-export of another graph's already-bound
  terminal port is refused; asset-only dependencies should use explicit `inputs`.
- Native logical asset inputs still describe immediate terminal-task bindings.
  Complete execution footprints do not add transitive graph-level logical lineage.
- Manifest `after` orders exported terminals, not entry of every internal task.
- Existing task purity/reuse assertions, current authorization, ownership, cutoff,
  activity, availability and publication checks remain independent. Graph
  construction itself grants no reuse or publication authority.

Public acceptance combines whole execution, selected graph execution, sibling
and control footprints, capture, refused selection, corrected request,
source-free inspection and another ordinary request in one workspace. Additional
controls cover caught factory refusal/stale handles, prepared Python/YAML parity,
forward exports and managed-file capture. These are development witnesses, not
full LF-DX007/G2, repair, typed-axis, fine-grained reuse or scale qualification.
The finite publication70/history/current-proof/cache-pressure correction was
[subsequently accepted](../../qualification/reviews/LF-T044/publication70-current-proof-review.md)
at its recorded development cut; broader LF-T044/LF-DX027 capacity/performance
qualification remains open.

Reviewed development evidence: [affected packet](../../qualification/progress/LF-T011/graph-assets-development-v1/receipt.json)
and [independent source/behavior/evidence review](../../qualification/reviews/LF-DX006/graph-assets-development-review.md).
Later ledger/runbook/review prose records that cut without extending its product
qualification.
