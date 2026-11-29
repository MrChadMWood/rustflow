> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Multi-asset graph composition — shared terminal candidate

Owner: LF-DX007 bounded contribution under LF-DX006, consuming reviewed LF-DX004
output sets and LF-DX006 identity/capture interfaces, plus accepted graph and
builder-rejection lifecycle increments. Full task prerequisites/exits remain open.

`graph_multi_asset` packages ordinary upstream tasks and several named logical
exports from **one real terminal computation**. A one-off explicit DAG can still
put `multi_asset` on its terminal task. This factory supports reusable composition
and asset-only discovery without adding wrapper workers or another scheduler.

```python
from flow_sdk import AssetKey, AssetRef, Output, asset, graph_multi_asset, task

@task
def read(seed):
    return seed * 2

@task(outputs={"score": Output(), "audit": Output()})
def finish(value):
    return {"score": value, "audit": value + 100}

@graph_multi_asset(
    assets={"value": AssetKey("demo", ["value"]),
            "audit": AssetKey("demo", ["audit"])},
    inputs={"seed": 7},
)
def product(seed):
    result = finish(read(seed))
    return {"value": result["score"], "audit": result["audit"]}

@asset(key=AssetKey("demo", ["report"]),
       inputs={"value": AssetRef(product, "value")})
def report(value):
    return value + 1
```

Ordinary `flow run SOURCE ... --trust-project --intent NEW_ID` creates
`product/read`, `product/finish` and `report`. The graph itself is never an admitted
task. Public export `value` resolves to physical terminal port `score`; AssetRefs
and prepared manifests use public names. In an explicit DAG, `product(7)["value"]`
returns the concrete output reference; the multi-export view requires explicit
DATA selection and uses the real terminal for CONTROL ordering.

Prepared YAML invokes the same factory:

```yaml
schema_version: 1
dag_id: assets
producers:
  product:
    callable: tasks.product
    inputs:
      seed: {literal: 7}
    assets:
      value: {namespace: demo, path: [value]}
      audit: {namespace: demo, path: [audit]}
```

The manifest must name the exact public export interface, not substitute physical
port names or omit an export. Native task selection uses actual ports, e.g.
`--select-output product/finish score`. All terminal siblings and all newly
declared ancestor tasks still execute. Capture either logical key through the
existing API: both versions retain the same producing computation and complete
producer binding. Real JSON/file/optional contracts come from the terminal Task,
not from placeholder authoring names. Eligible reuse still needs its separate
explicit pure-task assertions and request permission.

## Bounds and failure stages

Return a dictionary with exactly the declared export names and concrete OutputRefs.
Every ref must select a distinct port of the same new terminal Task. Missing,
extra, foreign, duplicate-port or multiple-terminal returns are refused. All new
calls must be DATA/CONTROL ancestors of that task; disconnected effects are not
silently omitted. Global Tasks remain unchanged, proposal state rolls back on
refusal, and leaked export views cannot resurrect after a retry reuses a path.

| Stage | Pending/terminal state and next action |
|---|---|
| Caught SDK metadata/return refusal | Declaration state rolls back; valid graph/ordinary calls can follow in the same construction |
| Uncaught qualified export-key/port rejection | Existing observed-zero-exit boundary terminalizes SOURCE as REJECTED_NO_DEFINITION; fresh correction, original-error replay/inspection and continued use work |
| Resolved DATA/CONTROL cycle | Native GRAPH_CYCLE through that same accepted rejection boundary; no new recovery class |
| Capture of an absent optional output | Successful SOURCE stays terminal; no materialization for absent slot; another valid capture and ordinary request can proceed. Existing capture may register immutable declarations before refusal |
| Source capture exceeds prepared profile budget | Refusal occurs before SOURCE/intent admission; no pending operation or durable error replay is manufactured. Corrected-size fresh requests can proceed |
| Unclassified/nonzero/missing-EOF/interrupted work | Existing documented fences remain; trusted-Python effects are not rolled back or reconciled |

The retained original CONTROL project is4,146bytes against the candidate's4,096-byte
source limit. It correctly refuses before SOURCE; repeated refusal, prior inspect
and following ordinary use are covered. The executable CONTROL oracle keeps all
task/edge assertions but removes the unrelated third asset declaration. No source
whitespace compression, engine limit or accounting adjustment was used to admit it.

Multiple terminal Tasks need a stronger native execution-group/selection contract
and remain outside this increment. Transparent nested re-exports, graph-level
transitive logical lineage and graph-entry barriers are also not supplied: native
logical inputs remain immediate terminal bindings, and manifest `after` orders
terminals. Ordinary persisted IR is unchanged and can be inspected by the accepted
native reader without Python. The passivity control compares all other workspace
bytes and requires a reader-created WAL to be empty; only the exact SQLite WAL/SHM
paths are excluded from that comparison. WAL data is not generally nonpersistent.

No native/schema/recovery-policy change or new required semantic is introduced.
Repair, typed axes, fine-grained reuse and full G2/task/platform/release gates
remain open. The finite publication70/history/current-proof/cache-pressure
correction was [subsequently accepted](../../qualification/reviews/LF-T044/publication70-current-proof-review.md)
at its recorded development cut; broader LF-T044/LF-DX027 capacity/performance
qualification remains open.

Reviewed development evidence: [affected packet](../../qualification/progress/LF-T011/graph-multi-assets-development-v1/receipt.json)
and [independent source/behavior/evidence review](../../qualification/reviews/LF-DX006/graph-multi-assets-development-review.md).
Later ledger/runbook/review prose records that cut without extending its product
qualification.
