> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Order reusable graph entry work with ordinary CONTROL edges

LF-DX007 development recipe, building on the completed LF-DX006 identity boundary.
Use a normal zero-output task as a gate and pass its task reference into the graph
factory. Inside the factory, order **every entry task** after that reference:

```python
@graph_asset(key=AssetKey("demo", ["entry-controlled"]))
def product(gate, marker):
    first = left(marker)
    second = right(marker)
    gate >> [first, second]
    return finish(first, second)

with DAG("entry_control") as workflow:
    product(zz_gate(), "graph-entry.log")
```

The complete runnable example is
[`tests/fixtures/authoring/graph_entry_controls.py`](../../tests/fixtures/authoring/graph_entry_controls.py).
Its two roots produce20and22and the terminal produces42. The graph factory is
construction code, not an admitted task. The existing native planner includes the
zero-output gate as a CONTROL ancestor, with null output name and no invented
Result. A failed gate blocks both roots and the terminal; corrected fresh work can
execute and capture the logical asset through the usual native API.

This uses existing SDK/native semantics. No graph-entry barrier API, wrapper
worker, Python scheduler or special resource/acceptance authority is added.
Existing public export ordering and manifest `after` still order the terminal;
they are not implicitly strengthened into an all-entry barrier. An equivalent
explicit YAML graph must order each physical root with ordinary `after` edges;
automatic graph-entry manifest syntax is not introduced. The matching
[`explicit YAML fixture`](../../tests/fixtures/yaml/graph_entry_controls.yaml)
uses ordinary `after` on both roots and callable defaults for the shared marker.
Prepared Python/YAML development controls compare the entire normalized Definition
meaning, complete native Plan units and portable Result records. Source/environment
identities intentionally differ. Each native slot's sequence is independently
checked between admission and completion before comparing the other slot fields.

Keep prepared task modules focused on the callables used by YAML. The development
fixture initially exceeded the unchanged4096byteprepared-source cap; removing the
redundant Python DAG/factory and unused imports and using ordinary callable defaults
keeps the executable witness admitted. Separately owned short marker paths avoid
repeating a checkout-dependent path in the authored request. Source whitespace,
native limits and all two-root/control/Result assertions are preserved. This finite
witness is not general prepared-project capacity qualification.

The example's marker writes are ordinary declared opaque Python effects. They
are not managed outputs, transactional external writes or evidence of arbitrary
effect rollback. The development witness checks no root body runs after a failed
entry gate, corrected execution produces42, selected native Plan dependencies are
CONTROL-only, and source-free original receipt inspection/replay does not repeat
the marker effects. It does not close whole LF-DX007 or any release/profile gate.

Reviewed development evidence: [artifact-complete packet](../../qualification/progress/LF-DX007/graph-entry-controls-v2/receipt.json)
and [independent recipe review](../../qualification/reviews/LF-DX007/graph-entry-control-recipe-review.md).
