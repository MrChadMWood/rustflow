> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Mixed task, managed, external and virtual authoring — LF-DX007

The common Python/YAML Definition can now retain unpartitioned external metadata,
local virtual aliases and declared task reads alongside executable tasks and
managed assets. It uses the existing native registry and resolver. Declarations
are not wrapper tasks, physical reads, stored Results or publication permissions.

## Author and execute

The representative fixtures are:

- [`mixed_declarations.py`](../../tests/fixtures/authoring/mixed_declarations.py)
- [`mixed_declarations.yaml`](../../tests/fixtures/yaml/mixed_declarations.yaml)

Configure their external locator and marker as absolute local paths, then prepare
the project using the ordinary prepared-Python or native-YAML route. The development
journey uses the unchanged `profiles/candidates/prepared-python-linux.json`; it
does not increase the stock builder profile's4096byte source allowance or promote
either candidate profile to release support.

Python declarations use:

```python
outside = external_asset(key=AssetKey("demo", ["outside"]), reference=reference)
source = virtual_asset(key=AssetKey("demo", ["source"]), target=outside)

@asset(key=AssetKey("demo", ["managed"]))
def produce(source):
    return int(Path(source["reference"]["locator"]).read_text()) * 2

public = virtual_asset(key=AssetKey("demo", ["public"]),
                       target=AssetRef(produce, "result"))
```

Pass declarations into an explicit `DAG(..., declarations=[...])`, or let asset-only
discovery follow actual alias/producer objects from the imported terminal asset.
Object-identity closure discovers an alias-hidden managed producer once. A symbolic
logical key does not import arbitrary code or choose a producer from ambient state.

For an external leaf, the task receives an ordinary dictionary containing the
requested/terminal keys, complete reference, `reference_strength` and
`resolution_authority=DECLARATION_ONLY`. Ordinary authorized Python/SDK code performs
any physical read. Such reads must remain OPAQUE_NONCACHEABLE. Weak locations remain
mutable; declared versions remain unverified; authored native-Result references
remain `NATIVE_RESULT_REFERENCE_UNVERIFIED` until existing registry membership is
verified. There is no enforced physical pinning or automatic expiry evaluation.

For an alias to a local managed producer, the task receives the actual existing
output reference. Native DATA edges and producer/attempt/input-Result provenance
remain intact. Declared logical input keys are retained separately from observed
`consumed_result_ids`; descriptor literals do not manufacture consumed Results.

YAML adds `external`/`aliases` arrays and inputs of the form
`{asset: {namespace: demo, path: [source]}}`. Both routes normalize the same graph,
scope, bindings and footprints. Existing terminal-only manifest `after` and the
[explicit graph-entry CONTROL recipe](graph-entry-control-recipe.md) are unchanged.

## Inspect and explicitly register metadata

```sh
rflow asset graph SOURCE_COMMAND_ID --workspace WORKSPACE \
  --profile PROFILE --candidate-profile --json

rflow asset declare-source REQUEST.json --intent command:r128:<32 lowercase hex> \
  --workspace WORKSPACE --profile PROFILE --candidate-profile --json
```

Inspection uses retained native construction records without source, Python or
external access. `definition_execution_footprint` and `definition_write_footprint`
describe the full Definition, not current selected/observed work. Registration,
execution, materialization and physical availability remain separately labelled.

The explicit selection request has exactly:

```json
{
  "source_command_id": "command:r128:<original compile or run intent>",
  "key": {"namespace": "demo", "path": ["outside"]},
  "target_binding_id": null
}
```

For an alias, supply its graph key and the exact already registered target binding
ID. An alias to a managed target requires that binding; selection never executes or
captures the target on the caller's behalf. Same-key/different-reference or wrong
Definition/output bindings refuse. The existing external/alias proposal and four
ordinary fenced registrations supply deterministic intents, original receipts and
non-atomic prefix continuation. No global source-group reservation or implicit retry
is added. Passive compile/inspection never registers these members.

## Validation and compatibility

Native admission combines task DATA/CONTROL edges, producer→logical key,
target→alias and declared key→consumer links. Logical vertices share finite graph
budgets but never enter the scheduler. Alias-only and mixed cycles refuse before
Definition/task admission; forged descriptor/read associations cannot gain authority.

The new optional `Definition.asset_graph` field is omitted for old/task-only inputs,
preserving their preimages. Required workspace semantic `asset-graph:1` fences
unaware readers explicitly. SQL/layout and old standalone asset records are unchanged;
there is no migration or resealing of historical stores.

This is a representative external/local-alias development increment. Opaque VIEW
authoring, exact registered-binding authoring targets, partition generalization,
broader graph composition/source-map/usability cases and a whole LF-DX007 exit remain
separate work. G2 original-findings completion and the accepted LF-DX006 checkpoint
remain complete at their recorded scopes; no performance/profile/release approval
is implied.

Reviewed evidence: [fresh affected integration packet](../../qualification/progress/LF-T011/mixed-declarations-development-v2/receipt.json)
and [independent behavior/source/evidence review](../../qualification/reviews/LF-DX007/mixed-declarations-development-review.md).
The failed V1 and focused resource/fixture predecessors remain retained.
