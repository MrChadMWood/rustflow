# Shared native asset authoring — in-flight G2 successor

The owner-authorized G2 continuation brings logical assets into the existing
executable Definition rather than introducing a second asset scheduler. Ordinary
prepared Python remains the execution path. An optional `assets` array binds
logical keys to explicit task/output ports, producer names and deployment scope.
Task-only definitions omit the field and retain their original identity preimage.
Declarations alone are neither materializations nor native checks/publication.

Python asset-only construction lowers declarative inputs to ordinary task DATA
edges. Multi-asset computations retain all task outputs and the complete native
producer execution/write footprint, even when capturing one selected asset.
The native model validates keys, scopes, uniqueness and actual output membership,
and the common graph validator rejects cycles. Python does not select runnable
work. Explicit task DAGs can also carry declared asset outputs.

`flow asset capture` additionally accepts `{source_command_id, key}` and resolves
the declared mapping natively from the verified immutable construction of the
actual source run. Existing full requests remain supported. Native capture still
rederives exact producer Result/attempt/environment/input provenance and retains
its existing multi-commit contract. Declaration inputs preserve logical links
where they correspond directly to upstream declared asset outputs; ambiguous
multiple logical aliases refuse rather than choosing silently.

This adds required `asset-authoring: 1` semantics under lf/2 without changing
physical SQL, standalone record lf/1, old preimages, or old store bytes. Matched
readers remain required; no migration, resealing or header reinterpretation is
authorized. `schemas/asset-declaration.schema.json` is embedded reproducibly by
the existing importer, with component-source provenance and interrupted-install
guards. Frozen baseline files are untouched.

## Explicit YAML preparation

`flow validate-yaml workflow.yaml --asset-workflow` uses the existing isolated,
bounded passive frontend. The supported manifest names a DAG and finite producers,
each with a callable in an explicitly supplied prepared module, literal/output
bindings, optional asset-key mappings and one deployment scope. It grants no
import, execution, check or publication authority. Unknown metadata refuses.
The runnable candidate uses the existing ASCII authoring identifier profile;
the native asset registry's broader normalized Unicode identity profile is not
silently promised through this authoring form.

`python -m flow_sdk.prepare --yaml ...` calls that native parser, verifies its
source digest against the bytes read for preparation, and retains the exact YAML
text plus the normalized manifest in a generated entry module. Explicit Python
modules and hashed/offline wheels use the existing prepared-project format.
Execution uses the same SDK declaration lowering, native graph validation,
finite task scheduler and fenced writer as ordinary Python. Selected prepared
modules may be imported after execution permission even if the entry module did
not import them at top level; exact archive/loader/function-origin checks remain.
Source maps cover the retained generated source coarsely and honestly. They do
not claim per-producer YAML locations; precise YAML declaration mapping remains
LF-DX026 authoring/diagnostic work.

Same-named Python producers use a shared path allocator in canonical key order;
transitive declarations are discovered once by object identity. This is finite
construction, not another runtime scheduler or Python cycle authority. Native
capture accounts for every declared sibling of a selected multi-asset producer,
registering logical keys/definitions without fabricating sibling materializations.
The shared native registry independently rederives these declaration mappings
and sibling completeness when accepting a ProducerBinding; direct native callers
cannot bypass the source-capture convenience path to hide a declared sibling.
Failed, absent or unexecuted source outputs refuse capture before registrations.

YAML `after` lists lower to ordinary CONTROL edges, including zero-output
lifecycle tasks. DATA/CONTROL cycle authority remains native. Structural/schema
work bills semantic visits and assertions, not encoded-reply bytes; reply bytes
retain both their independent cap and remaining-parser-work admission. This
corrects the new lowerer's initial byte-as-assertion overbilling without raising
limits. The worker decoder also counts an integer's digits independently of its
sign, matching the existing 4,096-digit Value contract; one-over remains refused.

This document records in-flight implementation direction, not qualification or
completion. Runnable Python/YAML controls exist, while complete affected/clean
evidence, graph-backed/external/virtual coverage, partitions, selection/reuse/repair
and remaining full task/G2 gates still require their own evidence and review.
