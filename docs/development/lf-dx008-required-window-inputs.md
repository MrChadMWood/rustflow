# LF-DX008 — proposed whole-window input contract

Reviewed design for closed-admission implementation, not qualification or activation.
Root `todo.md` owns status. The mapped-DATA increment remains accepted only at its
recorded v2 cut; this proposal does not change that cut or its invocation3 decision.

## User journey and simpler alternative

An ordinary finite day-total task consumes named outputs from explicitly declared
hourly producers. It additionally requires that those inputs cover exactly the
existing sparse members of a registered local-civil window. A missing fold branch
or tenant-distinct member must refuse even if every supplied hour→day pair is valid.

Ordinary Python can preview a window and construct the task calls. That is useful
authoring, but does not give the native writer an immutable completeness predicate
to rederive at the original invocation cut. Do not add dynamic task expansion, a
registry certificate, a scheduler, worker callback or another writer. Reuse the
existing finite Definition, named DATA bindings, assignments, native calendar
resolution and metered sparse window selection.

## Proposed portable placement

Add an optional task-level `input_windows` map. Each named group has exactly:

```json
{
  "input_names": ["first", "second"],
  "window": {
    "axis_binding_id": "<exact registered partition_time_axis ID>",
    "grain": "DAY",
    "anchor_local_seconds": "0",
    "preceding_grains": "0"
  }
}
```

Omission preserves prior task wire preimages. Present null/empty maps, empty groups,
duplicate input names, unknown names and non-output/unmapped bindings refuse.
Validate the complete candidate before returning or changing authoring state.
Each query uses the existing closed `TimeWindowQuery` grammar and canonical numeric
strings. A group may share an input with another independently checked group;
there is no need for a global disjointness restriction.

The Python public declaration will expose an immutable `RequiredInputWindow` on
`@task`/`@asset`, normalized to the same task field as YAML. Its keyword-only fields
are `input_names: tuple[str, ...]`, `axis_binding_id: str`, `grain: str`,
`anchor_local_seconds: str` and `preceding_grains: str = "0"`. Numeric strings match
the existing native query exactly. Group names are diagnostic labels, not new edges.
Validate primitive/nested/late-invalid forms, unchanged authoring state and every
native boundary; do not make SDK-only validation authoritative.

Do not reinterpret the existing reserved `mapping_id` or `partition_policy_id`.
No new registered record/domain or SQL table is needed for a finite assertion over
inputs already present in the Definition. No arbitrary expected-member subset or
axis filter is accepted: either could hide a missing temporal or tenant member.

## Native predicate and original-cut authority

For every declared group, including groups on unselected tasks:

1. Validate its input names against the authenticated consumer Definition.
2. Authenticate the exact TIME binding, sparse membership and calendar at the same
   original cut used by mapped invocation proofs. Reuse native full-window
   resolution and `flow_core::partition::window::select`, not the preview response
   envelope or caller-supplied UTC intervals/member lists.
3. Resolve each named producer's effective selection. Require its exact source
   space and TIME binding to match the query, with each directed mapping pair
   independently proven. This declaration proof does not require producer execution.
4. Compare the set of those producer member indices with the full native expected
   set. Extra and missing members refuse. Repeated coordinates do not add coverage;
   different outputs at the same coordinate need not be prohibited merely because
   their set contribution is identical.

This asserts coverage of **existing registered sparse members**, not an invented
hourly grid or a Cartesian population. Calendar gaps and windows with UTC intervals
but no registered members remain distinct. The first nonempty-input-group form
cannot cover an empty expected set; an empty-window/zero-input execution policy
would need a separately explicit contract rather than vacuous success.

Admission and history prove all declarations, including unselected groups, before
consumer/workflow work can rely on them. Actual DATA consumption independently
proves the selected producer command, named output, successful completion,
permissions and provenance; do not require unselected producers to execute.
Historical reconstruction and source-free replay rederive the same assertion at
the retained original cut. Registering a new binding/member later cannot rescue an
old command. A newer space revision does not expand an old explicitly pinned set.
The query is absolute: do not silently derive its anchor from the consumer's
coordinate. This is coordinate coverage, not coverage of every output kind at each
member. Do not replace actual DATA provenance with a set-coverage claim, infer
accepted data freshness/check/publication, or enable new reuse.

## Compatibility proposal

Preserve required `partition-invocation:3` exactly for the accepted mapped lane.
Add a separate required workspace semantic key, provisionally
`partition-window-inputs:1`, so pre-window readers refuse the new contract rather
than silently ignoring task assertions. Required-contract validation is
bidirectional: new readers also refuse old invocation3 workspaces missing this
key, even when all tasks omit the field. Omitted Definition preimages stay exact;
workspace compatibility does not. Keep physical SQL, lf/2 headers, catalogue
domains and standalone lf/1 meanings unchanged. Validate the actual manifest-reader
behavior before selecting the key. No migration/relabel/reseal of existing stores.

Use the immutable mapped-v2 invocation3 executable as the pre-window reader and
retain older invocation2 readers. Matched populated histories, crossed no-mutation
refusal and unchanged omitted-form schema/Definition preimages are required.

## Controls and implementation order

- Premise/placement/compatibility review first; only then a portable validated
  declaration and native full-cut expected-set derivation, behind closed admission.
- Positive explicit ordinary producers, same-workspace Python→prepared-YAML/SDK
  execution, exact coordinates/captures/dependencies and source-free replay.
- Missing one member while all supplied pairs are valid; replacement by duplicate
  coordinate; extra member; same timestamp/different tenant; every fold branch;
  23/25-hour days; calendar gap versus sparse absence; trailing-window boundaries.
- Missing/wrong-space/wrong-TIME/reversed/excluded relation, wrong input/port,
  unselected malformed declaration, pre-birth/changed-membership cuts, corruption
  and failed producer controls must reach their named native boundaries.
- Whole-operation work/bytes/rows/depth/deadline and exact/one-short/zero/fresh
  controls, preserving clocks and full workloads. Reuse exact-context registered
  proofs, not persistent coverage caches; optimize only measured composed paths.
- Coherent activation across schema, Python/YAML, planning/admission, DATA/history,
  reuse refusal and explicit semantic manifest; complete affected integration and
  independent source/evidence review. Helper PASS is not increment acceptance.

Independent read-only premise review `ses_e84ed3492ffe6eN1iOJoqnSlb7` clears this
placement for incremental closed-admission implementation with these clarifications.
Portable semantic validation must enforce nonempty maps, duplicate names,
identifiers and binding cross-references: the current structural schema validator
does not support `minProperties`, `uniqueItems` or `propertyNames`. Python must also
validate actual bound arguments before `DAG._call` commits authoring state.

Budget risk is material: complete preview66,452 and mapped permit71,368 are separate
measurements against the unchanged100,000 budget, not additive available capacity.
Share exact-context registered derivation, never producer/output authorization.

Bounded predecessors, calendar support and support/capacity reconciliation remain
separate LF-DX008 obligations.
