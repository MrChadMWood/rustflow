> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Explicit mapped DATA invocation — LF-DX008 development

Two hourly producers can feed an ordinary day-total task in one finite workflow.
Python and prepared YAML share the native planner, scheduler and writer. This
development path proves declared pair-authorized consumption, not whole-window
completeness, checks, publication or LF-DX008 qualification.

## Declare each named mapping

Register the exact sparse spaces, TIME bindings and directed `partition_mapping`
relation first; see [mapping preview](partition-mapping-preview-candidate.md) and
[TIME bindings](partition-time-axis-candidate.md). Use the returned immutable IDs,
not display names or current/latest aliases.

In Python, apply the relation to each existing output reference:

```python
first = hour_a()
second = hour_b()
day_total(first.mapped(hour_to_day_id), second.mapped(hour_to_day_id))
```

Equivalent prepared YAML named inputs are:

```yaml
inputs:
  first: {task: hour_a, output: result, mapping_relation_id: '<exact relation ID>'}
  second: {task: hour_b, output: result, mapping_relation_id: '<exact relation ID>'}
```

Without `mapping_relation_id`, producer and consumer selections must remain equal.
With it, native admission checks the exact registered directed pair even when the
coordinates happen to be equal. A Result ID alone never supplies mapping authority.

## Assign task coordinates

Write a JSON object keyed by exact Definition task paths to `assignments.json`:

```json
{
  "hour_a": {
    "space_revision_id": "<exact hourly space ID>",
    "member_index": 0,
    "time_axis_binding_id": "<exact hourly TIME binding ID>"
  },
  "hour_b": {
    "space_revision_id": "<exact hourly space ID>",
    "member_index": 1,
    "time_axis_binding_id": "<exact hourly TIME binding ID>"
  }
}
```

Indices refer to the space's canonical sparse member order, not an assumed time
ordering. Pass `--task-partitions assignments.json` to the normal `rflow run`
command. Use the existing `--partition-space`, `--partition-index` and optional
`--partition-time-axis` flags for the day consumer's global default. Preserve normal
profile, prepared-project, interpreter, trust and fresh-intent options.

The thin SDK equivalent is `request["task_partitions"] = assignments`, together
with the ordinary `request["partition"]` default. An exact override replaces the
whole default selection; it does not merge fields or mean unpartitioned. Omission
preserves legacy meaning. Explicit null/empty maps, unknown task paths and malformed
late entries refuse, including entries outside a selected task subset.

## Authority, replay and compatibility

SOURCE children prove all declarations at the original SOURCE intended cut;
independent workflows use their own invocation cut. Registering a missing relation
later cannot repair an old command's authority: correct it with a fresh intent.
Producer success, exact output identity, admission and current permission remain
independent proofs. Equal Results cannot replace a missing or failed producer.

Worker context, Plan units, capture and dependency inspection retain the actual
task coordinates and exact mapping provenance. Passive inspection and exact replay
use retained evidence after authoring source removal, without repeating workers.
Mapped/per-task invocations are conservatively nonreusable.

Required workspace `partition-invocation:3` fences this meaning from invocation2.
SQL, lf/2 headers and standalone record lf/1 remain separate and unchanged; there
is no implicit migration. Two admitted hour-to-day pairs do **not** prove that all
required hours, fold branches or tenant-distinct members were consumed.
