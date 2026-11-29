> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Explicit TIME-aware native partition invocation — LF-DX008 development

This guide records the global-selection invocation2 increment. The current
[mapped DATA successor](mapped-data-invocation-candidate.md) adds explicit per-task
overrides under invocation3; it does not rewrite historical invocation2 stores.

Select an exact registered TIME_INSTANTS binding together with the existing sparse
space/member selection:

```sh
flow run workflow.py --workspace workspace \
  --profile profiles/candidates/prepared-python-linux.json --candidate-profile \
  --interpreter /absolute/path/to/prepared/python --trust-project \
  --partition-space partition_space:sha256:<exact-space-id> --partition-index 0 \
  --partition-time-axis partition_time_axis:sha256:<exact-binding-id> \
  --intent command:r128:<fresh-command-id> --json
```

Obtain IDs from the public registry responses described in
[registered TIME-axis bindings](partition-time-axis-candidate.md). The equivalent
`flow_sdk.run(request)` uses:

```python
request["partition"] = {
    "space_revision_id": exact_space_id,
    "member_index": 0,
    "time_axis_binding_id": exact_binding_id,
}
```

Omitting `time_axis_binding_id` preserves label-only meaning, legacy unit keys and
the existing reuse policy. A present null is invalid. There is no axis-name lookup,
latest/current revision substitution or implicit calendar selection.

## Native agreement and provenance

Before Source admission, native validation proves the selected space, registered
binding, axis, full UTC membership and finite calendar horizon at one cut. The
selected member must belong to that exact space and horizon. Missing, wrong-space,
unavailable-at-cut and corrupt data refuse. Pre-admission refusal occupies no Source
slot; a corrected fresh request and unrelated normal workspace use remain available.

Source, workflow and task requests carry the same selection. Native admission and
current execution permission independently verify their parent/binding agreement.
`context_ref("partition_key")` supplies the ordinary coordinate plus `time_axis`
metadata: exact binding/space IDs, axis, derived calendar contract ID, source digest
and UTC horizon. Native permission must agree with the worker snapshot; a substituted
binding or calendar cannot reach the task body.

Public inspection of the Source command includes `partition_time_axis`, rederived
against the original Source cut. Exact replay and inspection need neither original
authoring source nor a TZif file and do not repeat physical work. Calendar ambiguity,
missing membership, unavailable data, completeness and window/predecessor semantics
retain their distinct meanings; invocation does not infer those later authorities.

## Conservative reuse

Even an otherwise eligible pure workflow executes with a TIME pin and reports
`TIME_BINDING_NONREUSABLE`. Repeated identical pins and a changed calendar/horizon
binding cannot reuse merely because coordinates or Results match. Label-only
invocations retain their prior eligible-reuse behavior. Typed reuse remains disabled
until its full semantic pin eligibility is independently established.

## Compatibility and measured path

Required `partition-invocation:2` explicitly fences the new invocation grammar and
runtime meaning in that recorded increment; `partition-time:1`, catalogue6 and
physical SQL were unchanged. Later increments preserve invocation3 and window1
while [future-calendar support](future-calendar-bindings-candidate.md) explicitly
requires partition-time2. Keep historical readers matched to their own manifests.
Matched invocation1/TIME-binding readers retain historical boundary witnesses.
Crossed workspace readers refuse without mutation; old label-only wire preimages
remain stable.

The representative controls retain the original 200-transition two-task lifecycle
alongside a small DST control. Earlier failures and their actual underflow traces are
[retained](../../qualification/progress/LF-DX008/time-invocation-v1/feedback.json).
Corrections share immutable content and derived metadata inside one bounded operation
while rechecking owner/cut/birth/fact/receipt evidence, retain a materialized context
for exact permission comparison, and borrow the verified scheduling graph. No work
quota or cache-cap increase is used. The original130-proof/cap128 pressure control
remains intact. A native controller-attested permission fixture is store-boundary
evidence; actual worker execution is separately shown by the public lifecycles.

[Fresh affected integration](../../qualification/progress/LF-T011/time-invocation-development-v1/receipt.json)
and [independent increment acceptance](../../qualification/reviews/LF-DX008/time-invocation-development-review.md)
cover the implemented lifecycle, shared-reader corrections and conservative reuse.
LF-DX008 remains in progress on its remaining effective requirements.
